using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Dapper;
using Locus.Core.Models;
using Locus.Core.Validation;
using Locus.Storage;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace Locus.Storage.Data
{
    /// <summary>
    /// Repository for directory quota storage using per-tenant SQLite with in-memory caching.
    /// Hot path (TryIncrementAsync / DecrementAsync) uses CAS atomic counters under a per-tenant counter barrier.
    /// SQLite writes are deferred via a Write-Behind timer (every 5 seconds) for performance.
    /// Thread-safe for concurrent access.
    /// </summary>
    public partial class DirectoryQuotaRepository : IDisposable
    {
        private readonly IFileSystem _fileSystem;
        private readonly ILogger<DirectoryQuotaRepository> _logger;
        private readonly string _quotaDirectory;
        private readonly SqliteOptions _sqliteOptions;

        // Per-tenant in-memory cache (source of truth for MaxCount / Enabled config)
        private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, DirectoryQuota>> _quotaCache;

        // Per-tenant SQLite connections (using Lazy for thread-safe initialization)
        private readonly ConcurrentDictionary<string, Lazy<SqliteConnection>> _databases;
        private readonly ConcurrentDictionary<string, object> _databaseLocks;

        // Per-tenant operation locks (used for config operations; NOT used in hot path)
        private readonly ConcurrentDictionary<string, SemaphoreSlim> _tenantLocks;
        private readonly ConcurrentDictionary<string, ReaderWriterLockSlim> _counterBarriers;
        private static readonly AsyncLocal<HashSet<string>> _tenantLockBypass = new AsyncLocal<HashSet<string>>();

        // --- Write-Behind: atomic counters + background flush timer ---

        /// <summary>
        /// Per-tenant atomic counter state for the hot path.
        /// Count is the authoritative live value; SQLite is updated asynchronously.
        /// </summary>
        private sealed class AtomicQuotaState
        {
            /// <summary>Live file count. Use Interlocked operations only.</summary>
            public int Count;

            /// <summary>Maximum allowed count (0 = unlimited). Updated by UpdateAsync.</summary>
            public volatile int MaxCount;

            /// <summary>Whether quota enforcement is active. Updated by UpdateAsync.</summary>
            public volatile bool Enabled;

            /// <summary>True when Count has changed since last SQLite flush.</summary>
            public volatile bool Dirty;
        }

        private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, AtomicQuotaState>> _atomicCounters;
        private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, byte>> _dirtyDirectoryKeysByTenant;
        private readonly ConcurrentDictionary<string, byte> _dirtyTenants;
        private readonly ConcurrentDictionary<string, long> _maintenanceGenerations;
        private readonly Timer? _flushTimer;
        private readonly bool _enableBackgroundFlush;
        private const int FlushIntervalMs = 5_000; // 5 seconds

        // ---

        // Read from the Write-Behind timer callback without a lock; must be volatile to make the
        // shutdown handshake with Dispose observable.
        private volatile bool _disposed;

        /// <summary>
        /// Initializes a new instance of the <see cref="DirectoryQuotaRepository"/> class.
        /// </summary>
        public DirectoryQuotaRepository(
            IFileSystem fileSystem,
            ILogger<DirectoryQuotaRepository> logger,
            string quotaDirectory,
            SqliteOptions? sqliteOptions = null,
            bool enableBackgroundFlush = true)
        {
            _fileSystem = fileSystem ?? throw new ArgumentNullException(nameof(fileSystem));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));

            if (string.IsNullOrWhiteSpace(quotaDirectory))
                throw new ArgumentException("Quota directory cannot be empty", nameof(quotaDirectory));

            _quotaDirectory = quotaDirectory;
            _sqliteOptions = sqliteOptions ?? new SqliteOptions();
            _enableBackgroundFlush = enableBackgroundFlush;
            _quotaCache = new ConcurrentDictionary<string, ConcurrentDictionary<string, DirectoryQuota>>();
            _databases = new ConcurrentDictionary<string, Lazy<SqliteConnection>>();
            _databaseLocks = new ConcurrentDictionary<string, object>();
            _tenantLocks = new ConcurrentDictionary<string, SemaphoreSlim>();
            _counterBarriers = new ConcurrentDictionary<string, ReaderWriterLockSlim>(StringComparer.Ordinal);
            _atomicCounters = new ConcurrentDictionary<string, ConcurrentDictionary<string, AtomicQuotaState>>();
            _dirtyDirectoryKeysByTenant = new ConcurrentDictionary<string, ConcurrentDictionary<string, byte>>();
            _dirtyTenants = new ConcurrentDictionary<string, byte>();
            _maintenanceGenerations = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);

            // Ensure quota directory exists
            if (!_fileSystem.Directory.Exists(_quotaDirectory))
            {
                _fileSystem.Directory.CreateDirectory(_quotaDirectory);
            }

            _logger.LogInformation(
                "DirectoryQuotaRepository initialized at {Directory} with SQLite: JournalMode={JournalMode}, SynchronousMode={SynchronousMode}, BusyTimeout={BusyTimeout}ms",
                _quotaDirectory,
                _sqliteOptions.JournalMode,
                _sqliteOptions.SynchronousMode,
                _sqliteOptions.BusyTimeoutMs);

            if (_enableBackgroundFlush)
            {
                // Start the Write-Behind flush timer (non-reentrant: fires once then reschedules)
                _flushTimer = new Timer(FlushDirtyCounters, null, FlushIntervalMs, Timeout.Infinite);
            }
            else
            {
                _logger.LogInformation("DirectoryQuotaRepository background flush timer is disabled.");
            }
        }

        private const string QuotaDdl = @"
CREATE TABLE IF NOT EXISTS quotas (
    directory_path TEXT PRIMARY KEY NOT NULL,
    current_count  INTEGER NOT NULL DEFAULT 0,
    max_count      INTEGER NOT NULL DEFAULT 0,
    enabled        INTEGER NOT NULL DEFAULT 1,
    last_updated   TEXT NOT NULL,
    created_at     TEXT NOT NULL
);";

        /// <summary>
        /// Gets or creates a SQLite connection for a tenant.
        /// </summary>
        private SqliteConnection GetDatabase(string tenantId)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));

            // Serialize Lazy selection/evaluation with maintenance eviction (VACUUM/rebuild):
            // otherwise a connection can be disposed while another thread is still opening it.
            lock (GetDatabaseLock(tenantId))
            {
                var lazyConn = _databases.GetOrAdd(
                    tenantId,
                    tid => new Lazy<SqliteConnection>(
                        () => OpenDatabaseForTenant(tid),
                        LazyThreadSafetyMode.ExecutionAndPublication));

                try
                {
                    return lazyConn.Value;
                }
                catch
                {
                    // Lazy caches factory exceptions. Remove only this failed instance after the
                    // factory has unwound so the next access can retry instead of replaying the error
                    // for the lifetime of the process.
                    ((ICollection<KeyValuePair<string, Lazy<SqliteConnection>>>)_databases)
                        .Remove(new KeyValuePair<string, Lazy<SqliteConnection>>(tenantId, lazyConn));
                    throw;
                }
            }
        }

        /// <summary>
        /// Opens (and on corruption rebuilds) the tenant quota database. Runs inside the Lazy
        /// factory, so it must not call back into <see cref="GetDatabase"/>.
        /// </summary>
        private SqliteConnection OpenDatabaseForTenant(string tid)
        {
            SqliteConnection? conn = null;
            try
            {
                // Ensure tenant subdirectory exists (thread-safe in case of concurrent access)
                var tenantDir = GetTenantDirectoryPath(tid);
                if (!_fileSystem.Directory.Exists(tenantDir))
                    _fileSystem.Directory.CreateDirectory(tenantDir);

                var dbPath = _fileSystem.Path.Combine(tenantDir, "quotas.db");
                conn = OpenWithTransientRetry(dbPath, tid);

                _logger.LogDebug("Created/opened SQLite quota database for tenant {TenantId} at {Path}", tid, dbPath);

                // Quick read to detect corruption without eagerly loading every quota row.
                ValidateQuotaDatabase(conn);

                return conn;
            }
            catch (Exception ex) when (IsRecoverableDatabaseException(ex))
            {
                SqliteTenantDatabase.DisposeQuietly(_logger, conn, "quota database", tid, "initialization");

                _logger.LogError(ex,
                    "CORRUPTED QUOTA DATABASE DETECTED for tenant {TenantId} during initialization. Attempting automatic recovery...",
                    tid);

                try
                {
                    // IMPORTANT: Do NOT call _databases.TryRemove(tid) or RebuildDatabaseNoLock(tid)
                    // from inside the Lazy factory:
                    //   - TryRemove would allow a concurrent thread to insert a competing Lazy
                    //     into _databases while this factory is still executing, creating a race
                    //     where two threads initialize the same database file simultaneously.
                    //   - RebuildDatabaseNoLock calls lazyConn.Value which would deadlock because
                    //     the Lazy lock (ExecutionAndPublication) is already held by this thread.
                    // Instead, perform the file-level rebuild operations inline here.
                    // The Lazy lock itself guarantees that only this thread is running this path.
                    var dbPath = GetDatabasePath(tid);

                    // Clear stale in-memory state so the Write-Behind timer cannot flush
                    // old counts into the freshly rebuilt database.
                    _quotaCache.TryRemove(tid, out _);
                    _atomicCounters.TryRemove(tid, out _);
                    _dirtyDirectoryKeysByTenant.TryRemove(tid, out _);
                    _dirtyTenants.TryRemove(tid, out _);
                    ResetTenantBounds(tid);

                    // This path runs inside the tenant's Lazy initialization before a shared
                    // connection is published, so there is no pooled tenant handle to evict here.
                    SqliteTenantDatabase.BackupAndDeleteCorrupted(
                        _fileSystem,
                        _logger,
                        dbPath,
                        "quota database");

                    // Open fresh connection and validate it without eager loading.
                    SqliteConnection? recoveredConn = null;
                    try
                    {
                        recoveredConn = OpenAndInitializeConnection(dbPath);
                        ValidateQuotaDatabase(recoveredConn);

                        _logger.LogWarning(
                            "Quota database rebuilt for tenant {TenantId} during initialization.",
                            tid);
                        _logger.LogInformation(
                            "Successfully recovered and initialized quota database for tenant {TenantId}",
                            tid);

                        return recoveredConn;
                    }
                    catch
                    {
                        SqliteTenantDatabase.DisposeQuietly(_logger, recoveredConn, "quota database", tid, "recovery");
                        throw;
                    }
                }
                catch (Exception recoveryEx)
                {
                    _logger.LogError(recoveryEx,
                        "Failed to recover corrupted quota database for tenant {TenantId} during initialization",
                        tid);
                    throw;
                }
            }
        }

        private const int TransientRetryAttempts = 3;

        private SqliteConnection OpenWithTransientRetry(string dbPath, string tenantId)
        {
            return SqliteTenantDatabase.OpenWithTransientRetry(
                _logger,
                "quota database",
                tenantId,
                () => OpenAndInitializeConnection(dbPath));
        }

        /// <summary>
        /// Drops the cached connection for a tenant so the next call reopens it.
        /// Must be called while holding the tenant lock.
        /// </summary>
        private void EvictDatabaseConnectionNoLock(string tenantId)
        {
            if (_databases.TryRemove(tenantId, out var lazyConn) && lazyConn.IsValueCreated)
            {
                try
                {
                    lazyConn.Value?.Dispose();
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Error disposing SQLite quota connection for tenant {TenantId} before retry", tenantId);
                }
            }
        }

        /// <summary>
        /// Retries a quota persistence after a transient SQLite failure on a freshly opened connection.
        /// Corruption never reaches this path.
        /// </summary>
        private void PersistQuotaWithTransientRetryNoLock(
            string tenantId,
            DirectoryQuota quota,
            Exception firstFailure)
        {
            var failure = firstFailure;
            for (var attempt = 1; attempt < TransientRetryAttempts; attempt++)
            {
                _logger.LogWarning(
                    failure,
                    "Transient SQLite failure persisting quota for tenant {TenantId} (retry {Attempt}/{MaxAttempts}).",
                    tenantId,
                    attempt,
                    TransientRetryAttempts);

                Thread.Sleep(100 * attempt);

                try
                {
                    lock (GetDatabaseLock(tenantId))
                    {
                        EvictDatabaseConnectionNoLock(tenantId);
                        UpsertQuota(GetDatabase(tenantId), quota);
                    }

                    SetQuotaCacheEntry(tenantId, GetCache(tenantId), quota.DirectoryPath, quota, out _);
                    return;
                }
                catch (Exception retryFailure) when (SqliteFailureClassifier.IsTransient(retryFailure))
                {
                    failure = retryFailure;
                }
            }

            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
        }

        private object GetDatabaseLock(string tenantId)
        {
            return _databaseLocks.GetOrAdd(tenantId, _ => new object());
        }

        private ReaderWriterLockSlim GetCounterBarrier(string tenantId)
        {
            return _counterBarriers.GetOrAdd(
                tenantId,
                _ => new ReaderWriterLockSlim(LockRecursionPolicy.SupportsRecursion));
        }

        private string GetDatabasePath(string tenantId)
        {
            return _fileSystem.Path.Combine(GetTenantDirectoryPath(tenantId), "quotas.db");
        }

        private string GetTenantDirectoryPath(string tenantId)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));
            return _fileSystem.Path.Combine(_quotaDirectory, tenantId);
        }

        private InvalidOperationException CreateReadonlyDatabaseException(string dbPath, SqliteException ex)
        {
            var directory = _fileSystem.Path.GetDirectoryName(dbPath) ?? _quotaDirectory;
            return new InvalidOperationException(
                $"SQLite database '{dbPath}' is read-only or its parent directory '{directory}' is not writable. " +
                "Ensure the current process has write permission to the database file and directory.",
                ex);
        }

        /// <summary>
        /// Opens a SQLite connection and applies schema / pragmas for a tenant quota database.
        /// </summary>
        protected virtual SqliteConnection OpenAndInitializeConnection(string dbPath)
        {
            SqliteConnection? conn = null;

            SqliteTenantDatabase.EnsureWritableArtifacts(_fileSystem, _logger, dbPath);

            try
            {
                var connStr = _sqliteOptions.BuildConnectionString(dbPath);
                conn = new SqliteConnection(connStr);
                conn.Open();

                using (var cmd = conn.CreateCommand())
                {
                    var pragmaSql = _sqliteOptions.BuildPragmaSql();
                    if (string.Equals(_sqliteOptions.JournalMode, "OFF", StringComparison.OrdinalIgnoreCase))
                    {
                        // OFF cannot guarantee rollback on this connection; DELETE keeps quota
                        // reconciliation transactions rollback-safe without mutating caller options.
                        pragmaSql += "PRAGMA journal_mode=DELETE;";
                    }

                    cmd.CommandText = pragmaSql + "PRAGMA temp_store=FILE;";
                    cmd.ExecuteNonQuery();
                }

                using (var cmd = conn.CreateCommand())
                {
                    cmd.CommandText = QuotaDdl;
                    cmd.ExecuteNonQuery();
                }

                return conn;
            }
            catch (SqliteException ex) when (IsReadonlyDatabaseException(ex))
            {
                conn?.Dispose();
                throw CreateReadonlyDatabaseException(dbPath, ex);
            }
            catch
            {
                conn?.Dispose();
                throw;
            }
        }

        private static void ValidateQuotaDatabase(SqliteConnection conn)
        {
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT directory_path FROM quotas LIMIT 1;";
            cmd.ExecuteScalar();
        }

        private static QuotaRow? QueryQuotaRow(SqliteConnection conn, string directoryPath)
        {
            return conn.QuerySingleOrDefault<QuotaRow>(
                "SELECT directory_path, current_count, max_count, enabled, last_updated, created_at FROM quotas WHERE directory_path = @dir LIMIT 1;",
                new { dir = directoryPath });
        }

        /// <summary>
        /// Returns the cached quota or lazily loads only the requested persisted row.
        /// </summary>
        private DirectoryQuota? GetOrLoadQuota(string tenantId, string directoryPath, out bool addedCacheEntry)
        {
            addedCacheEntry = false;
            lock (GetDatabaseLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                var cache = _quotaCache.GetOrAdd(tenantId, _ => new ConcurrentDictionary<string, DirectoryQuota>());
                if (cache.TryGetValue(directoryPath, out var cached))
                    return cached;

                var row = QueryQuotaRow(conn, directoryPath);
                if (row == null)
                    return null;

                var quota = row.ToDirectoryQuota();
                SetQuotaCacheEntry(tenantId, cache, directoryPath, quota, out addedCacheEntry);
                return quota;
            }
        }

        /// <summary>
        /// Gets the in-memory cache for a tenant.
        /// </summary>
        private ConcurrentDictionary<string, DirectoryQuota> GetCache(string tenantId)
        {
            // Ensure database is initialized.
            GetDatabase(tenantId);
            return _quotaCache.GetOrAdd(tenantId, _ => new ConcurrentDictionary<string, DirectoryQuota>());
        }

        /// <summary>
        /// Gets or creates a tenant-specific lock shared by config operations.
        /// NOT used in the hot path (TryIncrementAsync / DecrementAsync).
        /// </summary>
        private SemaphoreSlim GetTenantLock(string tenantId)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));
            return _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
        }

        /// <summary>
        /// Acquires tenant lock unless current async flow already owns a rebuild lock for this tenant.
        /// </summary>
        private async Task<SemaphoreSlim?> AcquireTenantLockIfNeededAsync(string tenantId, CancellationToken ct = default)
        {
            if (_tenantLockBypass.Value != null && _tenantLockBypass.Value.Contains(tenantId))
                return null;

            var tenantLock = GetTenantLock(tenantId);
            await tenantLock.WaitAsync(ct);
            return tenantLock;
        }

        /// <summary>
        /// Registers tenant lock bypass for current async flow.
        /// </summary>
        private static void AddTenantLockBypass(string tenantId)
        {
            var bypass = _tenantLockBypass.Value;
            if (bypass == null)
            {
                bypass = new HashSet<string>(StringComparer.Ordinal);
                _tenantLockBypass.Value = bypass;
            }

            bypass.Add(tenantId);
        }

        /// <summary>
        /// Removes tenant lock bypass for current async flow.
        /// </summary>
        private static void RemoveTenantLockBypass(string tenantId)
        {
            _tenantLockBypass.Value?.Remove(tenantId);
        }

        /// <summary>
        /// Checks whether the exception indicates database corruption that requires a rebuild.
        /// Only SQLITE_CORRUPT (11) and SQLITE_NOTADB (26) qualify.
        /// </summary>
        private static bool IsRecoverableDatabaseException(Exception ex)
        {
            return SqliteFailureClassifier.IsCorruption(ex);
        }

        private static bool IsReadonlyDatabaseException(SqliteException ex)
        {
            return ex.SqliteErrorCode == 8;
        }

        /// <summary>
        /// Rebuilds a tenant quota database in-place.
        /// Must be called while holding the tenant lock.
        /// </summary>
        private string? RebuildDatabaseNoLock(string tenantId)
        {
            var dbPath = GetDatabasePath(tenantId);

            if (!_fileSystem.File.Exists(dbPath))
            {
                _logger.LogInformation("No quota database file to rebuild for tenant {TenantId}", tenantId);
                return null;
            }

            var barrier = GetCounterBarrier(tenantId);
            barrier.EnterWriteLock();
            try
            {
                lock (GetDatabaseLock(tenantId))
                {
                    // Remove from cache FIRST so no other thread can acquire the disposed instance.
                    _databases.TryRemove(tenantId, out var lazyConn);

                    // Dispose the removed connection (safe: it's no longer reachable via cache).
                    if (lazyConn != null && lazyConn.IsValueCreated)
                    {
                        try
                        {
                            lazyConn.Value?.Dispose();
                            _logger.LogDebug("Disposed SQLite quota connection for rebuild: {TenantId}", tenantId);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Error disposing SQLite quota connection for tenant {TenantId}", tenantId);
                        }
                    }

                    _quotaCache.TryRemove(tenantId, out _);

                    // Clear atomic counters and dirty tracking so stale in-memory state cannot be
                    // flushed back into the freshly rebuilt database by the Write-Behind timer.
                    // Without this, the flush timer would re-populate the new DB with old counts
                    // for directories that may no longer exist after the rebuild.
                    if (_atomicCounters.TryRemove(tenantId, out _))
                        _logger.LogDebug("Cleared atomic counters for tenant {TenantId} during rebuild", tenantId);
                    if (_dirtyDirectoryKeysByTenant.TryRemove(tenantId, out _))
                        _logger.LogDebug("Cleared dirty directory keys for tenant {TenantId} during rebuild", tenantId);
                    _dirtyTenants.TryRemove(tenantId, out _);
                    ResetTenantBounds(tenantId);

                    // Backup and delete corrupted database
                    SqliteTenantDatabase.EnsureWritableArtifacts(_fileSystem, _logger, dbPath);
                    var backupPath = $"{dbPath}.corrupted.{DateTime.UtcNow:yyyyMMddHHmmss}";
                    _fileSystem.File.Copy(dbPath, backupPath, overwrite: true);
                    _logger.LogInformation("Backed up corrupted quota database: {BackupPath}", backupPath);

                    _fileSystem.File.Delete(dbPath);
                    _logger.LogInformation("Deleted corrupted quota database: {DatabasePath}", dbPath);

                    // Also delete SQLite WAL and SHM sidecar files so the new database starts clean.
                    SqliteTenantDatabase.DeleteSidecarFiles(_fileSystem, _logger, dbPath);

                    return backupPath;
                }
            }
            finally
            {
                barrier.ExitWriteLock();
            }
        }

        /// <summary>
        /// Persists a quota change with automatic recovery on corruption.
        /// Must be called while holding the tenant lock.
        /// </summary>
        private void PersistQuotaWithRecoveryNoLock(string tenantId, DirectoryQuota quota)
        {
            var persisted = CloneQuota(quota);
            try
            {
                lock (GetDatabaseLock(tenantId))
                {
                    var conn = GetDatabase(tenantId);
                    UpsertQuota(conn, persisted);
                }

                SetQuotaCacheEntry(tenantId, GetCache(tenantId), persisted.DirectoryPath, persisted, out _);
            }
            catch (SqliteException ex) when (IsReadonlyDatabaseException(ex))
            {
                throw CreateReadonlyDatabaseException(GetDatabasePath(tenantId), ex);
            }
            catch (Exception ex) when (IsRecoverableDatabaseException(ex))
            {
                _logger.LogError(ex,
                    "CORRUPTED QUOTA DATABASE DETECTED for tenant {TenantId}. Attempting automatic recovery...",
                    tenantId);

                try
                {
                    var backupPath = RebuildDatabaseNoLock(tenantId);

                    _logger.LogWarning(
                        "Quota database rebuilt for tenant {TenantId}. Backup saved at: {BackupPath}",
                        tenantId, backupPath ?? "N/A");

                    lock (GetDatabaseLock(tenantId))
                    {
                        var conn = GetDatabase(tenantId);
                        UpsertQuota(conn, persisted);
                    }

                    SetQuotaCacheEntry(tenantId, GetCache(tenantId), persisted.DirectoryPath, persisted, out _);

                    _logger.LogInformation(
                        "Successfully recovered and persisted quota for tenant {TenantId}",
                        tenantId);
                }
                catch (Exception recoveryEx)
                {
                    _logger.LogError(
                        recoveryEx,
                        "Failed to recover corrupted quota database for tenant {TenantId}",
                        tenantId);
                    throw;
                }
            }
            catch (Exception ex) when (SqliteFailureClassifier.IsTransient(ex))
            {
                PersistQuotaWithTransientRetryNoLock(tenantId, persisted, ex);
            }
        }

        private static DirectoryQuota CloneQuota(DirectoryQuota quota)
        {
            return new DirectoryQuota
            {
                DirectoryPath = quota.DirectoryPath,
                CurrentCount = quota.CurrentCount,
                MaxCount = quota.MaxCount,
                Enabled = quota.Enabled,
                CreatedAt = quota.CreatedAt,
                LastUpdated = quota.LastUpdated
            };
        }

        /// <summary>
        /// Gets an existing quota from cache or creates one if missing.
        /// Must be called while holding the tenant lock.
        /// </summary>
        private DirectoryQuota GetOrCreateNoLock(string tenantId, string directoryPath)
        {
            var existing = GetOrLoadQuota(tenantId, directoryPath, out _);
            if (existing != null)
                return existing;

            var newQuota = new DirectoryQuota
            {
                DirectoryPath = directoryPath,
                CurrentCount = 0,
                MaxCount = 0, // 0 means no limit
                Enabled = true,
                CreatedAt = DateTime.UtcNow,
                LastUpdated = DateTime.UtcNow
            };

            PersistQuotaWithRecoveryNoLock(tenantId, newQuota);
            return newQuota;
        }

        // -----------------------------------------------------------------
        // Write-Behind: atomic counter state helpers
        // -----------------------------------------------------------------

        /// <summary>
        /// Gets or creates the atomic counter state. Caller must hold the tenant counter barrier
        /// in read mode.
        /// </summary>
        private AtomicQuotaState GetOrCreateAtomicStateCore(string tenantId, string directoryPath, out bool inserted)
        {
            inserted = false;
            if (_atomicCounters.TryGetValue(tenantId, out var currentCounters)
                && currentCounters.TryGetValue(directoryPath, out var existingState))
            {
                return existingState;
            }

            // Lazily load the persisted row (opening the database if needed). This may
            // invalidate cached dictionaries on corruption recovery, so fetch them afterwards.
            var quota = GetOrLoadQuota(tenantId, directoryPath, out var cacheAdded);
            var tenantCounters = _atomicCounters.GetOrAdd(
                tenantId,
                _ => new ConcurrentDictionary<string, AtomicQuotaState>());
            var created = new AtomicQuotaState
            {
                Count = quota?.CurrentCount ?? 0,
                MaxCount = quota?.MaxCount ?? 0,
                Enabled = quota?.Enabled ?? true,
                Dirty = false
            };

            while (true)
            {
                if (tenantCounters.TryGetValue(directoryPath, out var existing))
                {
                    inserted = cacheAdded;
                    return existing;
                }

                if (tenantCounters.TryAdd(directoryPath, created))
                {
                    RecordAtomicCounterInsertion(tenantId);
                    inserted = true;
                    return created;
                }
            }
        }

        /// <summary>
        /// Returns a <see cref="DirectoryQuota"/> snapshot where CurrentCount reflects the
        /// live atomic count if available, falling back to the cached (possibly stale) count.
        /// MaxCount and Enabled are also taken from atomic state when present.
        /// </summary>
        private DirectoryQuota MergeWithLiveCount(string tenantId, DirectoryQuota quota)
        {
            var currentCount = quota.CurrentCount;
            var maxCount = quota.MaxCount;
            var enabled = quota.Enabled;
            if (_atomicCounters.TryGetValue(tenantId, out var tenantCounters)
                && tenantCounters.TryGetValue(quota.DirectoryPath, out var state))
            {
                currentCount = Volatile.Read(ref state.Count);
                maxCount = state.MaxCount;
                enabled = state.Enabled;
            }

            return new DirectoryQuota
            {
                DirectoryPath = quota.DirectoryPath,
                CurrentCount = currentCount,
                MaxCount = maxCount,
                Enabled = enabled,
                CreatedAt = quota.CreatedAt,
                LastUpdated = quota.LastUpdated
            };
        }

        // -----------------------------------------------------------------
        // Write-Behind: background flush timer
        // -----------------------------------------------------------------

        /// <summary>
        /// Marks a quota counter dirty and indexes it for targeted background flush.
        /// </summary>
        private void MarkDirty(string tenantId, string directoryPath, AtomicQuotaState state)
        {
            state.Dirty = true;

            var dirtyDirectories = _dirtyDirectoryKeysByTenant.GetOrAdd(
                tenantId,
                _ => new ConcurrentDictionary<string, byte>(StringComparer.Ordinal));
            dirtyDirectories[directoryPath] = 0;
            _dirtyTenants[tenantId] = 0;
        }

        /// <summary>
        /// Timer callback: flushes all dirty atomic counters to SQLite.
        /// Non-reentrant: uses Timeout.Infinite period and reschedules after completion.
        /// </summary>
        private void FlushDirtyCounters(object? state)
        {
            if (_disposed)
                return;

            try
            {
                DoFlushAllDirtyCounters();
            }
            finally
            {
                if (!_disposed)
                {
                    try
                    {
                        _flushTimer?.Change(FlushIntervalMs, Timeout.Infinite);
                    }
                    catch (ObjectDisposedException)
                    {
                        // Dispose can race with the timer callback during test/application shutdown.
                    }
                }
            }
        }

        /// <summary>
        /// Core flush logic: drains indexed dirty tenants/directories and writes them to SQLite.
        /// Safe to call from Dispose for a final drain.
        /// </summary>
        private void DoFlushAllDirtyCounters()
        {
            foreach (var tenantId in _dirtyTenants.Keys)
            {
                if (!_dirtyTenants.TryRemove(tenantId, out _))
                    continue;

                FlushDirtyCountersForTenant(tenantId);
                TrimTenantCachesAfterFlush(tenantId);
            }
        }

        private bool FlushDirtyCountersForTenant(string tenantId)
        {
            if (!_dirtyDirectoryKeysByTenant.TryGetValue(tenantId, out _)
                || !_atomicCounters.TryGetValue(tenantId, out _))
                return true;

            var barrier = GetCounterBarrier(tenantId);
            barrier.EnterReadLock();
            try
            {
                List<(string DirectoryPath, AtomicQuotaState State, DirectoryQuota Snapshot)>? dirtySnapshots = null;
                try
                {
                    lock (GetDatabaseLock(tenantId))
                    {
                        var conn = GetDatabase(tenantId);
                        if (!_dirtyDirectoryKeysByTenant.TryGetValue(tenantId, out var dirtyDirectories)
                            || !_atomicCounters.TryGetValue(tenantId, out var tenantCounters))
                            return true;

                        var cache = _quotaCache.GetOrAdd(
                            tenantId,
                            _ => new ConcurrentDictionary<string, DirectoryQuota>());
                        dirtySnapshots = new List<(string DirectoryPath, AtomicQuotaState State, DirectoryQuota Snapshot)>(dirtyDirectories.Count);
                        var nowUtc = DateTime.UtcNow;

                        foreach (var directoryPath in dirtyDirectories.Keys)
                        {
                            if (!dirtyDirectories.TryRemove(directoryPath, out _))
                                continue;

                            if (!tenantCounters.TryGetValue(directoryPath, out var atomicState))
                                continue;

                            if (!atomicState.Dirty)
                                continue;

                            // Clear dirty BEFORE reading count so any concurrent increments that
                            // happen during the SQLite write will mark Dirty=true again and be
                            // captured in the next flush cycle.
                            atomicState.Dirty = false;
                            var count = Volatile.Read(ref atomicState.Count);

                            // Build a new immutable snapshot so concurrent readers never see a
                            // partially-updated object. Preserve CreatedAt from the existing cache
                            // entry if one exists; fall back to nowUtc for brand-new directories.
                            cache.TryGetValue(directoryPath, out var existing);
                            var snapshot = new DirectoryQuota
                            {
                                DirectoryPath = directoryPath,
                                CurrentCount  = count,
                                MaxCount      = atomicState.MaxCount,
                                Enabled       = atomicState.Enabled,
                                CreatedAt     = existing?.CreatedAt ?? nowUtc,
                                LastUpdated   = nowUtc
                            };
                            SetQuotaCacheEntry(tenantId, cache, directoryPath, snapshot, out _);
                            dirtySnapshots.Add((directoryPath, atomicState, snapshot));
                        }

                        if (dirtySnapshots.Count == 0)
                            return true;

                        using var txn = conn.BeginTransaction();
                        try
                        {
                            foreach (var item in dirtySnapshots)
                                UpsertQuota(conn, txn, item.Snapshot);

                            txn.Commit();
                        }
                        catch
                        {
                            txn.Rollback();
                            throw;
                        }

                        if (_sqliteOptions.CheckpointAfterBatch)
                        {
                            using var cmd = conn.CreateCommand();
                            cmd.CommandText = "PRAGMA wal_checkpoint(PASSIVE);";
                            cmd.ExecuteNonQuery();
                        }
                    }

                    _logger.LogDebug(
                        "Flushed {Count} dirty quota counters for tenant {TenantId} in a single transaction",
                        dirtySnapshots.Count, tenantId);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex,
                        "Failed to flush dirty quota counters for tenant {TenantId}; will retry on next flush (Count={Count})",
                        tenantId, dirtySnapshots?.Count ?? 0);

                    if (dirtySnapshots != null)
                    {
                        foreach (var item in dirtySnapshots)
                        {
                            // Re-mark dirty so the next flush retries.
                            MarkDirty(tenantId, item.DirectoryPath, item.State);
                        }
                    }

                    if (_dirtyDirectoryKeysByTenant.TryGetValue(tenantId, out var remaining) && !remaining.IsEmpty)
                        _dirtyTenants[tenantId] = 0;

                    return false;
                }

                return true;
            }
            finally
            {
                barrier.ExitReadLock();
            }
        }

        // -----------------------------------------------------------------
        // Public API
        // -----------------------------------------------------------------

        private static void UpsertQuota(SqliteConnection conn, DirectoryQuota q)
        {
            using var txn = conn.BeginTransaction();
            UpsertQuota(conn, txn, q);
            txn.Commit();
        }

        private static void UpsertQuota(SqliteConnection conn, SqliteTransaction txn, DirectoryQuota q)
        {
            using var cmd = conn.CreateCommand();
            cmd.Transaction = txn;
            cmd.CommandText = @"
INSERT INTO quotas (directory_path, current_count, max_count, enabled, last_updated, created_at)
VALUES (@dir, @cur, @max, @enabled, @updated, @created)
ON CONFLICT(directory_path) DO UPDATE SET
    current_count = excluded.current_count,
    max_count     = excluded.max_count,
    enabled       = excluded.enabled,
    last_updated  = excluded.last_updated;";
            cmd.Parameters.AddWithValue("@dir",     q.DirectoryPath);
            cmd.Parameters.AddWithValue("@cur",     q.CurrentCount);
            cmd.Parameters.AddWithValue("@max",     q.MaxCount);
            cmd.Parameters.AddWithValue("@enabled", q.Enabled ? 1 : 0);
            cmd.Parameters.AddWithValue("@updated", q.LastUpdated.ToString("O"));
            cmd.Parameters.AddWithValue("@created", q.CreatedAt.ToString("O"));
            cmd.ExecuteNonQuery();
        }

        private static int DeleteQuota(SqliteConnection conn, string directoryPath)
        {
            using var txn = conn.BeginTransaction();
            using var cmd = conn.CreateCommand();
            cmd.Transaction = txn;
            cmd.CommandText = "DELETE FROM quotas WHERE directory_path = @dir;";
            cmd.Parameters.AddWithValue("@dir", directoryPath);
            var deleted = cmd.ExecuteNonQuery();
            txn.Commit();
            return deleted;
        }

        // Dapper read DTO for the quotas table
        private sealed class QuotaRow
        {
            public string directory_path { get; set; } = string.Empty;
            public int    current_count  { get; set; }
            public int    max_count      { get; set; }
            public int    enabled        { get; set; }
            public string last_updated   { get; set; } = string.Empty;
            public string created_at     { get; set; } = string.Empty;

            public DirectoryQuota ToDirectoryQuota() => new DirectoryQuota
            {
                DirectoryPath = directory_path,
                CurrentCount  = current_count,
                MaxCount      = max_count,
                Enabled       = enabled != 0,
                LastUpdated   = ParseDateTime(last_updated),
                CreatedAt     = ParseDateTime(created_at)
            };

            private static DateTime ParseDateTime(string s)
            {
                if (DateTime.TryParse(s, null, System.Globalization.DateTimeStyles.RoundtripKind, out var result))
                    return result;

                // Fallback: handle non-ISO 8601 values written by older tooling or migration scripts.
                // If that also fails, return UTC epoch so the record stays loadable.
                if (DateTime.TryParse(s, out result))
                    return DateTime.SpecifyKind(result, DateTimeKind.Utc);

                return new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc);
            }
        }

        /// <summary>
        /// Gets or creates a directory quota.
        /// Returns a snapshot with the live current count from the atomic state.
        /// </summary>
        public async Task<DirectoryQuota> GetOrCreateAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(directoryPath))
                throw new ArgumentException("Directory path cannot be empty", nameof(directoryPath));

            var tenantLock = await AcquireTenantLockIfNeededAsync(tenantId, ct);
            try
            {
                DirectoryQuota result;
                var barrier = GetCounterBarrier(tenantId);
                barrier.EnterWriteLock();
                try
                {
                    var quota = GetOrCreateNoLock(tenantId, directoryPath);
                    result = MergeWithLiveCount(tenantId, quota);
                }
                finally
                {
                    barrier.ExitWriteLock();
                }

                TrimTenantCachesIfPending(tenantId);
                return result;
            }
            finally
            {
                tenantLock?.Release();
            }
        }

        /// <summary>
        /// Gets a directory quota by path.
        /// Returns a snapshot with the live current count from the atomic state.
        /// Warmed cache reads are lock-free; cache misses load the persisted row under the
        /// tenant counter barrier read lock (and database lock).
        /// </summary>
        public Task<DirectoryQuota?> GetAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(directoryPath))
                throw new ArgumentException("Directory path cannot be empty", nameof(directoryPath));

            if (_quotaCache.TryGetValue(tenantId, out var cache)
                && cache.TryGetValue(directoryPath, out var cached))
            {
                return Task.FromResult<DirectoryQuota?>(MergeWithLiveCount(tenantId, cached));
            }

            var barrier = GetCounterBarrier(tenantId);
            bool addedCacheEntry;
            DirectoryQuota? result;
            barrier.EnterReadLock();
            try
            {
                var quota = GetOrLoadQuota(tenantId, directoryPath, out addedCacheEntry);
                result = quota == null ? null : MergeWithLiveCount(tenantId, quota);
            }
            finally
            {
                barrier.ExitReadLock();
            }

            if (addedCacheEntry)
                TrimTenantCachesIfPending(tenantId);

            return Task.FromResult(result);
        }

        /// <summary>
        /// Updates a directory quota config (MaxCount, Enabled).
        /// Persists to SQLite immediately and syncs the atomic state so the hot path
        /// picks up the new limit without waiting for the next flush.
        /// </summary>
        public Task UpdateAsync(string tenantId, DirectoryQuota quota, CancellationToken ct = default)
            => UpdateCoreAsync(tenantId, quota, configOnly: false, ct);

        /// <summary>
        /// Updates a directory quota's configuration only. Re-reads the current live count
        /// and CreatedAt under the tenant and counter write locks so a stale caller snapshot
        /// cannot overwrite a newer count.
        /// </summary>
        internal Task UpdateConfigAsync(string tenantId, DirectoryQuota quota, CancellationToken ct = default)
            => UpdateCoreAsync(tenantId, quota, configOnly: true, ct);

        private async Task UpdateCoreAsync(string tenantId, DirectoryQuota quota, bool configOnly, CancellationToken ct)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (quota == null)
                throw new ArgumentNullException(nameof(quota));

            if (string.IsNullOrWhiteSpace(quota.DirectoryPath))
                throw new ArgumentException("Directory path cannot be empty", nameof(quota));

            var tenantLock = await AcquireTenantLockIfNeededAsync(tenantId, ct);
            try
            {
                var now = DateTime.UtcNow;
                DirectoryQuota persisted;
                var barrier = GetCounterBarrier(tenantId);
                barrier.EnterWriteLock();
                try
                {
                    if (configOnly)
                    {
                        var existing = GetOrLoadQuota(tenantId, quota.DirectoryPath, out _);
                        var liveCount = existing?.CurrentCount ?? 0;
                        if (_atomicCounters.TryGetValue(tenantId, out var atomicCounters)
                            && atomicCounters.TryGetValue(quota.DirectoryPath, out var atomicState))
                        {
                            liveCount = Volatile.Read(ref atomicState.Count);
                        }

                        persisted = new DirectoryQuota
                        {
                            DirectoryPath = quota.DirectoryPath,
                            CurrentCount = liveCount,
                            MaxCount = quota.MaxCount,
                            Enabled = quota.Enabled,
                            CreatedAt = existing != null ? existing.CreatedAt : now,
                            LastUpdated = now
                        };
                    }
                    else
                    {
                        persisted = CloneQuota(quota);
                        persisted.LastUpdated = now;
                    }

                    PersistQuotaWithRecoveryNoLock(tenantId, persisted);

                    // Propagate config changes to atomic state so the hot-path CAS check
                    // uses the updated limit immediately (without waiting for restart).
                    // Explicit full upserts also seed the live count and clear the dirty bit
                    // because the persisted row now matches the atomic state.
                    if (_atomicCounters.TryGetValue(tenantId, out var tenantCounters)
                        && tenantCounters.TryGetValue(quota.DirectoryPath, out var state))
                    {
                        if (!configOnly)
                            Interlocked.Exchange(ref state.Count, persisted.CurrentCount);
                        state.MaxCount = persisted.MaxCount;
                        state.Enabled = persisted.Enabled;
                        state.Dirty = false;
                    }
                }
                finally
                {
                    barrier.ExitWriteLock();
                }

                TrimTenantCachesIfPending(tenantId);
                _logger.LogDebug(
                    "Updated quota for directory: {DirectoryPath}, Tenant: {TenantId}, Current: {Current}, Max: {Max}",
                    persisted.DirectoryPath, tenantId, persisted.CurrentCount, persisted.MaxCount);
            }
            finally
            {
                tenantLock?.Release();
            }
        }

        /// <summary>
        /// Sets the current file count for a directory and synchronizes atomic state immediately.
        /// Intended for maintenance workflows (e.g. database rebuild) where a deterministic count
        /// must take effect before returning.
        /// </summary>
        public async Task SetCurrentCountAsync(string tenantId, string directoryPath, int count, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(directoryPath))
                throw new ArgumentException("Directory path cannot be empty", nameof(directoryPath));

            if (count < 0)
                throw new ArgumentException("Count cannot be negative", nameof(count));

            var tenantLock = await AcquireTenantLockIfNeededAsync(tenantId, ct);
            try
            {
                SetCurrentCountNoLock(tenantId, directoryPath, count);
            }
            finally
            {
                tenantLock?.Release();
            }
        }

        /// <summary>
        /// Sets the current count without acquiring tenant lock.
        /// Callers must already hold the tenant lock for this tenant.
        /// </summary>
        internal Task SetCurrentCountForRebuildAsync(string tenantId, string directoryPath, int count, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(directoryPath))
                throw new ArgumentException("Directory path cannot be empty", nameof(directoryPath));

            if (count < 0)
                throw new ArgumentException("Count cannot be negative", nameof(count));

            ct.ThrowIfCancellationRequested();
            try
            {
                SetCurrentCountNoLock(tenantId, directoryPath, count);
                return Task.CompletedTask;
            }
            catch (Exception ex)
            {
                return Task.FromException(ex);
            }
        }

        private void SetCurrentCountNoLock(string tenantId, string directoryPath, int count)
        {
            while (true)
            {
                var blocked = false;
                var barrier = GetCounterBarrier(tenantId);
                barrier.EnterWriteLock();
                try
                {
                    blocked = IsAtomicKeyBackpressured(tenantId, directoryPath);
                    if (!blocked)
                    {
                        var existing = GetOrCreateNoLock(tenantId, directoryPath);
                        var snapshot = new DirectoryQuota
                        {
                            DirectoryPath = existing.DirectoryPath,
                            CurrentCount = count,
                            MaxCount = existing.MaxCount,
                            Enabled = existing.Enabled,
                            CreatedAt = existing.CreatedAt,
                            LastUpdated = DateTime.UtcNow
                        };

                        PersistQuotaWithRecoveryNoLock(tenantId, snapshot);

                        var state = GetOrCreateAtomicStateCore(tenantId, directoryPath, out _);
                        Interlocked.Exchange(ref state.Count, count);
                        state.MaxCount = snapshot.MaxCount;
                        state.Enabled = snapshot.Enabled;
                        state.Dirty = false;
                    }
                }
                finally
                {
                    barrier.ExitWriteLock();
                }

                if (blocked)
                {
                    if (!TryRelieveBackpressureForNewKey(tenantId))
                        throw CreateTenantCachePressureException(tenantId);
                    continue;
                }

                TrimTenantCachesIfPending(tenantId);
                return;
            }
        }

        /// <summary>
        /// Atomically increments the file count for a directory.
        /// Barrier-guarded hot path: uses CAS (compare-and-swap) on the atomic counter.
        /// SQLite is updated asynchronously by the Write-Behind timer.
        /// Returns false if the increment would exceed the configured maximum count.
        /// </summary>
        public Task<bool> TryIncrementAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(directoryPath))
                throw new ArgumentException("Directory path cannot be empty", nameof(directoryPath));

            var barrier = GetCounterBarrier(tenantId);
            while (true)
            {
                var inserted = false;
                var retry = false;
                var allowed = false;
                barrier.EnterReadLock();
                try
                {
                    if (IsAtomicKeyBackpressured(tenantId, directoryPath))
                    {
                        retry = true;
                    }
                    else
                    {
                        var state = GetOrCreateAtomicStateCore(tenantId, directoryPath, out inserted);

                        // Fast-path: no limit configured or quota disabled; always allow.
                        if (!state.Enabled || state.MaxCount == 0)
                        {
                            Interlocked.Increment(ref state.Count);
                            MarkDirty(tenantId, directoryPath, state);
                            allowed = true;
                        }
                        else
                        {
                            // CAS check-and-increment: ensures no two threads can both read the same
                            // count and both succeed when the count is already at the limit.
                            SpinWait spin = default;
                            while (true)
                            {
                                int cur = Volatile.Read(ref state.Count);

                                if (cur >= state.MaxCount)
                                {
                                    // Log at Debug rather than Warning: quota rejection is normal business behaviour.
                                    // The caller (DirectoryQuotaManager) will throw DirectoryQuotaExceededException,
                                    // which is the correct place to surface the rejection at a higher log level.
                                    _logger.LogDebug(
                                        "Cannot increment directory {DirectoryPath} for tenant {TenantId}: limit {MaxCount} reached",
                                        directoryPath, tenantId, state.MaxCount);
                                    allowed = false;
                                    break;
                                }

                                if (Interlocked.CompareExchange(ref state.Count, cur + 1, cur) == cur)
                                {
                                    MarkDirty(tenantId, directoryPath, state);
                                    _logger.LogDebug(
                                        "Incremented count for directory {DirectoryPath}, Tenant: {TenantId}: {CurrentCount}/{MaxCount}",
                                        directoryPath, tenantId, Volatile.Read(ref state.Count), state.MaxCount);
                                    allowed = true;
                                    break;
                                }

                                spin.SpinOnce();
                            }
                        }
                    }
                }
                finally
                {
                    barrier.ExitReadLock();
                }

                if (retry)
                {
                    if (!TryRelieveBackpressureForNewKey(tenantId))
                        return Task.FromException<bool>(CreateTenantCachePressureException(tenantId));
                    continue;
                }

                if (inserted)
                    TrimTenantCachesIfPending(tenantId);

                return Task.FromResult(allowed);
            }
        }

        /// <summary>
        /// Atomically decrements the file count for a directory.
        /// Barrier-guarded hot path: uses CAS on the atomic counter.
        /// SQLite is updated asynchronously by the Write-Behind timer.
        /// </summary>
        public Task DecrementAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(directoryPath))
                throw new ArgumentException("Directory path cannot be empty", nameof(directoryPath));

            var barrier = GetCounterBarrier(tenantId);
            while (true)
            {
                var inserted = false;
                var retry = false;
                barrier.EnterReadLock();
                try
                {
                    if (IsAtomicKeyBackpressured(tenantId, directoryPath))
                    {
                        retry = true;
                    }
                    else
                    {
                        var state = GetOrCreateAtomicStateCore(tenantId, directoryPath, out inserted);

                        // CAS decrement: don't go below 0.
                        SpinWait spin = default;
                        while (true)
                        {
                            int cur = Volatile.Read(ref state.Count);

                            if (cur <= 0)
                            {
                                _logger.LogDebug(
                                    "Attempted to decrement count for directory {DirectoryPath}, Tenant: {TenantId} but count is already 0",
                                    directoryPath, tenantId);
                                break;
                            }

                            if (Interlocked.CompareExchange(ref state.Count, cur - 1, cur) == cur)
                            {
                                MarkDirty(tenantId, directoryPath, state);
                                _logger.LogDebug(
                                    "Decremented count for directory {DirectoryPath}, Tenant: {TenantId}: {CurrentCount}/{MaxCount}",
                                    directoryPath, tenantId, Volatile.Read(ref state.Count), state.MaxCount);
                                break;
                            }

                            spin.SpinOnce();
                        }
                    }
                }
                finally
                {
                    barrier.ExitReadLock();
                }

                if (retry)
                {
                    if (!TryRelieveBackpressureForNewKey(tenantId))
                        return Task.FromException(CreateTenantCachePressureException(tenantId));
                    continue;
                }

                if (inserted)
                    TrimTenantCachesIfPending(tenantId);

                return Task.CompletedTask;
            }
        }

        /// <summary>
        /// Unconditionally increments the file count for a directory, bypassing limit checks.
        /// Used only for compensation (rollback of a prior failed decrement) to restore
        /// an accurate counter without risk of spurious quota rejection.
        /// Barrier-guarded hot path: uses Interlocked.Increment on the atomic counter.
        /// SQLite is updated asynchronously by the Write-Behind timer.
        /// </summary>
        public Task ForceIncrementAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(directoryPath))
                throw new ArgumentException("Directory path cannot be empty", nameof(directoryPath));

            var barrier = GetCounterBarrier(tenantId);
            while (true)
            {
                var inserted = false;
                var retry = false;
                barrier.EnterReadLock();
                try
                {
                    if (IsAtomicKeyBackpressured(tenantId, directoryPath))
                    {
                        retry = true;
                    }
                    else
                    {
                        var state = GetOrCreateAtomicStateCore(tenantId, directoryPath, out inserted);

                        Interlocked.Increment(ref state.Count);
                        MarkDirty(tenantId, directoryPath, state);

                        _logger.LogDebug(
                            "Force-incremented count for directory {DirectoryPath}, Tenant: {TenantId}: {CurrentCount}/{MaxCount}",
                            directoryPath, tenantId, Volatile.Read(ref state.Count), state.MaxCount);
                    }
                }
                finally
                {
                    barrier.ExitReadLock();
                }

                if (retry)
                {
                    if (!TryRelieveBackpressureForNewKey(tenantId))
                        return Task.FromException(CreateTenantCachePressureException(tenantId));
                    continue;
                }

                if (inserted)
                    TrimTenantCachesIfPending(tenantId);

                return Task.CompletedTask;
            }
        }

        /// <summary>
        /// Gets all directory quotas for a tenant.
        /// Each entry's CurrentCount reflects the live atomic value.
        /// Streams persisted rows and snapshots the warmed cache under the tenant database lock.
        /// </summary>
        public Task<IEnumerable<DirectoryQuota>> GetAllAsync(string tenantId, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            ct.ThrowIfCancellationRequested();

            var result = new List<DirectoryQuota>();
            lock (GetDatabaseLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                Dictionary<string, DirectoryQuota>? cacheOnlyCandidates = null;
                if (_quotaCache.TryGetValue(tenantId, out var cache) && !cache.IsEmpty)
                {
                    cacheOnlyCandidates = new Dictionary<string, DirectoryQuota>(cache.Count, StringComparer.Ordinal);
                    foreach (var entry in cache)
                    {
                        ct.ThrowIfCancellationRequested();
                        cacheOnlyCandidates[entry.Key] = entry.Value;
                    }
                }

                var rows = conn.Query<QuotaRow>(
                    "SELECT directory_path, current_count, max_count, enabled, last_updated, created_at FROM quotas;",
                    buffered: false);
                foreach (var row in rows)
                {
                    ct.ThrowIfCancellationRequested();
                    var quota = row.ToDirectoryQuota();
                    cacheOnlyCandidates?.Remove(quota.DirectoryPath);
                    result.Add(MergeWithLiveCount(tenantId, quota));
                }

                if (cacheOnlyCandidates != null)
                {
                    foreach (var quota in cacheOnlyCandidates.Values)
                    {
                        ct.ThrowIfCancellationRequested();
                        result.Add(MergeWithLiveCount(tenantId, quota));
                    }
                }
            }

            return Task.FromResult<IEnumerable<DirectoryQuota>>(result);
        }

        /// <summary>
        /// Removes a directory quota.
        /// </summary>
        public async Task<bool> RemoveAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(directoryPath))
                throw new ArgumentException("Directory path cannot be empty", nameof(directoryPath));

            var tenantLock = await AcquireTenantLockIfNeededAsync(tenantId, ct);
            try
            {
                bool removed;
                var barrier = GetCounterBarrier(tenantId);
                barrier.EnterWriteLock();
                try
                {
                    lock (GetDatabaseLock(tenantId))
                    {
                        var conn = GetDatabase(tenantId);
                        var cache = _quotaCache.GetOrAdd(tenantId, _ => new ConcurrentDictionary<string, DirectoryQuota>());
                        var removedFromCache = cache.TryRemove(directoryPath, out _);
                        var removedFromDatabase = DeleteQuota(conn, directoryPath) > 0;
                        removed = removedFromCache || removedFromDatabase;
                    }

                    if (removed)
                    {
                        // Also remove atomic state so a future GetOrCreateAtomicState reinitializes cleanly.
                        if (_atomicCounters.TryGetValue(tenantId, out var tenantCounters))
                            tenantCounters.TryRemove(directoryPath, out _);

                        if (_dirtyDirectoryKeysByTenant.TryGetValue(tenantId, out var dirtyDirectories))
                            dirtyDirectories.TryRemove(directoryPath, out _);
                    }
                }
                finally
                {
                    barrier.ExitWriteLock();
                }

                if (removed)
                {
                    _logger.LogDebug("Removed quota for directory: {DirectoryPath}, Tenant: {TenantId}", directoryPath, tenantId);
                }

                return removed;
            }
            finally
            {
                tenantLock?.Release();
            }
        }

        /// <summary>
        /// Optimizes a specific tenant's quota database via SQLite VACUUM to reclaim space.
        /// </summary>
        public Task<(long SizeBefore, long SizeAfter)> OptimizeDatabaseAsync(string tenantId, CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            var dbPath = GetDatabasePath(tenantId);

            long sizeBefore = 0;
            long sizeAfter = 0;
            try
            {
                if (!_fileSystem.File.Exists(dbPath))
                    return Task.FromResult((0L, 0L));

                sizeBefore = _fileSystem.FileInfo.New(dbPath).Length;

                // VACUUM requires exclusive write access to the database file.
                // Repository connections use Pooling=False, so disposing the cached tenant
                // connection releases the underlying file handle without disturbing other tenants.
                // Flush before taking the database lock to keep barrier-before-database lock order.
                FlushDirtyCountersForTenant(tenantId);
                TrimTenantCachesAfterFlush(tenantId);
                lock (GetDatabaseLock(tenantId))
                {
                    // Step 1: evict the cached connection so GetDatabase rebuilds it afterwards.
                    _databases.TryRemove(tenantId, out var lazyConn);
                    if (lazyConn != null && lazyConn.IsValueCreated)
                    {
                        try { lazyConn.Value?.Dispose(); }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Error closing quota connection before VACUUM for tenant {TenantId}", tenantId);
                        }
                    }

                    // Step 2: run VACUUM on a fresh dedicated connection.
                    SqliteTenantDatabase.EnsureWritableArtifacts(_fileSystem, _logger, dbPath);

                    var vacuumConnStr = _sqliteOptions.BuildConnectionString(dbPath);
                    using (var vacuumConn = new SqliteConnection(vacuumConnStr))
                    {
                        vacuumConn.Open();
                        using (var cmd = vacuumConn.CreateCommand())
                        {
                            cmd.CommandText = "VACUUM;";
                            cmd.ExecuteNonQuery();
                        }
                    }

                    // Step 3: the dedicated connection is disposed here; GetDatabase will open
                    // a fresh tenant connection lazily on the next access.
                }

                if (_fileSystem.File.Exists(dbPath))
                    sizeAfter = _fileSystem.FileInfo.New(dbPath).Length;

                _logger.LogDebug("SQLite VACUUM completed for quota tenant {TenantId}: {Before} -> {After} bytes", tenantId, sizeBefore, sizeAfter);
            }
            catch (SqliteException ex) when (IsReadonlyDatabaseException(ex))
            {
                throw CreateReadonlyDatabaseException(dbPath, ex);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to optimize SQLite quota database for tenant {TenantId}", tenantId);
            }

            return Task.FromResult((sizeBefore, sizeAfter));
        }

        /// <summary>
        /// Gets all tenant IDs that have quota databases.
        /// </summary>
        public Task<IEnumerable<string>> GetAllTenantIdsAsync(CancellationToken ct = default)
        {
            if (!_fileSystem.Directory.Exists(_quotaDirectory))
                return Task.FromResult<IEnumerable<string>>(Array.Empty<string>());

            // Each tenant quota database lives in its own subdirectory: {quotaDirectory}/{tenantId}/quotas.db
            // Enumerate subdirectories to discover tenant IDs without any filename filtering.
            var tenantDirs = _fileSystem.Directory.GetDirectories(_quotaDirectory);
            var tenantIds = tenantDirs
                .Select(d => _fileSystem.Path.GetFileName(d))
                .Where(n => !string.IsNullOrWhiteSpace(n))
                .ToList();

            return Task.FromResult<IEnumerable<string>>(tenantIds);
        }

        /// <summary>
        /// A scoped handle returned by <see cref="BeginDatabaseRebuildAsync"/> that holds
        /// the exclusive tenant lock for the duration of a quota database rebuild operation.
        /// Disposing this handle releases the lock and unblocks all pending operations
        /// for the tenant. Use with a <c>using</c> declaration to guarantee release.
        /// </summary>
        public sealed class DatabaseRebuildLockHandle : IDisposable
        {
            private readonly DirectoryQuotaRepository _owner;
            private readonly string _tenantId;
            private readonly bool _ownsLock;
            private int _disposed;

            /// <summary>Path to the backup of the corrupted database, or null if no database existed.</summary>
            public string? BackupPath { get; }

            internal DatabaseRebuildLockHandle(DirectoryQuotaRepository owner, string tenantId, string? backupPath, bool ownsLock)
            {
                _owner = owner;
                _tenantId = tenantId;
                _ownsLock = ownsLock;
                BackupPath = backupPath;
            }

            /// <summary>
            /// Releases the exclusive tenant lock, unblocking all pending operations.
            /// Safe to call multiple times (idempotent). Handles returned for a nested rebuild
            /// of a tenant whose lock the current flow already owns release nothing.
            /// </summary>
            public void Dispose()
            {
                if (_ownsLock && System.Threading.Interlocked.Exchange(ref _disposed, 1) == 0)
                    _owner.FinishDatabaseRebuild(_tenantId);
            }
        }

        /// <summary>
        /// Prepares for database rebuild by safely disposing connections and backing up the database.
        /// Thread-safe: Acquires exclusive lock for this tenant, blocking all operations.
        /// Returns a <see cref="DatabaseRebuildLockHandle"/> that MUST be disposed (via a
        /// <c>using</c> declaration) to release the lock and unblock operations for the tenant.
        /// </summary>
        /// <param name="tenantId">The tenant ID.</param>
        /// <param name="ct">Cancellation token.</param>
        /// <returns>
        /// A handle whose <see cref="DatabaseRebuildLockHandle.BackupPath"/> is the path to the
        /// corrupted database backup, or <c>null</c> if no database file existed.
        /// </returns>
        public Task<DatabaseRebuildLockHandle> BeginDatabaseRebuildAsync(string tenantId, CancellationToken ct = default)
            => BeginDatabaseRebuildOrCountReconciliationAsync(tenantId, rebuildDatabase: true, ct);

        /// <summary>
        /// Acquires the exclusive tenant lock for a non-destructive quota count reconciliation.
        /// Does not back up, delete, or reset database/cache state.
        /// </summary>
        internal Task<DatabaseRebuildLockHandle> BeginCountReconciliationAsync(string tenantId, CancellationToken ct)
            => BeginDatabaseRebuildOrCountReconciliationAsync(tenantId, rebuildDatabase: false, ct);

        private Task<DatabaseRebuildLockHandle> BeginDatabaseRebuildOrCountReconciliationAsync(
            string tenantId,
            bool rebuildDatabase,
            CancellationToken ct)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            // Rebuild is not reentrant: a nested call (quota re-projection run while database
            // recovery already holds this tenant's rebuild lock) would wait forever on the
            // non-reentrant semaphore. Return a handle that neither owns nor releases the lock.
            if (_tenantLockBypass.Value != null && _tenantLockBypass.Value.Contains(tenantId))
                return Task.FromResult(new DatabaseRebuildLockHandle(this, tenantId, backupPath: null, ownsLock: false));

            // Resolve the lock first: it validates the tenant id and must not leave a registered
            // bypass behind when the id is rejected.
            var tenantLock = GetTenantLock(tenantId);

            // Register the bypass in the caller's execution context *before* awaiting the lock.
            // Setting it inside the async method would lose it across the await, leaving the
            // caller's follow-up operations blocked on the lock it already owns.
            AddTenantLockBypass(tenantId);
            return BeginDatabaseRebuildCoreAsync(tenantId, tenantLock, rebuildDatabase, ct);
        }

        private async Task<DatabaseRebuildLockHandle> BeginDatabaseRebuildCoreAsync(
            string tenantId,
            SemaphoreSlim tenantLock,
            bool rebuildDatabase,
            CancellationToken ct)
        {
            // Acquire exclusive lock - this will block all operations for this tenant.
            // The lock is released when the caller disposes the returned handle.
            var acquired = false;
            try
            {
                await tenantLock.WaitAsync(ct).ConfigureAwait(false);
                acquired = true;

                string? backupPath = null;
                if (rebuildDatabase)
                {
                    _logger.LogWarning("Beginning quota database rebuild for tenant {TenantId}. All operations will be BLOCKED.", tenantId);
                    backupPath = RebuildDatabaseNoLock(tenantId);
                }
                else
                {
                    _logger.LogDebug("Acquired quota count reconciliation lock for tenant {TenantId}. Operations will be blocked.", tenantId);
                }

                return new DatabaseRebuildLockHandle(this, tenantId, backupPath, ownsLock: true);
            }
            catch
            {
                // If anything fails (including a cancelled lock acquisition), drop the bypass again
                // before propagating the exception so this flow keeps taking the real tenant lock.
                RemoveTenantLockBypass(tenantId);
                if (acquired)
                    tenantLock.Release();

                throw;
            }
        }

        /// <summary>
        /// Releases the exclusive tenant lock acquired by <see cref="BeginDatabaseRebuildAsync"/>.
        /// Called automatically by <see cref="DatabaseRebuildLockHandle.Dispose"/>;
        /// callers should not invoke this directly.
        /// </summary>
        private void FinishDatabaseRebuild(string tenantId)
        {
            if (_tenantLocks.TryGetValue(tenantId, out var tenantLock))
            {
                RemoveTenantLockBypass(tenantId);
                _maintenanceGenerations.AddOrUpdate(tenantId, 1L, static (_, generation) => generation + 1);
                tenantLock.Release();
                _logger.LogInformation("Quota database rebuild completed for tenant {TenantId}. Operations unblocked.", tenantId);
            }
        }

        /// <summary>
        /// Gets the per-tenant maintenance generation. Bumped after each rebuild/reconciliation
        /// completes so managers can refresh stale projected counts. Returns 0 when never bumped.
        /// </summary>
        internal long GetMaintenanceGeneration(string tenantId)
        {
            return _maintenanceGenerations.TryGetValue(tenantId, out var generation) ? generation : 0L;
        }

        /// <summary>
        /// Disposes the repository: stops the flush timer, performs a final SQLite flush of all
        /// dirty counters, and closes all database connections.
        /// </summary>
        public void Dispose()
        {
            if (_disposed)
                return;

            _disposed = true;

            // Stop the timer and wait briefly for an in-flight callback to complete.
            // Without this, a callback may race with Dispose and throw ObjectDisposedException
            // from _flushTimer.Change(...), which can terminate the test host process.
            if (_flushTimer != null)
            {
                using (var timerDisposed = new ManualResetEvent(false))
                {
                    try
                    {
                        _flushTimer.Change(Timeout.Infinite, Timeout.Infinite);
                        _flushTimer.Dispose(timerDisposed);
                        timerDisposed.WaitOne(TimeSpan.FromSeconds(2));
                    }
                    catch (ObjectDisposedException)
                    {
                        // Already disposed by a concurrent shutdown path.
                    }
                }
            }

            // Final flush: persist any remaining dirty counters before closing databases.
            try
            {
                DoFlushAllDirtyCounters();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during final quota counter flush on dispose");
            }

            // Close all connections
            foreach (var lazyConn in _databases.Values)
            {
                try
                {
                    if (lazyConn.IsValueCreated)
                        lazyConn.Value?.Dispose();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error closing SQLite quota connection");
                }
            }

            _databases.Clear();
            _databaseLocks.Clear();
            _quotaCache.Clear();
            _atomicCounters.Clear();
            _dirtyDirectoryKeysByTenant.Clear();
            _dirtyTenants.Clear();
            _boundsStates.Clear();

            // Dispose all tenant locks
            foreach (var lockSem in _tenantLocks.Values)
            {
                try
                {
                    lockSem?.Dispose();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error disposing tenant lock");
                }
            }
            _tenantLocks.Clear();

            foreach (var barrier in _counterBarriers.Values)
            {
                try
                {
                    barrier.Dispose();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error disposing tenant counter barrier");
                }
            }
            _counterBarriers.Clear();

            _logger.LogInformation("DirectoryQuotaRepository disposed");
        }
    }
}
