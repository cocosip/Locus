using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Dapper;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Core.Validation;
using Locus.Storage;
using Locus.Storage.Statistics;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace Locus.Storage.Data
{
    /// <summary>
    /// Repository for file metadata storage using per-tenant SQLite with hot-state in-memory caching.
    /// Keeps scheduler-critical states in memory while cold cleanup/history states are paged from SQLite.
    ///
    /// Write-Behind Architecture:
    /// - AddOrUpdateAsync and RemoveAsync update in-memory cache first, then enqueue SQLite persistence asynchronously.
    /// - If SQLite is unavailable, file writes continue uninterrupted. The physical file on disk is always safe.
    /// - If the process crashes before the background persistence loop flushes to SQLite, the in-memory metadata is lost.
    /// - On process restart, orphaned physical files (files on disk without metadata) are recovered by StorageCleanupService.RecoverOrphanedFilesAsync.
    ///
    /// Data Consistency Guarantees:
    /// - Physical files are ALWAYS written synchronously before metadata is updated.
    /// - Metadata in memory is immediately visible to all readers within the same process.
    /// - SQLite persistence is asynchronous and best-effort. If SQLite fails, the operation is logged and retried.
    /// - If the process crashes before SQLite persistence completes, the physical file becomes an "orphan" and will be
    ///   recovered on next startup as a Pending file for reprocessing.
    ///
    /// Failure Scenarios:
    /// 1. SQLite unavailable (disk full, locked, etc.):
    ///    - Physical file exists on disk, metadata in memory is correct.
    ///    - Persistence queue will retry until SQLite recovers.
    ///    - If process crashes before retry succeeds, file is recovered as orphan on restart.
    ///
    /// 2. Process crash during write:
    ///    - If crash occurs BEFORE physical write completes: No file on disk, no metadata. Clean state.
    ///    - If crash occurs AFTER physical write but BEFORE metadata update: Orphan file on disk, recovered on restart.
    ///    - If crash occurs AFTER metadata update but BEFORE SQLite flush: Metadata in memory lost, but physical file
    ///      exists. Recovered as orphan on restart (metadata will be rebuilt from physical file).
    ///
    /// 3. Persistence queue full:
    ///    - Operations are coalesced by file key, keeping only the latest state.
    ///    - Intermediate updates may be lost, but final state is preserved.
    ///
    /// Thread-safe for concurrent access.
    /// </summary>
    public partial class MetadataRepository : IDisposable, IQueueProjectionWritePathDiagnostics
    {
        private readonly IFileSystem _fileSystem;
        private readonly ILogger<MetadataRepository> _logger;
        private readonly string _metadataDirectory;
        private readonly SqliteOptions _sqliteOptions;
        private readonly ILocusStatisticsRecorder _statisticsRecorder;

        // Per-tenant in-memory cache for scheduler-critical hot states.
        private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, FileMetadata>> _activeFiles;

        // Global fileKey -> tenantId index for O(1) cross-tenant lookup by file key.
        private readonly ConcurrentDictionary<string, string> _fileKeyTenantIndex;
        private volatile string[] _cachedTenantDirectoryIds = Array.Empty<string>();
        private long _cachedTenantDirectoryIdsTicks;
        private static readonly long TenantDirectoryCacheTicks = Stopwatch.Frequency;
        private readonly StringComparer _pathComparer;

        // Per-tenant normalized physical path -> file key index for O(1) orphan-rebuild path checks.
        // This avoids rebuilding large per-run HashSet snapshots in StorageCleanupService.
        private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, string>> _physicalPathIndex;

        // Per-tenant SQLite connections (using Lazy for thread-safe initialization)
        private readonly ConcurrentDictionary<string, Lazy<SqliteConnection>> _databases;
        private readonly ConcurrentDictionary<string, object> _databaseLocks;
        private readonly ConditionalWeakTable<SqliteConnection, FileWriteCommandScope> _batchCommandScopes = new();
        // Cache hydration is a tenant lifecycle, independent of connection lifetime.
        private readonly ConcurrentDictionary<string, object> _cacheMutationLocks = new();
        private readonly ConcurrentDictionary<string, bool> _hydratedTenants = new();
        private readonly ConcurrentDictionary<string, HashSet<string>> _startupMutatedKeys = new();
        private readonly ConcurrentDictionary<string, MetadataStringPool> _metadataStringPools = new(StringComparer.Ordinal);

        // Per-tenant locks for concurrent file allocation.
        // NOTE: Locks are intentionally retained for the lifetime of the repository even if a
        // tenant is deleted (no RemoveTenantAsync path here). The set of tenants in production
        // systems is typically small and stable, so the bounded growth (~1 SemaphoreSlim per
        // tenant, ~72 bytes each) is acceptable. If the system supports frequent tenant churn,
        // consider sweeping _tenantLocks in a maintenance task after verifying no thread holds
        // the lock (check SemaphoreSlim.CurrentCount == 1).
        private readonly ConcurrentDictionary<string, SemaphoreSlim> _tenantLocks;

        // Per-tenant FIFO queue of Pending file keys for O(1) allocation.
        // Enqueued when a file becomes Pending; dequeued-and-validated in GetNextPendingFileAsync.
        // Entries are validated on dequeue (stale entries from status changes are skipped).
        // Queue maintains arrival order so callers get FIFO scheduling without any sorting.
        private readonly ConcurrentDictionary<string, ConcurrentQueue<PendingQueueEntry>> _pendingKeys;
        private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, long>> _pendingGenerations;
        private readonly ConcurrentDictionary<string, ConcurrentQueue<FileMetadata>> _prefetchedPendingByTenant;

        // Per-tenant delayed queue for Pending files that are not yet available for processing.
        // Ordered by AvailableForProcessingAt (min-heap) to promote ready items efficiently.
        private readonly ConcurrentDictionary<string, DelayedQueue> _delayedQueues;
        private readonly ConcurrentDictionary<string, object> _delayedQueueLocks;
        private long _delayedSequence;

        // Per-tenant count of actual Pending files (maintained in AddOrUpdateAsync / RemoveAsync).
        // Allows CompactPendingQueues to decide whether a queue is bloated in O(1) rather than
        // scanning the entire cache to count Pending entries.
        // Access via Interlocked only.
        private readonly ConcurrentDictionary<string, int> _pendingFileCounts;
        private long _pendingDequeuedAttempts;
        private long _pendingDequeuedStaleSkips;
        private int _pendingStaleCompactionCounter;

        // Per-tenant status indexes for cleanup hot paths.
        private readonly ConcurrentDictionary<string, StatusTimestampIndex> _processingByStartTime;
        private readonly ConcurrentDictionary<string, object> _processingByStartTimeLocks;
        private long _statusIndexSequence;
        private long _statusIndexStaleSkips;

        // --- Write-Behind: async SQLite persistence (netstandard2.0 compatible) ---
        // Memory is always updated first. SQLite writes are decoupled via per-tenant pending
        // queues so draining/flushing one tenant never scans or requeues another tenant's work.
        // A bounded wake channel only carries notifications; it never carries operations.
        private readonly ConcurrentDictionary<string, TenantPersistenceQueue> _persistenceTenants;
        private readonly ConcurrentQueue<TenantPersistenceQueue> _persistenceRotation;
        private readonly Channel<byte> _persistenceWakeChannel;
        private readonly ChannelWriter<byte> _persistenceWakeWriter;
        private readonly ChannelReader<byte> _persistenceWakeReader;
        private readonly object _persistenceCapacityLock = new();
        private TaskCompletionSource<bool> _persistenceCapacitySignal =
            new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Task _persistenceTask;
        private readonly CancellationTokenSource _persistenceCts;
        private readonly bool _enableBackgroundPersistence;
        private readonly int _maxPersistenceQueueSize;
        private readonly int _maxDrainBatchSize;
        private readonly int _persistenceQueueSoftMergeThreshold;
        private readonly int _startupLoadBatchSize;
        private readonly int _shutdownDrainTimeoutSeconds;
        private readonly int _persistenceIntervalSeconds;
        private long _observedProjectionWriteCount;
        private long _observedProjectionValidationCount;
        private long _observedProjectionValidationTicks;
        private long _observedProjectionCacheAndIndexCount;
        private long _observedProjectionCacheAndIndexTicks;
        private long _observedProjectionCacheMutationCount;
        private long _observedProjectionCacheMutationTicks;
        private long _observedProjectionPhysicalPathIndexCount;
        private long _observedProjectionPhysicalPathIndexTicks;
        private long _observedProjectionPendingQueueUpdateCount;
        private long _observedProjectionPendingQueueTicks;
        private long _observedProjectionStatusIndexUpdateCount;
        private long _observedProjectionStatusIndexTicks;
        private long _observedProjectionPersistenceEnqueueCount;
        private long _observedProjectionPersistenceEnqueueTicks;
        private int _coalescedLogCounter;
        private int _persistenceChannelDepth;
        private int _persistenceChannelPeakDepth;
        private int _coalescedDepth;
        private int _persistenceRotationCount;
        private long _persistenceOperationSequence;
        private readonly object _persistenceOrderLock = new();
        private readonly Dictionary<(string TenantId, string FileKey), PersistenceOrderState> _persistenceOrder = new();
        // Committed sequence watermarks are retained after outstanding tracking is released so a
        // late/replayed older operation can never overwrite a newer committed state. Bounded so
        // long-running high-cardinality workloads do not grow this map without limit.
        private readonly Dictionary<string, long> _persistenceCommittedWatermarks = new(StringComparer.Ordinal);
        private readonly Queue<string> _persistenceCommittedWatermarkOrder = new();
        private readonly int _persistenceWatermarkRetentionLimit;

        private sealed class PersistenceOrderState
        {
            public readonly HashSet<long> Outstanding = new();
            public long CommittedSequence;
        }

        private sealed class TenantPersistenceQueue
        {
            public TenantPersistenceQueue(string tenantId)
            {
                TenantId = tenantId;
            }

            public readonly string TenantId;
            public readonly object QueueLock = new object();
            public readonly object CommitLock = new object();
            public readonly Queue<PersistenceOperation> Queued = new Queue<PersistenceOperation>();
            public readonly Dictionary<string, PersistenceOperation> Coalesced =
                new Dictionary<string, PersistenceOperation>(StringComparer.Ordinal);
            public int InRotation;
        }

        private sealed class TenantPersistenceBatch
        {
            public readonly List<PersistenceOperation> Operations = new List<PersistenceOperation>();
            public readonly HashSet<long> ReservedCoalescedSequences = new HashSet<long>();
        }

        private volatile bool _disposed;

        // Discriminated union for channel messages
        private readonly struct PersistenceOperation
        {
            public readonly bool IsDelete;
            public readonly FileMetadata? Metadata;  // set when IsDelete == false
            public readonly string TenantId;
            public readonly string FileKey;
            public readonly long Sequence;

            public PersistenceOperation(FileMetadata metadata, long sequence)
            {
                IsDelete = false;
                Metadata = metadata;
                TenantId = metadata.TenantId;
                FileKey = metadata.FileKey;
                Sequence = sequence;
            }

            public PersistenceOperation(string tenantId, string fileKey, long sequence)
            {
                IsDelete = true;
                Metadata = null;
                TenantId = tenantId;
                FileKey = fileKey;
                Sequence = sequence;
            }
        }

        private sealed class DelayedQueue
        {
            private readonly List<DelayedEntry> _heap = new List<DelayedEntry>();

            public int Count => _heap.Count;

            public void Enqueue(string fileKey, long generation, DateTime availableAtUtc, long sequence)
            {
                _heap.Add(new DelayedEntry(availableAtUtc, sequence, fileKey, generation));
                HeapifyUp(_heap.Count - 1);
            }

            public bool TryDequeueReady(DateTime nowUtc, out PendingQueueEntry entry)
            {
                if (_heap.Count == 0)
                {
                    entry = default(PendingQueueEntry);
                    return false;
                }

                var top = _heap[0];
                if (top.AvailableAtUtc > nowUtc)
                {
                    entry = default(PendingQueueEntry);
                    return false;
                }

                entry = new PendingQueueEntry(top.FileKey, top.Generation);
                RemoveRoot();
                return true;
            }

            private void RemoveRoot()
            {
                var lastIndex = _heap.Count - 1;
                if (lastIndex == 0)
                {
                    _heap.Clear();
                    return;
                }

                _heap[0] = _heap[lastIndex];
                _heap.RemoveAt(lastIndex);
                HeapifyDown(0);
            }

            private void HeapifyUp(int index)
            {
                while (index > 0)
                {
                    var parent = (index - 1) / 2;
                    if (IsHigherPriority(_heap[parent], _heap[index]))
                        break;

                    Swap(parent, index);
                    index = parent;
                }
            }

            private void HeapifyDown(int index)
            {
                var lastIndex = _heap.Count - 1;
                while (true)
                {
                    var left = index * 2 + 1;
                    var right = left + 1;
                    if (left > lastIndex)
                        return;

                    var smallest = left;
                    if (right <= lastIndex && IsHigherPriority(_heap[right], _heap[left]))
                        smallest = right;

                    if (IsHigherPriority(_heap[index], _heap[smallest]))
                        return;

                    Swap(index, smallest);
                    index = smallest;
                }
            }

            private void Swap(int a, int b)
            {
                var temp = _heap[a];
                _heap[a] = _heap[b];
                _heap[b] = temp;
            }

            private static bool IsHigherPriority(DelayedEntry left, DelayedEntry right)
            {
                if (left.AvailableAtUtc < right.AvailableAtUtc)
                    return true;
                if (left.AvailableAtUtc > right.AvailableAtUtc)
                    return false;
                return left.Sequence <= right.Sequence;
            }
        }

        private readonly struct PendingQueueEntry
        {
            public readonly string FileKey;
            public readonly long Generation;

            public PendingQueueEntry(string fileKey, long generation)
            {
                FileKey = fileKey;
                Generation = generation;
            }
        }

        private sealed class StatusTimestampIndex
        {
            private readonly List<StatusTimestampEntry> _heap = new List<StatusTimestampEntry>();

            public int Count => _heap.Count;

            public void Enqueue(string fileKey, DateTime timestampUtc, DateTime createdAtUtc, long sequence)
            {
                _heap.Add(new StatusTimestampEntry(timestampUtc, createdAtUtc, sequence, fileKey));
                HeapifyUp(_heap.Count - 1);
            }

            public bool TryPeek(out StatusTimestampEntry entry)
            {
                if (_heap.Count == 0)
                {
                    entry = default(StatusTimestampEntry);
                    return false;
                }

                entry = _heap[0];
                return true;
            }

            public bool TryDequeue(out StatusTimestampEntry entry)
            {
                if (!TryPeek(out entry))
                    return false;

                RemoveRoot();
                return true;
            }

            private void RemoveRoot()
            {
                var lastIndex = _heap.Count - 1;
                if (lastIndex == 0)
                {
                    _heap.Clear();
                    return;
                }

                _heap[0] = _heap[lastIndex];
                _heap.RemoveAt(lastIndex);
                HeapifyDown(0);
            }

            private void HeapifyUp(int index)
            {
                while (index > 0)
                {
                    var parent = (index - 1) / 2;
                    if (IsHigherPriority(_heap[parent], _heap[index]))
                        break;

                    Swap(parent, index);
                    index = parent;
                }
            }

            private void HeapifyDown(int index)
            {
                var lastIndex = _heap.Count - 1;
                while (true)
                {
                    var left = index * 2 + 1;
                    var right = left + 1;
                    if (left > lastIndex)
                        return;

                    var smallest = left;
                    if (right <= lastIndex && IsHigherPriority(_heap[right], _heap[left]))
                        smallest = right;

                    if (IsHigherPriority(_heap[index], _heap[smallest]))
                        return;

                    Swap(index, smallest);
                    index = smallest;
                }
            }

            private void Swap(int a, int b)
            {
                var temp = _heap[a];
                _heap[a] = _heap[b];
                _heap[b] = temp;
            }

            private static bool IsHigherPriority(StatusTimestampEntry left, StatusTimestampEntry right)
            {
                if (left.TimestampUtc < right.TimestampUtc)
                    return true;
                if (left.TimestampUtc > right.TimestampUtc)
                    return false;

                if (left.CreatedAtUtc < right.CreatedAtUtc)
                    return true;
                if (left.CreatedAtUtc > right.CreatedAtUtc)
                    return false;

                return left.Sequence <= right.Sequence;
            }
        }

        private readonly struct StatusTimestampEntry
        {
            public readonly DateTime TimestampUtc;
            public readonly DateTime CreatedAtUtc;
            public readonly long Sequence;
            public readonly string FileKey;

            public StatusTimestampEntry(DateTime timestampUtc, DateTime createdAtUtc, long sequence, string fileKey)
            {
                TimestampUtc = timestampUtc;
                CreatedAtUtc = createdAtUtc;
                Sequence = sequence;
                FileKey = fileKey;
            }
        }

        private readonly struct DelayedEntry
        {
            public readonly DateTime AvailableAtUtc;
            public readonly long Sequence;
            public readonly string FileKey;
            public readonly long Generation;

            public DelayedEntry(DateTime availableAtUtc, long sequence, string fileKey, long generation)
            {
                AvailableAtUtc = availableAtUtc;
                Sequence = sequence;
                FileKey = fileKey;
                Generation = generation;
            }
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="MetadataRepository"/> class.
        /// </summary>
        public MetadataRepository(
            IFileSystem fileSystem,
            ILogger<MetadataRepository> logger,
            string metadataDirectory,
            SqliteOptions? sqliteOptions = null,
            bool enableBackgroundPersistence = true,
            int maxDrainBatchSize = DefaultDrainBatchSize,
            int persistenceQueueSoftMergeThresholdPercent = DefaultPersistenceQueueSoftMergeThresholdPercent,
            int maxPersistenceQueueSize = DefaultMaxPersistenceQueueSize,
            int startupLoadBatchSize = DefaultStartupLoadBatchSize,
            int shutdownDrainTimeoutSeconds = DefaultShutdownDrainTimeoutSeconds,
            int persistenceIntervalSeconds = DefaultPersistenceIntervalSeconds,
            ILocusStatisticsRecorder? statisticsRecorder = null)
        {
            _fileSystem = fileSystem ?? throw new ArgumentNullException(nameof(fileSystem));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));

            if (string.IsNullOrWhiteSpace(metadataDirectory))
                throw new ArgumentException("Metadata directory cannot be empty", nameof(metadataDirectory));

            if (maxDrainBatchSize <= 0)
                throw new ArgumentException("Drain batch size must be greater than zero", nameof(maxDrainBatchSize));

            if (persistenceQueueSoftMergeThresholdPercent <= 0 || persistenceQueueSoftMergeThresholdPercent > 100)
                throw new ArgumentException(
                    "Soft merge threshold percent must be between 1 and 100",
                    nameof(persistenceQueueSoftMergeThresholdPercent));

            if (maxPersistenceQueueSize <= 0)
                throw new ArgumentException("Max persistence queue size must be greater than zero", nameof(maxPersistenceQueueSize));
            if (startupLoadBatchSize <= 0)
                throw new ArgumentException("Startup load batch size must be greater than zero", nameof(startupLoadBatchSize));

            _metadataDirectory = metadataDirectory;
            _sqliteOptions = sqliteOptions ?? new SqliteOptions();
            _statisticsRecorder = statisticsRecorder ?? NoopLocusStatisticsRecorder.Instance;
            _enableBackgroundPersistence = enableBackgroundPersistence;
            _maxPersistenceQueueSize = maxPersistenceQueueSize;
            _maxDrainBatchSize = Math.Min(maxDrainBatchSize, _maxPersistenceQueueSize);
            _persistenceQueueSoftMergeThreshold = (int)(_maxPersistenceQueueSize * (persistenceQueueSoftMergeThresholdPercent / 100.0));
            _startupLoadBatchSize = startupLoadBatchSize;
            _shutdownDrainTimeoutSeconds = shutdownDrainTimeoutSeconds > 0 ? shutdownDrainTimeoutSeconds : DefaultShutdownDrainTimeoutSeconds;
            _persistenceIntervalSeconds = persistenceIntervalSeconds > 0 ? persistenceIntervalSeconds : DefaultPersistenceIntervalSeconds;
            _activeFiles = new ConcurrentDictionary<string, ConcurrentDictionary<string, FileMetadata>>();
            _fileKeyTenantIndex = new ConcurrentDictionary<string, string>(StringComparer.Ordinal);
            _pathComparer = RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
                ? StringComparer.OrdinalIgnoreCase
                : StringComparer.Ordinal;
            _physicalPathIndex = new ConcurrentDictionary<string, ConcurrentDictionary<string, string>>();
            _databases = new ConcurrentDictionary<string, Lazy<SqliteConnection>>();
            _databaseLocks = new ConcurrentDictionary<string, object>();
            _tenantLocks = new ConcurrentDictionary<string, SemaphoreSlim>();
            _pendingKeys = new ConcurrentDictionary<string, ConcurrentQueue<PendingQueueEntry>>();
            _pendingGenerations = new ConcurrentDictionary<string, ConcurrentDictionary<string, long>>();
            _prefetchedPendingByTenant = new ConcurrentDictionary<string, ConcurrentQueue<FileMetadata>>();
            _pendingFileCounts = new ConcurrentDictionary<string, int>();
            _processingByStartTime = new ConcurrentDictionary<string, StatusTimestampIndex>();
            _processingByStartTimeLocks = new ConcurrentDictionary<string, object>();
            _delayedQueues = new ConcurrentDictionary<string, DelayedQueue>();
            _delayedQueueLocks = new ConcurrentDictionary<string, object>();
            _persistenceWatermarkRetentionLimit = Math.Max(
                1024,
                Math.Min(_maxPersistenceQueueSize * 2, 200_000));

            // Write-behind per-tenant queues (fields initialized here, task started LAST)
            _persistenceTenants = new ConcurrentDictionary<string, TenantPersistenceQueue>(StringComparer.Ordinal);
            _persistenceRotation = new ConcurrentQueue<TenantPersistenceQueue>();
            _persistenceWakeChannel = Channel.CreateBounded<byte>(new BoundedChannelOptions(1)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.DropWrite,
                AllowSynchronousContinuations = false
            });
            _persistenceWakeWriter = _persistenceWakeChannel.Writer;
            _persistenceWakeReader = _persistenceWakeChannel.Reader;
            _persistenceCts = new CancellationTokenSource();

            // Ensure metadata directory exists before starting the background task,
            // so that if CreateDirectory throws, the task is never started and cannot be orphaned.
            if (!_fileSystem.Directory.Exists(_metadataDirectory))
            {
                _fileSystem.Directory.CreateDirectory(_metadataDirectory);
            }

            _logger.LogInformation(
                "MetadataRepository initialized at {Directory} with SQLite write-behind: JournalMode={JournalMode}, SynchronousMode={SynchronousMode}, BusyTimeout={BusyTimeout}ms, DrainBatch={DrainBatch}, SoftMergeThreshold={SoftMergeThreshold}",
                _metadataDirectory,
                _sqliteOptions.JournalMode,
                _sqliteOptions.SynchronousMode,
                _sqliteOptions.BusyTimeoutMs,
                _maxDrainBatchSize,
                _persistenceQueueSoftMergeThreshold);

            if (_enableBackgroundPersistence)
            {
                // Start background persistence loop LAST -- all fields are fully initialized at this point.
                // The task blocks on ChannelReader.WaitToReadAsync until items are available.
                // Dispose() cancels _persistenceCts and waits
                // for the task to drain remaining items before closing connections.
                _persistenceTask = Task.Run(() => RunPersistenceLoopAsync(_persistenceCts.Token));
            }
            else
            {
                _persistenceTask = Task.CompletedTask;
                _logger.LogInformation("MetadataRepository write-behind background loop is disabled; persistence is synchronous.");
            }
        }

        /// <summary>
        /// Table creation only. Split from <see cref="FilesIndexDdl"/> so columns added by later
        /// releases can be back-filled in between: an index over such a column would otherwise fail
        /// with "no such column" when opening a database created by an older release.
        /// </summary>
        private const string FilesTableDdl = @"
CREATE TABLE IF NOT EXISTS files (
    file_key TEXT PRIMARY KEY NOT NULL,
    tenant_id TEXT NOT NULL,
    volume_id TEXT NOT NULL,
    physical_path TEXT NOT NULL,
    directory_path TEXT NOT NULL,
    file_size INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    status INTEGER NOT NULL DEFAULT 0,
    retry_count INTEGER NOT NULL DEFAULT 0,
    last_failed_at TEXT,
    last_error TEXT,
    processing_start_time TEXT,
    completed_at TEXT,
    delete_succeeded_at TEXT,
    dead_lettered_at TEXT,
    available_for_processing_at TEXT,
    original_file_name TEXT,
    file_extension TEXT,
    metadata_json TEXT
);";

        /// <summary>
        /// All indexes over <c>files</c>. Must run after <see cref="FilesTableDdl"/> and after the
        /// column back-fill in <see cref="OpenAndInitializeConnection"/>.
        /// </summary>
        private const string FilesIndexDdl = @"
CREATE INDEX IF NOT EXISTS idx_files_status ON files(status);
CREATE INDEX IF NOT EXISTS idx_files_created_at ON files(created_at);
CREATE INDEX IF NOT EXISTS idx_files_tenant_status_completed_at ON files(tenant_id, status, completed_at, file_key);
CREATE INDEX IF NOT EXISTS idx_files_tenant_status_last_failed_at ON files(tenant_id, status, last_failed_at, file_key);
CREATE INDEX IF NOT EXISTS idx_files_tenant_status_created_at ON files(tenant_id, status, created_at, file_key);
CREATE INDEX IF NOT EXISTS idx_files_tenant_physical_path ON files(tenant_id, physical_path);
CREATE INDEX IF NOT EXISTS idx_files_tenant_created_at_file_key ON files(tenant_id, created_at, file_key);";

        /// <summary>
        /// Gets or creates a SQLite connection for a tenant.
        /// Auto-recovery: Rebuilds corrupted database on initialization failure.
        /// </summary>
        private SqliteConnection GetDatabase(string tenantId)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));

            lock (GetDatabaseLock(tenantId))
            {
                // Lock order: tenant semaphore (when held) -> database monitor -> Lazy.
                // Acquire the monitor BEFORE selecting/evaluating Lazy.Value, never inside
                // its factory. Initialization and maintenance now share a lifecycle boundary.
                var lazyConn = _databases.GetOrAdd(tenantId, tid => new Lazy<SqliteConnection>(() =>
                {
                    SqliteConnection? conn = null;
                    try
                    {
                        // Ensure tenant subdirectory exists (thread-safe in case of concurrent access)
                        var tenantDir = GetTenantDirectoryPath(tid);
                        if (!_fileSystem.Directory.Exists(tenantDir))
                            _fileSystem.Directory.CreateDirectory(tenantDir);

                        var dbPath = _fileSystem.Path.Combine(tenantDir, "metadata.db");
                        conn = OpenWithTransientRetry(dbPath, tid);

                        _logger.LogDebug("Created/opened SQLite database for tenant {TenantId} at {Path}", tid, dbPath);

                        // Load active files into memory on first access
                        if (!_hydratedTenants.ContainsKey(tid))
                        {
                            LoadActiveFilesForTenant(tid, conn);
                            lock (GetCacheMutationLock(tid))
                            {
                                _hydratedTenants[tid] = true;
                                _startupMutatedKeys.TryRemove(tid, out _);
                            }
                        }

                        return conn;
                    }
                    catch (Exception ex) when (IsRecoverableDatabaseException(ex))
                    {
                        SqliteTenantDatabase.DisposeQuietly(_logger, conn, "metadata database", tid, "initialization");

                        // Database is corrupted during initialization - attempt automatic recovery.
                        // IMPORTANT: Do NOT call BeginDatabaseRebuildAsync here - it acquires _tenantLocks[tid],
                        // which another thread may already hold while waiting for this Lazy to complete,
                        // causing a deadlock (Lazy lock -> tenant lock cycle).
                        // Instead call the lock-free internal helper directly.
                        _logger.LogError(ex, "CORRUPTED METADATA DATABASE DETECTED for tenant {TenantId} during initialization. Attempting automatic recovery...", tid);

                        try
                        {
                            // IMPORTANT: do NOT remove _databases[tid] from inside this Lazy factory.
                            // Doing so would allow a concurrent caller to race in and install a second
                            // Lazy for the same tenant while this factory is still rebuilding the file.
                            // Clear only the tenant-specific in-memory indexes; the current Lazy instance
                            // will remain the single publisher and will return the recovered connection.
                            if (_activeFiles.TryRemove(tid, out var staleTenantCache))
                                RemoveTenantFromGlobalIndex(staleTenantCache);
                            _physicalPathIndex.TryRemove(tid, out _);
                            _hydratedTenants.TryRemove(tid, out _);

                            // Rebuild database without acquiring the tenant lock (we may be called
                            // from within the Lazy factory which is already locked via ExecutionAndPublication).
                            var backupPath = RebuildDatabaseFileNoLock(tid);

                            _logger.LogWarning("Metadata database rebuilt for tenant {TenantId} during initialization. Backup: {BackupPath}", tid, backupPath ?? "N/A");

                            // Retry initialization
                            var dbPath = GetDatabasePath(tid);
                            SqliteConnection? recoveredConn = null;
                            try
                            {
                                recoveredConn = OpenAndInitializeConnection(dbPath);

                                _logger.LogInformation("Successfully recovered and initialized metadata database for tenant {TenantId}", tid);

                                return recoveredConn;
                            }
                            catch
                            {
                                SqliteTenantDatabase.DisposeQuietly(_logger, recoveredConn, "metadata database", tid, "recovery");
                                throw;
                            }
                        }
                        catch (Exception recoveryEx)
                        {
                            _logger.LogError(recoveryEx, "Failed to recover corrupted metadata database for tenant {TenantId} during initialization", tid);
                            throw;
                        }
                    }
                    catch
                    {
                        // Open succeeded, but startup loading (or another factory step) failed.
                        SqliteTenantDatabase.DisposeQuietly(_logger, conn, "metadata database", tid, "initialization");
                        throw;
                    }
                }, LazyThreadSafetyMode.ExecutionAndPublication));

                try
                {
                    return lazyConn.Value;
                }
                catch
                {
                    // Lazy caches factory exceptions. Remove only this failed instance,
                    // after the factory has unwound, so the next access can retry.
                    ((ICollection<KeyValuePair<string, Lazy<SqliteConnection>>>)_databases)
                        .Remove(new KeyValuePair<string, Lazy<SqliteConnection>>(tenantId, lazyConn));
                    throw;
                }
            }
        }

        private string GetTenantDirectoryPath(string tenantId)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));
            return _fileSystem.Path.Combine(_metadataDirectory, tenantId);
        }

        private string GetDatabasePath(string tenantId)
        {
            return _fileSystem.Path.Combine(GetTenantDirectoryPath(tenantId), "metadata.db");
        }

        private InvalidOperationException CreateReadonlyDatabaseException(string dbPath, SqliteException ex)
        {
            var directory = _fileSystem.Path.GetDirectoryName(dbPath) ?? _metadataDirectory;
            return new InvalidOperationException(
                $"SQLite database '{dbPath}' is read-only or its parent directory '{directory}' is not writable. " +
                "Ensure the current process has write permission to the database file and directory.",
                ex);
        }

        private object GetDatabaseLock(string tenantId)
        {
            return _databaseLocks.GetOrAdd(tenantId, _ => new object());
        }

        /// <summary>
        /// Opens a SQLite connection and applies schema / pragmas for a tenant database.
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

                // Apply PRAGMAs
                using (var cmd = conn.CreateCommand())
                {
                    cmd.CommandText = _sqliteOptions.BuildPragmaSql();
                    cmd.ExecuteNonQuery();
                }

                // Create the table (idempotent), then back-fill columns that later releases added,
                // and only then create the indexes. The order matters: a database written by an older
                // release has the table but not these columns, so creating an index over one of them
                // first would fail the whole connection open with "no such column".
                using (var cmd = conn.CreateCommand())
                {
                    cmd.CommandText = FilesTableDdl;
                    cmd.ExecuteNonQuery();
                }

                EnsureColumnExists(conn, "files", "completed_at", "TEXT");
                EnsureColumnExists(conn, "files", "delete_succeeded_at", "TEXT");
                EnsureColumnExists(conn, "files", "dead_lettered_at", "TEXT");

                using (var cmd = conn.CreateCommand())
                {
                    cmd.CommandText = FilesIndexDdl;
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

        /// <summary>
        /// Loads active files into memory for a tenant.
        /// </summary>
        private void LoadActiveFilesForTenant(string tenantId, SqliteConnection conn)
        {
            var cache = _activeFiles.GetOrAdd(tenantId, _ => new ConcurrentDictionary<string, FileMetadata>());
            var pendingQueue = _pendingKeys.GetOrAdd(tenantId, _ => new ConcurrentQueue<PendingQueueEntry>());

            var nowUtc = DateTime.UtcNow;
            var pendingCount = 0;
            var totalLoaded = 0;
            var batchCount = 0;

            // Load hot scheduler states only. Cold cleanup/history states remain in SQLite
            // and are read in bounded pages by maintenance paths.
            totalLoaded += LoadActiveFilesByStatusInBatches(
                tenantId, conn, cache, pendingQueue,
                FileProcessingStatus.Processing, orderByCreatedAt: false,
                nowUtc, ref pendingCount, ref batchCount);
            totalLoaded += LoadActiveFilesByStatusInBatches(
                tenantId, conn, cache, pendingQueue,
                FileProcessingStatus.Failed, orderByCreatedAt: false,
                nowUtc, ref pendingCount, ref batchCount);

            // Pending files are loaded in CreatedAt order to rebuild FIFO scheduling
            // without materializing all active records into one large list.
            totalLoaded += LoadActiveFilesByStatusInBatches(
                tenantId, conn, cache, pendingQueue,
                FileProcessingStatus.Pending, orderByCreatedAt: true,
                nowUtc, ref pendingCount, ref batchCount);

            if (totalLoaded == 0)
                return;

            _logger.LogInformation(
                "Loaded {Count} hot metadata files for tenant {TenantId} into memory in {BatchCount} startup batch(es) (batchSize={BatchSize})",
                totalLoaded, tenantId, batchCount, _startupLoadBatchSize);
        }

        private int LoadActiveFilesByStatusInBatches(
            string tenantId,
            SqliteConnection conn,
            ConcurrentDictionary<string, FileMetadata> cache,
            ConcurrentQueue<PendingQueueEntry> pendingQueue,
            FileProcessingStatus status,
            bool orderByCreatedAt,
            DateTime nowUtc,
            ref int pendingCount,
            ref int batchCount)
        {
            // Filter by tenant_id + status and reuse idx_files_tenant_status_created_at
            // (tenant_id, status, created_at, file_key) for both the lookup and FIFO ordering.
            var orderClause = orderByCreatedAt ? "ORDER BY created_at ASC, file_key ASC" : string.Empty;
            var sql = $"SELECT * FROM files WHERE tenant_id = @tenantId AND status = @status {orderClause}";
            var stringPool = GetStartupStringPool(tenantId);

            var loaded = 0;
            var batch = new List<FileMetadata>(_startupLoadBatchSize);

            // Stream rows via Dapper buffered=false to avoid loading all rows into one list.
            var rows = conn.Query<FileMetadataRow>(
                sql,
                new { tenantId, status = (int)status },
                buffered: false);
            foreach (var row in rows)
            {
                batch.Add(row.ToFileMetadata(stringPool));
                if (batch.Count < _startupLoadBatchSize)
                    continue;

                loaded += ApplyStartupLoadBatch(tenantId, cache, pendingQueue, batch, nowUtc, ref pendingCount);
                batch.Clear();
                batchCount++;
            }

            if (batch.Count > 0)
            {
                loaded += ApplyStartupLoadBatch(tenantId, cache, pendingQueue, batch, nowUtc, ref pendingCount);
                batchCount++;
            }

            return loaded;
        }

        private MetadataStringPool GetStartupStringPool(string tenantId)
        {
            return _metadataStringPools.GetOrAdd(tenantId, tid =>
            {
                var pool = new MetadataStringPool();
                pool.Intern(tid);
                return pool;
            });
        }

        private static void EnsureColumnExists(
            SqliteConnection conn,
            string tableName,
            string columnName,
            string columnDefinition)
        {
            using (var probe = conn.CreateCommand())
            {
                probe.CommandText = $"PRAGMA table_info({tableName});";
                using (var reader = probe.ExecuteReader())
                {
                    while (reader.Read())
                    {
                        if (string.Equals(reader.GetString(1), columnName, StringComparison.OrdinalIgnoreCase))
                            return;
                    }
                }
            }

            using (var alter = conn.CreateCommand())
            {
                alter.CommandText = $"ALTER TABLE {tableName} ADD COLUMN {columnName} {columnDefinition};";
                alter.ExecuteNonQuery();
            }
        }

        private int ApplyStartupLoadBatch(
            string tenantId,
            ConcurrentDictionary<string, FileMetadata> cache,
            ConcurrentQueue<PendingQueueEntry> pendingQueue,
            List<FileMetadata> batch,
            DateTime nowUtc,
            ref int pendingCount)
        {
            var admitted = 0;
            var pendingAdded = 0;
            lock (GetCacheMutationLock(tenantId))
            {
                _startupMutatedKeys.TryGetValue(tenantId, out var mutated);
                var tenantPathIndex = _physicalPathIndex.GetOrAdd(
                    tenantId,
                    _ => new ConcurrentDictionary<string, string>(_pathComparer));
                ConcurrentDictionary<string, long>? generations = null;

                foreach (var file in batch)
                {
                    if ((mutated != null && mutated.Contains(file.FileKey))
                        || !cache.TryAdd(file.FileKey, file))
                        continue;

                    admitted++;
                    _fileKeyTenantIndex[file.FileKey] = tenantId;
                    var normalizedPath = NormalizePhysicalPath(file.PhysicalPath);
                    if (normalizedPath != null)
                        tenantPathIndex[normalizedPath] = file.FileKey;
                    IndexStatusCandidate(null, file);

                    if (file.Status != FileProcessingStatus.Pending)
                        continue;

                    generations ??= _pendingGenerations.GetOrAdd(
                        tenantId,
                        _ => new ConcurrentDictionary<string, long>(StringComparer.Ordinal));
                    var generation = generations.GetOrAdd(file.FileKey, 1);
                    var entry = new PendingQueueEntry(file.FileKey, generation);
                    if (file.AvailableForProcessingAt.HasValue && file.AvailableForProcessingAt.Value > nowUtc)
                        EnqueueDelayed(tenantId, entry, file.AvailableForProcessingAt.Value);
                    else
                        pendingQueue.Enqueue(entry);

                    pendingAdded++;
                }

                if (pendingAdded > 0)
                    _pendingFileCounts.AddOrUpdate(tenantId, pendingAdded, (_, count) => count + pendingAdded);
            }

            pendingCount += pendingAdded;
            return admitted;
        }

        private object GetCacheMutationLock(string tenantId) =>
            _cacheMutationLocks.GetOrAdd(tenantId, _ => new object());

        private void RecordStartupMutation(string tenantId, string fileKey)
        {
            if (!_hydratedTenants.ContainsKey(tenantId))
                _startupMutatedKeys.GetOrAdd(tenantId, _ => new HashSet<string>(StringComparer.Ordinal)).Add(fileKey);
        }

        private static bool IsHotCachedStatus(FileProcessingStatus status)
        {
            return status == FileProcessingStatus.Pending
                || status == FileProcessingStatus.Processing
                || status == FileProcessingStatus.Failed;
        }

        /// <summary>
        /// Gets the in-memory cache for a tenant.
        /// </summary>
        private ConcurrentDictionary<string, FileMetadata> GetCache(string tenantId)
        {
            // Ensure connection is initialized (which also loads active files)
            GetDatabase(tenantId);
            return _activeFiles.GetOrAdd(tenantId, _ => new ConcurrentDictionary<string, FileMetadata>());
        }

        /// <summary>
        /// Adds or updates file metadata.
        /// Write-Behind: updates in-memory cache immediately (never fails from caller's perspective),
        /// then enqueues SQLite persistence asynchronously via background loop.
        /// If SQLite is unavailable, the write is queued and retried; the file on disk remains safe.
        /// On process crash before flush, the physical file becomes an orphan recovered by cleanup service.
        /// </summary>
        /// <remarks>
        /// For maintenance operations (database rebuild) that require immediate SQLite persistence,
        /// use <see cref="AddOrUpdateDirectAsync"/> instead.
        /// </remarks>
        public async Task AddOrUpdateAsync(FileMetadata metadata, CancellationToken ct = default)
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(MetadataRepository));

            var validationStarted = Stopwatch.GetTimestamp();
            ValidateUpsertMetadata(metadata);
            RecordProjectionPhase(
                ref _observedProjectionValidationCount,
                ref _observedProjectionValidationTicks,
                Stopwatch.GetTimestamp() - validationStarted);

            await WaitForPersistenceAdmissionAsync(metadata.TenantId, metadata.FileKey, ct).ConfigureAwait(false);
            ct.ThrowIfCancellationRequested();

            // 1. Update hot in-memory state FIRST -- always succeeds, immediately visible to schedulers.
            PersistenceOperation persistenceOperation;
            lock (GetCacheMutationLock(metadata.TenantId))
            {
                ct.ThrowIfCancellationRequested();
                UpdateCacheAndIndices(metadata, observeProjectionWritePath: true);
                persistenceOperation = CreatePersistenceUpsert(metadata);
            }

            _logger.LogDebug("Added/updated metadata for file: {FileKey}, Tenant: {TenantId}, Status: {Status}",
                metadata.FileKey, metadata.TenantId, metadata.Status);

            // 2. Persist hot states through write-behind. Cold states are no longer resident
            // in memory, so enqueue them through the same ordered path and drain immediately
            // so DB-backed cleanup and management queries can observe the latest state.
            var persistenceEnqueueStarted = Stopwatch.GetTimestamp();
            await EnqueuePersistenceAsync(persistenceOperation).ConfigureAwait(false);
            if (!IsHotCachedStatus(metadata.Status) && _enableBackgroundPersistence)
            {
                // Cold statuses must be visible to SQLite-backed cleanup and management queries
                // right away, but only this tenant's operations may be flushed here: a global drain
                // also pushes every other tenant's pending hot update to disk and stalls the caller.
                DrainPersistenceQueueForTenant(metadata.TenantId);
            }
            RecordProjectionPhase(
                ref _observedProjectionPersistenceEnqueueCount,
                ref _observedProjectionPersistenceEnqueueTicks,
                Stopwatch.GetTimestamp() - persistenceEnqueueStarted);
            Interlocked.Increment(ref _observedProjectionWriteCount);
        }

        /// <summary>
        /// Begins a tenant-scoped direct projection batch that updates memory immediately
        /// and flushes staged SQLite mutations in one durable transaction.
        /// </summary>
        internal IQueueProjectionBatch BeginProjectionBatch(string tenantId)
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(MetadataRepository));

            TenantIdValidator.Validate(tenantId, nameof(tenantId));

            return new DirectProjectionBatch(this, tenantId);
        }

        internal Task<bool> TryAddRecoveredFileAsync(FileMetadata metadata, CancellationToken ct = default)
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(MetadataRepository));
            ValidateUpsertMetadata(metadata);
            ct.ThrowIfCancellationRequested();
            lock (GetDatabaseLock(metadata.TenantId))
            {
                var conn = GetDatabase(metadata.TenantId);
                lock (GetCacheMutationLock(metadata.TenantId))
                {
                    if (_activeFiles.TryGetValue(metadata.TenantId, out var cache) && cache.ContainsKey(metadata.FileKey))
                        return Task.FromResult(false);
                    lock (_persistenceOrderLock)
                    {
                        if (_persistenceOrder.ContainsKey((metadata.TenantId, metadata.FileKey)))
                            return Task.FromResult(false);
                    }

                    // SQLite arbitrates concurrent creators in other repository instances too.
                    using var txn = conn.BeginTransaction();
                    var added = UpsertFile(conn, txn, metadata, insertOnly: true);
                    txn.Commit();
                    if (added)
                        UpdateCacheAndIndices(metadata.Clone());
                    return Task.FromResult(added);
                }
            }
        }

        /// <summary>
        /// Adds or updates file metadata with immediate synchronous SQLite write.
        /// Bypasses the Write-Behind queue -- use only for maintenance operations such as
        /// database rebuild where the caller needs the data persisted before returning.
        /// </summary>
        internal Task AddOrUpdateDirectAsync(FileMetadata metadata, CancellationToken ct = default)
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(MetadataRepository));

            ValidateUpsertMetadata(metadata);
            ct.ThrowIfCancellationRequested();

            // Update in-memory cache (same logic as AddOrUpdateAsync).
            PersistenceOperation operation;
            lock (GetCacheMutationLock(metadata.TenantId))
            {
                UpdateCacheAndIndices(metadata);
                operation = CreatePersistenceUpsert(metadata);
            }

            // Write directly to SQLite (synchronous -- required for rebuild correctness)
            ExecuteDirectBatch(metadata.TenantId, new List<PersistenceOperation> { operation });

            return Task.CompletedTask;
        }

        private static void ValidateUpsertMetadata(FileMetadata metadata)
        {
            if (metadata == null)
                throw new ArgumentNullException(nameof(metadata));

            if (string.IsNullOrWhiteSpace(metadata.FileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(metadata));

            if (string.IsNullOrWhiteSpace(metadata.TenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(metadata));

            TenantIdValidator.Validate(metadata.TenantId, nameof(metadata));
        }

        /// <summary>
        /// Applies a metadata upsert to all in-memory structures shared between
        /// <see cref="AddOrUpdateAsync"/> and <see cref="AddOrUpdateDirectAsync"/>.
        /// <list type="number">
        ///   <item>Updates the per-tenant active-file cache and the cross-tenant file-key index.</item>
        ///   <item>Maintains the O(1) pending-file count used by <c>CompactPendingQueues</c>.</item>
        ///   <item>Enqueues the file as a pending candidate when it transitions into Pending status.</item>
        ///   <item>Updates the status-timestamp index for timed-out / permanently-failed queries.</item>
        /// </list>
        /// </summary>
        private void UpdateCacheAndIndices(FileMetadata metadata, bool observeProjectionWritePath = false)
        {
            lock (GetCacheMutationLock(metadata.TenantId))
            {
                RecordStartupMutation(metadata.TenantId, metadata.FileKey);
                UpdateCacheAndIndicesCore(metadata, observeProjectionWritePath);
            }
        }

        private void UpdateCacheAndIndicesCore(FileMetadata metadata, bool observeProjectionWritePath)
        {
            var cacheAndIndexStarted = observeProjectionWritePath
                ? Stopwatch.GetTimestamp()
                : 0;
            var isHot = IsHotCachedStatus(metadata.Status);
            ConcurrentDictionary<string, FileMetadata>? cache;
            if (isHot)
            {
                cache = _activeFiles.GetOrAdd(metadata.TenantId,
                    _ => new ConcurrentDictionary<string, FileMetadata>());
            }
            else
            {
                _activeFiles.TryGetValue(metadata.TenantId, out cache);
            }

            var cacheMutationStarted = observeProjectionWritePath
                ? Stopwatch.GetTimestamp()
                : 0;
            FileMetadata? previous = null;
            cache?.TryGetValue(metadata.FileKey, out previous);
            if (isHot)
            {
                cache![metadata.FileKey] = metadata;
                _fileKeyTenantIndex[metadata.FileKey] = metadata.TenantId;
            }
            else
            {
                if (cache != null && cache.TryRemove(metadata.FileKey, out var removed))
                    previous = removed;

                _fileKeyTenantIndex.TryRemove(metadata.FileKey, out _);
            }
            if (observeProjectionWritePath)
            {
                RecordProjectionPhase(
                    ref _observedProjectionCacheMutationCount,
                    ref _observedProjectionCacheMutationTicks,
                    Stopwatch.GetTimestamp() - cacheMutationStarted);
            }

            var physicalPathIndexStarted = observeProjectionWritePath
                ? Stopwatch.GetTimestamp()
                : 0;
            if (isHot)
                IndexPhysicalPathCandidate(metadata.TenantId, metadata.FileKey, previous, metadata);
            else
                RemovePhysicalPathCandidate(metadata.TenantId, metadata.FileKey, previous?.PhysicalPath);
            if (observeProjectionWritePath)
            {
                RecordProjectionPhase(
                    ref _observedProjectionPhysicalPathIndexCount,
                    ref _observedProjectionPhysicalPathIndexTicks,
                    Stopwatch.GetTimestamp() - physicalPathIndexStarted);
            }

            // Maintain _pendingFileCounts: +1 when transitioning INTO Pending, -1 when leaving.
            // Keeps CompactPendingQueues O(1) instead of O(N).
            bool wasP = previous?.Status == FileProcessingStatus.Pending;
            bool isP = metadata.Status == FileProcessingStatus.Pending;
            var pendingQueueStarted = observeProjectionWritePath
                ? Stopwatch.GetTimestamp()
                : 0;
            if (!wasP && isP)
                _pendingFileCounts.AddOrUpdate(metadata.TenantId, 1, (_, c) => c + 1);
            else if (wasP && !isP)
                _pendingFileCounts.AddOrUpdate(metadata.TenantId, 0, (_, c) => Math.Max(0, c - 1));

            if (wasP && !isP)
                InvalidatePendingGeneration(metadata.TenantId, metadata.FileKey);

            // Enqueue file key when it becomes Pending so the allocator can find it in O(1).
            // Non-Pending transitions are not explicitly removed from the queue; stale entries
            // are validated and skipped when GetNextPendingFileAsync dequeues them.
            // FIFO: for Pending->Pending on a distinct metadata object that preserves both
            // CreatedAt and AvailableForProcessingAt, keep the existing queue entry/generation;
            // the allocator resolves the latest object from cache at lease. Enqueue when the
            // schedule changed, or ReferenceEquals(previous, metadata) to tolerate in-place mutation.
            if (isP && (!wasP
                || ReferenceEquals(previous, metadata)
                || previous!.CreatedAt != metadata.CreatedAt
                || previous.AvailableForProcessingAt != metadata.AvailableForProcessingAt))
                EnqueuePendingCandidate(metadata, refreshGeneration: wasP);
            if (observeProjectionWritePath)
            {
                RecordProjectionPhase(
                    ref _observedProjectionPendingQueueUpdateCount,
                    ref _observedProjectionPendingQueueTicks,
                    Stopwatch.GetTimestamp() - pendingQueueStarted);
            }

            var statusIndexStarted = observeProjectionWritePath
                ? Stopwatch.GetTimestamp()
                : 0;
            if (isHot)
                IndexStatusCandidate(previous, metadata);
            if (observeProjectionWritePath)
            {
                RecordProjectionPhase(
                    ref _observedProjectionStatusIndexUpdateCount,
                    ref _observedProjectionStatusIndexTicks,
                    Stopwatch.GetTimestamp() - statusIndexStarted);
                RecordProjectionPhase(
                    ref _observedProjectionCacheAndIndexCount,
                    ref _observedProjectionCacheAndIndexTicks,
                    Stopwatch.GetTimestamp() - cacheAndIndexStarted);
            }
        }

        /// <summary>
        /// Gets file metadata by file key.
        /// Hot states hit memory first; cold states fall back to SQLite.
        /// </summary>
        public Task<FileMetadata?> GetAsync(string tenantId, string fileKey, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            ct.ThrowIfCancellationRequested();
            var cache = GetCache(tenantId);
            if (cache.TryGetValue(fileKey, out var metadata))
                return Task.FromResult<FileMetadata?>(metadata.Clone());

            return Task.FromResult(TryGetFromDatabase(tenantId, fileKey)?.Clone());
        }

        /// <summary>
        /// Removes file metadata by file key.
        /// Used when file processing is completed successfully.
        /// </summary>
        public async Task<bool> RemoveAsync(string tenantId, string fileKey, CancellationToken ct = default)
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(MetadataRepository));

            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            await WaitForPersistenceAdmissionAsync(tenantId, fileKey, ct).ConfigureAwait(false);
            ct.ThrowIfCancellationRequested();
            PersistenceOperation? deleteOperation = null;
            bool removed;
            lock (GetDatabaseLock(tenantId))
            lock (GetCacheMutationLock(tenantId))
            {
                ct.ThrowIfCancellationRequested();
                removed = TryRemoveFromCacheAndIndices(tenantId, fileKey, out _);

                if (removed)
                {
                    // No explicit removal from _pendingKeys: ConcurrentQueue does not support
                    // O(1) keyed removal. The stale entry (if any) will be skipped by the
                    // dequeue-and-validate loop in GetNextPendingFileAsync.

                    // Queue SQLite deletion -- caller is not blocked by disk I/O
                    deleteOperation = CreatePersistenceDelete(tenantId, fileKey);
                }
                else if (TryDeleteFromDatabase(tenantId, fileKey))
                {
                    removed = true;
                    _fileKeyTenantIndex.TryRemove(fileKey, out _);
                    InvalidatePendingGeneration(tenantId, fileKey);
                    _logger.LogDebug("Removed cold metadata for file: {FileKey}, Tenant: {TenantId}", fileKey, tenantId);
                }
            }

            if (deleteOperation.HasValue)
            {
                await EnqueuePersistenceAsync(deleteOperation.Value).ConfigureAwait(false);
                _logger.LogDebug("Removed metadata for file: {FileKey}, Tenant: {TenantId}", fileKey, tenantId);
            }

            return removed;
        }

        /// <summary>
        /// Removes file metadata by file key with immediate synchronous SQLite deletion.
        /// </summary>
        internal Task<bool> RemoveDirectAsync(string tenantId, string fileKey, CancellationToken ct = default)
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(MetadataRepository));

            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            ct.ThrowIfCancellationRequested();
            lock (GetDatabaseLock(tenantId))
            lock (GetCacheMutationLock(tenantId))
            {
                if (TryRemoveFromCacheAndIndices(tenantId, fileKey, out _))
                {
                    ExecuteDirectBatch(tenantId, new List<PersistenceOperation> { CreatePersistenceDelete(tenantId, fileKey) });

                    _logger.LogDebug("Directly removed metadata for file: {FileKey}, Tenant: {TenantId}", fileKey, tenantId);
                    return Task.FromResult(true);
                }

                if (TryGetFromDatabase(tenantId, fileKey) != null)
                {
                    ExecuteDirectBatch(tenantId, new List<PersistenceOperation> { CreatePersistenceDelete(tenantId, fileKey) });

                    _logger.LogDebug("Directly removed cold metadata for file: {FileKey}, Tenant: {TenantId}", fileKey, tenantId);
                    return Task.FromResult(true);
                }

            }
            return Task.FromResult(false);
        }

        private bool TryRemoveFromCacheAndIndices(string tenantId, string fileKey, out FileMetadata? removedMetadata)
        {
            var cache = GetCache(tenantId);
            lock (GetCacheMutationLock(tenantId))
            {
                RecordStartupMutation(tenantId, fileKey);
                return TryRemoveFromCacheAndIndicesCore(tenantId, fileKey, cache, out removedMetadata);
            }
        }

        private bool TryRemoveFromCacheAndIndicesCore(string tenantId, string fileKey,
            ConcurrentDictionary<string, FileMetadata> cache, out FileMetadata? removedMetadata)
        {
            var removed = cache.TryRemove(fileKey, out removedMetadata);
            if (!removed)
                return false;

            _fileKeyTenantIndex.TryRemove(fileKey, out _);
            RemovePhysicalPathCandidate(tenantId, fileKey, removedMetadata?.PhysicalPath);

            if (removedMetadata?.Status == FileProcessingStatus.Pending)
                _pendingFileCounts.AddOrUpdate(tenantId, 0, (_, c) => Math.Max(0, c - 1));

            InvalidatePendingGeneration(tenantId, fileKey);
            return true;
        }

        private FileMetadata? TryGetFromDatabase(string tenantId, string fileKey)
        {
            lock (GetDatabaseLock(tenantId))
            {
                return TryGetColdRowFromDatabaseCore(tenantId, fileKey);
            }
        }

        private FileMetadata? TryGetColdRowFromDatabaseCore(
            string tenantId,
            string fileKey,
            FileProcessingStatus? expectedStatus = null)
        {
            var statusFilter = expectedStatus.HasValue
                ? "AND status = @expectedStatus"
                : "AND status IN (@completed, @deleteRequested, @deleteSucceeded, @permanentlyFailed, @deadLettered)";
            var conn = GetDatabase(tenantId);
            var row = conn.QuerySingleOrDefault<FileMetadataRow>(
                $@"SELECT * FROM files
                   WHERE tenant_id = @tenantId
                     AND file_key = @fileKey
                     {statusFilter}
                   LIMIT 1;",
                new
                {
                    tenantId,
                    fileKey,
                    expectedStatus = expectedStatus.HasValue ? (int)expectedStatus.Value : 0,
                    completed = (int)FileProcessingStatus.Completed,
                    deleteRequested = (int)FileProcessingStatus.DeleteRequested,
                    deleteSucceeded = (int)FileProcessingStatus.DeleteSucceeded,
                    permanentlyFailed = (int)FileProcessingStatus.PermanentlyFailed,
                    deadLettered = (int)FileProcessingStatus.DeadLettered
                });

            return row?.ToFileMetadata();
        }

        private bool TryDeleteFromDatabase(string tenantId, string fileKey)
        {
            lock (GetDatabaseLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                using var cmd = conn.CreateCommand();
                cmd.CommandText = @"
DELETE FROM files
WHERE tenant_id = @tenant_id
  AND file_key = @file_key;";
                cmd.Parameters.AddWithValue("@tenant_id", tenantId);
                cmd.Parameters.AddWithValue("@file_key", fileKey);
                return ExecuteOrderedDelete(cmd, tenantId, fileKey);
            }
        }

        private sealed class DirectProjectionBatch : IQueueProjectionBatch, IDisposable
        {
            private readonly MetadataRepository _repository;
            private readonly string _tenantId;
            private readonly List<PersistenceOperation> _operations;
            private readonly Dictionary<string, FileMetadata?> _originalMetadataByFileKey;
            private readonly Dictionary<string, FileMetadata?> _stagedMetadataByFileKey;
            private readonly Dictionary<string, FileMetadata?> _rollbackMetadataByFileKey;
            private readonly Dictionary<string, PersistenceOperation> _appliedOperationsByFileKey;
            private bool _flushed;

            public DirectProjectionBatch(MetadataRepository repository, string tenantId)
            {
                _repository = repository;
                _tenantId = tenantId;
                _operations = new List<PersistenceOperation>();
                _originalMetadataByFileKey = new Dictionary<string, FileMetadata?>(StringComparer.Ordinal);
                _stagedMetadataByFileKey = new Dictionary<string, FileMetadata?>(StringComparer.Ordinal);
                _rollbackMetadataByFileKey = new Dictionary<string, FileMetadata?>(StringComparer.Ordinal);
                _appliedOperationsByFileKey = new Dictionary<string, PersistenceOperation>(StringComparer.Ordinal);
            }

            public string TenantId => _tenantId;

            public Task UpsertProjectedFileAsync(FileMetadata metadata, CancellationToken ct = default)
            {
                ct.ThrowIfCancellationRequested();

                if (_repository._disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));

                if (_flushed)
                    throw new InvalidOperationException("Projection batch has already been flushed.");

                ValidateUpsertMetadata(metadata);

                if (!string.Equals(metadata.TenantId, _tenantId, StringComparison.Ordinal))
                    throw new ArgumentException("Metadata tenant does not match the active projection batch.", nameof(metadata));

                lock (_repository.GetDatabaseLock(_tenantId))
                lock (_repository.GetCacheMutationLock(_tenantId))
                {
                    var original = CaptureOriginalMetadata(metadata.FileKey);
                    var hasStagedProjection = _stagedMetadataByFileKey.TryGetValue(metadata.FileKey, out var stagedProjection);
                    var expected = hasStagedProjection ? stagedProjection : original;
                    var current = ReadCurrentMetadata(metadata.FileKey);
                    var projected = ResolveConcurrentUpsert(metadata, expected, current);
                    if (projected == null)
                    {
                        _stagedMetadataByFileKey[metadata.FileKey] = current?.Clone();
                        return Task.CompletedTask;
                    }

                    CaptureRollbackMetadata(metadata.FileKey, current);
                    _repository.UpdateCacheAndIndices(projected);
                    _stagedMetadataByFileKey[metadata.FileKey] = projected.Clone();
                    var operation = _repository.CreatePersistenceUpsert(projected);
                    _operations.Add(operation);
                    _appliedOperationsByFileKey[metadata.FileKey] = operation;
                    return Task.CompletedTask;
                }
            }

            public Task<bool> RemoveProjectedFileAsync(string fileKey, CancellationToken ct = default)
            {
                ct.ThrowIfCancellationRequested();

                if (_repository._disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));

                if (_flushed)
                    throw new InvalidOperationException("Projection batch has already been flushed.");

                if (string.IsNullOrWhiteSpace(fileKey))
                    throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

                lock (_repository.GetDatabaseLock(_tenantId))
                lock (_repository.GetCacheMutationLock(_tenantId))
                {
                    var original = CaptureOriginalMetadata(fileKey);
                    var hasStagedProjection = _stagedMetadataByFileKey.TryGetValue(fileKey, out var stagedProjection);
                    var expected = hasStagedProjection ? stagedProjection : original;
                    var current = ReadCurrentMetadata(fileKey);
                    if (!MetadataEquals(current, expected))
                    {
                        _stagedMetadataByFileKey[fileKey] = current?.Clone();
                        return Task.FromResult(false);
                    }

                    CaptureRollbackMetadata(fileKey, current);
                    var removed = _repository.TryRemoveFromCacheAndIndices(_tenantId, fileKey, out _);
                    _stagedMetadataByFileKey[fileKey] = null;
                    if (removed || current != null)
                    {
                        var operation = _repository.CreatePersistenceDelete(_tenantId, fileKey);
                        _operations.Add(operation);
                        _appliedOperationsByFileKey[fileKey] = operation;
                    }

                    return Task.FromResult(removed || current != null);
                }
            }

            public Task<FileMetadata?> TryGetProjectedFileAsync(string fileKey, CancellationToken ct = default)
            {
                ct.ThrowIfCancellationRequested();

                if (_repository._disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));

                if (_flushed)
                    throw new InvalidOperationException("Projection batch has already been flushed.");

                if (string.IsNullOrWhiteSpace(fileKey))
                    throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

                lock (_repository.GetDatabaseLock(_tenantId))
                lock (_repository.GetCacheMutationLock(_tenantId))
                {
                    CaptureOriginalMetadata(fileKey);
                    var current = ReadCurrentMetadata(fileKey);
                    _stagedMetadataByFileKey[fileKey] = current?.Clone();
                    return Task.FromResult(current);
                }
            }

            public Task FlushAsync(CancellationToken ct = default)
            {
                if (_flushed)
                    return Task.CompletedTask;

                _flushed = true;
                try
                {
                    ct.ThrowIfCancellationRequested();
                    _repository.ExecuteDirectBatch(_tenantId, _operations, settleOnFailure: false);
                    _originalMetadataByFileKey.Clear();
                    _stagedMetadataByFileKey.Clear();
                    _rollbackMetadataByFileKey.Clear();
                    _appliedOperationsByFileKey.Clear();
                }
                catch
                {
                    RollbackInMemoryProjection();
                    throw;
                }
                finally
                {
                    foreach (var operation in _operations)
                        _repository.SettlePersistenceOperation(operation, committed: false);
                    _operations.Clear();
                }

                return Task.CompletedTask;
            }

            public void Dispose()
            {
                if (_flushed)
                    return;
                _flushed = true;
                try { RollbackInMemoryProjection(); }
                finally
                {
                    foreach (var operation in _operations)
                        _repository.SettlePersistenceOperation(operation, committed: false);
                    _operations.Clear();
                }
            }

            private FileMetadata? CaptureOriginalMetadata(string fileKey)
            {
                if (_originalMetadataByFileKey.ContainsKey(fileKey))
                    return _originalMetadataByFileKey[fileKey];

                var cache = _repository.GetCache(_tenantId);
                var original = cache.TryGetValue(fileKey, out var current)
                    ? current.Clone()
                    : _repository.TryGetFromDatabase(_tenantId, fileKey)?.Clone();
                _originalMetadataByFileKey[fileKey] = original;
                return original;
            }

            private void CaptureRollbackMetadata(string fileKey, FileMetadata? current)
            {
                if (!_rollbackMetadataByFileKey.ContainsKey(fileKey)
                    || (_appliedOperationsByFileKey.TryGetValue(fileKey, out var operation)
                        && _repository.HasNewerPersistenceOperation(operation)))
                    _rollbackMetadataByFileKey[fileKey] = current?.Clone();
            }

            private FileMetadata? ReadCurrentMetadata(string fileKey)
            {
                // A staged cold state or deletion is absent from the hot cache until SQL flush.
                if (_appliedOperationsByFileKey.TryGetValue(fileKey, out var operation)
                    && !_repository.HasNewerPersistenceOperation(operation))
                    return operation.Metadata?.Clone();

                var cache = _repository.GetCache(_tenantId);
                return cache.TryGetValue(fileKey, out var current)
                    ? current.Clone()
                    : _repository.TryGetFromDatabase(_tenantId, fileKey)?.Clone();
            }

            private static FileMetadata? ResolveConcurrentUpsert(
                FileMetadata metadata,
                FileMetadata? expected,
                FileMetadata? current)
            {
                if (MetadataEquals(current, expected))
                    return metadata.Clone();

                if (current == null)
                    return null;

                var merged = current.Clone();
                if (metadata.Metadata == null || metadata.Metadata.Count == 0)
                    return merged;

                var mergedMetadata = merged.Metadata != null
                    ? new Dictionary<string, string>(merged.Metadata, StringComparer.Ordinal)
                    : new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var item in metadata.Metadata)
                    mergedMetadata[item.Key] = item.Value;

                merged.Metadata = mergedMetadata;
                return merged;
            }

            private void RollbackInMemoryProjection()
            {
                lock (_repository.GetDatabaseLock(_tenantId))
                lock (_repository.GetCacheMutationLock(_tenantId))
                {
                    foreach (var entry in _rollbackMetadataByFileKey)
                    {
                        if (!_appliedOperationsByFileKey.TryGetValue(entry.Key, out var operation))
                            continue;

                        if (_repository.HasNewerPersistenceOperation(operation))
                            continue;

                        if (entry.Value == null)
                        {
                            _repository.TryRemoveFromCacheAndIndices(_tenantId, entry.Key, out _);
                        }
                        else
                        {
                            _repository.UpdateCacheAndIndices(entry.Value.Clone());
                        }
                    }
                }
            }

            private static bool MetadataEquals(FileMetadata? left, FileMetadata? right)
            {
                if (ReferenceEquals(left, right))
                    return true;

                if (left == null || right == null)
                    return false;

                return string.Equals(left.FileKey, right.FileKey, StringComparison.Ordinal)
                    && string.Equals(left.TenantId, right.TenantId, StringComparison.Ordinal)
                    && string.Equals(left.VolumeId, right.VolumeId, StringComparison.Ordinal)
                    && string.Equals(left.PhysicalPath, right.PhysicalPath, StringComparison.Ordinal)
                    && string.Equals(left.DirectoryPath, right.DirectoryPath, StringComparison.Ordinal)
                    && left.FileSize == right.FileSize
                    && left.CreatedAt == right.CreatedAt
                    && left.Status == right.Status
                    && left.RetryCount == right.RetryCount
                    && left.LastFailedAt == right.LastFailedAt
                    && string.Equals(left.LastError, right.LastError, StringComparison.Ordinal)
                    && left.ProcessingStartTime == right.ProcessingStartTime
                    && left.CompletedAt == right.CompletedAt
                    && left.DeleteSucceededAt == right.DeleteSucceededAt
                    && left.DeadLetteredAt == right.DeadLetteredAt
                    && left.AvailableForProcessingAt == right.AvailableForProcessingAt
                    && string.Equals(left.OriginalFileName, right.OriginalFileName, StringComparison.Ordinal)
                    && string.Equals(left.FileExtension, right.FileExtension, StringComparison.Ordinal)
                    && MetadataDictionaryEquals(left.Metadata, right.Metadata);
            }

            private static bool MetadataDictionaryEquals(
                Dictionary<string, string>? left,
                Dictionary<string, string>? right)
            {
                if (ReferenceEquals(left, right))
                    return true;

                if (left == null || right == null)
                    return left == null && right == null;

                if (left.Count != right.Count)
                    return false;

                foreach (var item in left)
                {
                    if (!right.TryGetValue(item.Key, out var value)
                        || !string.Equals(item.Value, value, StringComparison.Ordinal))
                    {
                        return false;
                    }
                }

                return true;
            }
        }

        /// <summary>
        /// Resets a timed-out Processing file back to Pending if it still matches the expected state.
        /// Returns false when the record was removed or changed concurrently.
        /// </summary>
        public async Task<bool> TryResetTimedOutFileAsync(
            string tenantId,
            string fileKey,
            DateTime expectedProcessingStartTimeUtc,
            DateTime availableForProcessingAtUtc,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await tenantLock.WaitAsync(ct).ConfigureAwait(false);
            PersistenceOperation? persistenceOperation = null;
            var updated = false;
            try
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    var cache = GetCache(tenantId);
                    if (!cache.TryGetValue(fileKey, out var current))
                        return false;

                    if (current.Status != FileProcessingStatus.Processing
                        || !current.ProcessingStartTime.HasValue
                        || current.ProcessingStartTime.Value != expectedProcessingStartTimeUtc)
                    {
                        return false;
                    }

                    var updatedMetadata = current.Clone();
                    updatedMetadata.Status = FileProcessingStatus.Pending;
                    updatedMetadata.ProcessingStartTime = null;
                    updatedMetadata.AvailableForProcessingAt = availableForProcessingAtUtc;
                    QueueProjectionMetadataState.MarkReleasedLease(updatedMetadata, expectedProcessingStartTimeUtc);

                    if (!cache.TryUpdate(fileKey, updatedMetadata, current))
                        return false;

                    _pendingFileCounts.AddOrUpdate(tenantId, 1, (_, c) => c + 1);
                    IndexStatusCandidate(current, updatedMetadata);
                    persistenceOperation = CreatePersistenceUpsert(updatedMetadata);
                    EnqueuePendingCandidate(updatedMetadata, refreshGeneration: false);
                    updated = true;
                }
            }
            finally
            {
                tenantLock.Release();
            }

            if (updated && persistenceOperation.HasValue)
                await EnqueuePersistenceAsync(persistenceOperation.Value).ConfigureAwait(false);

            return updated;
        }

        /// <summary>
        /// Removes a PermanentlyFailed file if it still matches the expected failure timestamp.
        /// Returns false when the record was removed or changed concurrently.
        /// </summary>
        public async Task<bool> TryRemovePermanentlyFailedFileAsync(
            string tenantId,
            string fileKey,
            DateTime expectedLastFailedAtUtc,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await tenantLock.WaitAsync(ct).ConfigureAwait(false);
            PersistenceOperation? persistenceOperation = null;
            bool removed;
            try
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    var cache = GetCache(tenantId);
                    if (!cache.TryGetValue(fileKey, out var current))
                        return TryDeletePermanentlyFailedFromDatabase(tenantId, fileKey, expectedLastFailedAtUtc);

                    if (current.Status != FileProcessingStatus.PermanentlyFailed
                        || !current.LastFailedAt.HasValue
                        || current.LastFailedAt.Value != expectedLastFailedAtUtc)
                    {
                        return false;
                    }

                    removed = ((ICollection<KeyValuePair<string, FileMetadata>>)cache)
                        .Remove(new KeyValuePair<string, FileMetadata>(fileKey, current));
                    if (!removed)
                        return false;

                    _fileKeyTenantIndex.TryRemove(fileKey, out _);
                    RemovePhysicalPathCandidate(tenantId, fileKey, current.PhysicalPath);

                    // PermanentlyFailed files are never in the Pending queue, so _pendingFileCounts
                    // does not need adjustment here. The guard is intentionally omitted.
                    InvalidatePendingGeneration(tenantId, fileKey);
                    persistenceOperation = CreatePersistenceDelete(tenantId, fileKey);
                }
            }
            finally
            {
                tenantLock.Release();
            }

            await EnqueuePersistenceAsync(persistenceOperation!.Value).ConfigureAwait(false);
            _logger.LogDebug("Conditionally removed permanently failed metadata for file: {FileKey}, Tenant: {TenantId}", fileKey, tenantId);
            return removed;
        }

        /// <summary>
        /// Marks a PermanentlyFailed file as DeleteSucceeded so journal-driven cleanup can hand off
        /// final quota and metadata removal to the projection worker without reprocessing the same file.
        /// Returns false when the record was removed or changed concurrently.
        /// </summary>
        public async Task<bool> TryMarkPermanentlyFailedDeleteSucceededAsync(
            string tenantId,
            string fileKey,
            DateTime expectedLastFailedAtUtc,
            DateTime deleteSucceededAtUtc,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await tenantLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    var cache = GetCache(tenantId);
                    if (!cache.TryGetValue(fileKey, out var current))
                        return TryMarkPermanentlyFailedDeleteSucceededInDatabase(
                            tenantId,
                            fileKey,
                            expectedLastFailedAtUtc,
                            deleteSucceededAtUtc);

                    if (current.Status != FileProcessingStatus.PermanentlyFailed
                        || !current.LastFailedAt.HasValue
                        || current.LastFailedAt.Value != expectedLastFailedAtUtc)
                    {
                        return false;
                    }

                    if (current.DeleteSucceededAt.HasValue && current.DeleteSucceededAt.Value >= deleteSucceededAtUtc)
                        return true;

                    var updated = current.Clone();
                    updated.Status = FileProcessingStatus.DeleteSucceeded;
                    updated.CompletedAt = updated.CompletedAt ?? deleteSucceededAtUtc;
                    updated.DeleteSucceededAt = deleteSucceededAtUtc;

                    if (!cache.TryUpdate(fileKey, updated, current))
                        return false;

                    IndexStatusCandidate(current, updated);

                    lock (GetDatabaseLock(tenantId))
                    {
                        var conn = GetDatabase(tenantId);
                        UpsertFile(conn, updated);
                    }

                    return true;
                }
            }
            finally
            {
                tenantLock.Release();
            }
        }

        /// <summary>
        /// Converges a projected row to DeleteSucceeded after physical deletion was confirmed.
        /// Returns false when the row was removed or changed concurrently.
        /// </summary>
        internal async Task<bool> TryConvergeMissingFileToDeleteSucceededAsync(
            string tenantId,
            string fileKey,
            string expectedPhysicalPath,
            DateTime deleteSucceededAtUtc,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            if (string.IsNullOrWhiteSpace(expectedPhysicalPath))
                throw new ArgumentException("Physical path cannot be empty", nameof(expectedPhysicalPath));

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await tenantLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    var cache = GetCache(tenantId);
                    if (!cache.TryGetValue(fileKey, out var current))
                        return TryConvergeMissingFileToDeleteSucceededInDatabase(
                            tenantId,
                            fileKey,
                            expectedPhysicalPath,
                            deleteSucceededAtUtc);

                    if (!CanConvergeMissingFileToDeleteSucceeded(current, expectedPhysicalPath))
                        return false;

                    if (current.DeleteSucceededAt.HasValue && current.DeleteSucceededAt.Value >= deleteSucceededAtUtc)
                        return true;

                    var updated = current.Clone();
                    updated.Status = FileProcessingStatus.DeleteSucceeded;
                    updated.DeleteSucceededAt = deleteSucceededAtUtc;
                    updated.ProcessingStartTime = null;
                    updated.AvailableForProcessingAt = null;

                    if (!cache.TryUpdate(fileKey, updated, current))
                        return false;

                    IndexStatusCandidate(current, updated);

                    lock (GetDatabaseLock(tenantId))
                    {
                        UpsertFile(GetDatabase(tenantId), updated);
                    }

                    return true;
                }
            }
            finally
            {
                tenantLock.Release();
            }
        }

        /// <summary>
        /// Marks a PermanentlyFailed file as DeadLettered if it still matches the expected failure timestamp.
        /// Returns false when the record was removed or changed concurrently.
        /// </summary>
        public async Task<bool> TryMarkPermanentlyFailedDeadLetteredAsync(
            string tenantId,
            string fileKey,
            DateTime expectedLastFailedAtUtc,
            DateTime deadLetteredAtUtc,
            string deadLetterPhysicalPath,
            string? volumeId,
            bool projectionApplied,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            if (string.IsNullOrWhiteSpace(deadLetterPhysicalPath))
                throw new ArgumentException("Dead-letter physical path cannot be empty", nameof(deadLetterPhysicalPath));

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await tenantLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    var cache = GetCache(tenantId);
                    if (!cache.TryGetValue(fileKey, out var current))
                        return TryMarkPermanentlyFailedDeadLetteredInDatabase(
                            tenantId,
                            fileKey,
                            expectedLastFailedAtUtc,
                            deadLetteredAtUtc,
                            deadLetterPhysicalPath,
                            volumeId,
                            projectionApplied);

                    if (current.Status != FileProcessingStatus.PermanentlyFailed
                        || !current.LastFailedAt.HasValue
                        || current.LastFailedAt.Value != expectedLastFailedAtUtc)
                    {
                        return false;
                    }

                    var updated = current.Clone();
                    updated.Status = FileProcessingStatus.DeadLettered;
                    updated.ProcessingStartTime = null;
                    updated.CompletedAt = null;
                    updated.DeleteSucceededAt = null;
                    updated.DeadLetteredAt = deadLetteredAtUtc;
                    updated.AvailableForProcessingAt = null;
                    updated.PhysicalPath = deadLetterPhysicalPath;
                    if (!string.IsNullOrWhiteSpace(volumeId))
                        updated.VolumeId = volumeId!;

                    if (projectionApplied)
                        QueueProjectionMetadataState.MarkDeadLetterProjectionApplied(updated);
                    else
                        QueueProjectionMetadataState.MarkDeadLetterProjectionPending(updated);

                    if (!cache.TryUpdate(fileKey, updated, current))
                        return false;

                    IndexStatusCandidate(current, updated);

                    lock (GetDatabaseLock(tenantId))
                    {
                        var conn = GetDatabase(tenantId);
                        UpsertFile(conn, updated);
                    }

                    return true;
                }
            }
            finally
            {
                tenantLock.Release();
            }
        }

        /// <summary>
        /// Removes a Completed file if it still matches the expected completion timestamp.
        /// Returns false when the record was removed or changed concurrently.
        /// </summary>
        public async Task<bool> TryRemoveCompletedFileAsync(
            string tenantId,
            string fileKey,
            DateTime expectedCompletedAtUtc,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await tenantLock.WaitAsync(ct).ConfigureAwait(false);
            PersistenceOperation? persistenceOperation = null;
            bool removed;
            try
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    var cache = GetCache(tenantId);
                    if (!cache.TryGetValue(fileKey, out var current))
                    {
                        var removedFromDatabase = TryDeleteCompletedFromDatabase(
                            tenantId,
                            fileKey,
                            expectedCompletedAtUtc);
                        if (removedFromDatabase)
                        {
                            _fileKeyTenantIndex.TryRemove(fileKey, out _);
                            InvalidatePendingGeneration(tenantId, fileKey);
                        }

                        return removedFromDatabase;
                    }

                    if ((current.Status != FileProcessingStatus.Completed
                        && current.Status != FileProcessingStatus.DeleteRequested)
                        || !current.CompletedAt.HasValue
                        || current.CompletedAt.Value != expectedCompletedAtUtc)
                    {
                        return false;
                    }

                    removed = ((ICollection<KeyValuePair<string, FileMetadata>>)cache)
                        .Remove(new KeyValuePair<string, FileMetadata>(fileKey, current));
                    if (!removed)
                        return false;

                    _fileKeyTenantIndex.TryRemove(fileKey, out _);
                    RemovePhysicalPathCandidate(tenantId, fileKey, current.PhysicalPath);
                    InvalidatePendingGeneration(tenantId, fileKey);
                    persistenceOperation = CreatePersistenceDelete(tenantId, fileKey);
                }
            }
            finally
            {
                tenantLock.Release();
            }

            await EnqueuePersistenceAsync(persistenceOperation!.Value).ConfigureAwait(false);
            _logger.LogDebug("Conditionally removed completed metadata for file: {FileKey}, Tenant: {TenantId}", fileKey, tenantId);
            return removed;
        }

        private bool TryDeleteCompletedFromDatabase(
            string tenantId,
            string fileKey,
            DateTime expectedCompletedAtUtc)
        {
            lock (GetDatabaseLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                using var cmd = conn.CreateCommand();
                cmd.CommandText = @"
DELETE FROM files
WHERE tenant_id = @tenant_id
  AND file_key = @file_key
  AND status IN (@completed_status, @delete_requested_status)
  AND completed_at = @completed_at;";
                cmd.Parameters.AddWithValue("@tenant_id", tenantId);
                cmd.Parameters.AddWithValue("@file_key", fileKey);
                cmd.Parameters.AddWithValue("@completed_status", (int)FileProcessingStatus.Completed);
                cmd.Parameters.AddWithValue("@delete_requested_status", (int)FileProcessingStatus.DeleteRequested);
                cmd.Parameters.AddWithValue("@completed_at", expectedCompletedAtUtc.ToString("O"));
                return ExecuteOrderedDelete(cmd, tenantId, fileKey);
            }
        }

        private bool TryMarkCompletedDeleteSucceededInDatabase(
            string tenantId,
            string fileKey,
            DateTime expectedCompletedAtUtc,
            DateTime deleteSucceededAtUtc)
        {
            lock (GetDatabaseLock(tenantId))
            {
                var current = TryGetColdRowFromDatabaseCore(tenantId, fileKey);
                if (current == null
                    || (current.Status != FileProcessingStatus.Completed
                        && current.Status != FileProcessingStatus.DeleteRequested)
                    || !current.CompletedAt.HasValue
                    || current.CompletedAt.Value != expectedCompletedAtUtc)
                {
                    return false;
                }

                if (current.DeleteSucceededAt.HasValue && current.DeleteSucceededAt.Value >= deleteSucceededAtUtc)
                    return true;

                current.Status = FileProcessingStatus.DeleteSucceeded;
                current.DeleteSucceededAt = deleteSucceededAtUtc;
                UpsertFile(GetDatabase(tenantId), current);
                return true;
            }
        }

        private bool TryDeletePermanentlyFailedFromDatabase(
            string tenantId,
            string fileKey,
            DateTime expectedLastFailedAtUtc)
        {
            lock (GetDatabaseLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                using var cmd = conn.CreateCommand();
                cmd.CommandText = @"
DELETE FROM files
WHERE tenant_id = @tenant_id
  AND file_key = @file_key
  AND status = @status
  AND last_failed_at = @last_failed_at;";
                cmd.Parameters.AddWithValue("@tenant_id", tenantId);
                cmd.Parameters.AddWithValue("@file_key", fileKey);
                cmd.Parameters.AddWithValue("@status", (int)FileProcessingStatus.PermanentlyFailed);
                cmd.Parameters.AddWithValue("@last_failed_at", expectedLastFailedAtUtc.ToString("O"));
                return ExecuteOrderedDelete(cmd, tenantId, fileKey);
            }
        }

        private bool TryMarkPermanentlyFailedDeleteSucceededInDatabase(
            string tenantId,
            string fileKey,
            DateTime expectedLastFailedAtUtc,
            DateTime deleteSucceededAtUtc)
        {
            lock (GetDatabaseLock(tenantId))
            {
                var current = TryGetColdRowFromDatabaseCore(
                    tenantId,
                    fileKey,
                    FileProcessingStatus.PermanentlyFailed);
                if (current == null
                    || !current.LastFailedAt.HasValue
                    || current.LastFailedAt.Value != expectedLastFailedAtUtc)
                {
                    return false;
                }

                if (current.DeleteSucceededAt.HasValue && current.DeleteSucceededAt.Value >= deleteSucceededAtUtc)
                    return true;

                current.Status = FileProcessingStatus.DeleteSucceeded;
                current.CompletedAt = current.CompletedAt ?? deleteSucceededAtUtc;
                current.DeleteSucceededAt = deleteSucceededAtUtc;
                UpsertFile(GetDatabase(tenantId), current);
                return true;
            }
        }

        private bool TryConvergeMissingFileToDeleteSucceededInDatabase(
            string tenantId,
            string fileKey,
            string expectedPhysicalPath,
            DateTime deleteSucceededAtUtc)
        {
            lock (GetDatabaseLock(tenantId))
            {
                var current = TryGetColdRowFromDatabaseCore(tenantId, fileKey);
                if (!CanConvergeMissingFileToDeleteSucceeded(current, expectedPhysicalPath))
                    return false;

                if (current!.DeleteSucceededAt.HasValue && current.DeleteSucceededAt.Value >= deleteSucceededAtUtc)
                    return true;

                current.Status = FileProcessingStatus.DeleteSucceeded;
                current.DeleteSucceededAt = deleteSucceededAtUtc;
                current.ProcessingStartTime = null;
                current.AvailableForProcessingAt = null;
                UpsertFile(GetDatabase(tenantId), current);
                return true;
            }
        }

        private static bool CanConvergeMissingFileToDeleteSucceeded(
            FileMetadata? current,
            string expectedPhysicalPath)
        {
            if (current == null)
                return false;

            if (!string.Equals(current.PhysicalPath, expectedPhysicalPath, StringComparison.Ordinal))
                return false;

            return current.Status == FileProcessingStatus.Completed
                || current.Status == FileProcessingStatus.DeleteRequested
                || current.Status == FileProcessingStatus.PermanentlyFailed
                || current.Status == FileProcessingStatus.DeleteSucceeded;
        }

        private bool TryMarkPermanentlyFailedDeadLetteredInDatabase(
            string tenantId,
            string fileKey,
            DateTime expectedLastFailedAtUtc,
            DateTime deadLetteredAtUtc,
            string deadLetterPhysicalPath,
            string? volumeId,
            bool projectionApplied)
        {
            lock (GetDatabaseLock(tenantId))
            {
                var current = TryGetColdRowFromDatabaseCore(
                    tenantId,
                    fileKey,
                    FileProcessingStatus.PermanentlyFailed);
                if (current == null
                    || !current.LastFailedAt.HasValue
                    || current.LastFailedAt.Value != expectedLastFailedAtUtc)
                {
                    return false;
                }

                current.Status = FileProcessingStatus.DeadLettered;
                current.ProcessingStartTime = null;
                current.CompletedAt = null;
                current.DeleteSucceededAt = null;
                current.DeadLetteredAt = deadLetteredAtUtc;
                current.AvailableForProcessingAt = null;
                current.PhysicalPath = deadLetterPhysicalPath;
                if (!string.IsNullOrWhiteSpace(volumeId))
                    current.VolumeId = volumeId!;

                if (projectionApplied)
                    QueueProjectionMetadataState.MarkDeadLetterProjectionApplied(current);
                else
                    QueueProjectionMetadataState.MarkDeadLetterProjectionPending(current);

                UpsertFile(GetDatabase(tenantId), current);
                return true;
            }
        }

        /// <summary>
        /// Marks a Completed file as physically deleted so background cleanup does not append
        /// duplicate DeleteSucceeded events while projection catch-up is pending.
        /// Returns false when the record was removed or changed concurrently.
        /// </summary>
        internal async Task<bool> TryMarkDeleteSucceededAsync(
            string tenantId,
            string fileKey,
            DateTime expectedCompletedAtUtc,
            DateTime deleteSucceededAtUtc,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await tenantLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    var cache = GetCache(tenantId);
                    if (!cache.TryGetValue(fileKey, out var current))
                        return TryMarkCompletedDeleteSucceededInDatabase(
                            tenantId,
                            fileKey,
                            expectedCompletedAtUtc,
                            deleteSucceededAtUtc);

                    if ((current.Status != FileProcessingStatus.Completed
                        && current.Status != FileProcessingStatus.DeleteRequested)
                        || !current.CompletedAt.HasValue
                        || current.CompletedAt.Value != expectedCompletedAtUtc)
                    {
                        return false;
                    }

                    if (current.DeleteSucceededAt.HasValue && current.DeleteSucceededAt.Value >= deleteSucceededAtUtc)
                        return true;

                    var updated = current.Clone();
                    updated.Status = FileProcessingStatus.DeleteSucceeded;
                    updated.DeleteSucceededAt = deleteSucceededAtUtc;

                    if (!cache.TryUpdate(fileKey, updated, current))
                        return false;

                    IndexStatusCandidate(current, updated);

                    lock (GetDatabaseLock(tenantId))
                    {
                        var conn = GetDatabase(tenantId);
                        UpsertFile(conn, updated);
                    }

                    return true;
                }
            }
            finally
            {
                tenantLock.Release();
            }
        }

        /// <summary>
        /// Updates a Processing file if it still matches the expected processing lease.
        /// Returns null when the record was removed or changed concurrently.
        /// </summary>
        public async Task<FileMetadata?> TryUpdateProcessingFileAsync(
            string tenantId,
            string fileKey,
            DateTime expectedProcessingStartTimeUtc,
            Func<FileMetadata, FileMetadata> updateFactory,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            if (updateFactory == null)
                throw new ArgumentNullException(nameof(updateFactory));

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await tenantLock.WaitAsync(ct).ConfigureAwait(false);
            PersistenceOperation? persistenceOperation = null;
            FileMetadata? result = null;
            try
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    var cache = GetCache(tenantId);
                    if (!cache.TryGetValue(fileKey, out var current))
                        return null;

                    if (current.Status != FileProcessingStatus.Processing
                        || !current.ProcessingStartTime.HasValue
                        || current.ProcessingStartTime.Value != expectedProcessingStartTimeUtc)
                    {
                        return null;
                    }

                    var updated = updateFactory(current.Clone());
                    if (!cache.TryUpdate(fileKey, updated, current))
                        return null;

                    _fileKeyTenantIndex[fileKey] = tenantId;
                    IndexPhysicalPathCandidate(tenantId, fileKey, current, updated);

                    if (updated.Status == FileProcessingStatus.Pending)
                    {
                        _pendingFileCounts.AddOrUpdate(tenantId, 1, (_, c) => c + 1);
                        EnqueuePendingCandidate(updated, refreshGeneration: false);
                    }

                    IndexStatusCandidate(current, updated);
                    persistenceOperation = CreatePersistenceUpsert(updated);
                    result = updated.Clone();
                    _logger.LogDebug(
                        "Conditionally updated processing metadata for file: {FileKey}, Tenant: {TenantId}, LeaseStart: {LeaseStart}, NewStatus: {Status}",
                        fileKey, tenantId, expectedProcessingStartTimeUtc, updated.Status);
                }
            }
            finally
            {
                tenantLock.Release();
            }

            if (persistenceOperation.HasValue)
                await EnqueuePersistenceAsync(persistenceOperation.Value).ConfigureAwait(false);

            return result;
        }

        /// <summary>
        /// Marks a Pending file as Processing if it still matches the expected pending state.
        /// Returns null when the record was removed or changed concurrently.
        /// </summary>
        public async Task<FileMetadata?> TryMarkPendingFileAsProcessingAsync(
            string tenantId,
            string fileKey,
            DateTime processingStartTimeUtc,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await tenantLock.WaitAsync(ct).ConfigureAwait(false);
            PersistenceOperation? persistenceOperation = null;
            FileMetadata? result = null;
            try
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    var cache = GetCache(tenantId);
                    if (!cache.TryGetValue(fileKey, out var current))
                        return null;

                    if (current.Status != FileProcessingStatus.Pending)
                        return null;

                    if (current.AvailableForProcessingAt.HasValue
                        && current.AvailableForProcessingAt.Value > processingStartTimeUtc)
                    {
                        return null;
                    }

                    var updated = current.Clone();
                    updated.Status = FileProcessingStatus.Processing;
                    updated.ProcessingStartTime = processingStartTimeUtc;
                    updated.AvailableForProcessingAt = null;
                    QueueProjectionMetadataState.ClearReleasedLease(updated);

                    if (!cache.TryUpdate(fileKey, updated, current))
                        return null;

                    _fileKeyTenantIndex[fileKey] = tenantId;
                    IndexPhysicalPathCandidate(tenantId, fileKey, current, updated);
                    _pendingFileCounts.AddOrUpdate(tenantId, 0, (_, c) => Math.Max(0, c - 1));
                    InvalidatePendingGeneration(tenantId, fileKey);
                    IndexStatusCandidate(current, updated);
                    persistenceOperation = CreatePersistenceUpsert(updated);
                    result = updated.Clone();
                    _logger.LogDebug(
                        "Conditionally marked pending metadata as processing for file: {FileKey}, Tenant: {TenantId}, LeaseStart: {LeaseStart}",
                        fileKey, tenantId, processingStartTimeUtc);
                }
            }
            finally
            {
                tenantLock.Release();
            }

            if (persistenceOperation.HasValue)
                await EnqueuePersistenceAsync(persistenceOperation.Value).ConfigureAwait(false);

            return result;
        }

        /// <summary>
        /// Resets a non-processing file back to Pending atomically under the tenant lock.
        /// Returns the current Processing snapshot unchanged when the file is still leased.
        /// Returns null when the record was removed concurrently.
        /// </summary>
        public async Task<FileMetadata?> TryResetFileToPendingAsync(
            string tenantId,
            string fileKey,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await tenantLock.WaitAsync(ct).ConfigureAwait(false);
            PersistenceOperation? persistenceOperation = null;
            FileMetadata? result = null;
            try
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    var cache = GetCache(tenantId);
                    var currentFromCache = cache.TryGetValue(fileKey, out var current);
                    if (!currentFromCache)
                        current = TryGetFromDatabase(tenantId, fileKey);

                    if (current == null)
                        return null;

                    if (current.Status == FileProcessingStatus.Processing)
                    {
                        result = current.Clone();
                        return result;
                    }

                    var updated = current.Clone();
                    updated.Status = FileProcessingStatus.Pending;
                    updated.ProcessingStartTime = null;
                    updated.AvailableForProcessingAt = null;
                    updated.RetryCount = 0;
                    updated.LastError = null;
                    updated.LastFailedAt = null;

                    if (currentFromCache && !cache.TryUpdate(fileKey, updated, current))
                        return null;

                    if (!currentFromCache)
                        UpdateCacheAndIndices(updated);
                    else
                    {
                        _fileKeyTenantIndex[fileKey] = tenantId;
                        IndexPhysicalPathCandidate(tenantId, fileKey, current, updated);

                        if (current.Status != FileProcessingStatus.Pending)
                            _pendingFileCounts.AddOrUpdate(tenantId, 1, (_, c) => c + 1);

                        InvalidatePendingGeneration(tenantId, fileKey);
                        EnqueuePendingCandidate(updated, refreshGeneration: false);
                        IndexStatusCandidate(current, updated);
                    }

                    persistenceOperation = CreatePersistenceUpsert(updated);
                    result = updated.Clone();
                    _logger.LogDebug(
                        "Conditionally reset file metadata to pending for file: {FileKey}, Tenant: {TenantId}, PreviousStatus: {PreviousStatus}",
                        fileKey, tenantId, current.Status);
                }
            }
            finally
            {
                tenantLock.Release();
            }

            if (persistenceOperation.HasValue)
                await EnqueuePersistenceAsync(persistenceOperation.Value).ConfigureAwait(false);

            return result;
        }

        /// <summary>
        /// Gets all file metadata for a specific tenant.
        /// </summary>
        public Task<IEnumerable<FileMetadata>> GetByTenantAsync(string tenantId, CancellationToken ct = default)
        {
            return Task.FromResult<IEnumerable<FileMetadata>>(CaptureTenantSnapshot(tenantId, ct));
        }

        /// <summary>
        /// Synchronously captures a detached, sorted snapshot of all file metadata for a tenant.
        /// </summary>
        internal List<FileMetadata> CaptureTenantSnapshot(string tenantId, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            ct.ThrowIfCancellationRequested();

            // The listing merges SQLite rows with the hot overlay, so pending write-behind rows for
            // this tenant must be flushed first (same contract as the paged overload). Done before
            // the database lock to keep the drain/database lock order.
            RequireTenantPersistenceDrainForRead(tenantId, "taking a snapshot");

            lock (GetDatabaseLock(tenantId))
            lock (GetCacheMutationLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                var cache = _activeFiles.TryGetValue(tenantId, out var hotCache) ? hotCache : null;
                // Stream the unpaged read under the tenant lock; the final in-memory ordering
                // below is authoritative, so an SQL ORDER BY would only add a redundant sort.
                var rows = conn.Query<FileMetadataRow>(
                    @"SELECT * FROM files
                      WHERE tenant_id = @tenantId;",
                    new { tenantId },
                    buffered: false);
                var byFileKey = new Dictionary<string, FileMetadata>(StringComparer.Ordinal);
                foreach (var row in rows)
                {
                    // A hot entry always overrides the persisted row; avoid materializing the
                    // row DTO/metadata only to immediately replace it with the hot clone.
                    if (cache != null && cache.ContainsKey(row.file_key))
                        continue;

                    var metadata = row.ToFileMetadata();
                    byFileKey[metadata.FileKey] = metadata;
                }

                if (cache != null)
                {
                    foreach (var hotMetadata in cache.Values)
                        byFileKey[hotMetadata.FileKey] = hotMetadata.Clone();
                }

                return byFileKey.Values
                    .OrderBy(metadata => metadata.CreatedAt)
                    .ThenBy(metadata => metadata.FileKey, StringComparer.Ordinal)
                    .ToList();
            }
        }

        /// <summary>
        /// Gets a page of file metadata for a specific tenant.
        /// </summary>
        /// <remarks>
        /// Paging is pushed down to SQLite so a single page never materializes the whole tenant
        /// table. In-memory hot states overlay the persisted rows in the page; a row whose initial
        /// insert is still queued in write-behind persistence becomes visible on a later page.
        /// </remarks>
        public Task<IReadOnlyList<FileMetadata>> GetByTenantAsync(string tenantId, int skip, int take, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));
            if (skip < 0)
                throw new ArgumentOutOfRangeException(nameof(skip));
            if (take <= 0)
                throw new ArgumentOutOfRangeException(nameof(take));

            ct.ThrowIfCancellationRequested();

            // The page is built from SQLite, so write-behind rows for this tenant must be flushed
            // first; otherwise a freshly added file is missing from the listing. This runs before
            // the database lock is taken to avoid inverting the drain/database lock order.
            RequireTenantPersistenceDrainForRead(tenantId, "reading a metadata page");

            lock (GetDatabaseLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                var rows = conn.Query<FileMetadataRow>(
                    @"SELECT * FROM files
                      WHERE tenant_id = @tenantId
                      ORDER BY created_at ASC, file_key ASC
                      LIMIT @limit OFFSET @offset;",
                    new { tenantId, limit = take, offset = skip },
                    buffered: true).ToList();

                if (rows.Count == 0)
                    return Task.FromResult<IReadOnlyList<FileMetadata>>(Array.Empty<FileMetadata>());

                var cache = _activeFiles.TryGetValue(tenantId, out var hotCache) ? hotCache : null;
                var results = new List<FileMetadata>(rows.Count);
                foreach (var row in rows)
                {
                    // Fresh row conversions are already detached; only hot entries need cloning.
                    results.Add(cache != null && cache.TryGetValue(row.file_key, out var hotMetadata)
                        ? hotMetadata.Clone()
                        : row.ToFileMetadata());
                }

                return Task.FromResult<IReadOnlyList<FileMetadata>>(results);
            }
        }

        /// <summary>
        /// Returns a page of a tenant's metadata ordered by <c>created_at, file_key</c>, starting
        /// strictly after the supplied position (keyset / seek pagination).
        /// </summary>
        /// <remarks>
        /// Unlike <see cref="GetByTenantAsync(string, int, int, CancellationToken)"/>, the cost of a
        /// page does not grow with how deep the scan already is, and rows deleted concurrently do not
        /// shift the scan into skipping records. The <c>(tenant_id, created_at, file_key)</c> index
        /// makes the row-value comparison a pure index seek.
        /// </remarks>
        internal Task<ProjectedFilesPage> GetPageAfterKeyAsync(
            string tenantId,
            string? afterCreatedAt,
            string? afterFileKey,
            int take,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));
            if (take <= 0)
                throw new ArgumentOutOfRangeException(nameof(take));
            // The cursor is "present" when a file key is supplied. created_at itself may legitimately
            // be an empty string in databases written by older tooling, so emptiness of that column
            // must not be used as the "no cursor" signal — doing so would pin the scan to page one.
            if ((afterCreatedAt == null) != (afterFileKey == null))
            {
                throw new ArgumentException(
                    "afterCreatedAt and afterFileKey must either both be supplied or both be omitted.",
                    nameof(afterFileKey));
            }

            ct.ThrowIfCancellationRequested();

            // Keep the paged read consistent with GetByTenantAsync: flush queued write-behind
            // rows for this tenant before building the page from SQLite.
            RequireTenantPersistenceDrainForRead(tenantId, "reading a metadata page after key");

            var isFirstPage = afterFileKey == null;
            var sql = isFirstPage
                ? @"SELECT * FROM files
                    WHERE tenant_id = @tenantId
                    ORDER BY created_at ASC, file_key ASC
                    LIMIT @limit;"
                : @"SELECT * FROM files
                    WHERE tenant_id = @tenantId
                      AND (created_at, file_key) > (@afterCreatedAt, @afterFileKey)
                    ORDER BY created_at ASC, file_key ASC
                    LIMIT @limit;";

            lock (GetDatabaseLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                var rows = conn.Query<FileMetadataRow>(
                    sql,
                    new { tenantId, limit = take, afterCreatedAt, afterFileKey },
                    buffered: true).ToList();

                if (rows.Count == 0)
                    return Task.FromResult(ProjectedFilesPage.Empty);

                var cache = _activeFiles.TryGetValue(tenantId, out var hotCache) ? hotCache : null;
                var results = new List<FileMetadata>(rows.Count);
                foreach (var row in rows)
                {
                    results.Add(cache != null && cache.TryGetValue(row.file_key, out var hotMetadata)
                        ? hotMetadata.Clone()
                        : row.ToFileMetadata());
                }

                var last = rows[rows.Count - 1];
                return Task.FromResult(new ProjectedFilesPage(results, last.created_at, last.file_key));
            }
        }

        /// <summary>
        /// Returns a point-in-time reference snapshot of all metadata for a tenant without
        /// deep-cloning each entry.  Callers MUST NOT mutate the returned objects.
        /// This is O(N) reference copy vs the O(N) clone_cost of <see cref="GetByTenantAsync(string, CancellationToken)"/>
        /// and is intended for read-only, best-effort scans such as orphan cleanup.
        /// </summary>
        internal FileMetadata[] SnapshotTenantMetadataRaw(string tenantId)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (_enableBackgroundPersistence)
            {
                // Wait for any in-flight persistence for this tenant and flush its queued writes
                // before taking the snapshot, so hot + cold rows describe one coherent state.
                if (_persistenceTenants.TryGetValue(tenantId, out var state))
                {
                    lock (state.CommitLock)
                    {
                        DrainTenantPersistenceLocked(state);
                        return CaptureTenantMetadataSnapshotLocked(tenantId);
                    }
                }
            }

            return CaptureTenantMetadataSnapshotLocked(tenantId);
        }

        private FileMetadata[] CaptureTenantMetadataSnapshotLocked(string tenantId)
        {
            lock (GetDatabaseLock(tenantId))
            lock (GetCacheMutationLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                var cache = _activeFiles.TryGetValue(tenantId, out var hotCache) ? hotCache : null;
                var rows = conn.Query<FileMetadataRow>(
                    @"SELECT * FROM files
                      WHERE tenant_id = @tenantId
                      ORDER BY created_at ASC, file_key ASC;",
                    new { tenantId },
                    buffered: true);

                var byFileKey = new Dictionary<string, FileMetadata>(StringComparer.Ordinal);
                foreach (var row in rows)
                {
                    if (cache != null && cache.ContainsKey(row.file_key))
                        continue;

                    var metadata = row.ToFileMetadata();
                    byFileKey[metadata.FileKey] = metadata;
                }

                if (cache != null)
                {
                    // Snapshot contract: hot entries are returned by reference for read-only callers.
                    foreach (var hotMetadata in cache.Values)
                        byFileKey[hotMetadata.FileKey] = hotMetadata;
                }

                return byFileKey.Values
                    .OrderBy(metadata => metadata.CreatedAt)
                    .ThenBy(metadata => metadata.FileKey, StringComparer.Ordinal)
                    .ToArray();
            }
        }

        /// <summary>
        /// Checks whether a metadata record exists for the specified physical path.
        /// Path comparison follows platform-specific case sensitivity.
        /// </summary>
        public Task<bool> ExistsByPhysicalPathAsync(string tenantId, string physicalPath, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(physicalPath))
                throw new ArgumentException("PhysicalPath cannot be empty", nameof(physicalPath));

            ct.ThrowIfCancellationRequested();
            var normalizedPath = NormalizePhysicalPath(physicalPath);
            if (normalizedPath == null)
                return Task.FromResult(false);

            return ExistsByNormalizedPhysicalPathAsync(tenantId, normalizedPath, ct);
        }

        internal Task<bool> ExistsByNormalizedPhysicalPathAsync(
            string tenantId,
            string normalizedPhysicalPath,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(normalizedPhysicalPath))
                throw new ArgumentException("Normalized physical path cannot be empty", nameof(normalizedPhysicalPath));

            ct.ThrowIfCancellationRequested();

            var cache = GetCache(tenantId);
            if (!_physicalPathIndex.TryGetValue(tenantId, out var tenantPathIndex))
                return Task.FromResult(ExistsByPhysicalPathInDatabase(tenantId, normalizedPhysicalPath));

            if (!tenantPathIndex.TryGetValue(normalizedPhysicalPath, out var fileKey))
                return Task.FromResult(ExistsByPhysicalPathInDatabase(tenantId, normalizedPhysicalPath));

            if (cache.TryGetValue(fileKey, out var metadata))
            {
                if (_pathComparer.Equals(metadata.PhysicalPath, normalizedPhysicalPath))
                    return Task.FromResult(true);

                var indexedMetadataPath = NormalizePhysicalPath(metadata.PhysicalPath);
                if (indexedMetadataPath != null && _pathComparer.Equals(indexedMetadataPath, normalizedPhysicalPath))
                    return Task.FromResult(true);
            }

            // Stale index entry (e.g., out-of-order concurrent update): self-heal on read.
            tenantPathIndex.TryRemove(normalizedPhysicalPath, out _);
            return Task.FromResult(ExistsByPhysicalPathInDatabase(tenantId, normalizedPhysicalPath));
        }

        private bool ExistsByPhysicalPathInDatabase(string tenantId, string normalizedPhysicalPath)
        {
            long count;
            lock (GetDatabaseLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                count = conn.ExecuteScalar<long>(
                    @"SELECT COUNT(1)
                      FROM files
                      WHERE tenant_id = @tenantId
                        AND physical_path = @physicalPath
                        AND status IN (@completed, @deleteRequested, @deleteSucceeded, @permanentlyFailed, @deadLettered)
                      LIMIT 1;",
                    new
                    {
                        tenantId,
                        physicalPath = normalizedPhysicalPath,
                        completed = (int)FileProcessingStatus.Completed,
                        deleteRequested = (int)FileProcessingStatus.DeleteRequested,
                        deleteSucceeded = (int)FileProcessingStatus.DeleteSucceeded,
                        permanentlyFailed = (int)FileProcessingStatus.PermanentlyFailed,
                        deadLettered = (int)FileProcessingStatus.DeadLettered
                    });
            }

            return count > 0;
        }

        /// <summary>
        /// Gets a bounded batch of files in Processing status that timed out before the cutoff.
        /// </summary>
        public Task<IReadOnlyList<FileMetadata>> GetProcessingTimedOutAsync(
            string tenantId,
            DateTime cutoffUtc,
            int limit,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (limit <= 0)
                return Task.FromResult<IReadOnlyList<FileMetadata>>(Array.Empty<FileMetadata>());

            ct.ThrowIfCancellationRequested();
            var results = GetStatusBatchFromIndex(
                tenantId,
                cutoffUtc,
                limit,
                FileProcessingStatus.Processing,
                _processingByStartTime,
                _processingByStartTimeLocks,
                metadata => metadata.ProcessingStartTime);

            return Task.FromResult(results);
        }

        /// <summary>
        /// Gets a bounded batch of files in PermanentlyFailed status whose last failure is older than the cutoff.
        /// </summary>
        public Task<IReadOnlyList<FileMetadata>> GetPermanentlyFailedOlderThanAsync(
            string tenantId,
            DateTime cutoffUtc,
            int limit,
            CancellationToken ct = default)
        {
            return GetPermanentlyFailedOlderThanAsync(tenantId, cutoffUtc, limit, excludedFileKeys: null, ct);
        }

        /// <summary>
        /// Gets a bounded batch of files in PermanentlyFailed status whose last failure is older than the cutoff.
        /// Excluded keys are deferred to later iterations so maintenance scans can progress past blocked records.
        /// </summary>
        public Task<IReadOnlyList<FileMetadata>> GetPermanentlyFailedOlderThanAsync(
            string tenantId,
            DateTime cutoffUtc,
            int limit,
            ISet<string>? excludedFileKeys = null,
            CancellationToken ct = default)
        {
            return QueryByStatusTimestampFromDatabaseAsync(
                tenantId,
                FileProcessingStatus.PermanentlyFailed,
                "last_failed_at",
                cutoffUtc,
                limit,
                requireDeleteSucceededAtNull: false,
                excludedFileKeys,
                ct);
        }

        /// <summary>
        /// Gets a bounded batch of files in Completed status whose completion time is older than the cutoff.
        /// Excluded keys are deferred to later iterations so maintenance scans can progress past blocked records.
        /// </summary>
        public Task<IReadOnlyList<FileMetadata>> GetCompletedOlderThanAsync(
            string tenantId,
            DateTime cutoffUtc,
            int limit,
            ISet<string>? excludedFileKeys = null,
            CancellationToken ct = default)
        {
            return QueryByStatusTimestampFromDatabaseAsync(
                tenantId,
                FileProcessingStatus.Completed,
                "completed_at",
                cutoffUtc,
                limit,
                requireDeleteSucceededAtNull: true,
                excludedFileKeys,
                ct);
        }

        /// <summary>
        /// Gets a bounded batch of files in DeleteRequested status whose completion time is older than the cutoff.
        /// Excluded keys are deferred to later iterations so maintenance scans can progress past blocked records.
        /// </summary>
        public Task<IReadOnlyList<FileMetadata>> GetDeleteRequestedOlderThanAsync(
            string tenantId,
            DateTime cutoffUtc,
            int limit,
            ISet<string>? excludedFileKeys = null,
            CancellationToken ct = default)
        {
            return QueryByStatusTimestampFromDatabaseAsync(
                tenantId,
                FileProcessingStatus.DeleteRequested,
                "completed_at",
                cutoffUtc,
                limit,
                requireDeleteSucceededAtNull: true,
                excludedFileKeys,
                ct);
        }

        private Task<IReadOnlyList<FileMetadata>> QueryByStatusTimestampFromDatabaseAsync(
            string tenantId,
            FileProcessingStatus status,
            string timestampColumn,
            DateTime cutoffUtc,
            int limit,
            bool requireDeleteSucceededAtNull,
            ISet<string>? excludedFileKeys,
            CancellationToken ct)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (limit <= 0)
                return Task.FromResult<IReadOnlyList<FileMetadata>>(Array.Empty<FileMetadata>());

            ct.ThrowIfCancellationRequested();

            if (timestampColumn != "completed_at" && timestampColumn != "last_failed_at")
                throw new ArgumentOutOfRangeException(nameof(timestampColumn));

            var excluded = excludedFileKeys == null || excludedFileKeys.Count == 0
                ? Array.Empty<string>()
                : excludedFileKeys.ToArray();
            var deleteSucceededFilter = requireDeleteSucceededAtNull
                ? "  AND delete_succeeded_at IS NULL\r\n"
                : string.Empty;
            var excludedFilter = excluded.Length == 0
                ? string.Empty
                : "  AND file_key NOT IN @excluded\r\n";
            var sql = $@"
SELECT * FROM files
WHERE tenant_id = @tenantId
  AND status = @status
  AND {timestampColumn} IS NOT NULL
  AND {timestampColumn} < @cutoff
{deleteSucceededFilter}{excludedFilter}ORDER BY {timestampColumn} ASC, file_key ASC
LIMIT @limit;";

            List<FileMetadata> results;
            lock (GetDatabaseLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                var rows = conn.Query<FileMetadataRow>(
                    sql,
                    new
                    {
                        tenantId,
                        status = (int)status,
                        cutoff = cutoffUtc.ToString("O"),
                        limit,
                        excluded
                    },
                    buffered: true);
                results = rows.Select(row => row.ToFileMetadata()).ToList();
            }

            return Task.FromResult<IReadOnlyList<FileMetadata>>(results);
        }

        /// <summary>
        /// Gets all file metadata with a specific status.
        /// </summary>
        public Task<IEnumerable<FileMetadata>> GetByStatusAsync(FileProcessingStatus status, CancellationToken ct = default)
        {
            var results = new List<FileMetadata>();

            foreach (var tenantId in GetAllKnownTenantIds())
            {
                ct.ThrowIfCancellationRequested();
                lock (GetDatabaseLock(tenantId))
                {
                    var conn = GetDatabase(tenantId);
                    var rows = conn.Query<FileMetadataRow>(
                        @"SELECT * FROM files
                          WHERE status = @status
                          ORDER BY created_at ASC, file_key ASC;",
                        new { status = (int)status },
                        buffered: true);
                    results.AddRange(rows.Select(row => row.ToFileMetadata()));
                }
            }

            return Task.FromResult<IEnumerable<FileMetadata>>(results);
        }

        private void EnqueuePendingCandidate(FileMetadata metadata, bool refreshGeneration = true)
        {
            var generation = refreshGeneration
                ? IncrementPendingGeneration(metadata.TenantId, metadata.FileKey)
                : GetOrCreatePendingGeneration(metadata.TenantId, metadata.FileKey);
            var entry = new PendingQueueEntry(metadata.FileKey, generation);
            if (metadata.AvailableForProcessingAt.HasValue)
            {
                var availableAt = metadata.AvailableForProcessingAt.Value;
                if (availableAt > DateTime.UtcNow)
                {
                    EnqueueDelayed(metadata.TenantId, entry, availableAt);
                    return;
                }
            }

            var pendingQueue = _pendingKeys.GetOrAdd(metadata.TenantId, _ => new ConcurrentQueue<PendingQueueEntry>());
            pendingQueue.Enqueue(entry);
        }

        /// <inheritdoc/>
        public QueueProjectionWritePathStatistics GetWritePathStatisticsSnapshot()
        {
            return new QueueProjectionWritePathStatistics
            {
                ProjectedWriteCount = Interlocked.Read(ref _observedProjectionWriteCount),
                ValidationCount = Interlocked.Read(ref _observedProjectionValidationCount),
                ValidationTicks = Interlocked.Read(ref _observedProjectionValidationTicks),
                CacheAndIndexCount = Interlocked.Read(ref _observedProjectionCacheAndIndexCount),
                CacheAndIndexTicks = Interlocked.Read(ref _observedProjectionCacheAndIndexTicks),
                CacheMutationCount = Interlocked.Read(ref _observedProjectionCacheMutationCount),
                CacheMutationTicks = Interlocked.Read(ref _observedProjectionCacheMutationTicks),
                PhysicalPathIndexCount = Interlocked.Read(ref _observedProjectionPhysicalPathIndexCount),
                PhysicalPathIndexTicks = Interlocked.Read(ref _observedProjectionPhysicalPathIndexTicks),
                PendingQueueUpdateCount = Interlocked.Read(ref _observedProjectionPendingQueueUpdateCount),
                PendingQueueTicks = Interlocked.Read(ref _observedProjectionPendingQueueTicks),
                StatusIndexUpdateCount = Interlocked.Read(ref _observedProjectionStatusIndexUpdateCount),
                StatusIndexTicks = Interlocked.Read(ref _observedProjectionStatusIndexTicks),
                PersistenceEnqueueCount = Interlocked.Read(ref _observedProjectionPersistenceEnqueueCount),
                PersistenceEnqueueTicks = Interlocked.Read(ref _observedProjectionPersistenceEnqueueTicks)
            };
        }

        private static void RecordProjectionPhase(ref long count, ref long ticks, long elapsedTicks)
        {
            Interlocked.Increment(ref count);
            Interlocked.Add(ref ticks, elapsedTicks);
        }

        private long GetOrCreatePendingGeneration(string tenantId, string fileKey)
        {
            var generations = _pendingGenerations.GetOrAdd(
                tenantId,
                _ => new ConcurrentDictionary<string, long>(StringComparer.Ordinal));
            return generations.GetOrAdd(fileKey, 1);
        }

        private long IncrementPendingGeneration(string tenantId, string fileKey)
        {
            var generations = _pendingGenerations.GetOrAdd(
                tenantId,
                _ => new ConcurrentDictionary<string, long>(StringComparer.Ordinal));
            return generations.AddOrUpdate(fileKey, 1, (_, current) => current + 1);
        }

        private void InvalidatePendingGeneration(string tenantId, string fileKey)
        {
            if (_pendingGenerations.TryGetValue(tenantId, out var generations))
                generations.TryRemove(fileKey, out _);
        }

        private bool IsGenerationCurrent(string tenantId, PendingQueueEntry entry)
        {
            return _pendingGenerations.TryGetValue(tenantId, out var generations)
                && generations.TryGetValue(entry.FileKey, out var currentGeneration)
                && currentGeneration == entry.Generation;
        }

        private void RecordPendingDequeueStats(int attempts, int staleSkips)
        {
            if (attempts > 0)
                Interlocked.Add(ref _pendingDequeuedAttempts, attempts);
            if (staleSkips > 0)
                Interlocked.Add(ref _pendingDequeuedStaleSkips, staleSkips);
        }

        private void MaybeCompactPendingQueueForStaleRatio(
            string tenantId,
            ConcurrentDictionary<string, FileMetadata> cache,
            int staleSkips,
            int attempts)
        {
            if (attempts < StaleCompactionMinSamples || staleSkips <= 0)
                return;

            var staleRatio = staleSkips / (double)attempts;
            if (staleRatio < StaleCompactionRatioThreshold)
                return;

            CompactPendingQueueForTenant(tenantId, cache, force: true);

            if (Interlocked.Increment(ref _pendingStaleCompactionCounter) % 64 == 1)
            {
                _logger.LogInformation(
                    "Opportunistic pending queue compaction triggered for tenant {TenantId}: staleRatio={StaleRatio:P2}, staleSkips={StaleSkips}, attempts={Attempts}",
                    tenantId,
                    staleRatio,
                    staleSkips,
                    attempts);
            }
        }

        private void IndexPhysicalPathCandidate(
            string tenantId,
            string fileKey,
            FileMetadata? previous,
            FileMetadata current)
        {
            var normalizedCurrentPath = NormalizePhysicalPath(current.PhysicalPath);
            var normalizedPreviousPath = previous == null
                ? null
                : NormalizePhysicalPath(previous.PhysicalPath);

            var tenantPathIndex = _physicalPathIndex.GetOrAdd(
                tenantId,
                _ => new ConcurrentDictionary<string, string>(_pathComparer));

            if (normalizedPreviousPath != null
                && (normalizedCurrentPath == null || !_pathComparer.Equals(normalizedPreviousPath, normalizedCurrentPath))
                && tenantPathIndex.TryGetValue(normalizedPreviousPath, out var previousOwner)
                && string.Equals(previousOwner, fileKey, StringComparison.Ordinal))
            {
                tenantPathIndex.TryRemove(normalizedPreviousPath, out _);
            }

            if (normalizedCurrentPath != null)
            {
                tenantPathIndex[normalizedCurrentPath] = fileKey;
            }
        }

        private void RemovePhysicalPathCandidate(string tenantId, string fileKey, string? physicalPath)
        {
            if (physicalPath == null)
                return;

            var normalizedPath = NormalizePhysicalPath(physicalPath);
            if (normalizedPath == null)
                return;

            if (!_physicalPathIndex.TryGetValue(tenantId, out var tenantPathIndex))
                return;

            if (tenantPathIndex.TryGetValue(normalizedPath, out var existingFileKey)
                && string.Equals(existingFileKey, fileKey, StringComparison.Ordinal))
            {
                tenantPathIndex.TryRemove(normalizedPath, out _);
            }
        }

        private string? NormalizePhysicalPath(string? path)
        {
            if (string.IsNullOrWhiteSpace(path))
                return null;

            try
            {
                return _fileSystem.Path.GetFullPath(path!);
            }
            catch
            {
                return path;
            }
        }

        private void IndexStatusCandidate(FileMetadata? previous, FileMetadata current)
        {
            var statusChanged = previous == null || previous.Status != current.Status;
            if (current.Status == FileProcessingStatus.Processing && current.ProcessingStartTime.HasValue)
            {
                if (statusChanged || previous?.ProcessingStartTime != current.ProcessingStartTime)
                {
                    EnqueueStatusIndex(
                        _processingByStartTime,
                        _processingByStartTimeLocks,
                        current.TenantId,
                        current.FileKey,
                        current.ProcessingStartTime.Value,
                        current.CreatedAt);
                }
            }

            // Only the processing timeout scan reads a status index. Completed, DeleteRequested and
            // PermanentlyFailed scans are served by SQLite; maintaining heaps for them only cost CPU
            // and memory on every status transition.
        }

        private void EnqueueStatusIndex(
            ConcurrentDictionary<string, StatusTimestampIndex> indexMap,
            ConcurrentDictionary<string, object> lockMap,
            string tenantId,
            string fileKey,
            DateTime timestampUtc,
            DateTime createdAtUtc)
        {
            var index = indexMap.GetOrAdd(tenantId, _ => new StatusTimestampIndex());
            var indexLock = lockMap.GetOrAdd(tenantId, _ => new object());
            var sequence = Interlocked.Increment(ref _statusIndexSequence);
            lock (indexLock)
            {
                index.Enqueue(fileKey, timestampUtc, createdAtUtc, sequence);
            }
        }

        // Maximum number of stale index entries to discard in a single GetStatusBatchFromIndex call.
        // Bounds the work done per cleanup call when the index contains many stale entries
        // (e.g. files that were deleted between index insertion and cleanup scan).
        // Stale entries that are not processed this cycle will be retried on the next cleanup run.
        private const int MaxStatusIndexStaleSkipsPerCall = 500;
        private const int MaxStatusIndexCandidatesPerCall = 5_000;

        private IReadOnlyList<FileMetadata> GetStatusBatchFromIndex(
            string tenantId,
            DateTime cutoffUtc,
            int limit,
            FileProcessingStatus expectedStatus,
            ConcurrentDictionary<string, StatusTimestampIndex> indexMap,
            ConcurrentDictionary<string, object> lockMap,
            Func<FileMetadata, DateTime?> timestampSelector)
        {
            if (!indexMap.TryGetValue(tenantId, out var index) || index.Count == 0)
                return Array.Empty<FileMetadata>();

            var cache = GetCache(tenantId);
            var indexLock = lockMap.GetOrAdd(tenantId, _ => new object());
            var results = new List<FileMetadata>(limit);
            var restoreEntries = new List<StatusTimestampEntry>(limit);
            var selectedKeys = new HashSet<string>(StringComparer.Ordinal);
            var staleSkips = 0;
            var examined = 0;
            var maxCandidates = Math.Max(MaxStatusIndexCandidatesPerCall, limit + 64);

            // First lock section: dequeue candidates and validate them.
            // Valid entries (added to results) are collected in restoreEntries so they can be
            // re-enqueued for future cleanup cycles.  The re-enqueue is intentionally done in
            // a separate, shorter lock section below to reduce the time the lock is held.
            lock (indexLock)
            {
                while (results.Count < limit
                    && staleSkips < MaxStatusIndexStaleSkipsPerCall
                    && examined < maxCandidates
                    && index.TryPeek(out var peek))
                {
                    examined++;

                    if (peek.TimestampUtc >= cutoffUtc)
                        break;

                    if (!index.TryDequeue(out var candidate))
                        break;

                    if (!cache.TryGetValue(candidate.FileKey, out var metadata))
                    {
                        staleSkips++;
                        continue;
                    }

                    if (metadata.Status != expectedStatus)
                    {
                        staleSkips++;
                        continue;
                    }

                    var timestamp = timestampSelector(metadata);
                    if (!timestamp.HasValue)
                    {
                        staleSkips++;
                        continue;
                    }

                    if (timestamp.Value != candidate.TimestampUtc || timestamp.Value >= cutoffUtc)
                    {
                        staleSkips++;
                        continue;
                    }

                    if (!selectedKeys.Add(candidate.FileKey))
                    {
                        staleSkips++;
                        continue;
                    }

                    results.Add(metadata);
                    restoreEntries.Add(candidate);
                }
            }

            // Second lock section: re-enqueue selected entries so future cleanup cycles can
            // find them again.  Splitting into a separate lock acquisition lets other threads
            // (e.g. pending-file allocators) progress while we are not touching the heap.
            if (restoreEntries.Count > 0)
            {
                lock (indexLock)
                {
                    foreach (var entry in restoreEntries)
                    {
                        index.Enqueue(
                            entry.FileKey,
                            entry.TimestampUtc,
                            entry.CreatedAtUtc,
                            Interlocked.Increment(ref _statusIndexSequence));
                    }
                }
            }

            if (staleSkips > 0)
                Interlocked.Add(ref _statusIndexStaleSkips, staleSkips);

            return results;
        }

        // Maximum number of delayed items promoted to ready per allocation call.
        // Caps lock hold time when many delayed entries are due simultaneously.
        private const int MaxDelayedPromotions = 64;
        private const int MaxDelayedPromotionsBatch = 256;
        private const int MaxSinglePendingDequeues = 512;
        private const int StaleCompactionMinSamples = 32;
        private const double StaleCompactionRatioThreshold = 0.5;

        private void EnqueueDelayed(string tenantId, PendingQueueEntry entry, DateTime availableAtUtc)
        {
            var delayedQueue = _delayedQueues.GetOrAdd(tenantId, _ => new DelayedQueue());
            var delayedLock = _delayedQueueLocks.GetOrAdd(tenantId, _ => new object());
            var sequence = Interlocked.Increment(ref _delayedSequence);

            lock (delayedLock)
            {
                delayedQueue.Enqueue(entry.FileKey, entry.Generation, availableAtUtc, sequence);
            }
        }

        private void PromoteDelayedReady(
            string tenantId,
            DateTime nowUtc,
            ConcurrentQueue<PendingQueueEntry> readyQueue,
            int maxPromotions)
        {
            if (!_delayedQueues.TryGetValue(tenantId, out var delayedQueue))
                return;

            var delayedLock = _delayedQueueLocks.GetOrAdd(tenantId, _ => new object());
            var promoted = 0;

            lock (delayedLock)
            {
                while (promoted < maxPromotions && delayedQueue.TryDequeueReady(nowUtc, out var entry))
                {
                    readyQueue.Enqueue(entry);
                    promoted++;
                }
            }
        }

        /// <summary>
        /// Gets the next pending file for processing (atomic, O(1) amortized).
        /// Returns null if no files are currently available.
        /// Thread-safe: Uses per-tenant lock for atomic dequeue-and-mark.
        ///
        /// Uses a FIFO ConcurrentQueue. Stale entries (files no longer Pending in cache)
        /// are validated and discarded on dequeue. Delayed-retry files are held in a separate
        /// delayed queue and promoted to ready when they become due.
        /// </summary>
        public async Task<FileMetadata?> GetNextPendingFileAsync(string tenantId, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            ct.ThrowIfCancellationRequested();

            if (TryTakePrefetchedPending(tenantId, out var prefetched))
                return prefetched;

            // Fast-path: if no pending files, skip taking the tenant lock.
            if (_pendingFileCounts.TryGetValue(tenantId, out var pendingCount) && pendingCount <= 0)
            {
                var gate = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
                if (gate.Wait(0))
                {
                    gate.Release();
                    ct.ThrowIfCancellationRequested();
                    // Re-check prefetch buffer: a concurrent writer may have enqueued an entry
                    // between the pendingCount check above and the gate acquisition.
                    if (TryTakePrefetchedPending(tenantId, out prefetched))
                        return prefetched;
                    return null;
                }

                await gate.WaitAsync(ct);
                gate.Release();
                ct.ThrowIfCancellationRequested();

                if (TryTakePrefetchedPending(tenantId, out prefetched))
                    return prefetched;

                if (_pendingFileCounts.TryGetValue(tenantId, out pendingCount) && pendingCount <= 0)
                    return null;
            }

            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            ConcurrentDictionary<string, FileMetadata>? cacheRef = null;
            var lockContended = !tenantLock.Wait(0);
            if (lockContended)
                await tenantLock.WaitAsync(ct);

            var maxAllocations = lockContended ? PendingSingleAllocatorPrefetchCount : 1;
            var transitions = new List<(FileMetadata Previous, FileMetadata Updated, PersistenceOperation Operation)>(maxAllocations);
            var dequeuedAttempts = 0;
            var staleSkips = 0;
            FileMetadata? prefetchedInsideLock = null;
            try
            {
                ct.ThrowIfCancellationRequested();
                if (TryTakePrefetchedPending(tenantId, out var prefetchedUnderLock))
                {
                    prefetchedInsideLock = prefetchedUnderLock;
                }

                var cache = GetCache(tenantId);
                lock (GetCacheMutationLock(tenantId))
                {
                    cacheRef = cache;
                    var pendingQueue = _pendingKeys.GetOrAdd(tenantId, _ => new ConcurrentQueue<PendingQueueEntry>());
                    var now = DateTime.UtcNow;
                    PromoteDelayedReady(tenantId, now, pendingQueue, MaxDelayedPromotions);
                    pendingCount = _pendingFileCounts.TryGetValue(tenantId, out var currentPending) ? currentPending : 0;
                    var maxDequeues = Math.Min(Math.Max(pendingCount + 64, 64), MaxSinglePendingDequeues);
                    var targetAllocations = Math.Min(Math.Max(1, pendingCount), maxAllocations);

                    while (prefetchedInsideLock == null
                           && dequeuedAttempts++ < maxDequeues
                           && transitions.Count < targetAllocations
                           && pendingQueue.TryDequeue(out var entry))
                    {
                        if (!IsGenerationCurrent(tenantId, entry))
                        {
                            staleSkips++;
                            continue;
                        }

                        if (!cache.TryGetValue(entry.FileKey, out var candidate))
                        {
                            staleSkips++;
                            continue;
                        }

                        if (candidate.Status != FileProcessingStatus.Pending)
                        {
                            staleSkips++;
                            continue;
                        }

                        if (candidate.AvailableForProcessingAt.HasValue
                            && candidate.AvailableForProcessingAt.Value > now)
                        {
                            // Not ready yet - move back to delayed queue.
                            EnqueueDelayed(tenantId, entry, candidate.AvailableForProcessingAt.Value);
                            continue;
                        }

                        // Clone before mutating so concurrent lock-free readers always observe
                        // a fully-consistent object (Pending snapshot or Processing snapshot).
                        var updated = candidate.Clone();
                        updated.Status = FileProcessingStatus.Processing;
                        updated.ProcessingStartTime = now;
                        QueueProjectionMetadataState.ClearReleasedLease(updated);

                        cache[updated.FileKey] = updated;
                        _pendingFileCounts.AddOrUpdate(tenantId, 0, (_, c) => Math.Max(0, c - 1));
                        InvalidatePendingGeneration(tenantId, updated.FileKey);
                        IndexStatusCandidate(candidate, updated);
                        transitions.Add((candidate, updated, CreatePersistenceUpsert(updated)));
                    }

                    for (var i = 1; i < transitions.Count; i++)
                        EnqueuePrefetchedPending(tenantId, transitions[i].Updated);
                }
            }
            finally
            {
                tenantLock.Release();
            }

            // Non-critical follow-up work is intentionally done outside the tenant lock
            // to reduce contention among concurrent allocators for the same tenant.
            RecordPendingDequeueStats(dequeuedAttempts, staleSkips);
            if (cacheRef != null)
                MaybeCompactPendingQueueForStaleRatio(tenantId, cacheRef, staleSkips, dequeuedAttempts);

            if (prefetchedInsideLock != null)
                return prefetchedInsideLock;

            if (transitions.Count == 0)
                return null;

            var operations = new List<PersistenceOperation>(transitions.Count);
            for (var i = 0; i < transitions.Count; i++)
                operations.Add(transitions[i].Operation);

            await EnqueuePersistenceListAsync(operations).ConfigureAwait(false);

            var selected = transitions[0].Updated;
            _logger.LogDebug("Allocated file for processing: {FileKey}, Tenant: {TenantId}", selected.FileKey, tenantId);
            return selected;
        }
        /// <summary>
        /// Gets a batch of pending files for processing (atomic operation).
        /// Thread-safe: Uses the same per-tenant SemaphoreSlim as GetNextPendingFileAsync
        /// to ensure concurrent callers cannot receive the same files.
        /// </summary>
        public async Task<IEnumerable<FileMetadata>> GetNextPendingBatchAsync(
            string tenantId,
            int batchSize,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (batchSize <= 0)
                throw new ArgumentException("Batch size must be greater than zero", nameof(batchSize));

            ct.ThrowIfCancellationRequested();

            FileMetadata prefetched;
            var results = new List<FileMetadata>(batchSize);
            while (results.Count < batchSize && TryTakePrefetchedPending(tenantId, out prefetched))
                results.Add(prefetched);

            if (results.Count >= batchSize)
                return results;

            // Fast-path: if no pending files, skip taking the tenant lock.
            if (_pendingFileCounts.TryGetValue(tenantId, out var pendingCount) && pendingCount <= 0)
            {
                if (results.Count > 0)
                    return results;

                var gate = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
                if (!gate.Wait(0))
                {
                    await gate.WaitAsync(ct);
                    gate.Release();
                    ct.ThrowIfCancellationRequested();

                    while (results.Count < batchSize && TryTakePrefetchedPending(tenantId, out prefetched))
                        results.Add(prefetched);

                    if (results.Count >= batchSize)
                        return results;

                    if (results.Count > 0
                        && _pendingFileCounts.TryGetValue(tenantId, out pendingCount)
                        && pendingCount <= 0)
                        return results;
                }
                else
                {
                    gate.Release();
                    ct.ThrowIfCancellationRequested();
                }

                if (_pendingFileCounts.TryGetValue(tenantId, out pendingCount) && pendingCount <= 0)
                    return results;
            }

            // Get or create tenant-specific lock (shared with GetNextPendingFileAsync)
            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));

            ConcurrentDictionary<string, FileMetadata>? cacheRef = null;
            var transitions = new List<(FileMetadata Previous, FileMetadata Updated, PersistenceOperation Operation)>(batchSize);
            var dequeued = 0;
            var staleSkips = 0;

            // Acquire lock to ensure atomic dequeue-and-mark across concurrent callers
            if (results.Count > 0)
            {
                // Prefetched leases have already been claimed; never block or throw
                // cancellation while waiting for the lock, return the partial batch instead.
                if (!tenantLock.Wait(0))
                    return results;
            }
            else
            {
                await tenantLock.WaitAsync(ct);
            }
            try
            {
                if (results.Count == 0)
                    ct.ThrowIfCancellationRequested();
                while (results.Count < batchSize && TryTakePrefetchedPending(tenantId, out prefetched))
                    results.Add(prefetched);

                if (results.Count >= batchSize)
                    return results;

                var cache = GetCache(tenantId);
                lock (GetCacheMutationLock(tenantId))
                {
                    cacheRef = cache;
                    var pendingQueue = _pendingKeys.GetOrAdd(tenantId, _ => new ConcurrentQueue<PendingQueueEntry>());
                    var now = DateTime.UtcNow;
                    PromoteDelayedReady(tenantId, now, pendingQueue, MaxDelayedPromotionsBatch);

                    // Cap total dequeues to avoid an unbounded loop when many stale/delayed entries
                    // are present. Tie the cap to pendingCount and batchSize to bound lock hold time.
                    pendingCount = _pendingFileCounts.TryGetValue(tenantId, out var currentPending) ? currentPending : 0;
                    var targetBatchSize = batchSize - results.Count;
                    var maxDequeues = Math.Min(pendingCount + 64, targetBatchSize * 2 + 64);

                    while (transitions.Count < targetBatchSize
                           && dequeued++ < maxDequeues
                           && pendingQueue.TryDequeue(out var entry))
                    {
                        if (!IsGenerationCurrent(tenantId, entry))
                        {
                            staleSkips++;
                            continue;
                        }

                        if (!cache.TryGetValue(entry.FileKey, out var candidate))
                        {
                            staleSkips++;
                            continue;
                        }

                        if (candidate.Status != FileProcessingStatus.Pending)
                        {
                            staleSkips++;
                            continue;
                        }

                        if (candidate.AvailableForProcessingAt.HasValue
                            && candidate.AvailableForProcessingAt.Value > now)
                        {
                            // Not ready yet - move back to delayed queue.
                            EnqueueDelayed(tenantId, entry, candidate.AvailableForProcessingAt.Value);
                            continue;
                        }

                        // Clone before mutating - same rationale as GetNextPendingFileAsync.
                        var updated = candidate.Clone();
                        updated.Status = FileProcessingStatus.Processing;
                        updated.ProcessingStartTime = now;
                        QueueProjectionMetadataState.ClearReleasedLease(updated);

                        cache[updated.FileKey] = updated;
                        _pendingFileCounts.AddOrUpdate(tenantId, 0, (_, c) => Math.Max(0, c - 1));
                        InvalidatePendingGeneration(tenantId, updated.FileKey);
                        IndexStatusCandidate(candidate, updated);
                        transitions.Add((candidate, updated, CreatePersistenceUpsert(updated)));
                    }
                }
            }
            finally
            {
                tenantLock.Release();
            }

            // Non-critical follow-up work is intentionally done outside the tenant lock
            // to reduce contention among concurrent allocators for the same tenant.
            var operations = new List<PersistenceOperation>(transitions.Count);
            for (var i = 0; i < transitions.Count; i++)
                operations.Add(transitions[i].Operation);

            await EnqueuePersistenceListAsync(operations).ConfigureAwait(false);
            for (var i = 0; i < transitions.Count; i++)
                results.Add(transitions[i].Updated);

            RecordPendingDequeueStats(dequeued, staleSkips);
            if (cacheRef != null)
                MaybeCompactPendingQueueForStaleRatio(tenantId, cacheRef, staleSkips, dequeued);

            _logger.LogDebug("Allocated {Count} files for processing, Tenant: {TenantId}", results.Count, tenantId);
            return results;
        }

        private bool TryTakePrefetchedPending(string tenantId, out FileMetadata metadata)
        {
            metadata = null!;
            if (!_prefetchedPendingByTenant.TryGetValue(tenantId, out var queue))
                return false;

            if (queue.IsEmpty)
                return false;

            var cache = GetCache(tenantId);
            while (queue.TryDequeue(out var item))
            {
                if (cache.TryGetValue(item.FileKey, out var current)
                    && current.Status == FileProcessingStatus.Processing
                    && current.ProcessingStartTime.HasValue
                    && item.ProcessingStartTime.HasValue
                    && current.ProcessingStartTime.Value == item.ProcessingStartTime.Value)
                {
                    metadata = current;
                    return true;
                }
            }

            return false;
        }

        private void EnqueuePrefetchedPending(string tenantId, FileMetadata metadata)
        {
            var queue = _prefetchedPendingByTenant.GetOrAdd(
                tenantId,
                _ => new ConcurrentQueue<FileMetadata>());
            queue.Enqueue(metadata);
        }
        /// <summary>
        /// Finds file metadata by fileKey using a global O(1) index.
        /// Falls back to a tenant scan only to self-heal stale index entries.
        /// </summary>
        public Task<FileMetadata?> GetByFileKeyAsync(string fileKey, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            if (TryResolveTenantIdByFileKey(fileKey, out var tenantId)
                && _activeFiles.TryGetValue(tenantId, out var indexedTenantFiles)
                && indexedTenantFiles.TryGetValue(fileKey, out var indexedMetadata))
            {
                return Task.FromResult<FileMetadata?>(indexedMetadata.Clone());
            }

            foreach (var knownTenantId in GetAllKnownTenantIds())
            {
                ct.ThrowIfCancellationRequested();
                var metadata = TryGetFromDatabase(knownTenantId, fileKey);
                if (metadata == null)
                    continue;

                _fileKeyTenantIndex[fileKey] = knownTenantId;
                return Task.FromResult<FileMetadata?>(metadata.Clone());
            }

            return Task.FromResult<FileMetadata?>(null);
        }

        internal bool TryResolveTenantIdByFileKey(string fileKey, [NotNullWhen(true)] out string? tenantId)
        {
            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            if (_fileKeyTenantIndex.TryGetValue(fileKey, out var indexedTenantId)
                && indexedTenantId != null
                && _activeFiles.TryGetValue(indexedTenantId, out var indexedTenantFiles)
                && indexedTenantFiles.ContainsKey(fileKey))
            {
                tenantId = indexedTenantId;
                return true;
            }

            // Fallback: recover from stale/missing index entries (rare, e.g. after crash recovery).
            foreach (var tenantEntry in _activeFiles)
            {
                if (!tenantEntry.Value.ContainsKey(fileKey))
                    continue;

                tenantId = tenantEntry.Key;
                _fileKeyTenantIndex[fileKey] = tenantId;
                return true;
            }

            _fileKeyTenantIndex.TryRemove(fileKey, out _);
            tenantId = null;
            return false;
        }

        /// <summary>
        /// Gets all file metadata across tenants, including cold rows stored only in SQLite.
        /// </summary>
        /// <remarks>
        /// This walks every known tenant and drains its pending write-behind queue, so it is an
        /// O(total rows) maintenance operation. Prefer <see cref="GetByTenantAsync(string, int, int, CancellationToken)"/>
        /// for request paths.
        /// </remarks>
        public async Task<IEnumerable<FileMetadata>> GetAllAsync(CancellationToken ct = default)
        {
            var tenantIds = await GetAllTenantIdsAsync(ct).ConfigureAwait(false);
            var results = new List<FileMetadata>();

            foreach (var tenantId in tenantIds)
            {
                ct.ThrowIfCancellationRequested();
                results.AddRange(await GetByTenantAsync(tenantId, ct).ConfigureAwait(false));
            }

            return results;
        }

        /// <summary>
        /// Optimizes (rebuilds) a specific tenant's metadata database to reclaim space.
        /// Serializes database access and connection initialization for this tenant during optimization.
        /// In-memory operations that do not access the connection can continue.
        /// WARNING: This is a heavy operation. Should be called during maintenance windows.
        /// </summary>
        /// <param name="tenantId">The tenant ID whose database should be optimized.</param>
        /// <param name="ct">Cancellation token.</param>
        /// <returns>Tuple of (size before, size after) in bytes.</returns>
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
                lock (GetDatabaseLock(tenantId))
                {
                    // Step 1: evict the cached connection so GetDatabase rebuilds it afterwards.
                    _databases.TryRemove(tenantId, out var lazyConn);
                    if (lazyConn != null && lazyConn.IsValueCreated)
                    {
                        try { lazyConn.Value?.Dispose(); }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Error closing metadata connection before VACUUM for tenant {TenantId}", tenantId);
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

                _logger.LogDebug("SQLite VACUUM completed for tenant {TenantId}: {Before} -> {After} bytes", tenantId, sizeBefore, sizeAfter);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to optimize SQLite database for tenant {TenantId}", tenantId);
            }

            return Task.FromResult((sizeBefore, sizeAfter));
        }

        /// <summary>
        /// Gets all tenant IDs that have metadata databases.
        /// </summary>
        public async Task<IEnumerable<string>> GetAllTenantIdsAsync(CancellationToken ct = default)
        {
            // Include in-memory tenants first so cleanup can process recent writes that have not
            // been flushed to disk yet by the write-behind persistence loop.
            var tenantIds = GetAllKnownTenantIds();

            return tenantIds;
        }

        private HashSet<string> GetAllKnownTenantIds()
        {
            var tenantIds = new HashSet<string>(_activeFiles.Keys, StringComparer.Ordinal);
            foreach (var tenantId in GetTenantDirectoryIdsSnapshot())
            {
                if (!string.IsNullOrWhiteSpace(tenantId))
                    tenantIds.Add(tenantId);
            }

            return tenantIds;
        }

        private string[] GetTenantDirectoryIdsSnapshot()
        {
            if (!_fileSystem.Directory.Exists(_metadataDirectory))
                return Array.Empty<string>();

            var now = Stopwatch.GetTimestamp();
            var lastRefresh = Interlocked.Read(ref _cachedTenantDirectoryIdsTicks);
            if (lastRefresh != 0 && (now - lastRefresh) < TenantDirectoryCacheTicks)
                return _cachedTenantDirectoryIds;

            var tenantDirs = _fileSystem.Directory.GetDirectories(_metadataDirectory);
            var tenantIds = tenantDirs
                .Select(dir => _fileSystem.Path.GetFileName(dir))
                .Where(tid => !string.IsNullOrWhiteSpace(tid))
                .ToArray()!;

            _cachedTenantDirectoryIds = tenantIds;
            Interlocked.Exchange(ref _cachedTenantDirectoryIdsTicks, now);
            return tenantIds;
        }

        private void RemoveTenantFromGlobalIndex(ConcurrentDictionary<string, FileMetadata> tenantCache)
        {
            foreach (var fileKey in tenantCache.Keys)
                _fileKeyTenantIndex.TryRemove(fileKey, out _);
        }

        /// <summary>
        /// Checks whether an exception indicates database corruption that requires a rebuild.
        /// Only SQLITE_CORRUPT (11) and SQLITE_NOTADB (26) qualify; transient I/O failures are
        /// retried by <see cref="ExecuteBatchWithTransientRetryNoLock"/> instead of deleting data.
        /// </summary>
        private static bool IsRecoverableDatabaseException(Exception ex)
        {
            return SqliteFailureClassifier.IsCorruption(ex);
        }

        /// <summary>
        /// Checks whether an exception indicates a transient SQLite failure (busy, locked, or I/O).
        /// </summary>
        private static bool IsTransientDatabaseException(Exception ex)
        {
            return SqliteFailureClassifier.IsTransient(ex);
        }

        private const int TransientRetryAttempts = 3;

        /// <summary>
        /// Opens and initializes a tenant database, retrying transient I/O failures before giving up.
        /// The retry is bounded and delayed so that a backup agent or network blip does not fail a write
        /// permanently, while a genuinely unavailable device still surfaces its error.
        /// </summary>
        private SqliteConnection OpenWithTransientRetry(string dbPath, string tenantId)
        {
            return SqliteTenantDatabase.OpenWithTransientRetry(
                _logger,
                "metadata database",
                tenantId,
                () => OpenAndInitializeConnection(dbPath));
        }

        /// <summary>
        /// Retries a failed metadata batch after a transient SQLite failure. The connection is reopened
        /// because an I/O failure can leave it unusable; corruption never reaches this path.
        /// </summary>
        private void ExecuteBatchWithTransientRetryNoLock(string tenantId, IReadOnlyList<PersistenceOperation> ops, Exception firstFailure)
        {
            var failure = firstFailure;
            for (var attempt = 1; attempt < TransientRetryAttempts; attempt++)
            {
                _logger.LogWarning(
                    failure,
                    "Transient SQLite failure persisting metadata batch for tenant {TenantId} (retry {Attempt}/{MaxAttempts}).",
                    tenantId,
                    attempt,
                    TransientRetryAttempts);

                Thread.Sleep(100 * attempt);
                ReopenDatabaseConnectionNoLock(tenantId);

                try
                {
                    ExecuteBatchCoreWithConnectionRecoveryNoLock(tenantId, ops);
                    return;
                }
                catch (Exception retryFailure) when (IsTransientDatabaseException(retryFailure))
                {
                    failure = retryFailure;
                }
            }

            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
        }

        private static bool IsReadonlyDatabaseException(SqliteException ex)
        {
            return ex.SqliteErrorCode == 8;
        }

        /// <summary>
        /// Backs up and deletes the corrupted database file WITHOUT acquiring the tenant lock.
        /// Must only be called from within the Lazy factory (GetDatabase) where acquiring the
        /// tenant lock would risk a deadlock with threads that hold the lock while waiting for
        /// the Lazy to complete.
        /// </summary>
        /// <returns>Backup file path, or null if no database file existed.</returns>
        private string? RebuildDatabaseFileNoLock(string tenantId)
        {
            var dbPath = GetDatabasePath(tenantId);

            if (!_fileSystem.File.Exists(dbPath))
            {
                _logger.LogInformation("No database file to rebuild for tenant {TenantId}", tenantId);
                return null;
            }

            // GetDatabase already holds the tenant's database monitor before entering
            // the Lazy factory. Maintenance cannot evict or close this connection while
            // initialization is running. Do not acquire the tenant semaphore here:
            // callers can hold it while waiting for GetDatabase.
            {
                if (_activeFiles.TryRemove(tenantId, out var staleTenantCache))
                    RemoveTenantFromGlobalIndex(staleTenantCache);
                _physicalPathIndex.TryRemove(tenantId, out _);
                _pendingKeys.TryRemove(tenantId, out _);
                _pendingGenerations.TryRemove(tenantId, out _);
                _prefetchedPendingByTenant.TryRemove(tenantId, out _);
                _pendingFileCounts.TryRemove(tenantId, out _);
                _delayedQueues.TryRemove(tenantId, out _);
                _delayedQueueLocks.TryRemove(tenantId, out _);
                _processingByStartTime.TryRemove(tenantId, out _);
                _processingByStartTimeLocks.TryRemove(tenantId, out _);

                return SqliteTenantDatabase.BackupAndDeleteCorrupted(
                    _fileSystem,
                    _logger,
                    dbPath,
                    "metadata database");
            }
        }

        /// <summary>
        /// A scoped handle returned by <see cref="BeginDatabaseRebuildAsync"/> that holds
        /// the exclusive tenant lock for the duration of a database rebuild operation.
        /// Disposing this handle releases the lock and unblocks all pending operations
        /// for the tenant. Use with a <c>using</c> declaration to guarantee release.
        /// </summary>
        public sealed class DatabaseRebuildLockHandle : IDisposable
        {
            private readonly MetadataRepository _owner;
            private readonly string _tenantId;
            private int _disposed;

            /// <summary>Path to the backup of the corrupted database, or null if no database existed.</summary>
            public string? BackupPath { get; }

            internal DatabaseRebuildLockHandle(MetadataRepository owner, string tenantId, string? backupPath)
            {
                _owner = owner;
                _tenantId = tenantId;
                BackupPath = backupPath;
            }

            /// <summary>
            /// Releases the exclusive tenant lock, unblocking all pending operations.
            /// Safe to call multiple times (idempotent).
            /// </summary>
            public void Dispose()
            {
                if (System.Threading.Interlocked.Exchange(ref _disposed, 1) == 0)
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
        public async Task<DatabaseRebuildLockHandle> BeginDatabaseRebuildAsync(string tenantId, CancellationToken ct = default)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));

            var dbPath = GetDatabasePath(tenantId);

            // Get or create tenant lock (same lock used for all operations)
            var tenantLock = _tenantLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));

            // Acquire exclusive lock - this will block all operations for this tenant.
            // The lock is released when the caller disposes the returned handle.
            await tenantLock.WaitAsync(ct);

            try
            {
                ct.ThrowIfCancellationRequested();
                // If database doesn't exist, nothing to backup. Return a handle with null BackupPath;
                // the lock is still held so the caller can safely create a fresh database.
                if (!_fileSystem.File.Exists(dbPath))
                {
                    _logger.LogInformation("No database file to rebuild for tenant {TenantId}", tenantId);
                    return new DatabaseRebuildLockHandle(this, tenantId, backupPath: null);
                }

                _logger.LogWarning("Beginning database rebuild for tenant {TenantId}. All operations will be BLOCKED.", tenantId);

                string backupPath;
                lock (GetDatabaseLock(tenantId))
                {
                    // Step 1: Remove from cache FIRST so no other thread can acquire the disposed instance.
                    _databases.TryRemove(tenantId, out var lazyConn);

                    // Step 2: Dispose the removed connection (safe: it's no longer reachable via cache).
                    if (lazyConn != null && lazyConn.IsValueCreated)
                    {
                        try
                        {
                            lazyConn.Value?.Dispose();
                            _logger.LogDebug("Disposed SQLite connection for rebuild: {TenantId}", tenantId);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Error disposing SQLite connection for tenant {TenantId}", tenantId);
                        }
                    }

                    // Step 3: Clear in-memory cache and pending index
                    _hydratedTenants.TryRemove(tenantId, out _);
                    _startupMutatedKeys.TryRemove(tenantId, out _);
                    if (_activeFiles.TryRemove(tenantId, out var staleTenantCache))
                        RemoveTenantFromGlobalIndex(staleTenantCache);
                    _physicalPathIndex.TryRemove(tenantId, out _);
                    _pendingKeys.TryRemove(tenantId, out _);
                    _pendingGenerations.TryRemove(tenantId, out _);
                    _prefetchedPendingByTenant.TryRemove(tenantId, out _);
                    _pendingFileCounts.TryRemove(tenantId, out _);
                    _delayedQueues.TryRemove(tenantId, out _);
                    _delayedQueueLocks.TryRemove(tenantId, out _);
                    _processingByStartTime.TryRemove(tenantId, out _);
                    _processingByStartTimeLocks.TryRemove(tenantId, out _);

                    // Step 4: Back up and delete the corrupted database, including WAL/SHM sidecars.
                    backupPath = SqliteTenantDatabase.BackupAndDeleteCorrupted(
                        _fileSystem,
                        _logger,
                        dbPath,
                        "metadata database")!;
                }

                return new DatabaseRebuildLockHandle(this, tenantId, backupPath);
            }
            catch
            {
                // If anything fails, release the lock immediately before propagating the exception.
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
                tenantLock.Release();
                _logger.LogInformation("Database rebuild completed for tenant {TenantId}. Operations unblocked.", tenantId);
            }
        }

        // Maximum number of operations allowed in the persistence queue.
        // If SQLite is unavailable for an extended period, the queue may fill up. When near or
        // at capacity, operations are coalesced by file key so only the latest state is retained.
        private const int DefaultMaxPersistenceQueueSize = 100_000;
        private const int DefaultDrainBatchSize = 2_000;
        private const int DefaultPersistenceQueueSoftMergeThresholdPercent = 90;
        private const int DefaultStartupLoadBatchSize = 2_000;
        private const int DefaultShutdownDrainTimeoutSeconds = 30;
        private const int DefaultPersistenceIntervalSeconds = 2;
        private const int PendingSingleAllocatorPrefetchCount = 4;

        // Compact pending queues every N drain cycles to reclaim memory from stale entries.
        // At ~one drain-cycle per 5 s, 20 cycles ~= every ~100 seconds.
        // A shorter interval limits queue bloat when files are retried frequently,
        // reducing the window in which a retried file is delayed from being re-allocated.
        private const int CompactionIntervalCycles = 20;

        private PersistenceOperation CreatePersistenceUpsert(FileMetadata metadata)
        {
            lock (_persistenceOrderLock)
            {
                var operation = new PersistenceOperation(metadata.Clone(), ++_persistenceOperationSequence);
                RegisterPersistenceOperation(operation);
                return operation;
            }
        }

        private PersistenceOperation CreatePersistenceDelete(string tenantId, string fileKey)
        {
            lock (_persistenceOrderLock)
            {
                var operation = new PersistenceOperation(tenantId, fileKey, ++_persistenceOperationSequence);
                RegisterPersistenceOperation(operation);
                return operation;
            }
        }

        private void RegisterPersistenceOperation(PersistenceOperation operation)
        {
            var key = (operation.TenantId, operation.FileKey);
            if (!_persistenceOrder.TryGetValue(key, out var state))
                _persistenceOrder[key] = state = new PersistenceOrderState();
            state.Outstanding.Add(operation.Sequence);
        }

        private bool HasNewerCommittedOperation(PersistenceOperation operation)
        {
            lock (_persistenceOrderLock)
            {
                if (_persistenceOrder.TryGetValue((operation.TenantId, operation.FileKey), out var state)
                    && state.CommittedSequence > operation.Sequence)
                {
                    return true;
                }

                return _persistenceCommittedWatermarks.TryGetValue(
                        GetPersistenceWatermarkKey(operation.TenantId, operation.FileKey),
                        out var watermark)
                    && watermark > operation.Sequence;
            }
        }

        private bool HasNewerPersistenceOperation(PersistenceOperation operation)
        {
            lock (_persistenceOrderLock)
            {
                if (_persistenceOrder.TryGetValue((operation.TenantId, operation.FileKey), out var state)
                    && (state.CommittedSequence > operation.Sequence
                        || state.Outstanding.Any(sequence => sequence > operation.Sequence)))
                {
                    return true;
                }

                return _persistenceCommittedWatermarks.TryGetValue(
                        GetPersistenceWatermarkKey(operation.TenantId, operation.FileKey),
                        out var watermark)
                    && watermark > operation.Sequence;
            }
        }

        private bool IsOutstandingPersistenceOperation(PersistenceOperation operation)
        {
            lock (_persistenceOrderLock)
                return _persistenceOrder.TryGetValue((operation.TenantId, operation.FileKey), out var state)
                    && state.Outstanding.Contains(operation.Sequence);
        }

        private void SettlePersistenceOperation(PersistenceOperation operation, bool committed)
        {
            lock (_persistenceOrderLock)
            {
                if (committed)
                    RecordPersistenceCommittedWatermarkLocked(operation);

                var key = (operation.TenantId, operation.FileKey);
                if (!_persistenceOrder.TryGetValue(key, out var state))
                    return;
                if (committed)
                    state.CommittedSequence = Math.Max(state.CommittedSequence, operation.Sequence);
                state.Outstanding.Remove(operation.Sequence);
                // Keep the watermark until every older operation has drained or been discarded.
                if (state.Outstanding.Count == 0)
                    _persistenceOrder.Remove(key);
            }
        }

        private bool HasOtherOutstandingPersistenceOperation(PersistenceOperation operation)
        {
            lock (_persistenceOrderLock)
            {
                if (!_persistenceOrder.TryGetValue((operation.TenantId, operation.FileKey), out var state))
                    return false;

                foreach (var sequence in state.Outstanding)
                {
                    if (sequence != operation.Sequence)
                        return true;
                }

                return false;
            }
        }

        private static string GetPersistenceWatermarkKey(string tenantId, string fileKey) =>
            $"{tenantId}\u001F{fileKey}";

        private void RecordPersistenceCommittedWatermarkLocked(PersistenceOperation operation)
        {
            var key = GetPersistenceWatermarkKey(operation.TenantId, operation.FileKey);
            if (_persistenceCommittedWatermarks.TryGetValue(key, out var existing))
            {
                if (operation.Sequence > existing)
                    _persistenceCommittedWatermarks[key] = operation.Sequence;
                return;
            }

            _persistenceCommittedWatermarks[key] = operation.Sequence;
            _persistenceCommittedWatermarkOrder.Enqueue(key);
            while (_persistenceCommittedWatermarks.Count > _persistenceWatermarkRetentionLimit
                && _persistenceCommittedWatermarkOrder.Count > 0)
            {
                var evictedKey = _persistenceCommittedWatermarkOrder.Dequeue();
                _persistenceCommittedWatermarks.Remove(evictedKey);
            }
        }

        private TenantPersistenceQueue GetTenantPersistenceQueue(string tenantId)
        {
            return _persistenceTenants.GetOrAdd(
                tenantId,
                id => new TenantPersistenceQueue(id));
        }

        private void PublishTenantRotation(TenantPersistenceQueue state)
        {
            if (state.InRotation == 0)
                return;

            _persistenceRotation.Enqueue(state);
            Interlocked.Increment(ref _persistenceRotationCount);
        }

        private void EnqueueTenantInRotationLocked(TenantPersistenceQueue state)
        {
            if (state.InRotation == 0)
            {
                state.InRotation = 1;
                _persistenceRotation.Enqueue(state);
                Interlocked.Increment(ref _persistenceRotationCount);
            }
        }

        private async Task WaitForPersistenceAdmissionAsync(
            string tenantId,
            string fileKey,
            CancellationToken ct)
        {
            while (true)
            {
                TaskCompletionSource<bool> capacitySignal;
                lock (_persistenceCapacityLock)
                    capacitySignal = _persistenceCapacitySignal;

                if (_disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));

                ct.ThrowIfCancellationRequested();

                if (!_enableBackgroundPersistence)
                    return;

                if (Volatile.Read(ref _coalescedDepth) < _maxPersistenceQueueSize)
                    return;

                if (_persistenceTenants.TryGetValue(tenantId, out var state)
                    && IsKeyInCoalescedQueue(state, fileKey))
                {
                    return;
                }

                if (HasOutstandingPersistenceForKey(tenantId, fileKey))
                    return;

                await WaitForPersistenceCapacityAsync(capacitySignal, ct).ConfigureAwait(false);
            }
        }

        private async Task EnqueuePersistenceAsync(PersistenceOperation op)
        {
            try
            {
                // Used by unit tests to avoid orphaned background workers.
                // When disabled, persist inline and skip queueing/task signaling.
                if (!_enableBackgroundPersistence)
                {
                    _ = ExecuteBatch(op.TenantId, new List<PersistenceOperation> { op });
                    return;
                }

                while (true)
                {
                    TaskCompletionSource<bool> capacitySignal;
                    lock (_persistenceCapacityLock)
                        capacitySignal = _persistenceCapacitySignal;

                    if (_disposed)
                        throw new ObjectDisposedException(nameof(MetadataRepository));

                    var state = GetTenantPersistenceQueue(op.TenantId);
                    var coalescedAtCapacity = Volatile.Read(ref _coalescedDepth) >= _maxPersistenceQueueSize;
                    if (coalescedAtCapacity
                        && !IsKeyInCoalescedQueue(state, op.FileKey)
                        && !HasOtherOutstandingPersistenceOperation(op))
                    {
                        await WaitForPersistenceCapacityAsync(capacitySignal, CancellationToken.None).ConfigureAwait(false);
                        continue;
                    }

                    var queueDepth = Volatile.Read(ref _persistenceChannelDepth);
                    if (queueDepth >= _persistenceQueueSoftMergeThreshold
                        && IsKeyInCoalescedQueue(state, op.FileKey))
                    {
                        var nearCapacityOutcome = CoalescePersistenceOperation(op, queueDepth, "near_capacity");
                        if (nearCapacityOutcome != PersistenceCoalesceOutcome.NoCapacity)
                            return;
                    }

                    if (TryWritePersistenceOperation(op))
                        return;

                    var outcome = CoalescePersistenceOperation(
                        op,
                        Volatile.Read(ref _persistenceChannelDepth),
                        "queue_full");
                    if (outcome != PersistenceCoalesceOutcome.NoCapacity)
                        return;

                    await WaitForPersistenceCapacityAsync(capacitySignal, CancellationToken.None).ConfigureAwait(false);
                }
            }
            catch
            {
                // The operation was never admitted to a persistence queue; release ordering
                // tracking so a cancelled/disposed waiter cannot leak an outstanding entry.
                SettlePersistenceOperation(op, committed: false);
                throw;
            }
        }

        private async Task EnqueuePersistenceListAsync(IReadOnlyList<PersistenceOperation> operations)
        {
            for (var i = 0; i < operations.Count; i++)
            {
                try
                {
                    await EnqueuePersistenceAsync(operations[i]).ConfigureAwait(false);
                }
                catch
                {
                    for (var remaining = i + 1; remaining < operations.Count; remaining++)
                        SettlePersistenceOperation(operations[remaining], committed: false);
                    throw;
                }
            }
        }

        private bool IsKeyInCoalescedQueue(TenantPersistenceQueue state, string fileKey)
        {
            lock (state.QueueLock)
                return state.Coalesced.ContainsKey(fileKey);
        }

        private bool HasOutstandingPersistenceForKey(string tenantId, string fileKey)
        {
            lock (_persistenceOrderLock)
            {
                return _persistenceOrder.TryGetValue((tenantId, fileKey), out var state)
                    && state.Outstanding.Count > 0;
            }
        }

        private async Task WaitForPersistenceCapacityAsync(
            TaskCompletionSource<bool> signal,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();

            var waitTask = signal.Task;

            if (waitTask.IsCompleted)
                return;

            if (!ct.CanBeCanceled)
            {
                await waitTask.ConfigureAwait(false);
                return;
            }

            var cancelSignal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using (ct.Register(() => cancelSignal.TrySetResult(true)))
            {
                var completed = await Task.WhenAny(waitTask, cancelSignal.Task).ConfigureAwait(false);
                if (completed != waitTask)
                    ct.ThrowIfCancellationRequested();
                else
                    await waitTask.ConfigureAwait(false);
            }
        }

        private void SignalPersistenceCapacityChanged()
        {
            TaskCompletionSource<bool> signal;
            lock (_persistenceCapacityLock)
            {
                signal = _persistenceCapacitySignal;
                _persistenceCapacitySignal =
                    new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            signal.TrySetResult(true);
        }

        private void TrySignalPersistenceWork()
        {
            _persistenceWakeWriter.TryWrite(0);
        }

        private bool TryReserveChannelSlot()
        {
            while (true)
            {
                var depth = Volatile.Read(ref _persistenceChannelDepth);
                if (depth >= _maxPersistenceQueueSize)
                    return false;

                if (Interlocked.CompareExchange(ref _persistenceChannelDepth, depth + 1, depth) == depth)
                {
                    UpdatePeakPersistenceDepth(depth + 1);
                    return true;
                }
            }
        }

        private bool TryReserveCoalescedSlot()
        {
            while (true)
            {
                var depth = Volatile.Read(ref _coalescedDepth);
                if (depth >= _maxPersistenceQueueSize)
                    return false;

                if (Interlocked.CompareExchange(ref _coalescedDepth, depth + 1, depth) == depth)
                    return true;
            }
        }

        private void ReleaseCoalescedSlots(int count)
        {
            if (count <= 0)
                return;

            var remaining = Interlocked.Add(ref _coalescedDepth, -count);
            if (remaining < 0)
                Interlocked.Add(ref _coalescedDepth, -remaining);
            SignalPersistenceCapacityChanged();
        }

        private bool TryWritePersistenceOperation(PersistenceOperation op)
        {
            if (_disposed)
                return false;

            if (!TryReserveChannelSlot())
                return false;

            var state = GetTenantPersistenceQueue(op.TenantId);
            lock (state.QueueLock)
            {
                state.Queued.Enqueue(op);
                EnqueueTenantInRotationLocked(state);
            }

            TrySignalPersistenceWork();
            return true;
        }

        private void UpdatePeakPersistenceDepth(int currentDepth)
        {
            while (true)
            {
                var observedPeak = Volatile.Read(ref _persistenceChannelPeakDepth);
                if (observedPeak >= currentDepth)
                    return;

                if (Interlocked.CompareExchange(ref _persistenceChannelPeakDepth, currentDepth, observedPeak) == observedPeak)
                    return;
            }
        }

        private PersistenceCoalesceOutcome TryCoalescePersistenceOperation(
            TenantPersistenceQueue state,
            PersistenceOperation op,
            bool enforceCapacity,
            bool signalWake = true,
            bool slotAlreadyReserved = false)
        {
            var changed = false;
            PersistenceCoalesceOutcome outcome;
            lock (state.QueueLock)
            {
                if (state.Coalesced.TryGetValue(op.FileKey, out var existing))
                {
                    if (existing.Sequence >= op.Sequence)
                    {
                        SettlePersistenceOperation(op, committed: false);
                        outcome = PersistenceCoalesceOutcome.Superseded;
                    }
                    else
                    {
                        state.Coalesced[op.FileKey] = op;
                        SettlePersistenceOperation(existing, committed: false);
                        EnqueueTenantInRotationLocked(state);
                        changed = true;
                        outcome = PersistenceCoalesceOutcome.Replaced;
                    }
                }
                else
                {
                    if (enforceCapacity && !TryReserveCoalescedSlot())
                        return PersistenceCoalesceOutcome.NoCapacity;

                    if (!enforceCapacity && !slotAlreadyReserved)
                        Interlocked.Increment(ref _coalescedDepth);

                    state.Coalesced[op.FileKey] = op;
                    EnqueueTenantInRotationLocked(state);
                    changed = true;
                    outcome = PersistenceCoalesceOutcome.Added;
                }
            }

            if (changed && signalWake)
                TrySignalPersistenceWork();

            return outcome;
        }

        private PersistenceCoalesceOutcome CoalescePersistenceOperation(
            PersistenceOperation op,
            int queueDepth,
            string reason)
        {
            var outcome = TryCoalescePersistenceOperation(
                GetTenantPersistenceQueue(op.TenantId),
                op,
                enforceCapacity: _enableBackgroundPersistence);

            if (outcome == PersistenceCoalesceOutcome.Added || outcome == PersistenceCoalesceOutcome.Replaced)
            {
                var coalesceCount = Interlocked.Increment(ref _coalescedLogCounter);
                if (coalesceCount % 256 == 0)
                {
                    try
                    {
                        _logger.LogWarning(
                            "Persistence queue backpressure ({Reason}): coalesced write for tenant {TenantId}, file {FileKey} at queue depth {QueueDepth} (coalesced depth {CoalescedDepth}, coalesced writes {CoalesceCount}).",
                            reason,
                            op.TenantId,
                            op.FileKey,
                            queueDepth,
                            Volatile.Read(ref _coalescedDepth),
                            coalesceCount);
                    }
                    catch
                    {
                        // Logging failures must never surface on the persistence path.
                    }
                }
            }

            return outcome;
        }

        private enum PersistenceCoalesceOutcome
        {
            Added,
            Replaced,
            Superseded,
            NoCapacity
        }

        // Background loop: waits for channel data or periodic timeout, then drains in one pass,
        // grouping operations by tenant so each tenant gets a single SQLite transaction
        // instead of one transaction per operation. This dramatically reduces SQLite overhead
        // under burst writes (e.g. 1000 concurrent file writes -> 1 transaction per tenant).
        private async Task RunPersistenceLoopAsync(CancellationToken ct = default)
        {
            int drainCycles = 0;
            while (true)
            {
                try
                {
                    await WaitForPersistenceWorkAsync(ct);
                }
                catch (OperationCanceledException)
                {
                    break; // shutdown requested - fall through to drain
                }

                // Wrap the entire per-cycle work in a broad catch so that an unexpected
                // exception from CompactPendingQueues or LogPerformanceSnapshotIfNeeded
                // cannot kill the background persistence thread and silently stop all future
                // SQLite writes.  DrainPersistenceQueue already catches internally, but
                // this guard covers the outer cycle as a final safety net.
                try
                {
                    DrainPersistenceQueue();

                    // Periodically compact pending queues to reclaim memory occupied by stale
                    // entries left over from completed/failed files that were never explicitly removed.
                    if (++drainCycles % CompactionIntervalCycles == 0)
                        CompactPendingQueues();

                    LogPerformanceSnapshotIfNeeded(drainCycles);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex,
                        "Unexpected error in persistence drain cycle {Cycle}; loop will continue",
                        drainCycles);
                }
            }

            // Drain any items enqueued before cancellation was observed.
            var remainingQueued = Volatile.Read(ref _persistenceChannelDepth);
            var remainingCoalesced = Volatile.Read(ref _coalescedDepth);
            _logger.LogInformation(
                "Persistence loop exited, starting final drain (QueueDepth={QueueDepth}, CoalescedDepth={CoalescedDepth})",
                remainingQueued, remainingCoalesced);

            DrainPersistenceQueue();

            var afterQueued = Volatile.Read(ref _persistenceChannelDepth);
            var afterCoalesced = Volatile.Read(ref _coalescedDepth);
            _logger.LogInformation(
                "Final drain completed (QueueDepth={QueueDepth}, CoalescedDepth={CoalescedDepth})",
                afterQueued, afterCoalesced);
        }

        private void LogPerformanceSnapshotIfNeeded(int drainCycles)
        {
            if (drainCycles % 128 != 0)
                return;

            var pendingAttempts = Interlocked.Read(ref _pendingDequeuedAttempts);
            var pendingStaleSkips = Interlocked.Read(ref _pendingDequeuedStaleSkips);
            var staleRatio = pendingAttempts > 0
                ? pendingStaleSkips / (double)pendingAttempts
                : 0;

            _logger.LogInformation(
                "MetadataRepository performance counters: QueueDepth={QueueDepth}, QueuePeakDepth={QueuePeakDepth}, CoalescedDepth={CoalescedDepth}, PendingStaleSkipRatio={PendingStaleSkipRatio:P2}, StatusIndexStaleSkips={StatusIndexStaleSkips}",
                Volatile.Read(ref _persistenceChannelDepth),
                Volatile.Read(ref _persistenceChannelPeakDepth),
                Volatile.Read(ref _coalescedDepth),
                staleRatio,
                Interlocked.Read(ref _statusIndexStaleSkips));
        }

        private async Task WaitForPersistenceWorkAsync(CancellationToken ct = default)
        {
            // One linked source per wait releases the losing task immediately. Without it the
            // periodic timer keeps its registration alive after the channel wins, so a busy write
            // path accumulates one orphaned timer per drained cycle.
            using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(ct);

            // Periodic timeout keeps coalesced-only writes moving even when no new channel items arrive.
            var waitToReadTask = _persistenceWakeReader.WaitToReadAsync(waitCts.Token).AsTask();
            var timeoutTask = Task.Delay(TimeSpan.FromSeconds(_persistenceIntervalSeconds), waitCts.Token);
            var completed = await Task.WhenAny(waitToReadTask, timeoutTask).ConfigureAwait(false);

            waitCts.Cancel();

            if (ct.IsCancellationRequested)
                throw new OperationCanceledException(ct);

            if (completed == waitToReadTask)
            {
                if (!await waitToReadTask.ConfigureAwait(false))
                    throw new OperationCanceledException(ct);

                while (_persistenceWakeReader.TryRead(out _))
                {
                    // Drain coalesced wake notifications; pending work itself lives per tenant.
                }
            }
        }

        // Flushes only this tenant's pending operations. The per-tenant commit lock makes this a
        // targeted barrier: if the background loop already dequeued operations for this tenant,
        // this call waits for that in-flight commit to finish before reading SQLite. Other
        // tenants are never scanned, dequeued, or requeued.
        private void RequireTenantPersistenceDrainForRead(string tenantId, string operation)
        {
            if (_enableBackgroundPersistence && !DrainPersistenceQueueForTenant(tenantId))
                throw new InvalidOperationException(
                    $"Failed to drain pending metadata persistence for tenant '{tenantId}' before {operation}.");
        }

        private bool DrainPersistenceQueueForTenant(string tenantId)
        {
            if (!_persistenceTenants.TryGetValue(tenantId, out var state))
                return true;

            lock (state.CommitLock)
            {
                return DrainTenantPersistenceLocked(state);
            }
        }

        private bool DrainTenantPersistenceLocked(TenantPersistenceQueue state)
        {
            while (true)
            {
                var batch = TakeTenantPersistenceBatch(state, _maxDrainBatchSize);
                if (batch.Operations.Count == 0)
                {
                    ReleaseCoalescedSlots(batch.ReservedCoalescedSequences.Count);
                    return true;
                }

                if (!ExecutePersistenceBatchWithReservations(state, batch))
                    return false;
            }
        }

        private void DrainPersistenceQueue()
        {
            while (DrainPersistenceBatch())
            {
                // Keep draining until no fair batch makes progress or a failure requeues work.
            }
        }

        // Bounded, fair drain: pick tenants in round-robin order, give each tenant a bounded
        // share of the global batch budget, and never scan or requeue another tenant's queue.
        private bool DrainPersistenceBatch()
        {
            var budget = _maxDrainBatchSize;
            if (budget <= 0)
                return false;

            var initialActive = Math.Max(1, Volatile.Read(ref _persistenceRotationCount));
            var perTenantLimit = Math.Max(1, budget / initialActive);
            var requeueStates = new List<TenantPersistenceQueue>();
            var drainedCount = 0;
            var tenantCount = 0;
            var encounteredFailure = false;

            while (budget > 0 && _persistenceRotation.TryDequeue(out var state))
            {
                Interlocked.Decrement(ref _persistenceRotationCount);

                ProcessTenantPersistenceState(
                    state,
                    Math.Min(perTenantLimit, budget),
                    out var drained,
                    out var failed);

                if (drained > 0)
                {
                    drainedCount += drained;
                    tenantCount++;
                    budget -= drained;
                }

                if (failed)
                    encounteredFailure = true;

                var hasPending = false;
                lock (state.QueueLock)
                {
                    hasPending = state.Queued.Count > 0 || state.Coalesced.Count > 0;
                    if (!hasPending)
                        state.InRotation = 0;
                }

                if (hasPending)
                    requeueStates.Add(state);
            }

            foreach (var state in requeueStates)
            {
                lock (state.QueueLock)
                {
                    // InRotation remains set while the state is being processed, so a concurrent
                    // enqueue cannot add a duplicate rotation entry.
                    if (state.InRotation != 0)
                        PublishTenantRotation(state);
                }
            }

            if (drainedCount == 0)
                return false;

            _logger.LogDebug(
                "Flushed persistence batch: {Drained} operations, {TenantBuckets} tenant bucket(s), RemainingQueue={QueueDepth}, RemainingCoalesced={CoalescedDepth}",
                drainedCount,
                tenantCount,
                Volatile.Read(ref _persistenceChannelDepth),
                Volatile.Read(ref _coalescedDepth));

            return !encounteredFailure;
        }

        private void ProcessTenantPersistenceState(
            TenantPersistenceQueue state,
            int maxOperations,
            out int drained,
            out bool failed)
        {
            lock (state.CommitLock)
            {
                var batch = TakeTenantPersistenceBatch(state, maxOperations);
                drained = batch.Operations.Count;
                if (drained == 0)
                {
                    ReleaseCoalescedSlots(batch.ReservedCoalescedSequences.Count);
                    failed = false;
                    return;
                }

                failed = !ExecutePersistenceBatchWithReservations(state, batch);
            }
        }

        private TenantPersistenceBatch TakeTenantPersistenceBatch(TenantPersistenceQueue state, int maxOperations)
        {
            var batch = new TenantPersistenceBatch();
            if (maxOperations <= 0)
                return batch;

            var byFileKey = new Dictionary<string, PersistenceOperation>(StringComparer.Ordinal);
            var channelSlotsFreed = 0;
            lock (state.QueueLock)
            {
                var hasCoalesced = state.Coalesced.Count > 0;
                var maxQueued = hasCoalesced && maxOperations > 1
                    ? maxOperations - 1
                    : (hasCoalesced ? 0 : maxOperations);
                var taken = 0;

                while (taken < maxQueued && state.Queued.Count > 0)
                {
                    var op = state.Queued.Dequeue();
                    taken++;
                    channelSlotsFreed++;
                    AddLatestPersistenceOperation(byFileKey, op);
                }

                if (taken < maxOperations && state.Coalesced.Count > 0)
                {
                    var remaining = maxOperations - taken;
                    var keys = new List<string>(Math.Min(state.Coalesced.Count, remaining));
                    foreach (var key in state.Coalesced.Keys)
                    {
                        keys.Add(key);
                        if (keys.Count >= remaining)
                            break;
                    }

                    foreach (var key in keys)
                    {
                        if (!state.Coalesced.TryGetValue(key, out var op))
                            continue;

                        state.Coalesced.Remove(key);
                        batch.ReservedCoalescedSequences.Add(op.Sequence);
                        AddLatestPersistenceOperation(byFileKey, op);
                    }
                }
            }

            if (channelSlotsFreed > 0)
            {
                ReleaseChannelSlots(channelSlotsFreed);
            }

            batch.Operations.AddRange(byFileKey.Values);
            if (batch.Operations.Count > 0 || batch.ReservedCoalescedSequences.Count > 0)
                SignalPersistenceCapacityChanged();

            return batch;
        }

        private void ReleaseChannelSlots(int count)
        {
            if (count <= 0)
                return;

            var remaining = Interlocked.Add(ref _persistenceChannelDepth, -count);
            if (remaining < 0)
                Interlocked.Add(ref _persistenceChannelDepth, -remaining);
            SignalPersistenceCapacityChanged();
        }

        private void AddLatestPersistenceOperation(
            Dictionary<string, PersistenceOperation> bucket,
            PersistenceOperation op)
        {
            if (!bucket.TryGetValue(op.FileKey, out var existing))
            {
                bucket[op.FileKey] = op;
                return;
            }

            if (op.Sequence > existing.Sequence)
            {
                bucket[op.FileKey] = op;
                SettlePersistenceOperation(existing, committed: false);
            }
            else
            {
                SettlePersistenceOperation(op, committed: false);
            }
        }

        private bool ExecutePersistenceBatchWithReservations(
            TenantPersistenceQueue state,
            TenantPersistenceBatch batch)
        {
            if (batch.Operations.Count == 0)
            {
                ReleaseCoalescedSlots(batch.ReservedCoalescedSequences.Count);
                return true;
            }

            var pendingReserved = new HashSet<long>(batch.ReservedCoalescedSequences);
            var success = ExecuteBatch(state.TenantId, batch.Operations, pendingReserved);
            if (success)
                ReleaseCoalescedSlots(batch.ReservedCoalescedSequences.Count);
            else if (pendingReserved.Count > 0)
                ReleaseCoalescedSlots(pendingReserved.Count);

            return success;
        }

        private void ExecuteDirectBatch(string tenantId, IReadOnlyList<PersistenceOperation> ops, bool settleOnFailure = true)
        {
            if (ops == null)
                throw new ArgumentNullException(nameof(ops));

            if (ops.Count == 0)
                return;

            try
            {
                ExecuteBatchCore(tenantId, ops);
            }
            catch
            {
                if (settleOnFailure)
                    foreach (var op in ops)
                        SettlePersistenceOperation(op, committed: false);
                throw;
            }
        }

        private void ExecuteBatchCore(string tenantId, IReadOnlyList<PersistenceOperation> ops)
        {
            lock (GetDatabaseLock(tenantId))
            {
                // Connection/transaction writes are serialized per tenant. A committed
                // watermark prevents retries in later batches from reverting that commit.
                var currentOps = ops.Where(op => !HasNewerCommittedOperation(op)).ToList();
                if (currentOps.Count == 0)
                {
                    foreach (var op in ops)
                        SettlePersistenceOperation(op, committed: false);
                    return;
                }
                try
                {
                    ExecuteBatchCoreWithConnectionRecoveryNoLock(tenantId, currentOps);
                }
                catch (Exception ex) when (IsRecoverableDatabaseException(ex))
                {
                    _logger.LogError(
                        ex,
                        "CORRUPTED METADATA DATABASE DETECTED for tenant {TenantId} during batch persistence. Attempting automatic runtime recovery...",
                        tenantId);

                    RecoverCorruptedDatabaseAndReplayBatchNoLock(tenantId, currentOps);
                }
                catch (Exception ex) when (IsTransientDatabaseException(ex))
                {
                    // Transient I/O failures must never delete the database. Retry the batch on a
                    // reopened connection and surface the original failure only after the retries
                    // are exhausted.
                    ExecuteBatchWithTransientRetryNoLock(tenantId, currentOps, ex);
                }

                foreach (var op in ops)
                    SettlePersistenceOperation(op, committed: true);

                try
                {
                    var conn = GetDatabase(tenantId);
                    TryCheckpointAfterCommittedBatch(conn, tenantId);
                    RecordSqlitePersistenceStatistics(tenantId, ops.Count);
                    _logger.LogDebug("Flushed {Count} persistence operations for tenant {TenantId}", ops.Count, tenantId);
                }
                catch (Exception ex)
                {
                    try
                    {
                        _logger.LogWarning(ex, "SQLite metadata committed for tenant {TenantId}, but post-commit diagnostics failed", tenantId);
                    }
                    catch
                    {
                        // A failing logging provider cannot turn a committed write into a rollback.
                    }
                }
            }
        }

        private void RecordSqlitePersistenceStatistics(string tenantId, int operationCount)
        {
            if (operationCount <= 0)
                return;

            var dimensions = new Dictionary<string, string?>
            {
                ["tenant_id"] = tenantId,
                ["operation"] = "metadata"
            };
            var timestamp = DateTimeOffset.UtcNow;
            _statisticsRecorder.Record("metadata.sqlite.persisted.batch.count", 1, timestamp, dimensions);
            _statisticsRecorder.Record("metadata.sqlite.persisted.operation.count", operationCount, timestamp, dimensions);
        }

        private void ExecuteBatchCoreWithConnectionRecoveryNoLock(string tenantId, IReadOnlyList<PersistenceOperation> ops)
        {
            try
            {
                ExecuteBatchCoreNoLock(tenantId, ops);
            }
            catch (InvalidOperationException ex) when (IsNestedTransactionException(ex))
            {
                _logger.LogWarning(
                    ex,
                    "Detected a stale SQLite transaction on the cached metadata connection for tenant {TenantId}. Reopening the connection and retrying the batch once.",
                    tenantId);

                ReopenDatabaseConnectionNoLock(tenantId);
                ExecuteBatchCoreNoLock(tenantId, ops);
            }
        }

        private void ExecuteBatchCoreNoLock(string tenantId, IReadOnlyList<PersistenceOperation> ops)
        {
            var conn = GetDatabase(tenantId);
            var commands = GetBatchCommandScope(conn);
            var retainCommands = false;

            using (var txn = conn.BeginTransaction())
            {
                try
                {
                    commands.AttachTransaction(txn);
                    foreach (var op in ops)
                    {
                        if (op.IsDelete)
                            commands.ExecuteDelete(op.FileKey);
                        else
                            commands.ExecuteUpsert(op.Metadata!);
                    }

                    retainCommands = commands.Release();
                    txn.Commit();
                }
                catch
                {
                    DiscardBatchCommandScope(conn, commands);
                    txn.Rollback();
                    throw;
                }
            }

            if (!retainCommands)
                DiscardBatchCommandScope(conn, commands);
        }

        private FileWriteCommandScope GetBatchCommandScope(SqliteConnection connection)
        {
            if (_batchCommandScopes.TryGetValue(connection, out var scope))
                return scope;

            scope = new FileWriteCommandScope(connection, prepareCommands: true);
            _batchCommandScopes.Add(connection, scope);
            connection.StateChange += OnBatchCommandConnectionStateChanged;
            return scope;
        }

        private void DiscardBatchCommandScope(SqliteConnection connection, FileWriteCommandScope scope)
        {
            if (_batchCommandScopes.TryGetValue(connection, out var cached) && ReferenceEquals(cached, scope))
            {
                _batchCommandScopes.Remove(connection);
                connection.StateChange -= OnBatchCommandConnectionStateChanged;
            }

            scope.Dispose();
        }

        private void OnBatchCommandConnectionStateChanged(object? sender, StateChangeEventArgs e)
        {
            if (e.CurrentState != ConnectionState.Closed || sender is not SqliteConnection connection)
                return;

            if (_batchCommandScopes.TryGetValue(connection, out var scope))
                DiscardBatchCommandScope(connection, scope);
            else
                connection.StateChange -= OnBatchCommandConnectionStateChanged;
        }

        private bool IsNestedTransactionException(InvalidOperationException ex)
        {
            return ex.Message.IndexOf("nested transactions", StringComparison.OrdinalIgnoreCase) >= 0;
        }

        private void ReopenDatabaseConnectionNoLock(string tenantId)
        {
            if (_databases.TryRemove(tenantId, out var lazyConn) && lazyConn.IsValueCreated)
                SqliteTenantDatabase.DisposeQuietly(_logger, lazyConn.Value, "metadata database", tenantId, "nested transaction recovery");
        }

        private void RecoverCorruptedDatabaseAndReplayBatchNoLock(string tenantId, IReadOnlyList<PersistenceOperation> ops)
        {
            var hotSnapshot = CaptureHotTenantSnapshotNoLock(tenantId);
            var backupPath = RebuildDatabaseFileForRuntimeRecoveryNoLock(tenantId);

            RestoreHotTenantSnapshotNoLock(tenantId, hotSnapshot);
            ExecuteBatchCoreWithConnectionRecoveryNoLock(tenantId, ops);

            _logger.LogWarning(
                "Metadata database rebuilt for tenant {TenantId} during runtime write recovery. Restored {HotCount} hot cached record(s), replayed {OperationCount} operation(s), backup: {BackupPath}. Cold history rows may require later rebuild from physical files or queue projection.",
                tenantId,
                hotSnapshot.Count,
                ops.Count,
                backupPath ?? "N/A");
        }

        private List<FileMetadata> CaptureHotTenantSnapshotNoLock(string tenantId)
        {
            if (!_activeFiles.TryGetValue(tenantId, out var cache) || cache.Count == 0)
                return new List<FileMetadata>();

            return cache.Values
                .Where(metadata => IsHotCachedStatus(metadata.Status))
                .Select(metadata => metadata.Clone())
                .ToList();
        }

        private void RestoreHotTenantSnapshotNoLock(string tenantId, IReadOnlyList<FileMetadata> hotSnapshot)
        {
            if (hotSnapshot.Count == 0)
                return;

            var conn = GetDatabase(tenantId);
            using var txn = conn.BeginTransaction();
            try
            {
                using (var commands = new FileWriteCommandScope(conn, txn))
                {
                    foreach (var metadata in hotSnapshot)
                        commands.ExecuteUpsert(metadata);
                }

                txn.Commit();
            }
            catch
            {
                txn.Rollback();
                throw;
            }
        }

        private string? RebuildDatabaseFileForRuntimeRecoveryNoLock(string tenantId)
        {
            var dbPath = GetDatabasePath(tenantId);

            if (_databases.TryRemove(tenantId, out var lazyConn) && lazyConn.IsValueCreated)
                SqliteTenantDatabase.DisposeQuietly(_logger, lazyConn.Value, "metadata database", tenantId, "runtime corruption recovery");

            if (!_fileSystem.File.Exists(dbPath))
            {
                SqliteTenantDatabase.DeleteSidecarFiles(_fileSystem, _logger, dbPath);
                return null;
            }

            SqliteTenantDatabase.EnsureWritableArtifacts(_fileSystem, _logger, dbPath);

            var backupPath = $"{dbPath}.corrupted.{DateTime.UtcNow:yyyyMMddHHmmss}";
            _fileSystem.File.Copy(dbPath, backupPath, overwrite: true);
            _logger.LogInformation("Backed up corrupted database during runtime recovery: {BackupPath}", backupPath);

            _fileSystem.File.Delete(dbPath);
            _logger.LogInformation("Deleted corrupted database during runtime recovery: {DatabasePath}", dbPath);

            SqliteTenantDatabase.DeleteSidecarFiles(_fileSystem, _logger, dbPath);
            return backupPath;
        }

        private void TryCheckpointAfterCommittedBatch(SqliteConnection connection, string tenantId)
        {
            if (!_sqliteOptions.CheckpointAfterBatch)
                return;

            try
            {
                CheckpointAfterCommittedBatch(connection);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "SQLite checkpoint failed after committed metadata batch for tenant {TenantId}",
                    tenantId);
            }
        }

        /// <summary>
        /// Runs the optional SQLite checkpoint after a metadata batch has been committed.
        /// </summary>
        /// <param name="connection">The tenant SQLite connection.</param>
        protected virtual void CheckpointAfterCommittedBatch(SqliteConnection connection)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "PRAGMA wal_checkpoint(PASSIVE);";
            cmd.ExecuteNonQuery();
        }

        // Writes a batch of operations for a single tenant inside one SQLite transaction.
        // Errors are logged but never propagated -- SQLite unavailability must never fail writes.
        private bool ExecuteBatch(
            string tenantId,
            List<PersistenceOperation> ops,
            HashSet<long>? pendingReserved = null)
        {
            try
            {
                ExecuteBatchCore(tenantId, ops);
                return true;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex,
                    "SQLite batch write failed for tenant {TenantId} ({Count} operations). " +
                    "Physical files are safe on disk; metadata may be lost if process restarts before SQLite recovers.",
                    tenantId, ops.Count);

                RequeueFailedPersistenceBatch(ops, pendingReserved);
                return false;
            }
        }

        private void RequeueFailedPersistenceBatch(
            List<PersistenceOperation> ops,
            HashSet<long>? pendingReserved = null)
        {
            if (!_enableBackgroundPersistence || _disposed || ops.Count == 0)
            {
                foreach (var op in ops)
                    SettlePersistenceOperation(op, committed: false);
                return;
            }

            var coalescedAdded = 0;
            var coalescedSkipped = 0;

            foreach (var op in ops)
            {
                // A diagnostic can fail after SQL committed; settled operations must never retry.
                if (!IsOutstandingPersistenceOperation(op))
                    continue;

                var state = GetTenantPersistenceQueue(op.TenantId);
                var reserved = pendingReserved != null && pendingReserved.Contains(op.Sequence);
                var outcome = TryCoalescePersistenceOperation(
                    state,
                    op,
                    enforceCapacity: false,
                    signalWake: false,
                    slotAlreadyReserved: reserved);
                if (outcome == PersistenceCoalesceOutcome.Added || outcome == PersistenceCoalesceOutcome.Replaced)
                {
                    if (outcome == PersistenceCoalesceOutcome.Added && reserved)
                        pendingReserved!.Remove(op.Sequence);
                    coalescedAdded++;
                }
                else
                {
                    // Keep the already coalesced latest state if one exists.
                    coalescedSkipped++;
                }
            }

            if (coalescedAdded > 0)
            {
                _logger.LogWarning(
                    "Requeued failed SQLite batch by coalescing {CoalescedAdded} operation(s) (skipped {CoalescedSkipped} newer coalesced state(s)). QueueDepth={QueueDepth}, CoalescedDepth={CoalescedDepth}",
                    coalescedAdded,
                    coalescedSkipped,
                    Volatile.Read(ref _persistenceChannelDepth),
                    Volatile.Read(ref _coalescedDepth));
            }
            else if (coalescedSkipped > 0)
            {
                _logger.LogDebug(
                    "Skipped requeue for {CoalescedSkipped} failed SQLite operation(s) because newer coalesced state already exists.",
                    coalescedSkipped);
            }
        }

        private bool ExecuteOrderedDelete(SqliteCommand command, string tenantId, string fileKey)
        {
            var operation = CreatePersistenceDelete(tenantId, fileKey);
            var removed = false;
            try
            {
                removed = command.ExecuteNonQuery() > 0;
                return removed;
            }
            finally { SettlePersistenceOperation(operation, committed: removed); }
        }

        private void UpsertFile(SqliteConnection conn, FileMetadata m)
        {
            var operation = CreatePersistenceUpsert(m);
            var committed = false;
            try
            {
                using var txn = conn.BeginTransaction();
                UpsertFile(conn, txn, m);
                txn.Commit();
                committed = true;
            }
            finally
            {
                SettlePersistenceOperation(operation, committed);
            }
        }

        private const string InsertFileSqlPrefix = @"
INSERT INTO files (
    file_key, tenant_id, volume_id, physical_path, directory_path, file_size,
    created_at, status, retry_count, last_failed_at, last_error,
    processing_start_time, completed_at, delete_succeeded_at, dead_lettered_at, available_for_processing_at,
    original_file_name, file_extension, metadata_json)
VALUES (
    @file_key, @tenant_id, @volume_id, @physical_path, @directory_path, @file_size,
    @created_at, @status, @retry_count, @last_failed_at, @last_error,
    @processing_start_time, @completed_at, @delete_succeeded_at, @dead_lettered_at, @available_for_processing_at,
    @original_file_name, @file_extension, @metadata_json)
";

        private const string UpsertFileSqlSuffix = @"ON CONFLICT(file_key) DO UPDATE SET
    tenant_id                  = excluded.tenant_id,
    volume_id                  = excluded.volume_id,
    physical_path              = excluded.physical_path,
    directory_path             = excluded.directory_path,
    file_size                  = excluded.file_size,
    created_at                 = excluded.created_at,
    status                     = excluded.status,
    retry_count                = excluded.retry_count,
    last_failed_at             = excluded.last_failed_at,
    last_error                 = excluded.last_error,
    processing_start_time      = excluded.processing_start_time,
    completed_at               = excluded.completed_at,
    delete_succeeded_at        = excluded.delete_succeeded_at,
    dead_lettered_at           = excluded.dead_lettered_at,
    available_for_processing_at= excluded.available_for_processing_at,
    original_file_name         = excluded.original_file_name,
    file_extension             = excluded.file_extension,
    metadata_json              = excluded.metadata_json;";

        private const string InsertOnlyFileSqlSuffix = "ON CONFLICT(file_key) DO NOTHING;";

        private const string UpsertFileSql = InsertFileSqlPrefix + UpsertFileSqlSuffix;

        private const string InsertOnlyFileSql = InsertFileSqlPrefix + InsertOnlyFileSqlSuffix;

        private const string DeleteFileSql = "DELETE FROM files WHERE file_key = @file_key;";

        private static bool UpsertFile(SqliteConnection conn, SqliteTransaction txn, FileMetadata m, bool insertOnly = false)
        {
            using var command = new FileUpsertCommand(conn, txn, insertOnly);
            return command.Execute(m);
        }

        private sealed class FileUpsertCommand : IDisposable
        {
            private readonly SqliteCommand _command;
            private readonly SqliteParameter _fileKey;
            private readonly SqliteParameter _tenantId;
            private readonly SqliteParameter _volumeId;
            private readonly SqliteParameter _physicalPath;
            private readonly SqliteParameter _directoryPath;
            private readonly SqliteParameter _fileSize;
            private readonly SqliteParameter _createdAt;
            private readonly SqliteParameter _status;
            private readonly SqliteParameter _retryCount;
            private readonly SqliteParameter _lastFailedAt;
            private readonly SqliteParameter _lastError;
            private readonly SqliteParameter _processingStartTime;
            private readonly SqliteParameter _completedAt;
            private readonly SqliteParameter _deleteSucceededAt;
            private readonly SqliteParameter _deadLetteredAt;
            private readonly SqliteParameter _availableForProcessingAt;
            private readonly SqliteParameter _originalFileName;
            private readonly SqliteParameter _fileExtension;
            private readonly SqliteParameter _metadataJson;

            public FileUpsertCommand(SqliteConnection conn, SqliteTransaction txn, bool insertOnly = false)
            {
                _command = conn.CreateCommand();
                _command.Transaction = txn;
                _command.CommandText = insertOnly ? InsertOnlyFileSql : UpsertFileSql;
                _fileKey = _command.Parameters.Add("@file_key", SqliteType.Text);
                _tenantId = _command.Parameters.Add("@tenant_id", SqliteType.Text);
                _volumeId = _command.Parameters.Add("@volume_id", SqliteType.Text);
                _physicalPath = _command.Parameters.Add("@physical_path", SqliteType.Text);
                _directoryPath = _command.Parameters.Add("@directory_path", SqliteType.Text);
                _fileSize = _command.Parameters.Add("@file_size", SqliteType.Integer);
                _createdAt = _command.Parameters.Add("@created_at", SqliteType.Text);
                _status = _command.Parameters.Add("@status", SqliteType.Integer);
                _retryCount = _command.Parameters.Add("@retry_count", SqliteType.Integer);
                _lastFailedAt = _command.Parameters.Add("@last_failed_at", SqliteType.Text);
                _lastError = _command.Parameters.Add("@last_error", SqliteType.Text);
                _processingStartTime = _command.Parameters.Add("@processing_start_time", SqliteType.Text);
                _completedAt = _command.Parameters.Add("@completed_at", SqliteType.Text);
                _deleteSucceededAt = _command.Parameters.Add("@delete_succeeded_at", SqliteType.Text);
                _deadLetteredAt = _command.Parameters.Add("@dead_lettered_at", SqliteType.Text);
                _availableForProcessingAt = _command.Parameters.Add("@available_for_processing_at", SqliteType.Text);
                _originalFileName = _command.Parameters.Add("@original_file_name", SqliteType.Text);
                _fileExtension = _command.Parameters.Add("@file_extension", SqliteType.Text);
                _metadataJson = _command.Parameters.Add("@metadata_json", SqliteType.Text);
            }

            internal void Prepare()
            {
                _command.Prepare();
            }

            internal void SetTransaction(SqliteTransaction transaction)
            {
                _command.Transaction = transaction;
            }

            internal bool ReleaseParameters()
            {
                var hasLargeString = false;
                for (var i = 0; i < _command.Parameters.Count; i++)
                {
                    var parameter = _command.Parameters[i];
                    if (parameter.Value is string value && IsLargeRetainedString(value))
                        hasLargeString = true;

                    parameter.Value = DBNull.Value;
                }

                _command.Transaction = null;
                return hasLargeString;
            }

            internal bool Execute(FileMetadata m)
            {
                var metadata = m.Metadata;
                _fileKey.Value = m.FileKey;
                _tenantId.Value = m.TenantId;
                _volumeId.Value = m.VolumeId;
                _physicalPath.Value = m.PhysicalPath;
                _directoryPath.Value = m.DirectoryPath;
                _fileSize.Value = m.FileSize;
                _createdAt.Value = m.CreatedAt.ToString("O");
                _status.Value = (int)m.Status;
                _retryCount.Value = m.RetryCount;
                _lastFailedAt.Value = ToDbTimestampOrNull(m.LastFailedAt);
                _lastError.Value = (object?)m.LastError ?? DBNull.Value;
                _processingStartTime.Value = ToDbTimestampOrNull(m.ProcessingStartTime);
                _completedAt.Value = ToDbTimestampOrNull(m.CompletedAt);
                _deleteSucceededAt.Value = ToDbTimestampOrNull(m.DeleteSucceededAt);
                _deadLetteredAt.Value = ToDbTimestampOrNull(m.DeadLetteredAt);
                _availableForProcessingAt.Value = ToDbTimestampOrNull(m.AvailableForProcessingAt);
                _originalFileName.Value = (object?)m.OriginalFileName ?? DBNull.Value;
                _fileExtension.Value = (object?)m.FileExtension ?? DBNull.Value;
                _metadataJson.Value = metadata != null
                    ? (object)System.Text.Json.JsonSerializer.Serialize(metadata)
                    : DBNull.Value;
                return _command.ExecuteNonQuery() > 0;
            }

            public void Dispose()
            {
                _command.Dispose();
            }
        }

        private static object ToDbTimestampOrNull(DateTime? value)
        {
            return value.HasValue ? (object)value.Value.ToString("O") : DBNull.Value;
        }

        private const int MaxRetainedParameterStringBytes = 64 * 1024;

        private static bool IsLargeRetainedString(string value)
        {
            if (value.Length > MaxRetainedParameterStringBytes)
                return true;
            if (value.Length <= MaxRetainedParameterStringBytes / 4)
                return false;
            return Encoding.UTF8.GetByteCount(value) > MaxRetainedParameterStringBytes;
        }

        private sealed class FileWriteCommandScope : IDisposable
        {
            private readonly SqliteConnection _connection;
            private readonly bool _prepareCommands;
            private SqliteTransaction? _transaction;
            private FileUpsertCommand? _upsertCommand;
            private SqliteCommand? _deleteCommand;
            private SqliteParameter? _deleteFileKey;
            private bool _disposed;

            public FileWriteCommandScope(SqliteConnection connection, SqliteTransaction transaction)
                : this(connection, prepareCommands: false)
            {
                _transaction = transaction;
            }

            public FileWriteCommandScope(SqliteConnection connection, bool prepareCommands)
            {
                _connection = connection;
                _prepareCommands = prepareCommands;
            }

            public void AttachTransaction(SqliteTransaction transaction)
            {
                if (_disposed)
                    throw new ObjectDisposedException(nameof(FileWriteCommandScope));

                _transaction = transaction;
                _upsertCommand?.SetTransaction(transaction);
                if (_deleteCommand != null)
                    _deleteCommand.Transaction = transaction;
            }

            public void ExecuteUpsert(FileMetadata metadata)
            {
                if (_upsertCommand == null)
                {
                    _upsertCommand = new FileUpsertCommand(_connection, RequireTransaction());
                    if (_prepareCommands)
                        _upsertCommand.Prepare();
                }

                _upsertCommand.Execute(metadata);
            }

            public void ExecuteDelete(string fileKey)
            {
                if (_deleteCommand == null)
                {
                    _deleteCommand = _connection.CreateCommand();
                    _deleteCommand.Transaction = RequireTransaction();
                    _deleteCommand.CommandText = DeleteFileSql;
                    _deleteFileKey = _deleteCommand.Parameters.Add("@file_key", SqliteType.Text);
                    if (_prepareCommands)
                        _deleteCommand.Prepare();
                }

                _deleteFileKey!.Value = fileKey;
                _deleteCommand.ExecuteNonQuery();
            }

            public bool Release()
            {
                var hasLargeString = _upsertCommand?.ReleaseParameters() ?? false;
                if (_deleteCommand != null)
                {
                    if (_deleteFileKey != null)
                    {
                        if (_deleteFileKey.Value is string fileKey && IsLargeRetainedString(fileKey))
                            hasLargeString = true;
                        _deleteFileKey.Value = DBNull.Value;
                    }

                    _deleteCommand.Transaction = null;
                }

                _transaction = null;
                return !hasLargeString;
            }

            private SqliteTransaction RequireTransaction()
            {
                return _transaction
                    ?? throw new InvalidOperationException("FileWriteCommandScope requires an active transaction.");
            }

            public void Dispose()
            {
                if (_disposed)
                    return;

                _disposed = true;
                _transaction = null;
                _upsertCommand?.ReleaseParameters();
                if (_deleteCommand != null)
                {
                    if (_deleteFileKey != null)
                        _deleteFileKey.Value = DBNull.Value;
                    _deleteCommand.Transaction = null;
                }
                _deleteFileKey = null;
                _upsertCommand?.Dispose();
                _deleteCommand?.Dispose();
                _upsertCommand = null;
                _deleteCommand = null;
            }
        }

        // Rebuilds _pendingKeys / _delayedQueues for any tenant whose queues are significantly larger than
        // the number of actual Pending files in the cache.  Called periodically by the
        // single background persistence thread - never from a request path.
        //
        // Bloat check uses _pendingFileCounts (O(1)) maintained by AddOrUpdateAsync/RemoveAsync,
        // avoiding the previous O(N) cache scan that blocked the persistence thread.
        //
        // Thread-safety: _pendingKeys[tenantId] is replaced atomically (ConcurrentDictionary
        // write).  Any concurrent GetNextPendingFileAsync call that already holds a reference
        // to the old ConcurrentQueue will continue to dequeue from it safely; all dequeued
        // keys are validated against the authoritative cache before being promoted, so no
        // duplicates or phantom entries can slip through.
        private void CompactPendingQueues()
        {
            foreach (var kvp in _activeFiles)
            {
                var tenantId = kvp.Key;
                var cache = kvp.Value;
                CompactPendingQueueForTenant(tenantId, cache, force: false);
            }
        }

        private void CompactPendingQueueForTenant(
            string tenantId,
            ConcurrentDictionary<string, FileMetadata> cache,
            bool force)
        {
            if (!_pendingKeys.TryGetValue(tenantId, out var queue))
                return;

            // O(1): read from the counter maintained by AddOrUpdateAsync / RemoveAsync.
            _pendingFileCounts.TryGetValue(tenantId, out var actualPendingCount);
            var delayedQueueCount = _delayedQueues.TryGetValue(tenantId, out var delayedQueue)
                ? delayedQueue.Count
                : 0;

            if (!force)
            {
                // Only rebuild when the queue is significantly bloated:
                // more than 2x actual pending entries + a 100-entry slack buffer.
                if (queue.Count <= actualPendingCount * 2 + 100
                    && delayedQueueCount <= actualPendingCount * 2 + 100)
                    return;
            }

            _logger.LogDebug(
                "Compacting queues for tenant {TenantId}: Ready={ReadyCount}, Delayed={DelayedCount} -> Pending={PendingCount}, Force={Force}",
                tenantId, queue.Count, delayedQueueCount, actualPendingCount, force);

            var now = DateTime.UtcNow;
            var pendingItems = cache.Values
                .Where(m => m.Status == FileProcessingStatus.Pending)
                .OrderBy(m => m.CreatedAt)
                .ToList();

            // Build the new generations map as a fresh dictionary so that concurrent
            // IncrementPendingGeneration calls (from AddOrUpdateAsync on other threads) cannot
            // lose their writes into a window opened by generations.Clear().
            // Using TryUpdate to atomically replace the reference mirrors the same pattern
            // used for _pendingKeys below, keeping the race window as narrow as possible.
            var existingGenerations = _pendingGenerations.GetOrAdd(
                tenantId,
                _ => new ConcurrentDictionary<string, long>(StringComparer.Ordinal));

            var readyEntries = new List<PendingQueueEntry>(pendingItems.Count);
            var delayedItems = new List<FileMetadata>(pendingItems.Count);
            var newGenerations = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);

            foreach (var item in pendingItems)
            {
                newGenerations[item.FileKey] = 1;
                var entry = new PendingQueueEntry(item.FileKey, 1);
                if (item.AvailableForProcessingAt.HasValue && item.AvailableForProcessingAt.Value > now)
                    delayedItems.Add(item);
                else
                    readyEntries.Add(entry);
            }

            // Atomically replace both the generations map and the pending queue so that
            // concurrent callers that already hold a reference to the old instances
            // continue to operate correctly (their entries are validated on dequeue).
            // Only swap the queue when the generation map was swapped too: rebuilding entries with
            // generation 1 while a newer map (with incremented generations) is installed would make
            // every rebuilt entry fail IsGenerationCurrent on dequeue.
            var generationsSwapped = _pendingGenerations.TryUpdate(tenantId, newGenerations, existingGenerations);

            // TryUpdate atomically replaces the queue only if _pendingKeys[tenantId] still
            // points to the same instance we observed earlier (i.e., `queue`).  This narrows
            // the race window: if a concurrent AddOrUpdateAsync already swapped in a newer
            // queue, we leave it untouched rather than silently discarding newly enqueued keys.
            if (generationsSwapped)
            {
                var newQueue = new ConcurrentQueue<PendingQueueEntry>(readyEntries);
                _pendingKeys.TryUpdate(tenantId, newQueue, queue);
            }

            if (delayedItems.Count == 0)
            {
                if (delayedQueue != null)
                    _delayedQueues.TryRemove(tenantId, out _);
                return;
            }

            delayedItems = delayedItems
                .OrderBy(m => m.AvailableForProcessingAt)
                .ThenBy(m => m.CreatedAt)
                .ToList();

            var newDelayed = new DelayedQueue();
            var endSequence = Interlocked.Add(ref _delayedSequence, delayedItems.Count);
            var sequence = endSequence - delayedItems.Count;
            foreach (var item in delayedItems)
            {
                newDelayed.Enqueue(item.FileKey, 1, item.AvailableForProcessingAt!.Value, ++sequence);
            }

            if (delayedQueue != null)
                _delayedQueues.TryUpdate(tenantId, newDelayed, delayedQueue);
            else
                _delayedQueues.TryAdd(tenantId, newDelayed);
        }

        /// <summary>
        /// Disposes the repository and closes all SQLite connections.
        /// Signals the write-behind background task to stop, waits up to
        /// <see cref="_shutdownDrainTimeoutSeconds"/> for it to drain remaining
        /// queued writes, then closes all SQLite connections.
        /// </summary>
        public void Dispose()
        {
            if (_disposed)
                return;

            _disposed = true;
            SignalPersistenceCapacityChanged();

            if (_enableBackgroundPersistence)
            {
                var queueDepthBefore = Volatile.Read(ref _persistenceChannelDepth);
                var coalescedBefore = Volatile.Read(ref _coalescedDepth);
                _logger.LogInformation(
                    "MetadataRepository shutting down: draining persistence queue (QueueDepth={QueueDepth}, CoalescedDepth={CoalescedDepth}, Timeout={TimeoutSeconds}s)",
                    queueDepthBefore, coalescedBefore, _shutdownDrainTimeoutSeconds);

                // 1. Complete the channel writer so WaitToReadAsync returns false gracefully,
                // allowing the persistence loop to exit without OperationCanceledException
                // and proceed to the final DrainPersistenceQueue() call.
                _persistenceWakeWriter.TryComplete();

                // 2. Cancel as fallback safety net in case the loop is stuck elsewhere.
                _persistenceCts.Cancel();

                // 3. Wait for the background task to drain remaining queued items.
                // On K8s graceful shutdown (SIGTERM), this window allows in-flight writes to reach SQLite.
                // If SQLite is unavailable or the queue is too large to drain in time, remaining items
                // are discarded -- physical files are safe on disk and recovered by OrphanFileRecoveryService on restart.
                var drained = false;
                try
                {
                    drained = _persistenceTask.Wait(TimeSpan.FromSeconds(_shutdownDrainTimeoutSeconds));
                }
                catch (AggregateException)
                {
                    // OperationCanceledException wrapped in AggregateException -- expected on cancellation
                }

                if (!drained)
                {
                    // The loop is still running and may touch the connections disposed below. This is
                    // the shutdown-with-backlog path: files stay on disk and are recovered as orphans.
                    _logger.LogWarning(
                        "Persistence loop did not stop within {TimeoutSeconds}s; it may still be draining while the repository shuts down",
                        _shutdownDrainTimeoutSeconds);
                }

                var queueDepthAfter = Volatile.Read(ref _persistenceChannelDepth);
                var coalescedAfter = Volatile.Read(ref _coalescedDepth);
                if (queueDepthAfter == 0 && coalescedAfter == 0)
                {
                    _logger.LogInformation("MetadataRepository shutdown drain completed successfully — all queued writes persisted to SQLite");
                }
                else
                {
                    _logger.LogWarning(
                        "MetadataRepository shutdown drain incomplete: {QueueRemaining} queued + {CoalescedRemaining} coalesced operations were NOT persisted. " +
                        "These files will be recovered as orphans on next startup by OrphanFileRecoveryService",
                        queueDepthAfter, coalescedAfter);
                }
            }

            // 4. Close all connections AFTER the drain is complete
            foreach (var lazyConn in _databases.Values)
            {
                try
                {
                    if (lazyConn.IsValueCreated)
                        lazyConn.Value?.Dispose();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error closing SQLite connection");
                }
            }

            _databases.Clear();
            _activeFiles.Clear();
            _fileKeyTenantIndex.Clear();
            _physicalPathIndex.Clear();
            _pendingKeys.Clear();
            _pendingGenerations.Clear();
            _prefetchedPendingByTenant.Clear();
            _pendingFileCounts.Clear();
            _processingByStartTime.Clear();
            _processingByStartTimeLocks.Clear();
            _delayedQueues.Clear();
            _delayedQueueLocks.Clear();
            _persistenceTenants.Clear();
            while (_persistenceRotation.TryDequeue(out _))
            {
                // Release tenant queue references retained by pending rotation entries.
            }
            Interlocked.Exchange(ref _persistenceRotationCount, 0);
            _databaseLocks.Clear();
            _cacheMutationLocks.Clear();
            _hydratedTenants.Clear();
            _startupMutatedKeys.Clear();
            lock (_persistenceOrderLock)
            {
                _persistenceOrder.Clear();
                _persistenceCommittedWatermarks.Clear();
                _persistenceCommittedWatermarkOrder.Clear();
            }

            // 4. Dispose all tenant locks
            foreach (var semaphore in _tenantLocks.Values)
            {
                try
                {
                    semaphore?.Dispose();
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error disposing tenant lock");
                }
            }
            _tenantLocks.Clear();

            // 5. Dispose write-behind resources
            _persistenceCts.Dispose();

            _logger.LogInformation("MetadataRepository disposed");
        }
    }
}
