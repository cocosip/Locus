using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Dapper;
using Locus.Core.Models;
using Locus.Core.Validation;
using Locus.Storage;
using Microsoft.Data.Sqlite;

namespace Locus.Storage.Data
{
    public partial class MetadataRepository
    {
        // Internal test-only instrumentation; ProjectionProbe stays null outside offline benchmarks.
        internal Action<string>? ProjectionProbe { get; set; }
        internal long ProjectionTempBytes { get; private set; }
        internal long ProjectionStageTicks;
        internal long ProjectionStageRows;

        internal void ReportProjectionProbe(string marker)
        {
            var probe = ProjectionProbe;
            if (probe == null)
                return;
            try
            {
                probe(marker);
            }
            catch
            {
            }
        }

        private static readonly string TempFilesTableDdl =
            "CREATE TEMP TABLE files " + FilesTableDdl.Substring(FilesTableDdl.IndexOf('('));

        private const string ProjectionFilesColumns = @"file_key, tenant_id, volume_id, physical_path, directory_path, file_size,
    created_at, status, retry_count, last_failed_at, last_error,
    processing_start_time, completed_at, delete_succeeded_at, dead_lettered_at, available_for_processing_at,
    original_file_name, file_extension, metadata_json";

        private static readonly string[] ProjectionFileColumnNames = ProjectionFilesColumns
            .Split(',')
            .Select(column => column.Trim())
            .ToArray();

        private static readonly string[] ProjectionComparisonColumns = ProjectionFileColumnNames
            .Where(column => !string.Equals(column, "file_key", StringComparison.Ordinal))
            .ToArray();

        private static readonly string StagedProjectionFileColumns =
            string.Join(", ", ProjectionFileColumnNames.Select(column => "staged." + column));

        private static readonly string PopulateProjectionRemoveSql =
            "INSERT INTO temp.projection_remove " +
            "SELECT live.rowid FROM main.files AS live " +
            "WHERE live.tenant_id = @tenantId AND NOT EXISTS (" +
            "SELECT 1 FROM temp.files AS staged " +
            "WHERE staged.file_key = live.file_key AND (" +
            string.Join(", ", ProjectionComparisonColumns.Select(column => "staged." + column)) +
            ") IS (" +
            string.Join(", ", ProjectionComparisonColumns.Select(column => "live." + column)) +
            "));";

        private static readonly string InsertStagedProjectionFilesSql =
            "INSERT INTO temp.projection_insert " +
            "SELECT staged.rowid FROM temp.files AS staged " +
            "LEFT JOIN main.files AS live ON live.file_key = staged.file_key AND live.tenant_id = staged.tenant_id " +
            "WHERE live.rowid IS NULL OR live.rowid IN (SELECT id FROM temp.projection_remove);";

        private const string CreateProjectionRemoveTableSql =
            "CREATE TEMP TABLE projection_remove (id INTEGER PRIMARY KEY);";

        private const string CreateProjectionInsertTableSql =
            "CREATE TEMP TABLE projection_insert (id INTEGER PRIMARY KEY);";

        private const string DeleteProjectionFilesSql =
            "DELETE FROM main.files WHERE rowid IN (SELECT id FROM temp.projection_remove);";

        private static readonly string InsertProjectionFilesSql =
            "INSERT INTO main.files (" + ProjectionFilesColumns + ") SELECT " +
            StagedProjectionFileColumns + " FROM temp.files AS staged " +
            "WHERE staged.rowid IN (SELECT id FROM temp.projection_insert);";

        private static readonly string InsertAllProjectionFilesSql =
            "INSERT INTO main.files (" + ProjectionFilesColumns + ") SELECT " +
            StagedProjectionFileColumns + " FROM temp.files AS staged;";

        internal ProjectionRebuild BeginProjectionRebuild(string tenantId, CancellationToken ct)
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(MetadataRepository));

            TenantIdValidator.Validate(tenantId, nameof(tenantId));
            ct.ThrowIfCancellationRequested();
            RequireTenantPersistenceDrainForRead(tenantId, "starting a projection rebuild");
            ct.ThrowIfCancellationRequested();

            lock (GetDatabaseLock(tenantId))
            lock (GetCacheMutationLock(tenantId))
            {
                ct.ThrowIfCancellationRequested();
                var mainConnection = GetDatabase(tenantId);
                if (HasOutstandingPersistenceForTenant(tenantId))
                {
                    throw new InvalidOperationException(
                        $"Cannot begin a projection rebuild for tenant '{tenantId}' while persistence operations are outstanding.");
                }

                SqliteConnection? stagingConnection = null;
                SqliteTransaction? stagingTransaction = null;
                try
                {
                    var stagingConnectionString = new SqliteConnectionStringBuilder
                    {
                        DataSource = mainConnection.DataSource,
                        Mode = SqliteOpenMode.ReadWrite,
                        Cache = SqliteCacheMode.Private,
                        Pooling = false
                    }.ToString();
                    stagingConnection = new SqliteConnection(stagingConnectionString);
                    stagingConnection.Open();

                    using (var pragmaCommand = stagingConnection.CreateCommand())
                    {
                        pragmaCommand.CommandText = BuildStagingPragmaSql(_sqliteOptions);
                        pragmaCommand.ExecuteNonQuery();
                    }

                    if (PrivateEmptyRebuildEnabled)
                    {
                        var privateRebuild = TryBeginPrivateProjectionRebuild(
                            tenantId,
                            mainConnection,
                            stagingConnection);
                        if (privateRebuild != null)
                        {
                            ProjectionTempBytes = 0;
                            return privateRebuild;
                        }
                    }

                    using (var tempTableCommand = stagingConnection.CreateCommand())
                    {
                        tempTableCommand.CommandText = TempFilesTableDdl;
                        tempTableCommand.ExecuteNonQuery();
                    }

                    var mainDataVersion = ReadMainDataVersion(stagingConnection, transaction: null);
                    stagingTransaction = stagingConnection.BeginTransaction(deferred: true);

                    return new ProjectionRebuild(
                        this,
                        tenantId,
                        mainConnection,
                        stagingConnection,
                        stagingTransaction,
                        mainDataVersion);
                }
                catch
                {
                    if (stagingTransaction != null)
                    {
                        try { stagingTransaction.Rollback(); } catch { }
                        try { stagingTransaction.Dispose(); } catch { }
                    }

                    if (stagingConnection != null)
                    {
                        SqliteTenantDatabase.DisposeQuietly(
                            _logger,
                            stagingConnection,
                            "projection rebuild staging database",
                            tenantId,
                            "construction");
                    }

                    throw;
                }
            }
        }

        private static string BuildStagingPragmaSql(SqliteOptions options)
        {
            // Reuse the shared options contract to validate journal/synchronous values.
            options.BuildPragmaSql();
            // OFF cannot roll back; DELETE on the private connection keeps rollback working
            // without persisting WAL mode for the user's database.
            var journalMode = string.Equals(options.JournalMode, "OFF", StringComparison.OrdinalIgnoreCase)
                ? "DELETE"
                : options.JournalMode;
            return
                $"PRAGMA journal_mode={journalMode};" +
                $"PRAGMA synchronous={options.SynchronousMode};" +
                $"PRAGMA cache_size={options.CacheSizeKb};" +
                $"PRAGMA busy_timeout={options.BusyTimeoutMs};" +
                "PRAGMA foreign_keys=OFF;" +
                "PRAGMA temp_store=FILE;";
        }

        private static long ReadMainDataVersion(SqliteConnection connection, SqliteTransaction? transaction)
        {
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "PRAGMA main.data_version;";
            return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
        }

        private bool HasOutstandingPersistenceForTenant(string tenantId)
        {
            lock (_persistenceOrderLock)
            {
                foreach (var key in _persistenceOrder.Keys)
                {
                    if (string.Equals(key.TenantId, tenantId, StringComparison.Ordinal))
                        return true;
                }

                return false;
            }
        }

        private void InvalidateTenantProjectionCaches(string tenantId)
        {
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
        }

        internal sealed partial class ProjectionRebuild : IQueueProjectionBatch, IDisposable
        {
            private readonly MetadataRepository _repository;
            private readonly string _tenantId;
            private readonly SqliteConnection _mainConnection;
            private readonly SqliteConnection _connection;
            private readonly long _mainDataVersion;
            private SqliteTransaction? _stagingTransaction;
            private bool _flushed;
            private bool _published;
            private bool _connectionDisposed;
            private int _disposed;
            private bool _insertAll;
            private readonly bool _privateRebuild;
            private FileUpsertCommand? _snapshotInsert;
            private FileUpsertCommand? _replayUpsert;

            internal ProjectionRebuild(
                MetadataRepository repository,
                string tenantId,
                SqliteConnection mainConnection,
                SqliteConnection connection,
                SqliteTransaction stagingTransaction,
                long mainDataVersion,
                bool privateRebuild = false)
            {
                _repository = repository;
                _tenantId = tenantId;
                _mainConnection = mainConnection;
                _connection = connection;
                _stagingTransaction = stagingTransaction;
                _mainDataVersion = mainDataVersion;
                _privateRebuild = privateRebuild;
            }

            public string TenantId => _tenantId;

            internal void AddSnapshotFile(FileMetadata file)
            {
                if (_repository.ProjectionProbe == null)
                {
                    AddSnapshotFileCore(file);
                    return;
                }

                var startTicks = Stopwatch.GetTimestamp();
                try
                {
                    AddSnapshotFileCore(file);
                }
                finally
                {
                    Interlocked.Add(ref _repository.ProjectionStageTicks, Stopwatch.GetTimestamp() - startTicks);
                    Interlocked.Add(ref _repository.ProjectionStageRows, 1);
                }
            }

            private void AddSnapshotFileCore(FileMetadata file)
            {
                var transaction = RequireStagingTransaction();
                ValidateUpsertMetadata(file);
                if (!string.Equals(file.TenantId, _tenantId, StringComparison.Ordinal))
                {
                    throw new ArgumentException(
                        "Metadata tenant does not match the active projection rebuild.",
                        nameof(file));
                }

                var command = _snapshotInsert ??= new FileUpsertCommand(_connection, transaction, insertOnly: true);
                if (!command.Execute(file))
                {
                    throw new InvalidDataException(
                        $"Duplicate file key '{file.FileKey}' in projection rebuild staging for tenant '{_tenantId}'.");
                }
            }

            public Task UpsertProjectedFileAsync(FileMetadata metadata, CancellationToken ct = default)
            {
                ct.ThrowIfCancellationRequested();
                var transaction = RequireStagingTransaction();
                ValidateUpsertMetadata(metadata);
                if (!string.Equals(metadata.TenantId, _tenantId, StringComparison.Ordinal))
                {
                    throw new ArgumentException(
                        "Metadata tenant does not match the active projection rebuild.",
                        nameof(metadata));
                }

                if (_sparse)
                    EnsureSparseKey(metadata.FileKey, transaction);

                var command = _replayUpsert ??= new FileUpsertCommand(_connection, transaction);
                command.Execute(metadata);
                return Task.CompletedTask;
            }

            public Task<bool> RemoveProjectedFileAsync(string fileKey, CancellationToken ct = default)
            {
                ct.ThrowIfCancellationRequested();
                var transaction = RequireStagingTransaction();
                if (string.IsNullOrWhiteSpace(fileKey))
                    throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

                if (_privateRebuild)
                {
                    using var privateCommand = _connection.CreateCommand();
                    privateCommand.Transaction = transaction;
                    privateCommand.CommandText = "DELETE FROM files WHERE tenant_id = @tenantId AND file_key = @fileKey;";
                    privateCommand.Parameters.AddWithValue("@tenantId", _tenantId);
                    privateCommand.Parameters.AddWithValue("@fileKey", fileKey);
                    return Task.FromResult(privateCommand.ExecuteNonQuery() > 0);
                }

                if (_sparse)
                    EnsureSparseKey(fileKey, transaction);

                using var command = _connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = "DELETE FROM temp.files WHERE tenant_id = @tenantId AND file_key = @fileKey;";
                command.Parameters.AddWithValue("@tenantId", _tenantId);
                command.Parameters.AddWithValue("@fileKey", fileKey);
                return Task.FromResult(command.ExecuteNonQuery() > 0);
            }

            public Task<FileMetadata?> TryGetProjectedFileAsync(string fileKey, CancellationToken ct = default)
            {
                ct.ThrowIfCancellationRequested();
                var transaction = RequireStagingTransaction();
                if (string.IsNullOrWhiteSpace(fileKey))
                    throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

                if (_privateRebuild)
                {
                    var privateRow = _connection.QuerySingleOrDefault<FileMetadataRow>(
                        @"SELECT * FROM files
                          WHERE tenant_id = @tenantId
                            AND file_key = @fileKey
                          LIMIT 1;",
                        new { tenantId = _tenantId, fileKey },
                        transaction);
                    return Task.FromResult(privateRow?.ToFileMetadata());
                }

                if (_sparse)
                    EnsureSparseKey(fileKey, transaction);

                var row = _connection.QuerySingleOrDefault<FileMetadataRow>(
                    @"SELECT * FROM temp.files
                      WHERE tenant_id = @tenantId
                        AND file_key = @fileKey
                      LIMIT 1;",
                    new { tenantId = _tenantId, fileKey },
                    transaction);
                return Task.FromResult(row?.ToFileMetadata());
            }

            public Task FlushAsync(CancellationToken ct = default)
            {
                if (Volatile.Read(ref _disposed) != 0)
                    throw new ObjectDisposedException(nameof(ProjectionRebuild));
                if (_repository._disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));
                if (_published)
                    throw new InvalidOperationException("Projection rebuild has already been published.");
                if (_flushed)
                    return Task.CompletedTask;

                if (_privateRebuild)
                    return FlushPrivateAsync(ct);

                ct.ThrowIfCancellationRequested();
                var transaction = _stagingTransaction
                    ?? throw new InvalidOperationException("Projection rebuild staging transaction is not active.");
                DisposeCommands();
                try
                {
                    using (var mainCheck = _connection.CreateCommand())
                    {
                        mainCheck.Transaction = transaction;
                        mainCheck.CommandText = "SELECT 1 FROM main.files LIMIT 1;";
                        _insertAll = !_sparse && mainCheck.ExecuteScalar() == null;
                    }

                    ct.ThrowIfCancellationRequested();
                    using (var createRemove = _connection.CreateCommand())
                    {
                        createRemove.Transaction = transaction;
                        createRemove.CommandText = CreateProjectionRemoveTableSql;
                        createRemove.ExecuteNonQuery();
                    }

                    using (var createInsert = _connection.CreateCommand())
                    {
                        createInsert.Transaction = transaction;
                        createInsert.CommandText = CreateProjectionInsertTableSql;
                        createInsert.ExecuteNonQuery();
                    }

                    // temp.files is private to this staging connection and staging is sealed
                    // once flushed, so staged.rowid values stay valid for the delta tables
                    // until PublishAsync consumes them.
                    if (!_insertAll)
                    {
                        ct.ThrowIfCancellationRequested();
                        using (var removeCommand = _connection.CreateCommand())
                        {
                            removeCommand.Transaction = transaction;
                            removeCommand.CommandText = _sparse
                                ? PopulateSparseProjectionRemoveSql
                                : PopulateProjectionRemoveSql;
                            removeCommand.Parameters.AddWithValue("@tenantId", _tenantId);
                            removeCommand.ExecuteNonQuery();
                        }

                        ct.ThrowIfCancellationRequested();
                        using (var insertCommand = _connection.CreateCommand())
                        {
                            insertCommand.Transaction = transaction;
                            insertCommand.CommandText = InsertStagedProjectionFilesSql;
                            insertCommand.ExecuteNonQuery();
                        }
                    }

                    ct.ThrowIfCancellationRequested();
                    if (_repository.ProjectionProbe != null)
                    {
                        try
                        {
                            using var tempPragma = _connection.CreateCommand();
                            tempPragma.Transaction = transaction;
                            tempPragma.CommandText = "PRAGMA temp.page_count;";
                            var tempPages = Convert.ToInt64(tempPragma.ExecuteScalar(), CultureInfo.InvariantCulture);
                            tempPragma.CommandText = "PRAGMA temp.page_size;";
                            var tempPageSize = Convert.ToInt64(tempPragma.ExecuteScalar(), CultureInfo.InvariantCulture);
                            _repository.ProjectionTempBytes = tempPages * tempPageSize;
                        }
                        catch
                        {
                        }
                    }
                    transaction.Commit();
                    _flushed = true;
                }
                catch
                {
                    try { transaction.Rollback(); } catch { }
                    throw;
                }
                finally
                {
                    _stagingTransaction = null;
                    transaction.Dispose();
                }

                return Task.CompletedTask;
            }

            internal async Task PublishAsync(CancellationToken ct)
            {
                var tenantLock = _repository._tenantLocks.GetOrAdd(_tenantId, _ => new SemaphoreSlim(1, 1));
                var lockTaken = false;
                try
                {
                    ct.ThrowIfCancellationRequested();
                    if (Volatile.Read(ref _disposed) != 0)
                        throw new ObjectDisposedException(nameof(ProjectionRebuild));
                    if (_repository._disposed)
                        throw new ObjectDisposedException(nameof(MetadataRepository));
                    if (_published)
                        throw new InvalidOperationException("Projection rebuild has already been published.");
                    if (!_flushed)
                        throw new InvalidOperationException("Projection rebuild staging must be flushed before publishing.");

                    await tenantLock.WaitAsync(ct).ConfigureAwait(false);
                    lockTaken = true;
                    ct.ThrowIfCancellationRequested();

                    lock (_repository.GetDatabaseLock(_tenantId))
                    lock (_repository.GetCacheMutationLock(_tenantId))
                    {
                        ct.ThrowIfCancellationRequested();
                        if (_repository._disposed)
                            throw new ObjectDisposedException(nameof(MetadataRepository));
                        if (!_repository._databases.TryGetValue(_tenantId, out var lazyConnection)
                            || !lazyConnection.IsValueCreated
                            || !ReferenceEquals(lazyConnection.Value, _mainConnection))
                        {
                            throw new InvalidOperationException(
                                $"The metadata connection for tenant '{_tenantId}' changed after the projection rebuild was started.");
                        }

                        if (_repository.HasOutstandingPersistenceForTenant(_tenantId))
                        {
                            throw new InvalidOperationException(
                                $"Cannot publish a projection rebuild for tenant '{_tenantId}' while persistence operations are outstanding.");
                        }

                        if (_privateRebuild)
                        {
                            PublishPrivateLocked(ct);
                        }
                        else
                        {
                            using (var transaction = _connection.BeginTransaction(deferred: false))
                            {
                                var committed = false;
                                try
                                {
                                    ct.ThrowIfCancellationRequested();
                                    var currentDataVersion = ReadMainDataVersion(_connection, transaction);
                                    if (currentDataVersion != _mainDataVersion)
                                    {
                                        throw new InvalidOperationException(
                                            $"The metadata database for tenant '{_tenantId}' changed after the projection rebuild was started.");
                                    }

                                    ct.ThrowIfCancellationRequested();
                                    if (!_insertAll)
                                    {
                                        using (var deleteCommand = _connection.CreateCommand())
                                        {
                                            deleteCommand.Transaction = transaction;
                                            deleteCommand.CommandText = DeleteProjectionFilesSql;
                                            deleteCommand.ExecuteNonQuery();
                                        }

                                        ct.ThrowIfCancellationRequested();
                                    }

                                    using (var insertCommand = _connection.CreateCommand())
                                    {
                                        insertCommand.Transaction = transaction;
                                        insertCommand.CommandText = _insertAll
                                            ? InsertAllProjectionFilesSql
                                            : InsertProjectionFilesSql;
                                        insertCommand.ExecuteNonQuery();
                                    }

                                    ct.ThrowIfCancellationRequested();
                                    WriteCompletion(transaction);
                                    _repository.ReportProjectionProbe("before-commit");
                                    transaction.Commit();
                                    committed = true;
                                    _repository.ReportProjectionProbe("after-commit");
                                }
                                catch
                                {
                                    if (!committed)
                                    {
                                        try { transaction.Rollback(); } catch { }
                                    }

                                    throw;
                                }
                            }
                        }

                        _repository.InvalidateTenantProjectionCaches(_tenantId);
                        try
                        {
                            _repository.LoadActiveFilesForTenant(_tenantId, _mainConnection);
                            _repository._hydratedTenants[_tenantId] = true;
                            _repository._startupMutatedKeys.TryRemove(_tenantId, out _);
                        }
                        catch
                        {
                            _repository.InvalidateTenantProjectionCaches(_tenantId);
                            if (_repository._databases.TryRemove(_tenantId, out var failedConnection)
                                && failedConnection.IsValueCreated)
                            {
                                SqliteTenantDatabase.DisposeQuietly(
                                    _repository._logger,
                                    failedConnection.Value,
                                    "metadata database",
                                    _tenantId,
                                    "projection rebuild rehydration");
                            }

                            throw;
                        }

                        _published = true;
                    }
                }
                finally
                {
                    if (lockTaken)
                        tenantLock.Release();
                    DisposeDedicatedConnection();
                }
            }

            private SqliteTransaction RequireStagingTransaction()
            {
                if (Volatile.Read(ref _disposed) != 0)
                    throw new ObjectDisposedException(nameof(ProjectionRebuild));
                if (_repository._disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));
                if (_published)
                    throw new InvalidOperationException("Projection rebuild has already been published.");
                if (_flushed || _stagingTransaction == null)
                    throw new InvalidOperationException("Projection rebuild staging has already been flushed.");
                return _stagingTransaction;
            }

            internal Dictionary<string, int> GetRebuiltReservations(string owner, CancellationToken ct)
            {
                if (Volatile.Read(ref _disposed) != 0)
                    throw new ObjectDisposedException(nameof(ProjectionRebuild));
                if (_repository._disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));
                if (string.IsNullOrWhiteSpace(owner))
                    throw new ArgumentException("Reservation owner cannot be empty.", nameof(owner));
                if (!_flushed)
                    throw new InvalidOperationException("Projection rebuild staging must be flushed before collecting reservations.");
                if (_published)
                    throw new InvalidOperationException("Projection rebuild has already been published.");
                ct.ThrowIfCancellationRequested();

                if (_privateRebuild)
                    return new Dictionary<string, int>(StringComparer.Ordinal);

                if (_insertAll)
                    return new Dictionary<string, int>(StringComparer.Ordinal);

                var counts = new Dictionary<string, int>(StringComparer.Ordinal);
                using var command = _connection.CreateCommand();
                command.CommandText =
                    "SELECT live.directory_path, live.metadata_json, staged.metadata_json, staged.file_key " +
                    "FROM temp.projection_remove AS removed " +
                    "CROSS JOIN main.files AS live ON live.rowid = removed.id " +
                    "LEFT JOIN temp.files AS staged ON staged.file_key = live.file_key " +
                    "WHERE live.tenant_id = @tenantId AND instr(live.metadata_json, @owner) > 0;";
                command.Parameters.AddWithValue("@tenantId", _tenantId);
                command.Parameters.AddWithValue("@owner", owner);

                using var reader = command.ExecuteReader();
                while (reader.Read())
                {
                    ct.ThrowIfCancellationRequested();
                    var liveMetadataJson = reader.IsDBNull(1) ? null : reader.GetString(1);
                    if (liveMetadataJson == null)
                        continue;

                    var liveMetadata = JsonSerializer.Deserialize<Dictionary<string, string>>(liveMetadataJson);
                    if (liveMetadata == null
                        || !liveMetadata.TryGetValue(QueueProjectionMetadataState.ReservationOwnerKey, out var liveOwner)
                        || !string.Equals(liveOwner, owner, StringComparison.Ordinal)
                        || !QueueProjectionMetadataState.IsAcceptedProjectionPending(new FileMetadata { Metadata = liveMetadata }))
                    {
                        continue;
                    }

                    var stagedFileKey = reader.IsDBNull(3) ? null : reader.GetString(3);
                    if (stagedFileKey != null)
                    {
                        var stagedMetadataJson = reader.IsDBNull(2) ? null : reader.GetString(2);
                        if (stagedMetadataJson == null || stagedMetadataJson.Length == 0)
                            continue;

                        var stagedMetadata = JsonSerializer.Deserialize<Dictionary<string, string>>(stagedMetadataJson);
                        if (stagedMetadata == null
                            || !QueueProjectionMetadataState.IsAcceptedProjectionApplied(new FileMetadata { Metadata = stagedMetadata }))
                        {
                            continue;
                        }
                    }

                    var liveDirectoryPath = reader.IsDBNull(0) ? null : reader.GetString(0);
                    var normalizedDirectory = DirectoryPathNormalizer.Normalize(liveDirectoryPath);
                    counts.TryGetValue(normalizedDirectory, out var existingCount);
                    counts[normalizedDirectory] = existingCount + 1;
                }

                return counts;
            }

            private void DisposeDedicatedConnection()
            {
                DisposeCommands();
                var stagingTransaction = _stagingTransaction;
                _stagingTransaction = null;
                if (stagingTransaction != null)
                {
                    try { stagingTransaction.Rollback(); } catch { }
                    try { stagingTransaction.Dispose(); } catch { }
                }

                if (_connectionDisposed)
                    return;
                _connectionDisposed = true;
                SqliteTenantDatabase.DisposeQuietly(
                    _repository._logger,
                    _connection,
                    "projection rebuild staging database",
                    _tenantId,
                    "dispose");
            }

            private void DisposeCommands()
            {
                var snapshotInsert = _snapshotInsert;
                _snapshotInsert = null;
                snapshotInsert?.Dispose();

                var replayUpsert = _replayUpsert;
                _replayUpsert = null;
                replayUpsert?.Dispose();
            }

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) != 0)
                    return;
                DisposeDedicatedConnection();
            }
        }
    }
}
