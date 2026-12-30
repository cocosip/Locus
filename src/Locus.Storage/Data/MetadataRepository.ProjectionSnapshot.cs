using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Linq;
using System.Threading;
using Dapper;
using Locus.Core.Models;
using Locus.Storage;
using Microsoft.Data.Sqlite;

namespace Locus.Storage.Data
{
    public partial class MetadataRepository
    {
        /// <summary>
        /// Opens a point-in-time, streaming read snapshot of the persisted metadata rows for a tenant.
        /// The returned snapshot owns a private read-only SQLite connection and transaction; dispose it
        /// after the rows have been consumed.
        /// </summary>
        internal ProjectionSnapshotRows OpenProjectionSnapshot(string tenantId, CancellationToken ct)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (_disposed)
                throw new ObjectDisposedException(nameof(MetadataRepository));

            ct.ThrowIfCancellationRequested();

            RequireTenantPersistenceDrainForRead(tenantId, "opening a projection snapshot");

            ct.ThrowIfCancellationRequested();

            SqliteConnection? connection = null;
            SqliteTransaction? transaction = null;
            try
            {
                lock (GetDatabaseLock(tenantId))
                lock (GetCacheMutationLock(tenantId))
                {
                    ct.ThrowIfCancellationRequested();

                    // Ensure schema, hydration, and any pending startup work are complete before
                    // opening the independent read connection.
                    var mainConnection = GetDatabase(tenantId);

                    EnsureNoOutstandingTenantPersistence(tenantId);
                    var mainDataVersion = ReadMainDataVersion(mainConnection, transaction: null);
                    var mainTotalChanges = ReadTotalChanges(mainConnection);

                    var connectionString = new SqliteConnectionStringBuilder
                    {
                        DataSource = GetDatabasePath(tenantId),
                        Mode = SqliteOpenMode.ReadOnly,
                        Cache = SqliteCacheMode.Private,
                        Pooling = false
                    }.ToString();

                    connection = new SqliteConnection(connectionString);
                    connection.Open();

                    using (var pragma = connection.CreateCommand())
                    {
                        pragma.CommandText = "PRAGMA temp_store = FILE;";
                        pragma.ExecuteNonQuery();
                    }

                    // A deferred transaction plus a table read pins the WAL read snapshot while
                    // the repository locks guarantee no tenant writes are in flight.
                    transaction = connection.BeginTransaction(IsolationLevel.Serializable, deferred: true);
                    using (var command = connection.CreateCommand())
                    {
                        command.Transaction = transaction;
                        command.CommandText = "SELECT 1 FROM files LIMIT 1;";
                        command.ExecuteScalar();
                    }

                    var snapshot = new ProjectionSnapshotRows(
                        connection,
                        transaction,
                        tenantId,
                        this,
                        mainConnection,
                        mainDataVersion,
                        mainTotalChanges);
                    connection = null;
                    transaction = null;
                    return snapshot;
                }
            }
            finally
            {
                try
                {
                    transaction?.Dispose();
                }
                finally
                {
                    connection?.Dispose();
                }
            }
        }

        private void EnsureNoOutstandingTenantPersistence(string tenantId)
        {
            if (HasOutstandingPersistenceForTenant(tenantId))
            {
                throw new InvalidOperationException(
                    $"Cannot open a projection snapshot for tenant '{tenantId}' while persistence operations are outstanding.");
            }
        }

        internal sealed class ProjectionSnapshotRows : IDisposable
        {
            private const string ReadRowsSql = @"SELECT * FROM files
WHERE tenant_id = @tenantId
ORDER BY created_at, file_key;";

            private const string CountRowsSql = @"SELECT COUNT(*) FROM files
WHERE tenant_id = @tenantId;";

            private const string HasRowsSql = @"SELECT 1 FROM files
WHERE tenant_id = @tenantId
LIMIT 1;";

            private const string ReadActiveQuotaSql = @"SELECT status, directory_path FROM files
WHERE tenant_id = @tenantId;";

            private static readonly string ActiveQuotaStatusList = string.Join(", ",
                Enum.GetValues(typeof(FileProcessingStatus))
                    .Cast<FileProcessingStatus>()
                    .Where(ActiveQuotaMetadata.CountsTowardActiveQuota)
                    .Select(status => ((int)status).ToString(CultureInfo.InvariantCulture)));

            private static readonly string ReadActiveQuotaGroupsSql = @"SELECT directory_path, COUNT(*) FROM files
WHERE tenant_id = @tenantId AND status IN (" + ActiveQuotaStatusList + @")
GROUP BY directory_path;";

            private readonly string _tenantId;
            private readonly MetadataRepository _owner;
            private readonly SqliteConnection _mainConnection;
            private readonly long _mainDataVersion;
            private readonly long _mainTotalChanges;
            private SqliteConnection? _connection;
            private SqliteTransaction? _transaction;
            private int _disposed;

            internal ProjectionSnapshotRows(
                SqliteConnection connection,
                SqliteTransaction transaction,
                string tenantId,
                MetadataRepository owner,
                SqliteConnection mainConnection,
                long mainDataVersion,
                long mainTotalChanges)
            {
                _connection = connection;
                _transaction = transaction;
                _tenantId = tenantId;
                _owner = owner;
                _mainConnection = mainConnection;
                _mainDataVersion = mainDataVersion;
                _mainTotalChanges = mainTotalChanges;
            }

            internal void TryRegisterBaseline(
                byte[] digest,
                long cursorOffset,
                int fileCount,
                IReadOnlyDictionary<string, int>? counts)
            {
                if (digest == null)
                    throw new ArgumentNullException(nameof(digest));

                if (Volatile.Read(ref _disposed) != 0)
                    return;

                _owner.TryRegisterProjectionBaseline(
                    _tenantId,
                    _mainConnection,
                    _mainDataVersion,
                    _mainTotalChanges,
                    digest,
                    cursorOffset,
                    fileCount,
                    counts);
            }

            public IEnumerable<FileMetadata> ReadRows(CancellationToken ct)
            {
                ct.ThrowIfCancellationRequested();

                if (Volatile.Read(ref _disposed) != 0)
                    throw new ObjectDisposedException(nameof(ProjectionSnapshotRows));

                return ReadRowsIterator(ct);
            }

            internal int CountRows(CancellationToken ct)
            {
                ct.ThrowIfCancellationRequested();

                if (Volatile.Read(ref _disposed) != 0)
                    throw new ObjectDisposedException(nameof(ProjectionSnapshotRows));

                var connection = _connection;
                var transaction = _transaction;
                if (connection == null || transaction == null)
                    throw new ObjectDisposedException(nameof(ProjectionSnapshotRows));

                using var command = connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = CountRowsSql;
                command.Parameters.AddWithValue("@tenantId", _tenantId);
                var count = command.ExecuteScalar();
                ct.ThrowIfCancellationRequested();
                return checked((int)(long)(count ?? 0L));
            }

            internal bool HasRows(CancellationToken ct)
            {
                ct.ThrowIfCancellationRequested();

                if (Volatile.Read(ref _disposed) != 0)
                    throw new ObjectDisposedException(nameof(ProjectionSnapshotRows));

                var connection = _connection;
                var transaction = _transaction;
                if (connection == null || transaction == null)
                    throw new ObjectDisposedException(nameof(ProjectionSnapshotRows));

                using var command = connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = HasRowsSql;
                command.Parameters.AddWithValue("@tenantId", _tenantId);
                var result = command.ExecuteScalar();
                ct.ThrowIfCancellationRequested();
                return result != null;
            }

            internal int AccumulateActiveQuotas(Dictionary<string, int> counts, CancellationToken ct)
            {
                return AccumulateActiveQuotas(counts, ct, out _);
            }

            internal int AccumulateActiveQuotas(Dictionary<string, int> counts, CancellationToken ct, out int rawCount)
            {
                rawCount = 0;
                if (counts == null)
                    throw new ArgumentNullException(nameof(counts));

                ct.ThrowIfCancellationRequested();

                if (Volatile.Read(ref _disposed) != 0)
                    throw new ObjectDisposedException(nameof(ProjectionSnapshotRows));

                var connection = _connection;
                var transaction = _transaction;
                if (connection == null || transaction == null)
                    throw new ObjectDisposedException(nameof(ProjectionSnapshotRows));

                using var command = connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = ReadActiveQuotaSql;
                command.Parameters.AddWithValue("@tenantId", _tenantId);

                var total = 0;
                string? lastRawDirectoryPath = null;
                string? lastNormalizedDirectoryPath = null;
                using var reader = command.ExecuteReader();
                while (reader.Read())
                {
                    ct.ThrowIfCancellationRequested();

                    rawCount = checked(rawCount + 1);

                    var status = (FileProcessingStatus)reader.GetInt32(0);
                    if (!ActiveQuotaMetadata.CountsTowardActiveQuota(status))
                        continue;

                    var directoryPath = reader.IsDBNull(1) ? null : reader.GetString(1);
                    if (lastNormalizedDirectoryPath == null
                        || !string.Equals(directoryPath, lastRawDirectoryPath, StringComparison.Ordinal))
                    {
                        lastRawDirectoryPath = directoryPath;
                        lastNormalizedDirectoryPath = DirectoryPathNormalizer.Normalize(directoryPath);
                    }

                    counts.TryGetValue(lastNormalizedDirectoryPath, out var existingCount);
                    counts[lastNormalizedDirectoryPath] = checked(existingCount + 1);
                    total = checked(total + 1);
                }

                ct.ThrowIfCancellationRequested();
                return total;
            }

            internal IEnumerable<KeyValuePair<string, int>> ReadActiveQuotaGroups(CancellationToken ct)
            {
                ct.ThrowIfCancellationRequested();

                if (Volatile.Read(ref _disposed) != 0)
                    throw new ObjectDisposedException(nameof(ProjectionSnapshotRows));

                return ReadActiveQuotaGroupsIterator(ct);
            }

            private IEnumerable<KeyValuePair<string, int>> ReadActiveQuotaGroupsIterator(CancellationToken ct)
            {
                if (Volatile.Read(ref _disposed) != 0 || _connection == null || _transaction == null)
                    throw new ObjectDisposedException(nameof(ProjectionSnapshotRows));

                var connection = _connection;
                var transaction = _transaction;

                using var command = connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = ReadActiveQuotaGroupsSql;
                command.Parameters.AddWithValue("@tenantId", _tenantId);

                using var reader = command.ExecuteReader();
                while (reader.Read())
                {
                    ct.ThrowIfCancellationRequested();

                    var directoryPath = reader.IsDBNull(0) ? null : reader.GetString(0);
                    var normalizedDirectoryPath = DirectoryPathNormalizer.Normalize(directoryPath);
                    var groupCount = checked((int)reader.GetInt64(1));
                    yield return new KeyValuePair<string, int>(normalizedDirectoryPath, groupCount);
                }

                ct.ThrowIfCancellationRequested();
            }

            private IEnumerable<FileMetadata> ReadRowsIterator(CancellationToken ct)
            {
                if (Volatile.Read(ref _disposed) != 0 || _connection == null || _transaction == null)
                    throw new ObjectDisposedException(nameof(ProjectionSnapshotRows));

                var connection = _connection;
                var transaction = _transaction;

                // Buffered=false streams rows through the explicit read transaction without
                // materializing the tenant's full metadata set.
                var rows = connection.Query<FileMetadataRow>(
                    ReadRowsSql,
                    new { tenantId = _tenantId },
                    transaction: transaction,
                    buffered: false);

                foreach (var row in rows)
                {
                    ct.ThrowIfCancellationRequested();
                    yield return row.ToFileMetadata();
                }
            }

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) != 0)
                    return;

                try
                {
                    _transaction?.Dispose();
                }
                finally
                {
                    _transaction = null;
                    _connection?.Dispose();
                    _connection = null;
                }
            }
        }
    }
}
