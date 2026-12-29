using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Locus.Storage;
using Microsoft.Data.Sqlite;

namespace Locus.Storage.Data
{
    public partial class MetadataRepository : IImportOperationIndexStore
    {
        private const string ImportOperationIndexName = "idx_files_tenant_import_operation_id";

        // SQLite expression index over the existing metadata_json payload. It is maintained
        // automatically by SQLite for every insert/update/delete, so cleanup removes stale
        // mappings and rows written by journal replay are indexed without a backfill scan.
        private static readonly string ImportOperationExpression =
            "CASE WHEN json_valid(metadata_json) THEN json_extract(metadata_json, '$.\""
            + ImportOperationMetadata.Key
            + "\"') ELSE NULL END";

        private static readonly string ImportOperationIndexDdl =
            "CREATE INDEX IF NOT EXISTS " + ImportOperationIndexName + " ON files ("
            + "tenant_id, "
            + ImportOperationExpression
            + ", created_at, file_key);";

        private static readonly string ImportOperationLookupSql =
            "SELECT file_key FROM files WHERE tenant_id = @tenantId AND "
            + ImportOperationExpression
            + " = @operationId ORDER BY created_at ASC, file_key ASC LIMIT 1;";

        private readonly ConcurrentDictionary<string, SqliteConnection> _importOperationIndexReadyConnections =
            new ConcurrentDictionary<string, SqliteConnection>(StringComparer.Ordinal);

        internal Task<string?> GetImportOperationFileKeyAsync(
            string tenantId,
            string operationId,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(operationId))
                throw new ArgumentException("OperationId cannot be empty", nameof(operationId));

            ct.ThrowIfCancellationRequested();

            if (_disposed)
                throw new ObjectDisposedException(nameof(MetadataRepository));

            // Make write-behind rows for this tenant visible before the keyed lookup. Other
            // tenants are deliberately left untouched, matching the paged read contract.
            if (_enableBackgroundPersistence && !DrainPersistenceQueueForTenant(tenantId))
                throw new InvalidOperationException(
                    $"Failed to drain pending metadata persistence for tenant '{tenantId}' before import operation lookup.");

            ct.ThrowIfCancellationRequested();

            lock (GetDatabaseLock(tenantId))
            {
                var conn = GetDatabase(tenantId);
                EnsureImportOperationIndex(tenantId, conn);

                using (var cmd = conn.CreateCommand())
                {
                    cmd.CommandText = ImportOperationLookupSql;
                    cmd.Parameters.AddWithValue("@tenantId", tenantId);
                    cmd.Parameters.AddWithValue("@operationId", operationId);
                    var result = cmd.ExecuteScalar();
                    if (result == null || result == DBNull.Value)
                        return Task.FromResult<string?>(null);

                    return Task.FromResult<string?>(
                        Convert.ToString(result, CultureInfo.InvariantCulture));
                }
            }
        }

        Task<string?> IImportOperationIndexStore.FindImportOperationFileKeyAsync(
            string tenantId,
            string operationId,
            CancellationToken ct)
        {
            return GetImportOperationFileKeyAsync(tenantId, operationId, ct);
        }

        private void EnsureImportOperationIndex(string tenantId, SqliteConnection connection)
        {
            if (_importOperationIndexReadyConnections.TryGetValue(tenantId, out var readyConnection)
                && ReferenceEquals(readyConnection, connection))
            {
                return;
            }

            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = ImportOperationIndexDdl;
                cmd.ExecuteNonQuery();
            }

            _importOperationIndexReadyConnections[tenantId] = connection;
        }
    }
}
