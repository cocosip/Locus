using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;

namespace Locus.Storage.Data
{
    public partial class MetadataRepository
    {
        internal bool PrivateEmptyRebuildEnabled { get; set; }

        private static readonly (string Name, string[] Columns)[] PrivateKnownProjectionIndexes =
        {
            ("idx_files_status", new[] { "status" }),
            ("idx_files_created_at", new[] { "created_at" }),
            ("idx_files_tenant_status_completed_at", new[] { "tenant_id", "status", "completed_at", "file_key" }),
            ("idx_files_tenant_status_last_failed_at", new[] { "tenant_id", "status", "last_failed_at", "file_key" }),
            ("idx_files_tenant_status_created_at", new[] { "tenant_id", "status", "created_at", "file_key" }),
            ("idx_files_tenant_physical_path", new[] { "tenant_id", "physical_path" }),
            ("idx_files_tenant_created_at_file_key", new[] { "tenant_id", "created_at", "file_key" })
        };

        private ProjectionRebuild? TryBeginPrivateProjectionRebuild(
            string tenantId,
            SqliteConnection mainConnection,
            SqliteConnection stagingConnection)
        {
            var transaction = stagingConnection.BeginTransaction(deferred: false);
            try
            {
                if (!IsPrivateEmptyRebuildEligible(stagingConnection, transaction))
                {
                    transaction.Rollback();
                    transaction.Dispose();
                    return null;
                }

                var mainDataVersion = ReadMainDataVersion(stagingConnection, transaction);
                DropKnownProjectionIndexes(stagingConnection, transaction);
                _projectionBaselines.TryRemove(tenantId, out _);
                return new ProjectionRebuild(
                    this,
                    tenantId,
                    mainConnection,
                    stagingConnection,
                    transaction,
                    mainDataVersion,
                    privateRebuild: true);
            }
            catch
            {
                try { transaction.Rollback(); } catch { }
                try { transaction.Dispose(); } catch { }
                throw;
            }
        }

        private static bool IsPrivateEmptyRebuildEligible(
            SqliteConnection connection,
            SqliteTransaction transaction)
        {
            if (PrivateRowExists(connection, transaction, "SELECT 1 FROM main.files LIMIT 1;"))
                return false;
            if (PrivateRowExists(connection, transaction,
                "SELECT 1 FROM main.sqlite_master WHERE type = 'trigger' LIMIT 1;"))
            {
                return false;
            }
            if (ProjectionPendingTableExists(connection, transaction)
                || ProjectionGenerationTableExists(connection, transaction))
            {
                return false;
            }
            return HasExpectedProjectionIndexes(connection, transaction);
        }

        private static bool PrivateRowExists(
            SqliteConnection connection,
            SqliteTransaction transaction,
            string sql)
        {
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = sql;
            return command.ExecuteScalar() != null;
        }

        private static bool HasExpectedProjectionIndexes(
            SqliteConnection connection,
            SqliteTransaction transaction)
        {
            var expectedNames = new HashSet<string>(StringComparer.Ordinal);
            foreach (var index in PrivateKnownProjectionIndexes)
                expectedNames.Add(index.Name);

            var seen = new HashSet<string>(StringComparer.Ordinal);
            using (var command = connection.CreateCommand())
            {
                command.Transaction = transaction;
                command.CommandText = "PRAGMA main.index_list('files');";
                using var reader = command.ExecuteReader();
                while (reader.Read())
                {
                    var name = reader.IsDBNull(1) ? null : reader.GetString(1);
                    var isUnique = reader.GetInt64(2) != 0;
                    var origin = reader.IsDBNull(3) ? string.Empty : reader.GetString(3);
                    var isPartial = reader.GetInt64(4) != 0;
                    if (string.Equals(origin, "pk", StringComparison.Ordinal))
                    {
                        if (!isUnique)
                            return false;
                        continue;
                    }

                    if (!string.Equals(origin, "c", StringComparison.Ordinal)
                        || name == null
                        || isUnique
                        || isPartial
                        || !expectedNames.Contains(name)
                        || !seen.Add(name))
                    {
                        return false;
                    }
                }
            }

            if (seen.Count != PrivateKnownProjectionIndexes.Length)
                return false;

            foreach (var index in PrivateKnownProjectionIndexes)
            {
                if (!IndexDefinitionMatches(connection, transaction, index.Name, index.Columns))
                    return false;
            }

            return true;
        }

        private static bool IndexDefinitionMatches(
            SqliteConnection connection,
            SqliteTransaction transaction,
            string indexName,
            string[] expectedColumns)
        {
            var names = new List<string>(expectedColumns.Length);
            using (var command = connection.CreateCommand())
            {
                command.Transaction = transaction;
                command.CommandText = "PRAGMA main.index_xinfo('" + indexName + "');";
                using var reader = command.ExecuteReader();
                while (reader.Read())
                {
                    if (reader.GetInt64(5) == 0)
                        continue;
                    if (reader.IsDBNull(2)
                        || reader.GetInt64(3) != 0
                        || !string.Equals(reader.GetString(4), "BINARY", StringComparison.OrdinalIgnoreCase))
                    {
                        return false;
                    }

                    names.Add(reader.GetString(2));
                }
            }

            if (names.Count != expectedColumns.Length)
                return false;

            for (var i = 0; i < expectedColumns.Length; i++)
            {
                if (!string.Equals(names[i], expectedColumns[i], StringComparison.Ordinal))
                    return false;
            }

            return true;
        }

        private static void DropKnownProjectionIndexes(
            SqliteConnection connection,
            SqliteTransaction transaction)
        {
            foreach (var index in PrivateKnownProjectionIndexes)
            {
                using var command = connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = "DROP INDEX main.\"" + index.Name + "\";";
                command.ExecuteNonQuery();
            }
        }

        private static void ValidatePrivateProjectionIndexes(
            SqliteConnection connection,
            SqliteTransaction transaction,
            string tenantId)
        {
            if (!HasExpectedProjectionIndexes(connection, transaction))
            {
                throw new InvalidDataException(
                    $"Projection rebuild index validation failed for tenant '{tenantId}'.");
            }
        }

        private static void ValidatePrivateIntegrity(
            SqliteConnection connection,
            SqliteTransaction transaction,
            string tenantId)
        {
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "PRAGMA main.integrity_check;";
            using var reader = command.ExecuteReader();
            var rows = 0;
            string? result = null;
            while (reader.Read())
            {
                rows++;
                result = reader.IsDBNull(0) ? null : reader.GetString(0);
            }

            if (rows != 1 || !string.Equals(result, "ok", StringComparison.Ordinal))
            {
                throw new InvalidDataException(
                    $"Projection rebuild integrity validation failed for tenant '{tenantId}': {result ?? "unknown"}.");
            }
        }

        internal sealed partial class ProjectionRebuild
        {
            private Task FlushPrivateAsync(CancellationToken ct)
            {
                RequireStagingTransaction();
                DisposeCommands();
                try
                {
                    ct.ThrowIfCancellationRequested();
                    _flushed = true;
                    return Task.CompletedTask;
                }
                catch
                {
                    RollbackPrivateTransaction();
                    throw;
                }
            }

            private void PublishPrivateLocked(CancellationToken ct)
            {
                var transaction = _stagingTransaction;
                if (transaction == null)
                    throw new InvalidOperationException("Projection rebuild private transaction is not active.");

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
                    _repository.ReportProjectionProbe("before-index");
                    // Temporary 32 MiB SQLite page-cache budget hint for this offline index build on
                    // the dedicated non-pooled staging connection; temp_store stays FILE (spillable)
                    // and sync/durability pragmas are untouched.
                    using (var cacheCommand = _connection.CreateCommand())
                    {
                        cacheCommand.Transaction = transaction;
                        cacheCommand.CommandText = "PRAGMA main.cache_size = -32768;";
                        cacheCommand.ExecuteNonQuery();
                    }
                    using (var indexCommand = _connection.CreateCommand())
                    {
                        indexCommand.Transaction = transaction;
                        indexCommand.CommandText = FilesIndexDdl;
                        indexCommand.ExecuteNonQuery();
                    }

                    ct.ThrowIfCancellationRequested();
                    _repository.ReportProjectionProbe("after-index");
                    ValidatePrivateProjectionIndexes(_connection, transaction, _tenantId);
                    ct.ThrowIfCancellationRequested();
                    ValidatePrivateIntegrity(_connection, transaction, _tenantId);
                    ct.ThrowIfCancellationRequested();
                    _repository.ReportProjectionProbe("after-index-validation");

                    WriteCompletion(transaction);
                    ct.ThrowIfCancellationRequested();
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
                finally
                {
                    if (ReferenceEquals(_stagingTransaction, transaction))
                        _stagingTransaction = null;
                    try { transaction.Dispose(); } catch { }
                }
            }

            private void RollbackPrivateTransaction()
            {
                var transaction = _stagingTransaction;
                _stagingTransaction = null;
                if (transaction == null)
                    return;
                try { transaction.Rollback(); } catch { }
                try { transaction.Dispose(); } catch { }
            }
        }
    }
}
