using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace Locus.Storage.Data
{
    public partial class MetadataRepository
    {
        private const int ProjectionUndoMaxRows = 4096;
        private const long ProjectionUndoMaxBytes = 8L * 1024 * 1024;

        private readonly ConcurrentDictionary<string, ProjectionBaseline> _projectionBaselines =
            new ConcurrentDictionary<string, ProjectionBaseline>(StringComparer.Ordinal);

        internal sealed class ProjectionBaseline
        {
            public SqliteConnection MainConnection { get; set; } = null!;

            public long DataVersion { get; set; }

            public byte[] Digest { get; set; } = Array.Empty<byte>();

            public long CursorOffset { get; set; }

            public int FileCount { get; set; }

            public IReadOnlyDictionary<string, int>? Counts { get; set; }
        }

        private const string DropProjectionTrackingSql = @"
DROP TRIGGER IF EXISTS temp.projection_undo_before_delete;
DROP TRIGGER IF EXISTS temp.projection_undo_before_update;
DROP TRIGGER IF EXISTS temp.projection_undo_before_insert;
DROP TRIGGER IF EXISTS temp.projection_undo_after_insert;
DROP TABLE IF EXISTS temp.projection_undo;
DROP TABLE IF EXISTS temp.projection_watch;";

        private static readonly Lazy<string> ProjectionTrackingInstallSql =
            new Lazy<string>(BuildProjectionTrackingInstallSql);

        private static string BuildProjectionTrackingInstallSql()
        {
            var columns = string.Join(", ", ProjectionFileColumnNames);
            var oldColumns = string.Join(", ", ProjectionFileColumnNames.Select(column => "OLD." + column));
            var oldBytes = BuildProjectionTextBytesExpression("OLD.");
            var keyBytes = "COALESCE(length(CAST(NEW.file_key AS BLOB)), 0)";
            var existingRowBytes = "(SELECT " + BuildProjectionTextBytesExpression(string.Empty) +
                " FROM main.files WHERE file_key = NEW.file_key)";
            var maxRows = ProjectionUndoMaxRows.ToString(CultureInfo.InvariantCulture);
            var maxBytes = ProjectionUndoMaxBytes.ToString(CultureInfo.InvariantCulture);
            string InvalidateBeforeInsert(string rowBytes) =>
                "    UPDATE projection_watch SET valid = 0 WHERE valid = 1 AND (n + 1 > " + maxRows +
                " OR bytes + " + rowBytes + " > " + maxBytes + ");";

            var sql = new StringBuilder();
            sql.AppendLine(DropProjectionTrackingSql);
            sql.AppendLine("CREATE TEMP TABLE projection_undo AS SELECT *, 1 AS existed FROM main.files WHERE 0;");
            sql.AppendLine("CREATE UNIQUE INDEX projection_undo_file_key ON projection_undo(file_key);");
            sql.AppendLine("CREATE TEMP TABLE projection_watch AS SELECT 1 AS valid, 0 AS n, 0 AS bytes;");

            sql.AppendLine("CREATE TEMP TRIGGER projection_undo_before_delete BEFORE DELETE ON main.files");
            sql.AppendLine("WHEN (SELECT valid FROM projection_watch) = 1");
            sql.AppendLine(" AND NOT EXISTS (SELECT 1 FROM projection_undo WHERE file_key = OLD.file_key)");
            sql.AppendLine("BEGIN");
            sql.AppendLine(InvalidateBeforeInsert(oldBytes));
            sql.AppendLine("    INSERT INTO projection_undo (" + columns + ", existed)");
            sql.AppendLine("    SELECT " + oldColumns + ", 1 WHERE (SELECT valid FROM projection_watch) = 1;");
            sql.AppendLine("    UPDATE projection_watch SET n = n + 1, bytes = bytes + " + oldBytes + " WHERE valid = 1;");
            sql.AppendLine("END;");

            sql.AppendLine("CREATE TEMP TRIGGER projection_undo_before_update BEFORE UPDATE ON main.files");
            sql.AppendLine("WHEN (SELECT valid FROM projection_watch) = 1");
            sql.AppendLine(" AND (NEW.file_key IS NOT OLD.file_key");
            sql.AppendLine("      OR NOT EXISTS (SELECT 1 FROM projection_undo WHERE file_key = OLD.file_key))");
            sql.AppendLine("BEGIN");
            sql.AppendLine("    UPDATE projection_watch SET valid = 0 WHERE valid = 1 AND (NEW.file_key IS NOT OLD.file_key");
            sql.AppendLine("      OR n + 1 > " + maxRows + " OR bytes + " + oldBytes + " > " + maxBytes + ");");
            sql.AppendLine("    INSERT INTO projection_undo (" + columns + ", existed)");
            sql.AppendLine("    SELECT " + oldColumns + ", 1 WHERE NEW.file_key IS OLD.file_key");
            sql.AppendLine("      AND (SELECT valid FROM projection_watch) = 1;");
            sql.AppendLine("    UPDATE projection_watch SET n = n + 1, bytes = bytes + " + oldBytes +
                " WHERE NEW.file_key IS OLD.file_key AND valid = 1;");
            sql.AppendLine("END;");

            sql.AppendLine("CREATE TEMP TRIGGER projection_undo_before_insert BEFORE INSERT ON main.files");
            sql.AppendLine("WHEN (SELECT valid FROM projection_watch) = 1");
            sql.AppendLine(" AND EXISTS (SELECT 1 FROM main.files WHERE file_key = NEW.file_key)");
            sql.AppendLine(" AND NOT EXISTS (SELECT 1 FROM projection_undo WHERE file_key = NEW.file_key)");
            sql.AppendLine("BEGIN");
            sql.AppendLine(InvalidateBeforeInsert(existingRowBytes));
            sql.AppendLine("    INSERT INTO projection_undo (" + columns + ", existed)");
            sql.AppendLine("    SELECT " + columns + ", 1 FROM main.files WHERE file_key = NEW.file_key");
            sql.AppendLine("      AND (SELECT valid FROM projection_watch) = 1;");
            sql.AppendLine("    UPDATE projection_watch SET n = n + 1, bytes = bytes + " + existingRowBytes + " WHERE valid = 1;");
            sql.AppendLine("END;");

            sql.AppendLine("CREATE TEMP TRIGGER projection_undo_after_insert AFTER INSERT ON main.files");
            sql.AppendLine("WHEN (SELECT valid FROM projection_watch) = 1");
            sql.AppendLine(" AND NOT EXISTS (SELECT 1 FROM projection_undo WHERE file_key = NEW.file_key)");
            sql.AppendLine("BEGIN");
            sql.AppendLine(InvalidateBeforeInsert(keyBytes));
            sql.AppendLine("    INSERT INTO projection_undo (file_key, existed)");
            sql.AppendLine("    SELECT NEW.file_key, 0 WHERE (SELECT valid FROM projection_watch) = 1;");
            sql.AppendLine("    UPDATE projection_watch SET n = n + 1, bytes = bytes + " + keyBytes + " WHERE valid = 1;");
            sql.AppendLine("END;");

            return sql.ToString();
        }

        private static string BuildProjectionTextBytesExpression(string prefix)
        {
            return string.Join(" + ", ProjectionFileColumnNames.Select(column =>
                "COALESCE(length(CAST(" + prefix + column + " AS BLOB)), 0)"));
        }

        private static long ReadTotalChanges(SqliteConnection connection)
        {
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT total_changes();";
            return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
        }

        private void TryRegisterProjectionBaseline(
            string tenantId,
            SqliteConnection mainConnection,
            long dataVersion,
            long totalChanges,
            byte[] digest,
            long cursorOffset,
            int fileCount,
            IReadOnlyDictionary<string, int>? counts)
        {
            lock (GetDatabaseLock(tenantId))
            lock (GetCacheMutationLock(tenantId))
            {
                if (_disposed)
                    return;

                SqliteConnection? activeConnection = null;
                var installed = false;
                try
                {
                    activeConnection = GetDatabase(tenantId);
                    if (!ReferenceEquals(activeConnection, mainConnection)
                        || HasOutstandingPersistenceForTenant(tenantId)
                        || ReadMainDataVersion(activeConnection, transaction: null) != dataVersion
                        || ReadTotalChanges(activeConnection) != totalChanges)
                    {
                        return;
                    }

                    if (!DurableProjectionTrackingEnabled)
                        TryDisableInstalledDurableTracking(tenantId, activeConnection);

                    if (DurableProjectionTrackingEnabled)
                    {
                        if (!TryInstallDurableProjectionBaseline(
                            tenantId,
                            activeConnection,
                            dataVersion,
                            totalChanges,
                            digest,
                            cursorOffset,
                            fileCount,
                            counts))
                        {
                            return;
                        }

                        installed = true;
                        _projectionBaselines.TryRemove(tenantId, out _);
                        TryDropProjectionTracking(activeConnection, tenantId);
                        return;
                    }
                    ExecuteProjectionTrackingSql(activeConnection, ProjectionTrackingInstallSql.Value);
                    _projectionBaselines[tenantId] = new ProjectionBaseline
                    {
                        MainConnection = activeConnection,
                        DataVersion = dataVersion,
                        Digest = digest,
                        CursorOffset = cursorOffset,
                        FileCount = fileCount,
                        Counts = counts
                    };
                    installed = true;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(
                        ex,
                        "Failed to install incremental projection baseline for tenant {TenantId}; falling back to full snapshots.",
                        tenantId);
                }
                finally
                {
                    if (!installed)
                    {
                        InvalidateProjectionBaseline(tenantId, mainConnection, activeConnection);
                        if (activeConnection != null && ReferenceEquals(activeConnection, mainConnection))
                            TryDropProjectionTracking(activeConnection, tenantId);
                    }
                }
            }
        }

        private void InvalidateProjectionBaseline(
            string tenantId,
            SqliteConnection capturedConnection,
            SqliteConnection? activeConnection)
        {
            if (!_projectionBaselines.TryGetValue(tenantId, out var existing))
                return;

            if (activeConnection != null
                && !ReferenceEquals(activeConnection, capturedConnection)
                && ReferenceEquals(existing.MainConnection, activeConnection))
            {
                return;
            }

            _projectionBaselines.TryRemove(tenantId, out _);
        }

        private void TryDropProjectionTracking(SqliteConnection connection, string tenantId)
        {
            try
            {
                ExecuteProjectionTrackingSql(connection, DropProjectionTrackingSql);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "Failed to clean up incremental projection tracking for tenant {TenantId}.",
                    tenantId);
            }
        }

        private static void ExecuteProjectionTrackingSql(SqliteConnection connection, string sql)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }

        internal bool HasTempProjectionTracking(string tenantId)
        {
            lock (GetDatabaseLock(tenantId))
            {
                if (!_databases.TryGetValue(tenantId, out var lazyConnection)
                    || !lazyConnection.IsValueCreated)
                    return false;

                using var command = lazyConnection.Value.CreateCommand();
                command.CommandText =
                    "SELECT COUNT(*) FROM temp.sqlite_master WHERE type IN ('table', 'trigger') " +
                    "AND (name LIKE 'projection_undo%' OR name = 'projection_watch');";
                return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture) > 0L;
            }
        }

        internal bool HasInMemoryProjectionBaseline(string tenantId)
            => _projectionBaselines.ContainsKey(tenantId);
    }
}
