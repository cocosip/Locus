using System;
using System.Buffers;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace Locus.Storage.Data
{
    public partial class MetadataRepository
    {
        internal bool DurableProjectionTrackingEnabled { get; set; }

        private const int DurableProjectionSchemaVersion = 1;

        private const string DurableProjectionUndoTable = "projection_durable_undo";
        private const string DurableProjectionWatchTable = "projection_durable_watch";
        private const string DurableProjectionStateTable = "projection_durable_state";

        private static readonly string[] DurableProjectionTriggerNames =
        {
            "projection_durable_undo_before_delete",
            "projection_durable_undo_before_update",
            "projection_durable_undo_before_insert",
            "projection_durable_undo_after_insert"
        };

        private sealed class DurableProjectionTrackingDefinition
        {
            public string InstallSql { get; set; } = string.Empty;
            public Dictionary<string, string> TriggerDefinitions { get; set; } = new(StringComparer.Ordinal);
            public byte[] TriggerDigest { get; set; } = Array.Empty<byte>();
        }

        private static readonly Lazy<DurableProjectionTrackingDefinition> DurableProjectionTracking =
            new(BuildDurableProjectionTrackingDefinition, LazyThreadSafetyMode.ExecutionAndPublication);

        internal sealed class DurableProjectionBaseline
        {
            public byte[] Digest { get; set; } = Array.Empty<byte>();
            public long CursorOffset { get; set; }
            public int FileCount { get; set; }
            public long Generation { get; set; }
            public IReadOnlyDictionary<string, int>? Counts { get; set; }
            public long BaseOffset { get; set; }
            public long TailOffset { get; set; }
            public long MainConnectionDataVersion { get; set; }
            public long MainConnectionTotalChanges { get; set; }
        }

        private void TryDisableInstalledDurableTracking(string tenantId, SqliteConnection? connection)
        {
            if (connection == null)
                return;

            try
            {
                var triggerNames = string.Join(
                    ", ",
                    DurableProjectionTriggerNames.Select(name => "'" + name + "'"));
                using (var check = connection.CreateCommand())
                {
                    check.CommandText =
                        "SELECT COUNT(*) FROM main.sqlite_master WHERE type = 'trigger' AND name IN (" +
                        triggerNames + ");";
                    if (!(check.ExecuteScalar() is long count) || count == 0L)
                        return;
                }

                var expected = DurableProjectionTracking.Value.TriggerDefinitions;
                using var transaction = connection.BeginTransaction(deferred: false);
                try
                {
                    var sql = new StringBuilder();
                    using (var command = connection.CreateCommand())
                    {
                        command.Transaction = transaction;
                        command.CommandText =
                            "SELECT name, sql FROM main.sqlite_master WHERE type = 'trigger' AND name IN (" +
                            triggerNames + ");";
                        using var reader = command.ExecuteReader();
                        while (reader.Read())
                        {
                            if (reader.IsDBNull(0) || reader.IsDBNull(1))
                                continue;

                            var name = reader.GetString(0);
                            if (!expected.TryGetValue(name, out var expectedSql)
                                || !string.Equals(
                                    NormalizeDurableSql(reader.GetString(1)),
                                    expectedSql,
                                    StringComparison.Ordinal))
                            {
                                continue;
                            }

                            sql.AppendLine("DROP TRIGGER IF EXISTS main." + name + ";");
                        }
                    }

                    if (sql.Length > 0)
                        ExecuteDurableSql(connection, transaction, sql.ToString());
                    transaction.Commit();
                }
                catch
                {
                    try { transaction.Rollback(); } catch { }
                    throw;
                }
            }
            catch (Exception ex) when (ex is SqliteException
                || ex is InvalidOperationException
                || ex is IOException)
            {
                _logger.LogWarning(
                    ex,
                    "Failed to deactivate durable projection tracking triggers for tenant {TenantId} while durable tracking is disabled.",
                    tenantId);
            }
        }

        private static DurableProjectionTrackingDefinition BuildDurableProjectionTrackingDefinition()
        {
            var columns = string.Join(", ", ProjectionFileColumnNames);
            var oldColumns = string.Join(", ", ProjectionFileColumnNames.Select(column => "OLD." + column));
            var oldBytes = BuildProjectionTextBytesExpression("OLD.");
            var keyBytes = "COALESCE(length(CAST(NEW.file_key AS BLOB)), 0)";
            var existingRowBytes = "(SELECT " + BuildProjectionTextBytesExpression(string.Empty) +
                " FROM main.files WHERE file_key = NEW.file_key)";
            var maxRows = ProjectionUndoMaxRows.ToString(CultureInfo.InvariantCulture);
            var maxBytes = ProjectionUndoMaxBytes.ToString(CultureInfo.InvariantCulture);

            var beforeDelete = TriggerSql(
                "projection_durable_undo_before_delete", "BEFORE DELETE ON main.files",
                "WHEN (SELECT valid FROM main.projection_durable_watch WHERE slot = 1) = 1",
                " AND NOT EXISTS (SELECT 1 FROM main.projection_durable_undo WHERE file_key = OLD.file_key)",
                "BEGIN",
                "    UPDATE projection_durable_watch SET valid = 0 WHERE slot = 1 AND valid = 1 AND (n + 1 > " + maxRows +
                " OR bytes + " + oldBytes + " > " + maxBytes + ");",
                "    INSERT INTO projection_durable_undo (" + columns + ", existed)",
                "    SELECT " + oldColumns + ", 1 WHERE (SELECT valid FROM main.projection_durable_watch WHERE slot = 1) = 1;",
                "    UPDATE projection_durable_watch SET n = n + 1, bytes = bytes + " + oldBytes + " WHERE slot = 1 AND valid = 1;",
                "END");

            var beforeUpdate = TriggerSql(
                "projection_durable_undo_before_update", "BEFORE UPDATE ON main.files",
                "WHEN (SELECT valid FROM main.projection_durable_watch WHERE slot = 1) = 1",
                " AND (NEW.file_key IS NOT OLD.file_key",
                "      OR NOT EXISTS (SELECT 1 FROM main.projection_durable_undo WHERE file_key = OLD.file_key))",
                "BEGIN",
                "    UPDATE projection_durable_watch SET valid = 0 WHERE slot = 1 AND valid = 1 AND (NEW.file_key IS NOT OLD.file_key",
                "      OR n + 1 > " + maxRows + " OR bytes + " + oldBytes + " > " + maxBytes + ");",
                "    INSERT INTO projection_durable_undo (" + columns + ", existed)",
                "    SELECT " + oldColumns + ", 1 WHERE NEW.file_key IS OLD.file_key",
                "      AND (SELECT valid FROM main.projection_durable_watch WHERE slot = 1) = 1;",
                "    UPDATE projection_durable_watch SET n = n + 1, bytes = bytes + " + oldBytes,
                " WHERE slot = 1 AND NEW.file_key IS OLD.file_key AND valid = 1;",
                "END");

            var beforeInsert = TriggerSql(
                "projection_durable_undo_before_insert", "BEFORE INSERT ON main.files",
                "WHEN (SELECT valid FROM main.projection_durable_watch WHERE slot = 1) = 1",
                " AND EXISTS (SELECT 1 FROM main.files WHERE file_key = NEW.file_key)",
                " AND NOT EXISTS (SELECT 1 FROM main.projection_durable_undo WHERE file_key = NEW.file_key)",
                "BEGIN",
                "    UPDATE projection_durable_watch SET valid = 0 WHERE slot = 1 AND valid = 1 AND (n + 1 > " + maxRows +
                " OR bytes + " + existingRowBytes + " > " + maxBytes + ");",
                "    INSERT INTO projection_durable_undo (" + columns + ", existed)",
                "    SELECT " + columns + ", 1 FROM main.files WHERE file_key = NEW.file_key",
                "      AND (SELECT valid FROM main.projection_durable_watch WHERE slot = 1) = 1;",
                "    UPDATE projection_durable_watch SET n = n + 1, bytes = bytes + " + existingRowBytes +
                " WHERE slot = 1 AND valid = 1;",
                "END");

            var afterInsert = TriggerSql(
                "projection_durable_undo_after_insert", "AFTER INSERT ON main.files",
                "WHEN (SELECT valid FROM main.projection_durable_watch WHERE slot = 1) = 1",
                " AND NOT EXISTS (SELECT 1 FROM main.projection_durable_undo WHERE file_key = NEW.file_key)",
                "BEGIN",
                "    UPDATE projection_durable_watch SET valid = 0 WHERE slot = 1 AND valid = 1 AND (n + 1 > " + maxRows +
                " OR bytes + " + keyBytes + " > " + maxBytes + ");",
                "    INSERT INTO projection_durable_undo (file_key, existed)",
                "    SELECT NEW.file_key, 0 WHERE (SELECT valid FROM main.projection_durable_watch WHERE slot = 1) = 1;",
                "    UPDATE projection_durable_watch SET n = n + 1, bytes = bytes + " + keyBytes + " WHERE slot = 1 AND valid = 1;",
                "END");

            var triggerDefinitions = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                [DurableProjectionTriggerNames[0]] = NormalizeDurableSql(beforeDelete),
                [DurableProjectionTriggerNames[1]] = NormalizeDurableSql(beforeUpdate),
                [DurableProjectionTriggerNames[2]] = NormalizeDurableSql(beforeInsert),
                [DurableProjectionTriggerNames[3]] = NormalizeDurableSql(afterInsert)
            };

            var sql = new StringBuilder();
            foreach (var triggerName in DurableProjectionTriggerNames)
                sql.AppendLine("DROP TRIGGER IF EXISTS main." + triggerName + ";");
            sql.AppendLine("DROP TABLE IF EXISTS main." + DurableProjectionStateTable + ";");
            sql.AppendLine("DROP TABLE IF EXISTS main." + DurableProjectionWatchTable + ";");
            sql.AppendLine("DROP TABLE IF EXISTS main." + DurableProjectionUndoTable + ";");
            sql.AppendLine("CREATE TABLE main." + DurableProjectionUndoTable + " (");
            sql.AppendLine("    file_key TEXT NOT NULL PRIMARY KEY,");
            sql.AppendLine("    tenant_id TEXT,");
            sql.AppendLine("    volume_id TEXT,");
            sql.AppendLine("    physical_path TEXT,");
            sql.AppendLine("    directory_path TEXT,");
            sql.AppendLine("    file_size INTEGER,");
            sql.AppendLine("    created_at TEXT,");
            sql.AppendLine("    status INTEGER,");
            sql.AppendLine("    retry_count INTEGER,");
            sql.AppendLine("    last_failed_at TEXT,");
            sql.AppendLine("    last_error TEXT,");
            sql.AppendLine("    processing_start_time TEXT,");
            sql.AppendLine("    completed_at TEXT,");
            sql.AppendLine("    delete_succeeded_at TEXT,");
            sql.AppendLine("    dead_lettered_at TEXT,");
            sql.AppendLine("    available_for_processing_at TEXT,");
            sql.AppendLine("    original_file_name TEXT,");
            sql.AppendLine("    file_extension TEXT,");
            sql.AppendLine("    metadata_json TEXT,");
            sql.AppendLine("    existed INTEGER NOT NULL CHECK(existed IN (0, 1))");
            sql.AppendLine(");");
            sql.AppendLine("CREATE TABLE main." + DurableProjectionWatchTable + " (");
            sql.AppendLine("    slot INTEGER PRIMARY KEY CHECK(slot = 1),");
            sql.AppendLine("    valid INTEGER NOT NULL CHECK(valid IN (0, 1)),");
            sql.AppendLine("    n INTEGER NOT NULL CHECK(n >= 0),");
            sql.AppendLine("    bytes INTEGER NOT NULL CHECK(bytes >= 0)");
            sql.AppendLine(");");
            sql.AppendLine("INSERT INTO main." + DurableProjectionWatchTable + " (slot, valid, n, bytes) VALUES (1, 1, 0, 0);");
            sql.AppendLine("CREATE TABLE main." + DurableProjectionStateTable + " (");
            sql.AppendLine("    slot INTEGER PRIMARY KEY CHECK(slot = 1),");
            sql.AppendLine("    tenant_id TEXT NOT NULL,");
            sql.AppendLine("    digest BLOB NOT NULL,");
            sql.AppendLine("    cursor_offset INTEGER NOT NULL CHECK(cursor_offset >= 0),");
            sql.AppendLine("    file_count INTEGER NOT NULL CHECK(file_count >= 0),");
            sql.AppendLine("    generation INTEGER NOT NULL CHECK(generation >= 0),");
            sql.AppendLine("    undo_max_rows INTEGER NOT NULL CHECK(undo_max_rows > 0),");
            sql.AppendLine("    undo_max_bytes INTEGER NOT NULL CHECK(undo_max_bytes > 0),");
            sql.AppendLine("    schema_version INTEGER NOT NULL CHECK(schema_version > 0),");
            sql.AppendLine("    trigger_digest BLOB NOT NULL,");
            sql.AppendLine("    counts_json TEXT,");
            sql.AppendLine("    row_witness BLOB NOT NULL,");
            sql.AppendLine("    binding_witness BLOB NOT NULL");
            sql.AppendLine(");");
            sql.AppendLine(beforeDelete + ";");
            sql.AppendLine(beforeUpdate + ";");
            sql.AppendLine(beforeInsert + ";");
            sql.AppendLine(afterInsert + ";");

            return new DurableProjectionTrackingDefinition
            {
                InstallSql = sql.ToString(),
                TriggerDefinitions = triggerDefinitions,
                TriggerDigest = ComputeDurableTriggerDigest(triggerDefinitions)
            };
        }

        private static string TriggerSql(string name, string action, params string[] lines)
        {
            var builder = new StringBuilder();
            builder.Append("CREATE TRIGGER ").Append(name).Append('\n').Append(action);
            foreach (var line in lines)
                builder.Append('\n').Append(line);
            return builder.ToString();
        }

        private static string NormalizeDurableSql(string? sql)
        {
            if (string.IsNullOrWhiteSpace(sql))
                return string.Empty;
            var trimmed = sql!.Trim();
            if (trimmed.EndsWith(";", StringComparison.Ordinal))
                trimmed = trimmed.Substring(0, trimmed.Length - 1).TrimEnd();
            var builder = new StringBuilder(trimmed.Length);
            var pendingSpace = false;
            foreach (var ch in trimmed)
            {
                if (char.IsWhiteSpace(ch))
                {
                    pendingSpace = builder.Length > 0;
                    continue;
                }

                if (pendingSpace)
                {
                    builder.Append(' ');
                    pendingSpace = false;
                }

                builder.Append(ch);
            }

            return builder.ToString();
        }

        private static byte[] ComputeDurableTriggerDigest(IReadOnlyDictionary<string, string> definitions)
        {
            using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            AppendDurableWitnessString(hash, "locus.projection.durable.trigger.v1");
            foreach (var name in DurableProjectionTriggerNames)
            {
                AppendDurableWitnessString(hash, name);
                AppendDurableWitnessString(hash, definitions.TryGetValue(name, out var sql) ? sql : null);
            }

            return hash.GetHashAndReset();
        }

        private static byte[] ComputeDurableBaselineBindingWitness(
            string tenantId,
            byte[] digest,
            long cursorOffset,
            int fileCount,
            long generation,
            int undoMaxRows,
            long undoMaxBytes,
            int schemaVersion,
            byte[] triggerDigest,
            string? countsJson,
            byte[] rowWitness)
        {
            using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            AppendDurableWitnessString(hash, "locus.projection.durable.binding.v1");
            AppendDurableWitnessString(hash, tenantId);
            AppendDurableWitnessBytes(hash, digest);
            AppendDurableWitnessInt64(hash, cursorOffset);
            AppendDurableWitnessInt64(hash, fileCount);
            AppendDurableWitnessInt64(hash, generation);
            AppendDurableWitnessInt64(hash, undoMaxRows);
            AppendDurableWitnessInt64(hash, undoMaxBytes);
            AppendDurableWitnessInt64(hash, schemaVersion);
            AppendDurableWitnessBytes(hash, triggerDigest);
            AppendDurableWitnessString(hash, countsJson);
            AppendDurableWitnessBytes(hash, rowWitness);
            return hash.GetHashAndReset();
        }

        private static readonly byte[] DurableWitnessNullMarker = { 0 };
        private static readonly byte[] DurableWitnessValueMarker = { 1 };

        private static void AppendDurableWitnessString(IncrementalHash hash, string? value)
        {
            if (value == null)
            {
                hash.AppendData(DurableWitnessNullMarker);
                return;
            }

            var byteCount = Encoding.UTF8.GetByteCount(value);
            var buffer = ArrayPool<byte>.Shared.Rent(checked(byteCount + 5));
            try
            {
                buffer[0] = DurableWitnessValueMarker[0];
                WriteDurableWitnessLength(buffer, 1, byteCount);
                if (byteCount > 0)
                    Encoding.UTF8.GetBytes(value, 0, value.Length, buffer, 5);
                hash.AppendData(buffer, 0, 5 + byteCount);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }

        private static void AppendDurableWitnessBytes(IncrementalHash hash, byte[]? value)
        {
            if (value == null)
            {
                hash.AppendData(DurableWitnessNullMarker);
                return;
            }

            var buffer = ArrayPool<byte>.Shared.Rent(5);
            try
            {
                buffer[0] = DurableWitnessValueMarker[0];
                WriteDurableWitnessLength(buffer, 1, value.Length);
                hash.AppendData(buffer, 0, 5);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }

            hash.AppendData(value);
        }

        private static void WriteDurableWitnessLength(byte[] buffer, int offset, int length)
        {
            buffer[offset] = (byte)length;
            buffer[offset + 1] = (byte)(length >> 8);
            buffer[offset + 2] = (byte)(length >> 16);
            buffer[offset + 3] = (byte)(length >> 24);
        }

        private static void AppendDurableWitnessInt64(IncrementalHash hash, long value)
        {
            var buffer = ArrayPool<byte>.Shared.Rent(8);
            try
            {
                for (var i = 0; i < 8; i++)
                    buffer[i] = (byte)(value >> (8 * i));
                hash.AppendData(buffer, 0, 8);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }

        private static string BuildDurableWitnessSelectColumns(string prefix)
        {
            return string.Join(", ", ProjectionFileColumnNames.Select(column =>
                "CAST(" + prefix + column + " AS TEXT) AS " + column));
        }

        private static string DurableRegisteredRowWitnessSql =>
            "SELECT " + BuildDurableWitnessSelectColumns("f.") +
            " FROM main.files AS f WHERE f.tenant_id = @tenantId ORDER BY f.created_at, f.file_key;";

        private static string DurableRecoveredRowWitnessSql =>
            "SELECT " + BuildDurableWitnessSelectColumns("base.") +
            " FROM (" +
            "SELECT " + string.Join(", ", ProjectionFileColumnNames.Select(c => "f." + c)) +
            " FROM main.files AS f WHERE f.tenant_id = @tenantId AND NOT EXISTS (" +
            "SELECT 1 FROM main." + DurableProjectionUndoTable + " AS u WHERE u.file_key = f.file_key)" +
            " UNION ALL " +
            "SELECT " + string.Join(", ", ProjectionFileColumnNames.Select(c => "u." + c)) +
            " FROM main." + DurableProjectionUndoTable + " AS u WHERE u.existed = 1 AND u.tenant_id = @tenantId" +
            ") AS base ORDER BY base.created_at, base.file_key;";

        private static byte[] ComputeDurableRowWitness(
            SqliteConnection connection,
            SqliteTransaction? transaction,
            string tenantId,
            string sql,
            out int rowCount,
            CancellationToken ct = default)
        {
            rowCount = 0;
            ct.ThrowIfCancellationRequested();
            using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            AppendDurableWitnessString(hash, "locus.projection.durable.row.v1");
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = sql;
            command.Parameters.AddWithValue("@tenantId", tenantId);
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                if (ct.CanBeCanceled)
                    ct.ThrowIfCancellationRequested();
                for (var i = 0; i < ProjectionFileColumnNames.Length; i++)
                {
                    var value = reader.IsDBNull(i) ? null : reader.GetString(i);
                    AppendDurableWitnessString(hash, value);
                }

                rowCount = checked(rowCount + 1);
            }

            ct.ThrowIfCancellationRequested();
            AppendDurableWitnessInt64(hash, rowCount);
            return hash.GetHashAndReset();
        }

        private static bool TryReadDurableTriggerDefinitions(
            SqliteConnection connection,
            SqliteTransaction? transaction,
            out Dictionary<string, string> definitions)
        {
            definitions = new Dictionary<string, string>(StringComparer.Ordinal);
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                "SELECT name, sql FROM main.sqlite_master WHERE type = 'trigger' AND name IN (" +
                string.Join(", ", DurableProjectionTriggerNames.Select(name => "'" + name + "'")) + ");";
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                if (reader.IsDBNull(0) || reader.IsDBNull(1))
                    return false;
                var name = reader.GetString(0);
                var sql = NormalizeDurableSql(reader.GetString(1));
                if (string.IsNullOrEmpty(sql) || definitions.ContainsKey(name))
                    return false;
                definitions.Add(name, sql);
            }

            var expected = DurableProjectionTracking.Value.TriggerDefinitions;
            if (definitions.Count != DurableProjectionTriggerNames.Length)
                return false;
            foreach (var name in DurableProjectionTriggerNames)
            {
                if (!definitions.TryGetValue(name, out var actual)
                    || !expected.TryGetValue(name, out var wanted)
                    || !string.Equals(actual, wanted, StringComparison.Ordinal))
                {
                    return false;
                }
            }

            return true;
        }

        private static bool DurableTrackingTablesExist(SqliteConnection connection, SqliteTransaction? transaction)
        {
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                "SELECT COUNT(*) FROM main.sqlite_master WHERE type = 'table' AND name IN (" +
                "'" + DurableProjectionUndoTable + "', '" + DurableProjectionWatchTable + "', '" +
                DurableProjectionStateTable + "');";
            var value = command.ExecuteScalar();
            return value is long count && count == 3;
        }

        private static void ExecuteDurableSql(SqliteConnection connection, SqliteTransaction transaction, string sql)
        {
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }

        private static long ReadTotalChanges(SqliteConnection connection, SqliteTransaction? transaction)
        {
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = "SELECT total_changes();";
            return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
        }

        private bool TryInstallDurableProjectionBaseline(
            string tenantId,
            SqliteConnection connection,
            long dataVersion,
            long totalChanges,
            byte[] digest,
            long cursorOffset,
            int fileCount,
            IReadOnlyDictionary<string, int>? counts)
        {
            // Caller holds the tenant database/cache locks and has verified the active connection.
            var definition = DurableProjectionTracking.Value;
            SqliteTransaction? transaction = null;
            try
            {
                transaction = connection.BeginTransaction(deferred: false);
                if (ReadMainDataVersion(connection, transaction) != dataVersion
                    || ReadTotalChanges(connection, transaction) != totalChanges)
                {
                    transaction.Rollback();
                    return false;
                }

                var generation = ReadProjectionGeneration(connection, transaction, tenantId)?.Generation ?? 0L;
                ExecuteDurableSql(connection, transaction, definition.InstallSql);

                if (!TryReadDurableTriggerDefinitions(connection, transaction, out _))
                    throw new InvalidDataException("Installed durable projection triggers do not match the expected definitions.");

                var rowWitness = ComputeDurableRowWitness(
                    connection,
                    transaction,
                    tenantId,
                    DurableRegisteredRowWitnessSql,
                    out var rowCount);
                if (rowCount != fileCount)
                    throw new InvalidDataException($"Durable projection baseline row count {rowCount} does not match snapshot file count {fileCount}.");
                if (digest == null || digest.Length != 32)
                    throw new InvalidDataException("Durable projection baseline digest is invalid.");

                string? countsJson = null;
                if (counts != null)
                {
                    var copy = new Dictionary<string, int>(StringComparer.Ordinal);
                    foreach (var pair in counts)
                        copy[pair.Key] = pair.Value;
                    countsJson = JsonSerializer.Serialize(copy);
                }

                var bindingWitness = ComputeDurableBaselineBindingWitness(
                    tenantId,
                    digest,
                    cursorOffset,
                    fileCount,
                    generation,
                    ProjectionUndoMaxRows,
                    ProjectionUndoMaxBytes,
                    DurableProjectionSchemaVersion,
                    definition.TriggerDigest,
                    countsJson,
                    rowWitness);

                using var insert = connection.CreateCommand();
                insert.Transaction = transaction;
                insert.CommandText =
                    "INSERT INTO main." + DurableProjectionStateTable +
                    " (slot, tenant_id, digest, cursor_offset, file_count, generation, undo_max_rows, undo_max_bytes," +
                    " schema_version, trigger_digest, counts_json, row_witness, binding_witness)" +
                    " VALUES (1, @tenantId, @digest, @cursorOffset, @fileCount, @generation, @undoMaxRows, @undoMaxBytes," +
                    " @schemaVersion, @triggerDigest, @countsJson, @rowWitness, @bindingWitness);";
                insert.Parameters.AddWithValue("@tenantId", tenantId);
                insert.Parameters.Add("@digest", SqliteType.Blob).Value = digest;
                insert.Parameters.AddWithValue("@cursorOffset", cursorOffset);
                insert.Parameters.AddWithValue("@fileCount", fileCount);
                insert.Parameters.AddWithValue("@generation", generation);
                insert.Parameters.AddWithValue("@undoMaxRows", ProjectionUndoMaxRows);
                insert.Parameters.AddWithValue("@undoMaxBytes", ProjectionUndoMaxBytes);
                insert.Parameters.AddWithValue("@schemaVersion", DurableProjectionSchemaVersion);
                insert.Parameters.Add("@triggerDigest", SqliteType.Blob).Value = definition.TriggerDigest;
                insert.Parameters.Add("@countsJson", SqliteType.Text).Value = (object?)countsJson ?? DBNull.Value;
                insert.Parameters.Add("@rowWitness", SqliteType.Blob).Value = rowWitness;
                insert.Parameters.Add("@bindingWitness", SqliteType.Blob).Value = bindingWitness;
                insert.ExecuteNonQuery();

                transaction.Commit();
                return true;
            }
            catch
            {
                try { transaction?.Rollback(); } catch { }
                throw;
            }
            finally
            {
                transaction?.Dispose();
            }
        }

        internal bool TryLoadDurableProjectionBaseline(
            string tenantId,
            SqliteConnection connection,
            SqliteTransaction? transaction,
            long baseOffset,
            long tailOffset,
            out DurableProjectionBaseline? baseline,
            CancellationToken ct = default)
        {
            baseline = null;
            ct.ThrowIfCancellationRequested();
            if (!DurableProjectionTrackingEnabled)
                return false;

            try
            {
                if (baseOffset < 0 || tailOffset < baseOffset || tailOffset < 0)
                    return false;
                ct.ThrowIfCancellationRequested();
                if (!DurableTrackingTablesExist(connection, transaction))
                    return false;
                ct.ThrowIfCancellationRequested();
                if (!TryReadDurableTriggerDefinitions(connection, transaction, out _))
                    return false;
                ct.ThrowIfCancellationRequested();

                var definition = DurableProjectionTracking.Value;
                string? stateTenant = null;
                byte[]? digest = null;
                long? cursorOffset = null;
                long? fileCount = null;
                long? generation = null;
                long? undoMaxRows = null;
                long? undoMaxBytes = null;
                long? schemaVersion = null;
                byte[]? triggerDigest = null;
                string? countsJson = null;
                var hasCounts = false;
                byte[]? rowWitness = null;
                byte[]? bindingWitness = null;

                using (var command = connection.CreateCommand())
                {
                    command.Transaction = transaction;
                    command.CommandText =
                        "SELECT tenant_id, digest, cursor_offset, file_count, generation, undo_max_rows, undo_max_bytes," +
                        " schema_version, trigger_digest, counts_json, row_witness, binding_witness FROM main." +
                        DurableProjectionStateTable + ";";
                    using var reader = command.ExecuteReader();
                    var rows = 0;
                    while (reader.Read())
                    {
                        rows++;
                        if (rows > 1)
                            return false;
                        if (reader.IsDBNull(0) || reader.GetValue(0) is not string tenantValue || reader.IsDBNull(1)
                            || reader.GetValue(1) is not byte[] digestValue
                            || !TryReadDurableInt64(reader, 2, out var cursorValue)
                            || !TryReadDurableInt64(reader, 3, out var fileCountValue)
                            || !TryReadDurableInt64(reader, 4, out var generationValue)
                            || !TryReadDurableInt64(reader, 5, out var maxRowsValue)
                            || !TryReadDurableInt64(reader, 6, out var maxBytesValue)
                            || !TryReadDurableInt64(reader, 7, out var schemaValue)
                            || reader.IsDBNull(8) || reader.GetValue(8) is not byte[] triggerValue)
                        {
                            return false;
                        }

                        stateTenant = tenantValue;
                        digest = digestValue;
                        cursorOffset = cursorValue;
                        fileCount = fileCountValue;
                        generation = generationValue;
                        undoMaxRows = maxRowsValue;
                        undoMaxBytes = maxBytesValue;
                        schemaVersion = schemaValue;
                        triggerDigest = triggerValue;
                        if (!reader.IsDBNull(9))
                        {
                            if (reader.GetValue(9) is not string countsValue)
                                return false;
                            countsJson = countsValue;
                            hasCounts = true;
                        }

                        if (reader.IsDBNull(10) || reader.GetValue(10) is not byte[] rowValue
                            || reader.IsDBNull(11) || reader.GetValue(11) is not byte[] bindingValue)
                        {
                            return false;
                        }

                        rowWitness = rowValue;
                        bindingWitness = bindingValue;
                    }

                    if (rows != 1)
                        return false;
                }

                if (!string.Equals(stateTenant, tenantId, StringComparison.Ordinal)
                    || digest == null || digest.Length != 32
                    || cursorOffset == null || cursorOffset.Value < baseOffset || cursorOffset.Value > tailOffset
                    || fileCount == null || fileCount.Value < 0 || fileCount.Value > int.MaxValue
                    || generation == null || generation.Value < 0
                    || undoMaxRows != ProjectionUndoMaxRows
                    || undoMaxBytes != ProjectionUndoMaxBytes
                    || schemaVersion != DurableProjectionSchemaVersion
                    || triggerDigest == null || triggerDigest.Length != 32
                    || rowWitness == null || rowWitness.Length != 32
                    || bindingWitness == null || bindingWitness.Length != 32)
                {
                    return false;
                }

                if (!triggerDigest.SequenceEqual(definition.TriggerDigest))
                    return false;
                ct.ThrowIfCancellationRequested();

                IReadOnlyDictionary<string, int>? counts = null;
                if (hasCounts)
                {
                    if (countsJson == null)
                        return false;
                    var parsed = JsonSerializer.Deserialize<Dictionary<string, int>>(countsJson);
                    if (parsed == null)
                        return false;
                    foreach (var pair in parsed)
                    {
                        if (pair.Key == null || pair.Value < 0)
                            return false;
                    }

                    counts = parsed;
                }

                var expectedBinding = ComputeDurableBaselineBindingWitness(
                    tenantId,
                    digest,
                    cursorOffset.Value,
                    checked((int)fileCount.Value),
                    generation.Value,
                    ProjectionUndoMaxRows,
                    ProjectionUndoMaxBytes,
                    DurableProjectionSchemaVersion,
                    definition.TriggerDigest,
                    countsJson,
                    rowWitness);
                if (!bindingWitness.SequenceEqual(expectedBinding))
                    return false;
                ct.ThrowIfCancellationRequested();

                var currentGeneration = ReadProjectionGeneration(connection, transaction, tenantId)?.Generation ?? 0L;
                if (currentGeneration != generation.Value)
                    return false;

                long? watchValid = null;
                long? watchCount = null;
                long? watchBytes = null;
                using (var watchCommand = connection.CreateCommand())
                {
                    watchCommand.Transaction = transaction;
                    watchCommand.CommandText =
                        "SELECT valid, n, bytes FROM main." + DurableProjectionWatchTable + " WHERE slot = 1;";
                    using var reader = watchCommand.ExecuteReader();
                    var rows = 0;
                    while (reader.Read())
                    {
                        rows++;
                        if (rows > 1
                            || !TryReadDurableInt64(reader, 0, out var validValue)
                            || !TryReadDurableInt64(reader, 1, out var countValue)
                            || !TryReadDurableInt64(reader, 2, out var bytesValue))
                        {
                            return false;
                        }

                        watchValid = validValue;
                        watchCount = countValue;
                        watchBytes = bytesValue;
                    }

                    if (rows != 1)
                        return false;
                }

                if (watchValid != 1 || watchCount == null || watchCount.Value < 0
                    || watchCount.Value > ProjectionUndoMaxRows
                    || watchBytes == null || watchBytes.Value < 0
                    || watchBytes.Value > ProjectionUndoMaxBytes)
                    return false;

                var undoRowBytes = BuildProjectionTextBytesExpression(string.Empty);
                var keyBytes = "COALESCE(length(CAST(file_key AS BLOB)), 0)";
                long undoCount;
                long undoBytes;
                long invalidUndo;
                long foreignUndo;
                long duplicateKeys;
                using (var undoCommand = connection.CreateCommand())
                {
                    undoCommand.Transaction = transaction;
                    undoCommand.CommandText =
                        "SELECT COUNT(*)," +
                        " COALESCE(SUM(CASE WHEN existed = 1 THEN " + undoRowBytes + " ELSE " + keyBytes + " END), 0)," +
                        " COALESCE(SUM(CASE WHEN existed NOT IN (0, 1) THEN 1 ELSE 0 END), 0)," +
                        " COALESCE(SUM(CASE WHEN existed = 1 AND (tenant_id IS NULL OR tenant_id <> @tenantId) THEN 1 ELSE 0 END), 0)," +
                        " COUNT(*) - COUNT(DISTINCT file_key)" +
                        " FROM main." + DurableProjectionUndoTable + ";";
                    undoCommand.Parameters.AddWithValue("@tenantId", tenantId);
                    using var reader = undoCommand.ExecuteReader();
                    if (!reader.Read()
                        || !TryReadDurableInt64(reader, 0, out undoCount)
                        || !TryReadDurableInt64(reader, 1, out undoBytes)
                        || !TryReadDurableInt64(reader, 2, out invalidUndo)
                        || !TryReadDurableInt64(reader, 3, out foreignUndo)
                        || !TryReadDurableInt64(reader, 4, out duplicateKeys))
                        return false;
                }

                if (undoCount != watchCount.Value
                    || undoBytes != watchBytes.Value
                    || invalidUndo != 0
                    || foreignUndo != 0
                    || duplicateKeys != 0)
                    return false;

                ct.ThrowIfCancellationRequested();
                var recoveredWitness = ComputeDurableRowWitness(
                    connection,
                    transaction,
                    tenantId,
                    DurableRecoveredRowWitnessSql,
                    out var recoveredCount,
                    ct);
                if (recoveredCount != checked((int)fileCount.Value)
                    || !recoveredWitness.SequenceEqual(rowWitness))
                    return false;
                ct.ThrowIfCancellationRequested();

                baseline = new DurableProjectionBaseline
                {
                    Digest = digest,
                    CursorOffset = cursorOffset.Value,
                    FileCount = checked((int)fileCount.Value),
                    Generation = generation.Value,
                    Counts = counts,
                    BaseOffset = baseOffset,
                    TailOffset = tailOffset
                };
                return true;
            }
            catch (Exception ex) when (ex is SqliteException
                || ex is InvalidCastException
                || ex is FormatException
                || ex is OverflowException
                || ex is JsonException
                || ex is InvalidDataException
                || ex is IOException
                || ex is ArgumentException
                || ex is InvalidOperationException)
            {
                _logger.LogDebug(ex, "Durable projection baseline for tenant {TenantId} was rejected during validation.", tenantId);
                return false;
            }
        }

        private static bool TryReadDurableInt64(SqliteDataReader reader, int ordinal, out long value)
        {
            value = 0;
            if (reader.IsDBNull(ordinal))
                return false;
            var raw = reader.GetValue(ordinal);
            if (raw is long longValue)
            {
                value = longValue;
                return true;
            }

            if (raw is int intValue)
            {
                value = intValue;
                return true;
            }

            return false;
        }

        internal sealed partial class ProjectionRebuild
        {
            private DurableProjectionBaseline? _durableBaselineCandidate;

            private bool TryRecoverDurableBaseline(
                long baseOffset,
                long tailOffset,
                out DurableProjectionBaseline? candidate,
                CancellationToken ct = default)
            {
                ct.ThrowIfCancellationRequested();
                candidate = null;
                if (!_repository.DurableProjectionTrackingEnabled || _privateRebuild || _flushed || _stagingTransaction == null)
                    return false;
                if (!_repository._databases.TryGetValue(_tenantId, out var lazyConnection)
                    || !lazyConnection.IsValueCreated
                    || !ReferenceEquals(lazyConnection.Value, _mainConnection))
                    return false;
                ct.ThrowIfCancellationRequested();
                var mainConnectionDataVersion = ReadMainDataVersion(_mainConnection, transaction: null);
                var mainConnectionTotalChanges = ReadTotalChanges(_mainConnection, transaction: null);
                if (!_repository.TryLoadDurableProjectionBaseline(
                    _tenantId,
                    _connection,
                    _stagingTransaction,
                    baseOffset,
                    tailOffset,
                    out var loaded,
                    ct)
                    || loaded == null)
                    return false;
                ct.ThrowIfCancellationRequested();
                if (ReadMainDataVersion(_mainConnection, transaction: null) != mainConnectionDataVersion
                    || ReadTotalChanges(_mainConnection, transaction: null) != mainConnectionTotalChanges)
                    return false;
                loaded.MainConnectionDataVersion = mainConnectionDataVersion;
                loaded.MainConnectionTotalChanges = mainConnectionTotalChanges;
                candidate = loaded;
                return true;
            }

            private bool TryStageDurableBaseline(byte[] digest, SqliteTransaction transaction, CancellationToken ct)
            {
                ct.ThrowIfCancellationRequested();
                if (_privateRebuild || _sparse || !_repository.DurableProjectionTrackingEnabled)
                    return false;
                var candidate = _durableBaselineCandidate;
                if (candidate == null || !digest.SequenceEqual(candidate.Digest))
                    return false;
                if (!ReferenceEquals(transaction, _stagingTransaction))
                    return false;
                if (!_repository._databases.TryGetValue(_tenantId, out var lazyConnection)
                    || !lazyConnection.IsValueCreated
                    || !ReferenceEquals(lazyConnection.Value, _mainConnection))
                    return false;
                ct.ThrowIfCancellationRequested();
                // The durable candidate was fully witness-validated against the pinned staging
                // transaction snapshot when it was loaded. Any concurrent commit from another
                // connection changes mainConnection data_version; own-connection DML increments
                // total_changes. Either invalidates the candidate, so no second full witness scan
                // is needed here.
                if (ReadMainDataVersion(_mainConnection, transaction: null) != candidate.MainConnectionDataVersion
                    || ReadTotalChanges(_mainConnection, transaction: null) != candidate.MainConnectionTotalChanges)
                    return false;

                ct.ThrowIfCancellationRequested();
                StageDurableUndoBaseline(transaction, ct);
                _sparse = true;
                BaselineCursorOffset = candidate.CursorOffset;
                BaselineFileCount = candidate.FileCount;
                BaselineCounts = candidate.Counts;
                return true;
            }

            private void StageDurableUndoBaseline(SqliteTransaction transaction, CancellationToken ct)
            {
                using (var createKeys = _connection.CreateCommand())
                {
                    createKeys.Transaction = transaction;
                    createKeys.CommandText = CreateProjectionKeysTableSql;
                    createKeys.ExecuteNonQuery();
                }

                var keys = _connection.Query<string>(
                    "SELECT file_key FROM main." + DurableProjectionUndoTable + " ORDER BY file_key;",
                    transaction: transaction,
                    buffered: false);
                foreach (var fileKey in keys)
                {
                    ct.ThrowIfCancellationRequested();
                    InsertProjectionKey(transaction, fileKey);
                }

                ct.ThrowIfCancellationRequested();
                var originalRows = _connection.Query<FileMetadataRow>(
                    "SELECT " + ProjectionFilesColumns + " FROM main." + DurableProjectionUndoTable + " WHERE existed = 1;",
                    transaction: transaction,
                    buffered: false);
                foreach (var row in originalRows)
                {
                    ct.ThrowIfCancellationRequested();
                    AddSnapshotFile(row.ToFileMetadata());
                }

                ct.ThrowIfCancellationRequested();
            }
        }
    }
}
