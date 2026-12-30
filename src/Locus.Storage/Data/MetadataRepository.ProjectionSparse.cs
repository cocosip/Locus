using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using Dapper;
using Microsoft.Data.Sqlite;

namespace Locus.Storage.Data
{
    public partial class MetadataRepository
    {
        private static string PopulateSparseProjectionRemoveSql =>
            "INSERT INTO temp.projection_remove " +
            "SELECT live.rowid FROM temp.projection_keys AS k " +
            "CROSS JOIN main.files AS live ON live.file_key = k.file_key " +
            "WHERE live.tenant_id = @tenantId AND NOT EXISTS (" +
            "SELECT 1 FROM temp.files AS staged " +
            "WHERE staged.file_key = live.file_key AND (" +
            string.Join(", ", ProjectionComparisonColumns.Select(column => "staged." + column)) +
            ") IS (" +
            string.Join(", ", ProjectionComparisonColumns.Select(column => "live." + column)) +
            "));";

        private const string CreateProjectionKeysTableSql =
            "CREATE TEMP TABLE projection_keys (file_key TEXT PRIMARY KEY);";

        private const string InsertProjectionKeySql =
            "INSERT INTO temp.projection_keys (file_key) VALUES (@fileKey) ON CONFLICT DO NOTHING;";

        internal sealed partial class ProjectionRebuild
        {
            private bool _sparse;
            private ProjectionBaseline? _baselineCandidate;

            internal long BaselineCursorOffset { get; private set; }

            internal int BaselineFileCount { get; private set; }

            internal IReadOnlyDictionary<string, int>? BaselineCounts { get; private set; }

            internal byte[]? GetBaselineDigest(long baseOffset, long tailOffset, CancellationToken ct = default)
            {
                ct.ThrowIfCancellationRequested();
                lock (_repository.GetDatabaseLock(_tenantId))
                {
                    ct.ThrowIfCancellationRequested();
                    _baselineCandidate = null;
                    _durableBaselineCandidate = null;
                    if (_privateRebuild)
                        return null;
                    var baseline = TrySelectInMemoryBaseline(baseOffset, tailOffset);
                    if (baseline != null)
                    {
                        ct.ThrowIfCancellationRequested();
                        _baselineCandidate = baseline;
                        return baseline.Digest;
                    }
                    ct.ThrowIfCancellationRequested();
                    if (!_repository.DurableProjectionTrackingEnabled)
                        return null;
                    if (!TryRecoverDurableBaseline(baseOffset, tailOffset, out var durableBaseline, ct)
                        || durableBaseline == null)
                        return null;

                    ct.ThrowIfCancellationRequested();
                    _durableBaselineCandidate = durableBaseline;
                    return durableBaseline.Digest;
                }
            }

            private ProjectionBaseline? TrySelectInMemoryBaseline(long baseOffset, long tailOffset)
            {
                if (!_repository._projectionBaselines.TryGetValue(_tenantId, out var baseline))
                    return null;
                if (!ReferenceEquals(baseline.MainConnection, _mainConnection))
                    return null;
                if (!_repository._databases.TryGetValue(_tenantId, out var lazyConnection)
                    || !lazyConnection.IsValueCreated
                    || !ReferenceEquals(lazyConnection.Value, _mainConnection))
                {
                    return null;
                }
                if (baseline.CursorOffset < baseOffset || baseline.CursorOffset > tailOffset)
                    return null;
                if (baseline.Digest == null)
                    return null;
                if (ReadMainDataVersion(_mainConnection, transaction: null) != baseline.DataVersion)
                    return null;
                if (!IsProjectionWatchValid())
                    return null;
                return baseline;
            }

            internal bool TryStageBaseline(byte[] digest, CancellationToken ct)
            {
                ct.ThrowIfCancellationRequested();
                if (digest == null)
                    throw new ArgumentNullException(nameof(digest));
                var transaction = RequireStagingTransaction();

                lock (_repository.GetDatabaseLock(_tenantId))
                {
                    ct.ThrowIfCancellationRequested();
                    if (_privateRebuild || _sparse)
                        return false;
                    if (TryStageInMemoryBaseline(digest, transaction, ct))
                        return true;
                    if (!_repository.DurableProjectionTrackingEnabled)
                        return false;
                    return TryStageDurableBaseline(digest, transaction, ct);
                }
            }

            private bool TryStageInMemoryBaseline(byte[] digest, SqliteTransaction transaction, CancellationToken ct)
            {
                var candidate = _baselineCandidate;
                if (candidate == null)
                    return false;
                if (candidate.Digest == null || !digest.SequenceEqual(candidate.Digest))
                    return false;
                if (!ReferenceEquals(candidate.MainConnection, _mainConnection))
                    return false;
                if (!_repository._projectionBaselines.TryGetValue(_tenantId, out var current)
                    || !ReferenceEquals(current, candidate))
                {
                    return false;
                }

                if (!_repository._databases.TryGetValue(_tenantId, out var lazyConnection)
                    || !lazyConnection.IsValueCreated
                    || !ReferenceEquals(lazyConnection.Value, _mainConnection))
                {
                    return false;
                }

                if (ReadMainDataVersion(_mainConnection, transaction: null) != candidate.DataVersion)
                    return false;
                if (!IsProjectionWatchValid())
                    return false;

                StageUndoBaseline(transaction, ct);

                _sparse = true;
                BaselineCursorOffset = candidate.CursorOffset;
                BaselineFileCount = candidate.FileCount;
                BaselineCounts = candidate.Counts;
                return true;
            }

            private void StageUndoBaseline(SqliteTransaction transaction, CancellationToken ct)
            {
                using (var createKeys = _connection.CreateCommand())
                {
                    createKeys.Transaction = transaction;
                    createKeys.CommandText = CreateProjectionKeysTableSql;
                    createKeys.ExecuteNonQuery();
                }

                var keys = _mainConnection.Query<string>(
                    "SELECT file_key FROM temp.projection_undo;",
                    buffered: false);
                foreach (var fileKey in keys)
                {
                    ct.ThrowIfCancellationRequested();
                    InsertProjectionKey(transaction, fileKey);
                }

                ct.ThrowIfCancellationRequested();
                var originalRows = _mainConnection.Query<FileMetadataRow>(
                    "SELECT " + ProjectionFilesColumns + " FROM temp.projection_undo WHERE existed = 1;",
                    buffered: false);
                foreach (var row in originalRows)
                {
                    ct.ThrowIfCancellationRequested();
                    AddSnapshotFile(row.ToFileMetadata());
                }

                ct.ThrowIfCancellationRequested();
            }

            private void EnsureSparseKey(string fileKey, SqliteTransaction transaction)
            {
                bool inserted;
                using (var keyCommand = _connection.CreateCommand())
                {
                    keyCommand.Transaction = transaction;
                    keyCommand.CommandText = InsertProjectionKeySql;
                    keyCommand.Parameters.AddWithValue("@fileKey", fileKey);
                    inserted = keyCommand.ExecuteNonQuery() > 0;
                }

                if (!inserted)
                    return;

                using var seedCommand = _connection.CreateCommand();
                seedCommand.Transaction = transaction;
                seedCommand.CommandText =
                    "INSERT INTO temp.files (" + ProjectionFilesColumns + ") " +
                    "SELECT " + ProjectionFilesColumns + " FROM main.files " +
                    "WHERE file_key = @fileKey AND tenant_id = @tenantId;";
                seedCommand.Parameters.AddWithValue("@fileKey", fileKey);
                seedCommand.Parameters.AddWithValue("@tenantId", _tenantId);
                seedCommand.ExecuteNonQuery();
            }

            private void InsertProjectionKey(SqliteTransaction transaction, string fileKey)
            {
                using var command = _connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = InsertProjectionKeySql;
                command.Parameters.AddWithValue("@fileKey", fileKey);
                command.ExecuteNonQuery();
            }

            private bool IsProjectionWatchValid()
            {
                if (!TempTableExists(_mainConnection, "projection_watch")
                    || !TempTableExists(_mainConnection, "projection_undo")
                    || !TempTriggerExists(_mainConnection, "projection_undo_before_delete")
                    || !TempTriggerExists(_mainConnection, "projection_undo_before_update")
                    || !TempTriggerExists(_mainConnection, "projection_undo_before_insert")
                    || !TempTriggerExists(_mainConnection, "projection_undo_after_insert"))
                    return false;

                using var command = _mainConnection.CreateCommand();
                command.CommandText =
                    "SELECT 1 FROM temp.projection_watch WHERE valid = 1 " +
                    "AND n = (SELECT COUNT(*) FROM temp.projection_undo) LIMIT 1;";
                return command.ExecuteScalar() != null;
            }

            private static bool TempTableExists(SqliteConnection connection, string tableName)
            {
                using var command = connection.CreateCommand();
                command.CommandText =
                    "SELECT 1 FROM temp.sqlite_master WHERE type = 'table' AND name = @name LIMIT 1;";
                command.Parameters.AddWithValue("@name", tableName);
                return command.ExecuteScalar() != null;
            }

            private static bool TempTriggerExists(SqliteConnection connection, string triggerName)
            {
                using var command = connection.CreateCommand();
                command.CommandText =
                    "SELECT 1 FROM temp.sqlite_master WHERE type = 'trigger' AND name = @name LIMIT 1;";
                command.Parameters.AddWithValue("@name", triggerName);
                return command.ExecuteScalar() != null;
            }
        }
    }
}
