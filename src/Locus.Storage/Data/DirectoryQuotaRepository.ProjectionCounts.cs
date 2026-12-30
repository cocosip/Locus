using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Validation;
using Microsoft.Data.Sqlite;

namespace Locus.Storage.Data
{
    public partial class DirectoryQuotaRepository
    {
        private const string CreateProjectionCountsTempTableSql = @"
CREATE TEMP TABLE projection_counts (
    directory_path TEXT PRIMARY KEY NOT NULL,
    expected_count INTEGER NOT NULL
);";

        private const string AggregateProjectionCountSql = @"
INSERT INTO temp.projection_counts (directory_path, expected_count)
VALUES (@directoryPath, @count)
ON CONFLICT(directory_path) DO UPDATE SET
    expected_count = expected_count + excluded.expected_count;";

        private const string InsertTenantTotalCountSql = @"
INSERT INTO temp.projection_counts (directory_path, expected_count)
VALUES (@tenantId, @total)
ON CONFLICT(directory_path) DO UPDATE SET
    expected_count = excluded.expected_count;";

        private const string MergeProjectionCountsSql = @"
INSERT INTO quotas (directory_path, current_count, max_count, enabled, last_updated, created_at)
SELECT expected.directory_path, expected.expected_count, 0, 1, @now, @now
FROM temp.projection_counts AS expected
WHERE true
ON CONFLICT(directory_path) DO UPDATE SET
    current_count = excluded.current_count,
    last_updated = excluded.last_updated
WHERE current_count <> excluded.current_count;";

        private const string ResetUnmatchedProjectionCountsSql = @"
UPDATE quotas
SET current_count = 0,
    last_updated = @now
WHERE current_count <> 0
  AND (max_count > 0 OR enabled = 0)
  AND NOT EXISTS (
      SELECT 1 FROM temp.projection_counts AS expected
      WHERE expected.directory_path = quotas.directory_path);";

        private const string DeleteStaleProjectionCountsSql = @"
DELETE FROM quotas
WHERE max_count = 0
  AND enabled <> 0
  AND NOT EXISTS (
      SELECT 1 FROM temp.projection_counts AS expected
      WHERE expected.directory_path = quotas.directory_path);";

        private const string SelectDefaultZeroCountPathsSql = @"
SELECT directory_path FROM quotas
WHERE current_count = 0
  AND max_count = 0
  AND enabled <> 0
  AND directory_path > @after
ORDER BY directory_path
LIMIT 256;";

        private const string DeleteDefaultZeroCountQuotaSql = "DELETE FROM quotas WHERE directory_path = @dir AND current_count = 0 AND max_count = 0 AND enabled <> 0;";

        internal async Task PruneDefaultZeroCountsAsync(string tenantId, CancellationToken ct)
        {
            using (await BeginCountReconciliationAsync(tenantId, ct).ConfigureAwait(false))
            {
                PruneDefaultZeroCountsCore(tenantId, ct);
            }
        }

        private void PruneDefaultZeroCountsCore(string tenantId, CancellationToken ct)
        {
            var counterBarrier = GetCounterBarrier(tenantId);
            counterBarrier.EnterWriteLock();
            try
            {
                lock (GetDatabaseLock(tenantId))
                {
                    ct.ThrowIfCancellationRequested();
                    var connection = GetDatabase(tenantId);
                    var after = string.Empty;
                    var candidates = new List<string>(256);

                    while (true)
                    {
                        ct.ThrowIfCancellationRequested();
                        candidates.Clear();
                        using (var select = connection.CreateCommand())
                        {
                            select.CommandText = SelectDefaultZeroCountPathsSql;
                            select.Parameters.Add("@after", SqliteType.Text).Value = after;
                            using (var reader = select.ExecuteReader())
                            {
                                while (reader.Read())
                                    candidates.Add(reader.GetString(0));
                            }
                        }

                        if (candidates.Count == 0)
                            break;

                        after = candidates[candidates.Count - 1];

                        var deletable = new List<string>(candidates.Count);
                        foreach (var directoryPath in candidates)
                        {
                            if (!HasLiveAtomicState(tenantId, directoryPath))
                                deletable.Add(directoryPath);
                        }

                        if (deletable.Count > 0)
                        {
                            var deleted = new List<string>(deletable.Count);
                            using (var transaction = connection.BeginTransaction())
                            {
                                var committed = false;
                                try
                                {
                                    using (var delete = CreateCommand(connection, transaction, DeleteDefaultZeroCountQuotaSql))
                                    {
                                        var pathParameter = delete.Parameters.Add("@dir", SqliteType.Text);
                                        delete.Prepare();
                                        foreach (var directoryPath in deletable)
                                        {
                                            ct.ThrowIfCancellationRequested();
                                            pathParameter.Value = directoryPath;
                                            if (delete.ExecuteNonQuery() > 0)
                                                deleted.Add(directoryPath);
                                        }
                                    }

                                    ct.ThrowIfCancellationRequested();
                                    transaction.Commit();
                                    committed = true;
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

                            RemoveInMemoryEntries(tenantId, deleted);
                        }

                        if (candidates.Count < 256)
                            break;
                    }
                }
            }
            finally
            {
                counterBarrier.ExitWriteLock();
            }
        }

        private bool HasLiveAtomicState(string tenantId, string directoryPath)
        {
            if (!_atomicCounters.TryGetValue(tenantId, out var counters)
                || !counters.TryGetValue(directoryPath, out var state))
                return false;

            return Volatile.Read(ref state.Count) != 0 || state.MaxCount > 0 || !state.Enabled;
        }

        private void RemoveInMemoryEntries(string tenantId, List<string> directoryPaths)
        {
            if (directoryPaths.Count == 0)
                return;

            if (_quotaCache.TryGetValue(tenantId, out var cache))
            {
                foreach (var directoryPath in directoryPaths)
                    cache.TryRemove(directoryPath, out _);
            }

            if (_atomicCounters.TryGetValue(tenantId, out var counters))
            {
                foreach (var directoryPath in directoryPaths)
                    counters.TryRemove(directoryPath, out _);
            }

            if (_dirtyDirectoryKeysByTenant.TryGetValue(tenantId, out var dirtyDirectories))
            {
                foreach (var directoryPath in directoryPaths)
                    dirtyDirectories.TryRemove(directoryPath, out _);
            }
        }

        internal int ReplaceProjectedCounts(
            string tenantId,
            IEnumerable<KeyValuePair<string, int>> directoryCounts,
            CancellationToken ct)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));
            if (directoryCounts == null)
                throw new ArgumentNullException(nameof(directoryCounts));

            ct.ThrowIfCancellationRequested();

            var counterBarrier = GetCounterBarrier(tenantId);
            counterBarrier.EnterWriteLock();
            try
            {
                lock (GetDatabaseLock(tenantId))
                {
                    ct.ThrowIfCancellationRequested();
                    var connection = GetDatabase(tenantId);
                    var rowCount = 0;

                    using (var transaction = connection.BeginTransaction(deferred: true))
                    {
                        var committed = false;
                        try
                        {
                            ExecuteNonQuery(connection, transaction, CreateProjectionCountsTempTableSql);

                            var totalCount = 0;
                            ct.ThrowIfCancellationRequested();
                            using (var insertCount = CreateCommand(connection, transaction, AggregateProjectionCountSql))
                            {
                                var pathParameter = insertCount.Parameters.Add("@directoryPath", SqliteType.Text);
                                var countParameter = insertCount.Parameters.Add("@count", SqliteType.Integer);
                                insertCount.Prepare();

                                foreach (var entry in directoryCounts)
                                {
                                    ct.ThrowIfCancellationRequested();
                                    if (entry.Value <= 0)
                                        continue;

                                    totalCount = checked(totalCount + entry.Value);
                                    pathParameter.Value = DirectoryPathNormalizer.Normalize(entry.Key);
                                    countParameter.Value = entry.Value;
                                    insertCount.ExecuteNonQuery();
                                }
                            }

                            ct.ThrowIfCancellationRequested();
                            using (var insertTotal = CreateCommand(connection, transaction, InsertTenantTotalCountSql))
                            {
                                insertTotal.Parameters.Add("@tenantId", SqliteType.Text).Value = tenantId;
                                insertTotal.Parameters.Add("@total", SqliteType.Integer).Value = totalCount;
                                insertTotal.Prepare();
                                insertTotal.ExecuteNonQuery();
                            }

                            ct.ThrowIfCancellationRequested();
                            var now = DateTime.UtcNow.ToString("O");
                            using (var merge = CreateCommand(connection, transaction, MergeProjectionCountsSql))
                            {
                                merge.Parameters.Add("@now", SqliteType.Text).Value = now;
                                merge.ExecuteNonQuery();
                            }

                            ct.ThrowIfCancellationRequested();
                            using (var reset = CreateCommand(connection, transaction, ResetUnmatchedProjectionCountsSql))
                            {
                                reset.Parameters.Add("@now", SqliteType.Text).Value = now;
                                reset.ExecuteNonQuery();
                            }

                            ct.ThrowIfCancellationRequested();
                            ExecuteNonQuery(connection, transaction, DeleteStaleProjectionCountsSql);

                            ct.ThrowIfCancellationRequested();
                            using (var countCommand = CreateCommand(connection, transaction, "SELECT COUNT(*) FROM quotas;"))
                            {
                                rowCount = checked((int)(long)(countCommand.ExecuteScalar() ?? 0L));
                            }

                            ct.ThrowIfCancellationRequested();
                            ExecuteNonQuery(connection, transaction, "DROP TABLE temp.projection_counts;");

                            ct.ThrowIfCancellationRequested();
                            transaction.Commit();
                            committed = true;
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

                    _quotaCache.TryRemove(tenantId, out _);
                    _atomicCounters.TryRemove(tenantId, out _);
                    _dirtyDirectoryKeysByTenant.TryRemove(tenantId, out _);
                    _dirtyTenants.TryRemove(tenantId, out _);

                    return rowCount;
                }
            }
            finally
            {
                counterBarrier.ExitWriteLock();
            }
        }

        private static SqliteCommand CreateCommand(
            SqliteConnection connection,
            SqliteTransaction transaction,
            string commandText)
        {
            var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = commandText;
            return command;
        }

        private static void ExecuteNonQuery(
            SqliteConnection connection,
            SqliteTransaction transaction,
            string commandText)
        {
            using var command = CreateCommand(connection, transaction, commandText);
            command.ExecuteNonQuery();
        }
    }
}
