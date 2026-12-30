using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;

namespace Locus.Storage.Data
{
    public partial class DirectoryQuotaRepository
    {
        /// <summary>
        /// Maximum number of quota rows that a single paging read may request.
        /// </summary>
        public const int MaxPageSize = 1000;

        private const string SelectQuotaPageSql = @"
SELECT directory_path, current_count, max_count, enabled, last_updated, created_at
FROM quotas
WHERE directory_path COLLATE BINARY > @after
ORDER BY directory_path COLLATE BINARY
LIMIT @limit;";

        /// <summary>
        /// Opens a point-in-time paging reader over the tenant's persisted quotas. Dirty live
        /// counters are flushed under the tenant counter write barrier before an independent,
        /// read-only SQLite snapshot is pinned, so the reader observes a stable snapshot that
        /// includes all live counts as of open. Iterating pages does not hold repository locks
        /// or block writers while WAL journaling is active.
        /// </summary>
        /// <param name="tenantId">The tenant identifier.</param>
        /// <param name="ct">Cancellation token.</param>
        /// <returns>A disposable reader that yields quota rows ordered by binary directory path.</returns>
        public async Task<QuotaPageReader> OpenPageReaderAsync(string tenantId, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (_disposed)
                throw new ObjectDisposedException(nameof(DirectoryQuotaRepository));

            ct.ThrowIfCancellationRequested();

            var tenantLock = await AcquireTenantLockIfNeededAsync(tenantId, ct).ConfigureAwait(false);
            SqliteConnection? snapshotConnection = null;
            SqliteTransaction? snapshotTransaction = null;
            var pagingFlushAddedCacheEntries = false;
            try
            {
                var barrier = GetCounterBarrier(tenantId);
                barrier.EnterWriteLock();
                try
                {
                    ct.ThrowIfCancellationRequested();

                    lock (GetDatabaseLock(tenantId))
                    {
                        ct.ThrowIfCancellationRequested();

                        var writerConnection = GetDatabase(tenantId);
                        pagingFlushAddedCacheEntries = FlushDirtyCountersForPagingSnapshotNoLock(tenantId, writerConnection, ct);

                        var connectionString = new SqliteConnectionStringBuilder
                        {
                            DataSource = GetDatabasePath(tenantId),
                            Mode = SqliteOpenMode.ReadOnly,
                            Cache = SqliteCacheMode.Private,
                            Pooling = false
                        }.ToString();

                        snapshotConnection = new SqliteConnection(connectionString);
                        snapshotConnection.Open();
                        using (var pragma = snapshotConnection.CreateCommand())
                        {
                            pragma.CommandText = "PRAGMA temp_store = FILE;";
                            pragma.ExecuteNonQuery();
                        }

                        snapshotTransaction = snapshotConnection.BeginTransaction(IsolationLevel.Serializable, deferred: true);
                        using (var pin = snapshotConnection.CreateCommand())
                        {
                            pin.Transaction = snapshotTransaction;
                            pin.CommandText = "SELECT 1 FROM quotas LIMIT 1;";
                            pin.ExecuteScalar();
                        }
                    }
                }
                finally
                {
                    barrier.ExitWriteLock();
                }

                if (pagingFlushAddedCacheEntries)
                    TrimTenantCachesAfterFlush(tenantId);

                var reader = new QuotaPageReader(snapshotConnection!, snapshotTransaction!);
                snapshotConnection = null;
                snapshotTransaction = null;
                return reader;
            }
            finally
            {
                try
                {
                    try
                    {
                        snapshotTransaction?.Dispose();
                    }
                    finally
                    {
                        snapshotConnection?.Dispose();
                    }
                }
                finally
                {
                    tenantLock?.Release();
                }
            }
        }

        private bool FlushDirtyCountersForPagingSnapshotNoLock(
            string tenantId,
            SqliteConnection connection,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();

            if (!_dirtyDirectoryKeysByTenant.TryGetValue(tenantId, out var dirtyDirectories)
                || dirtyDirectories.IsEmpty)
                return false;

            if (!_atomicCounters.TryGetValue(tenantId, out var tenantCounters))
                return false;

            var cache = _quotaCache.GetOrAdd(
                tenantId,
                _ => new System.Collections.Concurrent.ConcurrentDictionary<string, DirectoryQuota>());
            var snapshots = new List<(string DirectoryPath, AtomicQuotaState State, DirectoryQuota Snapshot)>(dirtyDirectories.Count);
            var dirtyKeys = new List<string>(dirtyDirectories.Count);
            var nowUtc = DateTime.UtcNow;

            foreach (var dirtyEntry in dirtyDirectories)
            {
                ct.ThrowIfCancellationRequested();
                var directoryPath = dirtyEntry.Key;
                dirtyKeys.Add(directoryPath);

                if (!tenantCounters.TryGetValue(directoryPath, out var atomicState))
                    continue;

                if (!atomicState.Dirty)
                    continue;

                var count = Volatile.Read(ref atomicState.Count);
                cache.TryGetValue(directoryPath, out var existing);
                var persisted = existing == null || existing.CreatedAt == default
                    ? QueryQuotaRow(connection, directoryPath)?.ToDirectoryQuota()
                    : null;
                var createdAt = existing != null && existing.CreatedAt != default
                    ? existing.CreatedAt
                    : persisted != null && persisted.CreatedAt != default
                        ? persisted.CreatedAt
                        : nowUtc;
                var previousUpdated = existing?.LastUpdated ?? persisted?.LastUpdated ?? default;
                var snapshot = new DirectoryQuota
                {
                    DirectoryPath = directoryPath,
                    CurrentCount = count,
                    MaxCount = atomicState.MaxCount,
                    Enabled = atomicState.Enabled,
                    CreatedAt = createdAt,
                    LastUpdated = previousUpdated > nowUtc ? previousUpdated : nowUtc
                };
                snapshots.Add((directoryPath, atomicState, snapshot));
            }

            ct.ThrowIfCancellationRequested();

            if (snapshots.Count > 0)
            {
                using (var transaction = connection.BeginTransaction())
                {
                    try
                    {
                        foreach (var item in snapshots)
                        {
                            ct.ThrowIfCancellationRequested();
                            UpsertQuota(connection, transaction, item.Snapshot);
                        }

                        ct.ThrowIfCancellationRequested();
                        transaction.Commit();
                    }
                    catch
                    {
                        try
                        {
                            transaction.Rollback();
                        }
                        catch
                        {
                        }

                        throw;
                    }
                }
            }

            var cacheEntriesAdded = false;
            foreach (var item in snapshots)
            {
                item.State.Dirty = false;
                SetQuotaCacheEntry(tenantId, cache, item.DirectoryPath, item.Snapshot, out var added);
                cacheEntriesAdded |= added;
            }

            foreach (var directoryPath in dirtyKeys)
                dirtyDirectories.TryRemove(directoryPath, out _);

            if (dirtyDirectories.IsEmpty)
                _dirtyTenants.TryRemove(tenantId, out _);

            return cacheEntriesAdded;
        }

        /// <summary>
        /// Forward-only, thread-safe paging reader over a pinned quota snapshot.
        /// </summary>
        public sealed class QuotaPageReader : IDisposable
        {
            private readonly SqliteConnection _connection;
            private readonly SqliteTransaction _transaction;
            private readonly SemaphoreSlim _gate = new SemaphoreSlim(1, 1);
            private string? _lastDirectoryPath;
            private bool _exhausted;
            private int _disposed;

            internal QuotaPageReader(SqliteConnection connection, SqliteTransaction transaction)
            {
                _connection = connection;
                _transaction = transaction;
            }

            /// <summary>
            /// Reads the next page of quota rows ordered by binary directory path.
            /// </summary>
            /// <param name="pageSize">Maximum number of rows to return; must be between 1 and <see cref="DirectoryQuotaRepository.MaxPageSize"/>.</param>
            /// <param name="ct">Cancellation token.</param>
            /// <returns>The next page, or an empty list once the snapshot is exhausted.</returns>
            public async Task<IReadOnlyList<DirectoryQuota>> ReadNextAsync(int pageSize, CancellationToken ct = default)
            {
                if (pageSize <= 0 || pageSize > MaxPageSize)
                {
                    throw new ArgumentOutOfRangeException(
                        nameof(pageSize),
                        pageSize,
                        $"Page size must be between 1 and {MaxPageSize}.");
                }

                ct.ThrowIfCancellationRequested();
                await _gate.WaitAsync(ct).ConfigureAwait(false);
                try
                {
                    ThrowIfDisposed();
                    ct.ThrowIfCancellationRequested();

                    if (_exhausted)
                        return Array.Empty<DirectoryQuota>();

                    var page = new List<DirectoryQuota>(pageSize);
                    using (var command = _connection.CreateCommand())
                    {
                        command.Transaction = _transaction;
                        command.CommandText = SelectQuotaPageSql;
                        command.Parameters.Add("@after", SqliteType.Text).Value = _lastDirectoryPath ?? string.Empty;
                        command.Parameters.Add("@limit", SqliteType.Integer).Value = pageSize;

                        using var reader = command.ExecuteReader();
                        while (reader.Read())
                        {
                            ct.ThrowIfCancellationRequested();
                            var row = new QuotaRow
                            {
                                directory_path = reader.GetString(0),
                                current_count = reader.GetInt32(1),
                                max_count = reader.GetInt32(2),
                                enabled = reader.GetInt32(3),
                                last_updated = reader.GetString(4),
                                created_at = reader.GetString(5)
                            };
                            page.Add(row.ToDirectoryQuota());
                        }
                    }

                    if (page.Count > 0)
                        _lastDirectoryPath = page[page.Count - 1].DirectoryPath;

                    if (page.Count < pageSize)
                        _exhausted = true;

                    return page;
                }
                finally
                {
                    _gate.Release();
                }
            }

            /// <summary>
            /// Releases the private snapshot connection and transaction. Safe to call multiple times.
            /// </summary>
            public void Dispose()
            {
                _gate.Wait();
                try
                {
                    if (_disposed != 0)
                        return;

                    _disposed = 1;
                    try
                    {
                        _transaction.Dispose();
                    }
                    finally
                    {
                        _connection.Dispose();
                    }
                }
                finally
                {
                    _gate.Release();
                }
            }

            private void ThrowIfDisposed()
            {
                if (_disposed != 0)
                    throw new ObjectDisposedException(nameof(QuotaPageReader));
            }
        }
    }
}
