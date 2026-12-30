using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Locus.Storage.Data;

namespace Locus.Storage
{
    /// <summary>
    /// Adapts <see cref="DirectoryQuotaRepository"/> to maintenance-oriented projection operations.
    /// </summary>
    public sealed class DirectoryQuotaRepositoryProjectionMaintenanceStore : IQuotaProjectionMaintenanceStore
    {
        private readonly DirectoryQuotaRepository _repository;

        /// <summary>
        /// Initializes a new instance of the <see cref="DirectoryQuotaRepositoryProjectionMaintenanceStore"/> class.
        /// </summary>
        public DirectoryQuotaRepositoryProjectionMaintenanceStore(DirectoryQuotaRepository repository)
        {
            _repository = repository ?? throw new ArgumentNullException(nameof(repository));
        }

        internal DirectoryQuotaRepository Repository => _repository;

        internal async Task<int> ReconcileSnapshotCountsAsync(
            string tenantId,
            IEnumerable<KeyValuePair<string, int>> directoryCounts,
            CancellationToken ct)
        {
            using (await _repository.BeginCountReconciliationAsync(tenantId, ct).ConfigureAwait(false))
            {
                return _repository.ReplaceProjectedCounts(tenantId, directoryCounts, ct);
            }
        }

        /// <inheritdoc/>
        public Task<IDatabaseRebuildLockHandle> BeginDatabaseRebuildAsync(string tenantId, CancellationToken ct = default)
        {
            // Must stay non-async: the repository registers the tenant lock bypass in the
            // caller's execution context before awaiting, so it flows back to the caller.
            return WrapHandleAsync(_repository.BeginDatabaseRebuildAsync(tenantId, ct));
        }

        internal Task<IDatabaseRebuildLockHandle> BeginCountReconciliationAsync(string tenantId, CancellationToken ct)
        {
            // Must stay non-async: the repository registers the tenant lock bypass in the
            // caller's execution context before awaiting, so it flows back to the caller.
            return WrapHandleAsync(_repository.BeginCountReconciliationAsync(tenantId, ct));
        }

        private static async Task<IDatabaseRebuildLockHandle> WrapHandleAsync(
            Task<DirectoryQuotaRepository.DatabaseRebuildLockHandle> handleTask)
        {
            var handle = await handleTask.ConfigureAwait(false);
            return new DatabaseRebuildLockHandleAdapter(handle);
        }

        /// <inheritdoc/>
        public Task ForceIncrementAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            return _repository.ForceIncrementAsync(tenantId, directoryPath, ct);
        }

        /// <inheritdoc/>
        public Task DecrementAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            return _repository.DecrementAsync(tenantId, directoryPath, ct);
        }

        /// <inheritdoc/>
        public async Task<IReadOnlyList<DirectoryQuota>> GetQuotaRowsAsync(string tenantId, CancellationToken ct = default)
        {
            var rows = await _repository.GetAllAsync(tenantId, ct).ConfigureAwait(false);
            return rows as IReadOnlyList<DirectoryQuota> ?? rows.ToList();
        }

        /// <inheritdoc/>
        public Task<bool> RemoveQuotaAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            return _repository.RemoveAsync(tenantId, directoryPath, ct);
        }

        /// <inheritdoc/>
        public Task SetProjectedCountAsync(string tenantId, string directoryPath, int count, CancellationToken ct = default)
        {
            return _repository.SetCurrentCountAsync(tenantId, directoryPath, count, ct);
        }

        /// <inheritdoc/>
        public Task SetProjectedCountForRebuildAsync(string tenantId, string directoryPath, int count, CancellationToken ct = default)
        {
            return _repository.SetCurrentCountForRebuildAsync(tenantId, directoryPath, count, ct);
        }

        /// <inheritdoc/>
        public Task<(long SizeBefore, long SizeAfter)> OptimizeDatabaseAsync(string tenantId, CancellationToken ct = default)
        {
            return _repository.OptimizeDatabaseAsync(tenantId, ct);
        }

        /// <inheritdoc/>
        public async Task<IReadOnlyList<string>> GetTenantIdsAsync(CancellationToken ct = default)
        {
            return (await _repository.GetAllTenantIdsAsync(ct).ConfigureAwait(false)).ToList();
        }

        private sealed class DatabaseRebuildLockHandleAdapter : IDatabaseRebuildLockHandle
        {
            private readonly DirectoryQuotaRepository.DatabaseRebuildLockHandle _inner;

            public DatabaseRebuildLockHandleAdapter(DirectoryQuotaRepository.DatabaseRebuildLockHandle inner)
            {
                _inner = inner ?? throw new ArgumentNullException(nameof(inner));
            }

            public string? BackupPath => _inner.BackupPath;

            public void Dispose()
            {
                _inner.Dispose();
            }
        }
    }
}
