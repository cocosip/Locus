using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Exceptions;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// Manages logical-directory quota reservations and projected counts.
    /// </summary>
    public class DirectoryQuotaManager : IDirectoryQuotaManager, IDirectoryQuotaCompensationManager, IDirectoryQuotaProjectionManager, IDirectoryQuotaReconciliationManager
    {
        internal const int MaxStatesPerTenant = 4096;
        private readonly IQuotaProjectionStore _quotaStore;
        private readonly ILogger<DirectoryQuotaManager> _logger;
        private readonly ConcurrentDictionary<string, TenantQuotaStates> _states;
        private Func<string, CancellationToken, Task>? _quotaAdmissionGuard;

        internal DirectoryQuotaRepository? BuiltInRepository { get; }

        internal void SetQuotaAdmissionGuard(Func<string, CancellationToken, Task>? guard)
        {
            Volatile.Write(ref _quotaAdmissionGuard, guard);
        }

        internal async Task ConsumeRebuiltReservationsAsync(string tenantId, string directoryPath, int count)
        {
            if (count <= 0)
                return;

            var state = TryPinExistingState(tenantId, DirectoryPathNormalizer.Normalize(directoryPath));
            if (state == null)
                return;

            try
            {
                await state.Gate.WaitAsync().ConfigureAwait(false);
            }
            catch
            {
                UnpinState(state);
                throw;
            }

            try
            {
                state.ReservationCount = Math.Max(0, state.ReservationCount - count);
            }
            finally
            {
                ExitState(state);
            }
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="DirectoryQuotaManager"/> class.
        /// </summary>
        public DirectoryQuotaManager(
            IQuotaProjectionStore quotaStore,
            ILogger<DirectoryQuotaManager> logger)
        {
            _quotaStore = quotaStore ?? throw new ArgumentNullException(nameof(quotaStore));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _states = new ConcurrentDictionary<string, TenantQuotaStates>(StringComparer.Ordinal);
            BuiltInRepository = (quotaStore as DirectoryQuotaRepositoryProjectionStore)?.Repository;
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="DirectoryQuotaManager"/> class.
        /// </summary>
        public DirectoryQuotaManager(
            DirectoryQuotaRepository repository,
            ILogger<DirectoryQuotaManager> logger)
            : this(
                new DirectoryQuotaRepositoryProjectionStore(repository ?? throw new ArgumentNullException(nameof(repository))),
                logger)
        {
        }

        /// <inheritdoc/>
        public async Task<bool> CanAddFileAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);
            ct.ThrowIfCancellationRequested();
            var admissionGuard = Volatile.Read(ref _quotaAdmissionGuard);
            if (admissionGuard != null)
                await admissionGuard(tenantId, ct).ConfigureAwait(false);

            var state = await EnterStateAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            try
            {
                var quota = await _quotaStore.GetOrCreateQuotaAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
                if (!quota.Enabled || quota.MaxCount == 0)
                    return true;

                return state.ProjectedCount + state.ReservationCount < quota.MaxCount;
            }
            finally
            {
                ExitState(state);
            }
        }

        /// <inheritdoc/>
        public async Task IncrementFileCountAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);
            ct.ThrowIfCancellationRequested();
            var admissionGuard = Volatile.Read(ref _quotaAdmissionGuard);
            if (admissionGuard != null)
                await admissionGuard(tenantId, ct).ConfigureAwait(false);

            var state = await EnterReservationStateAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            try
            {
                var quota = await _quotaStore.GetOrCreateQuotaAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
                var currentTotal = state.ProjectedCount + state.ReservationCount;
                if (quota.Enabled && quota.MaxCount > 0 && currentTotal >= quota.MaxCount)
                {
                    throw new DirectoryQuotaExceededException(
                        normalizedDirectoryPath,
                        currentTotal,
                        quota.MaxCount);
                }

                state.ReservationCount++;
                _logger.LogDebug(
                    "Reserved directory quota for {DirectoryPath}, Tenant={TenantId}: projected={ProjectedCount}, reservations={ReservationCount}, limit={Limit}",
                    normalizedDirectoryPath,
                    tenantId,
                    state.ProjectedCount,
                    state.ReservationCount,
                    quota.MaxCount);
            }
            finally
            {
                ExitState(state);
            }
        }

        /// <inheritdoc/>
        public async Task DecrementFileCountAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);

            var state = await EnterStateAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            try
            {
                if (state.ReservationCount > 0)
                {
                    state.ReservationCount--;
                    _logger.LogDebug(
                        "Released directory quota reservation for {DirectoryPath}, Tenant={TenantId}: projected={ProjectedCount}, reservations={ReservationCount}",
                        normalizedDirectoryPath,
                        tenantId,
                        state.ProjectedCount,
                        state.ReservationCount);
                    return;
                }

                if (state.ProjectedCount == 0)
                {
                    _logger.LogDebug(
                        "Directory quota decrement ignored because projected count is already zero: {DirectoryPath}, Tenant={TenantId}",
                        normalizedDirectoryPath,
                        tenantId);
                    return;
                }

                var snapshot = new QuotaMutationSnapshot(state);
                state.ProjectedCount--;
                await PersistProjectedCountAsync(state, tenantId, normalizedDirectoryPath, snapshot, ct).ConfigureAwait(false);
                _logger.LogDebug(
                    "Decremented projected directory quota for {DirectoryPath}, Tenant={TenantId}: projected={ProjectedCount}, reservations={ReservationCount}",
                    normalizedDirectoryPath,
                    tenantId,
                    state.ProjectedCount,
                    state.ReservationCount);
            }
            finally
            {
                ExitState(state);
            }
        }

        /// <inheritdoc/>
        public async Task<int> GetFileCountAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);

            var state = await EnterStateAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            try
            {
                return state.ProjectedCount + state.ReservationCount;
            }
            finally
            {
                ExitState(state);
            }
        }

        /// <inheritdoc/>
        public async Task<int> GetLimitAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);

            var quota = await _quotaStore.GetOrCreateQuotaAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            return quota.MaxCount;
        }

        /// <inheritdoc/>
        public async Task SetLimitAsync(string tenantId, string directoryPath, int maxFiles, CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);

            if (maxFiles < 0)
                throw new ArgumentException("Max files cannot be negative", nameof(maxFiles));

            var snapshot = await _quotaStore.GetOrCreateQuotaAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            var updated = new DirectoryQuota
            {
                DirectoryPath = normalizedDirectoryPath,
                CurrentCount = snapshot.CurrentCount,
                MaxCount = maxFiles,
                Enabled = maxFiles > 0,
                CreatedAt = snapshot.CreatedAt,
                LastUpdated = snapshot.LastUpdated
            };

            await _quotaStore.UpdateQuotaAsync(tenantId, updated, ct).ConfigureAwait(false);
            _logger.LogInformation("Set limit for directory {DirectoryPath}, Tenant={TenantId}: {MaxFiles}", normalizedDirectoryPath, tenantId, maxFiles);
        }

        /// <inheritdoc/>
        public async Task CompensateIncrementFileCountAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            _ = await ApplyAcceptedProjectionAsync(tenantId, directoryPath, ct).ConfigureAwait(false);
        }

        /// <inheritdoc/>
        public Task<bool> ApplyAcceptedProjectionAsync(string tenantId, string directoryPath, CancellationToken ct = default)
            => ApplyAcceptedProjectionAsync(tenantId, directoryPath, consumeReservation: true, ct);

        internal async Task<bool> ApplyAcceptedProjectionAsync(
            string tenantId,
            string directoryPath,
            bool consumeReservation,
            CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);

            var state = await EnterMaintenanceStateAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            try
            {
                var snapshot = new QuotaMutationSnapshot(state);
                var consumedReservation = false;
                if (consumeReservation && state.ReservationCount > 0)
                {
                    state.ReservationCount--;
                    consumedReservation = true;
                }

                state.ProjectedCount++;
                await PersistProjectedCountAsync(state, tenantId, normalizedDirectoryPath, snapshot, ct).ConfigureAwait(false);

                _logger.LogDebug(
                    "Applied Accepted directory projection for {DirectoryPath}, Tenant={TenantId}: projected={ProjectedCount}, reservations={ReservationCount}, consumedReservation={ConsumedReservation}",
                    normalizedDirectoryPath,
                    tenantId,
                    state.ProjectedCount,
                    state.ReservationCount,
                    consumedReservation);

                return consumedReservation;
            }
            finally
            {
                ExitState(state);
            }
        }

        /// <inheritdoc/>
        public async Task RollbackAcceptedProjectionAsync(string tenantId, string directoryPath, bool restoreReservation, CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);

            var state = await EnterMaintenanceStateAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            try
            {
                var snapshot = new QuotaMutationSnapshot(state);
                if (state.ProjectedCount > 0)
                {
                    state.ProjectedCount--;
                    await PersistProjectedCountAsync(state, tenantId, normalizedDirectoryPath, snapshot, ct).ConfigureAwait(false);
                }

                if (restoreReservation)
                    state.ReservationCount++;

                _logger.LogDebug(
                    "Rolled back Accepted directory projection for {DirectoryPath}, Tenant={TenantId}: projected={ProjectedCount}, reservations={ReservationCount}, restoredReservation={RestoreReservation}",
                    normalizedDirectoryPath,
                    tenantId,
                    state.ProjectedCount,
                    state.ReservationCount,
                    restoreReservation);
            }
            finally
            {
                ExitState(state);
            }
        }

        /// <inheritdoc/>
        public async Task ApplyDeleteSucceededProjectionAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);

            var state = await EnterMaintenanceStateAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            try
            {
                if (state.ProjectedCount == 0)
                {
                    _logger.LogDebug(
                        "DeleteSucceeded directory projection ignored because projected count is already zero: {DirectoryPath}, Tenant={TenantId}",
                        normalizedDirectoryPath,
                        tenantId);
                    return;
                }

                var snapshot = new QuotaMutationSnapshot(state);
                state.ProjectedCount--;
                await PersistProjectedCountAsync(state, tenantId, normalizedDirectoryPath, snapshot, ct).ConfigureAwait(false);
                _logger.LogDebug(
                    "Applied DeleteSucceeded directory projection for {DirectoryPath}, Tenant={TenantId}: projected={ProjectedCount}, reservations={ReservationCount}",
                    normalizedDirectoryPath,
                    tenantId,
                    state.ProjectedCount,
                    state.ReservationCount);
            }
            finally
            {
                ExitState(state);
            }
        }

        /// <inheritdoc/>
        public async Task RollbackDeleteSucceededProjectionAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);

            var state = await EnterMaintenanceStateAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            try
            {
                var snapshot = new QuotaMutationSnapshot(state);
                state.ProjectedCount++;
                await PersistProjectedCountAsync(state, tenantId, normalizedDirectoryPath, snapshot, ct).ConfigureAwait(false);
                _logger.LogDebug(
                    "Rolled back DeleteSucceeded directory projection for {DirectoryPath}, Tenant={TenantId}: projected={ProjectedCount}, reservations={ReservationCount}",
                    normalizedDirectoryPath,
                    tenantId,
                    state.ProjectedCount,
                    state.ReservationCount);
            }
            finally
            {
                ExitState(state);
            }
        }

        /// <inheritdoc/>
        public async Task SetFileCountAsync(string tenantId, string directoryPath, int count, CancellationToken ct = default)
        {
            ValidateInputs(tenantId, directoryPath, out var normalizedDirectoryPath);

            if (count < 0)
                throw new ArgumentException("Count cannot be negative", nameof(count));

            var state = await EnterMaintenanceStateAsync(tenantId, normalizedDirectoryPath, ct).ConfigureAwait(false);
            try
            {
                var snapshot = new QuotaMutationSnapshot(state);
                state.ProjectedCount = count;
                await PersistProjectedCountAsync(state, tenantId, normalizedDirectoryPath, snapshot, ct).ConfigureAwait(false);
                _logger.LogDebug(
                    "Reconciled directory quota for {DirectoryPath}, Tenant={TenantId}: projected={ProjectedCount}, reservations={ReservationCount}",
                    normalizedDirectoryPath,
                    tenantId,
                    state.ProjectedCount,
                    state.ReservationCount);
            }
            finally
            {
                ExitState(state);
            }
        }

        private async Task PersistProjectedCountAsync(
            DirectoryQuotaState state,
            string tenantId,
            string directoryPath,
            QuotaMutationSnapshot snapshot,
            CancellationToken ct)
        {
            state.IsDirty = true;
            try
            {
                await _quotaStore.SetProjectedCountAsync(tenantId, directoryPath, state.ProjectedCount, ct).ConfigureAwait(false);
                state.IsDirty = false;
            }
            catch
            {
                snapshot.Restore(state);
                throw;
            }
        }

        private Task<DirectoryQuotaState> EnterStateAsync(string tenantId, string directoryPath, CancellationToken ct)
            => EnterStateCoreAsync(tenantId, directoryPath, false, false, ct);

        private Task<DirectoryQuotaState> EnterReservationStateAsync(string tenantId, string directoryPath, CancellationToken ct)
            => EnterStateCoreAsync(tenantId, directoryPath, false, true, ct);

        private Task<DirectoryQuotaState> EnterMaintenanceStateAsync(string tenantId, string directoryPath, CancellationToken ct)
            => EnterStateCoreAsync(tenantId, directoryPath, true, false, ct);

        private async Task<DirectoryQuotaState> EnterStateCoreAsync(
            string tenantId,
            string directoryPath,
            bool maintenance,
            bool reservation,
            CancellationToken ct)
        {
            var state = maintenance
                ? await AcquirePinnedMaintenanceStateAsync(tenantId, directoryPath, ct).ConfigureAwait(false)
                : await AcquirePinnedStateAsync(tenantId, directoryPath, reservation, ct).ConfigureAwait(false);
            try
            {
                await state.Gate.WaitAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                UnpinState(state);
                throw;
            }

            try
            {
                // Capture the maintenance generation before any load. A rebuild bumps it before
                // releasing its tenant gate, so a load racing with maintenance observes either the
                // old generation (reloaded next time) or the new one (fresh data).
                var generation = BuiltInRepository?.GetMaintenanceGeneration(tenantId) ?? 0L;
                if (!state.Initialized)
                {
                    var snapshot = await _quotaStore.GetOrCreateQuotaAsync(tenantId, directoryPath, ct).ConfigureAwait(false);
                    state.ProjectedCount = snapshot.CurrentCount;
                    state.Generation = generation;
                    state.Initialized = true;
                }
                else if (state.Generation != generation)
                {
                    // Stale after maintenance: reload projected count (removed means 0); leave reservations intact.
                    var quota = await _quotaStore.GetQuotaAsync(tenantId, directoryPath, ct).ConfigureAwait(false);
                    state.ProjectedCount = quota?.CurrentCount ?? 0;
                    state.Generation = generation;
                    state.IsDirty = false;
                }

                return state;
            }
            catch
            {
                ExitState(state);
                throw;
            }
        }

        private async Task<DirectoryQuotaState> AcquirePinnedStateAsync(string tenantId, string directoryPath, bool reservation, CancellationToken ct)
        {
            var tenant = _states.GetOrAdd(tenantId, _ => new TenantQuotaStates());
            var woken = false;
            while (true)
            {
                CapacityWaiter waiter;
                lock (tenant.Sync)
                {
                    if (ct.IsCancellationRequested)
                    {
                        if (woken)
                            WakeOneWaiterLocked(tenant);
                        ct.ThrowIfCancellationRequested();
                    }

                    if (tenant.States.TryGetValue(directoryPath, out var existing))
                    {
                        if (!reservation || !ReferenceEquals(tenant.OverflowState, existing))
                        {
                            DetachFromLruLocked(tenant, existing);
                            existing.PinCount++;
                            if (woken)
                                WakeOneWaiterLocked(tenant);
                            return existing;
                        }

                        if (TryReserveNormalStateSlotLocked(tenant))
                        {
                            tenant.OverflowState = null;
                            existing.PinCount++;
                            if (tenant.MaintenanceWaiters.First != null)
                                WakeOneMaintenanceWaiterLocked(tenant);
                            return existing;
                        }
                    }
                    else if ((woken || tenant.CapacityWaiters.Count == 0)
                        && TryReserveNormalStateSlotLocked(tenant))
                    {
                        var created = new DirectoryQuotaState(tenant, directoryPath) { PinCount = 1 };
                        tenant.States.Add(directoryPath, created);
                        return created;
                    }

                    woken = false;
                    waiter = new CapacityWaiter();
                    waiter.Node = tenant.CapacityWaiters.AddLast(waiter);
                }

                using (ct.Register(() => CancelCapacityWaiter(tenant, waiter)))
                {
                    await waiter.Completion.Task.ConfigureAwait(false);
                }

                woken = true;
            }
        }

        private async Task<DirectoryQuotaState> AcquirePinnedMaintenanceStateAsync(string tenantId, string directoryPath, CancellationToken ct)
        {
            var tenant = _states.GetOrAdd(tenantId, _ => new TenantQuotaStates());
            var woken = false;
            while (true)
            {
                CapacityWaiter waiter;
                lock (tenant.Sync)
                {
                    if (ct.IsCancellationRequested)
                    {
                        if (woken && CanAdmitMaintenanceLocked(tenant))
                            WakeOneMaintenanceWaiterLocked(tenant);
                        ct.ThrowIfCancellationRequested();
                    }

                    if (tenant.States.TryGetValue(directoryPath, out var existing))
                    {
                        DetachFromLruLocked(tenant, existing);
                        existing.PinCount++;
                        if (woken && CanAdmitMaintenanceLocked(tenant))
                            WakeOneMaintenanceWaiterLocked(tenant);
                        return existing;
                    }

                    if (woken || tenant.MaintenanceWaiters.Count == 0)
                    {
                        if (TryReserveNormalStateSlotLocked(tenant))
                        {
                            var created = new DirectoryQuotaState(tenant, directoryPath) { PinCount = 1 };
                            tenant.States.Add(directoryPath, created);
                            if (woken && CanAdmitMaintenanceLocked(tenant))
                                WakeOneMaintenanceWaiterLocked(tenant);
                            return created;
                        }

                        if (tenant.OverflowState == null)
                        {
                            var created = new DirectoryQuotaState(tenant, directoryPath) { PinCount = 1 };
                            tenant.States.Add(directoryPath, created);
                            tenant.OverflowState = created;
                            return created;
                        }
                    }

                    woken = false;
                    waiter = new CapacityWaiter();
                    waiter.Node = tenant.MaintenanceWaiters.AddLast(waiter);
                }

                using (ct.Register(() => CancelWaiter(tenant, tenant.MaintenanceWaiters, waiter)))
                {
                    await waiter.Completion.Task.ConfigureAwait(false);
                }

                woken = true;
            }
        }

        private DirectoryQuotaState? TryPinExistingState(string tenantId, string directoryPath)
        {
            if (!_states.TryGetValue(tenantId, out var tenant))
                return null;

            lock (tenant.Sync)
            {
                if (!tenant.States.TryGetValue(directoryPath, out var state))
                    return null;

                DetachFromLruLocked(tenant, state);
                state.PinCount++;
                return state;
            }
        }

        private static void DetachFromLruLocked(TenantQuotaStates tenant, DirectoryQuotaState state)
        {
            if (state.LruNode == null)
                return;

            tenant.Lru.Remove(state.LruNode);
            state.LruNode = null;
        }

        private static bool TryEvictOneLocked(TenantQuotaStates tenant)
        {
            var node = tenant.Lru.First;
            if (node == null)
                return false;

            tenant.Lru.RemoveFirst();
            var state = node.Value;
            state.LruNode = null;
            tenant.States.Remove(state.Key);
            return true;
        }

        private static int NormalStateCountLocked(TenantQuotaStates tenant)
        {
            return tenant.States.Count - (tenant.OverflowState != null ? 1 : 0);
        }

        private static bool TryReserveNormalStateSlotLocked(TenantQuotaStates tenant)
        {
            return NormalStateCountLocked(tenant) < MaxStatesPerTenant || TryEvictOneLocked(tenant);
        }

        private static bool CanAdmitMaintenanceLocked(TenantQuotaStates tenant)
        {
            return tenant.OverflowState == null
                || NormalStateCountLocked(tenant) < MaxStatesPerTenant
                || tenant.Lru.First != null;
        }

        private static void WakeOneWaiterLocked(TenantQuotaStates tenant)
        {
            WakeOneWaiterLocked(tenant.CapacityWaiters);
        }

        private static void WakeOneMaintenanceWaiterLocked(TenantQuotaStates tenant)
        {
            WakeOneWaiterLocked(tenant.MaintenanceWaiters);
        }

        private static void WakeOneWaiterLocked(LinkedList<CapacityWaiter> waiters)
        {
            while (waiters.First != null)
            {
                var node = waiters.First!;
                waiters.RemoveFirst();
                var waiter = node.Value;
                waiter.Node = null;
                if (waiter.Completion.TrySetResult(true))
                    return;
            }
        }

        private static void CancelCapacityWaiter(TenantQuotaStates tenant, CapacityWaiter waiter)
        {
            CancelWaiter(tenant, tenant.CapacityWaiters, waiter);
        }

        private static void CancelWaiter(TenantQuotaStates tenant, LinkedList<CapacityWaiter> waiters, CapacityWaiter waiter)
        {
            lock (tenant.Sync)
            {
                if (waiter.Node != null)
                {
                    if (waiter.Node.List != null)
                        waiters.Remove(waiter.Node);
                    waiter.Node = null;
                }
            }

            waiter.Completion.TrySetCanceled();
        }

        private static void ExitState(DirectoryQuotaState state)
        {
            state.Gate.Release();
            UnpinState(state);
        }

        private static void UnpinState(DirectoryQuotaState state)
        {
            var tenant = state.Tenant;
            lock (tenant.Sync)
            {
                state.PinCount--;
                if (state.PinCount != 0)
                    return;

                if (ReferenceEquals(tenant.OverflowState, state))
                {
                    if (!state.IsClean)
                        return;

                    if (state.LruNode != null)
                    {
                        tenant.Lru.Remove(state.LruNode);
                        state.LruNode = null;
                    }

                    tenant.States.Remove(state.Key);
                    tenant.OverflowState = null;
                    WakeOneMaintenanceWaiterLocked(tenant);
                    return;
                }

                if (!state.IsClean)
                    return;

                if (state.LruNode == null)
                    state.LruNode = tenant.Lru.AddLast(state);

                if (tenant.CapacityWaiters.First != null)
                    WakeOneWaiterLocked(tenant);
                else if (tenant.MaintenanceWaiters.First != null)
                    WakeOneMaintenanceWaiterLocked(tenant);
            }
        }

        private static void ValidateInputs(string tenantId, string directoryPath, out string normalizedDirectoryPath)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("Tenant ID cannot be empty", nameof(tenantId));

            normalizedDirectoryPath = DirectoryPathNormalizer.Normalize(directoryPath);
        }

        private sealed class TenantQuotaStates
        {
            public object Sync { get; } = new object();

            public Dictionary<string, DirectoryQuotaState> States { get; } = new Dictionary<string, DirectoryQuotaState>(StringComparer.Ordinal);

            public LinkedList<DirectoryQuotaState> Lru { get; } = new LinkedList<DirectoryQuotaState>();

            public LinkedList<CapacityWaiter> CapacityWaiters { get; } = new LinkedList<CapacityWaiter>();

            public LinkedList<CapacityWaiter> MaintenanceWaiters { get; } = new LinkedList<CapacityWaiter>();

            public DirectoryQuotaState? OverflowState { get; set; }
        }

        private sealed class CapacityWaiter
        {
            public TaskCompletionSource<bool> Completion { get; } = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            public LinkedListNode<CapacityWaiter>? Node { get; set; }
        }

        private readonly struct QuotaMutationSnapshot
        {
            public QuotaMutationSnapshot(DirectoryQuotaState state)
            {
                ProjectedCount = state.ProjectedCount;
                ReservationCount = state.ReservationCount;
                IsDirty = state.IsDirty;
            }

            private int ProjectedCount { get; }

            private int ReservationCount { get; }

            private bool IsDirty { get; }

            public void Restore(DirectoryQuotaState state)
            {
                state.ProjectedCount = ProjectedCount;
                state.ReservationCount = ReservationCount;
                state.IsDirty = IsDirty;
                state.Initialized = false;
            }
        }

        private sealed class DirectoryQuotaState
        {
            public DirectoryQuotaState(TenantQuotaStates tenant, string key)
            {
                Tenant = tenant;
                Key = key;
            }

            public TenantQuotaStates Tenant { get; }

            public string Key { get; }

            public SemaphoreSlim Gate { get; } = new SemaphoreSlim(1, 1);

            public int ProjectedCount { get; set; }

            public int ReservationCount { get; set; }

            public bool Initialized { get; set; }

            public bool IsDirty { get; set; }

            public long Generation { get; set; }

            public int PinCount { get; set; }

            public LinkedListNode<DirectoryQuotaState>? LruNode { get; set; }

            public bool IsClean => !IsDirty && ReservationCount == 0;
        }
    }
}
