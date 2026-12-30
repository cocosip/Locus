using System;
using System.Collections;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    public class DirectoryQuotaCacheBoundTests
    {
        private const string TenantId = "cache-bound-tenant";

        [Fact]
        public async Task CleanStates_AreBoundedAndEvictLeastRecentlyUsed()
        {
            var store = new InMemoryQuotaProjectionStore();
            var manager = CreateManager(store);

            for (var i = 0; i < DirectoryQuotaManager.MaxStatesPerTenant; i++)
                await manager.GetFileCountAsync(TenantId, Key(i), CancellationToken.None);

            Assert.Equal(DirectoryQuotaManager.MaxStatesPerTenant, GetStateCount(manager, TenantId));

            await manager.GetFileCountAsync(TenantId, Key(0), CancellationToken.None);
            Assert.Equal(1, store.GetOrCreateCount(TenantId, Key(0)));

            await manager.GetFileCountAsync(TenantId, Key(DirectoryQuotaManager.MaxStatesPerTenant), CancellationToken.None);

            Assert.Equal(DirectoryQuotaManager.MaxStatesPerTenant, GetStateCount(manager, TenantId));

            await manager.GetFileCountAsync(TenantId, Key(0), CancellationToken.None);
            Assert.Equal(1, store.GetOrCreateCount(TenantId, Key(0)));

            await manager.GetFileCountAsync(TenantId, Key(1), CancellationToken.None);
            Assert.Equal(2, store.GetOrCreateCount(TenantId, Key(1)));
        }

        [Fact]
        public async Task CleanProjectedStates_AreEvictedWithoutBlockingReconciliation()
        {
            var store = new InMemoryQuotaProjectionStore();
            var manager = CreateManager(store);
            var total = DirectoryQuotaManager.MaxStatesPerTenant + 32;

            for (var i = 0; i < total; i++)
                await manager.SetFileCountAsync(TenantId, Key(i), i + 1, CancellationToken.None);

            Assert.True(GetStateCount(manager, TenantId) <= DirectoryQuotaManager.MaxStatesPerTenant);
            Assert.Equal(7, await manager.GetFileCountAsync(TenantId, Key(6), CancellationToken.None));
        }

        [Fact]
        public async Task ReservedStates_ApplyBackpressureAndAlwaysAllowRelease()
        {
            var store = new InMemoryQuotaProjectionStore();
            var manager = CreateManager(store);
            var capacity = DirectoryQuotaManager.MaxStatesPerTenant;

            for (var i = 0; i < capacity; i++)
                await manager.IncrementFileCountAsync(TenantId, Key(i), CancellationToken.None);

            var blocked = manager.GetFileCountAsync(TenantId, Key(capacity), CancellationToken.None);
            await WaitUntilAsync(() => GetCapacityWaiterCount(manager, TenantId) == 1);

            Assert.False(blocked.IsCompleted);
            Assert.Equal(capacity, GetStateCount(manager, TenantId));

            await manager.DecrementFileCountAsync(TenantId, Key(0), CancellationToken.None);

            Assert.Equal(0, await blocked.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(capacity, GetStateCount(manager, TenantId));
        }

        [Fact]
        public async Task Cancellation_WhileWaitingForGateUnpinsWithoutDuplicatingState()
        {
            var store = new InMemoryQuotaProjectionStore();
            var manager = CreateManager(store);
            var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            store.Interceptor = async (_, path, _) =>
            {
                if (path == "/blocked")
                {
                    entered.TrySetResult(true);
                    await release.Task.ConfigureAwait(false);
                }
            };

            var first = manager.GetFileCountAsync(TenantId, "/blocked", CancellationToken.None);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            using var cts = new CancellationTokenSource();
            var waiting = manager.GetFileCountAsync(TenantId, "/blocked", cts.Token);
            await WaitUntilAsync(() => GetPinCount(manager, TenantId, "/blocked") == 2);

            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
            Assert.Equal(1, GetPinCount(manager, TenantId, "/blocked"));

            release.TrySetResult(true);
            Assert.Equal(0, await first.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, store.GetOrCreateCount(TenantId, "/blocked"));

            Assert.Equal(0, await manager.GetFileCountAsync(TenantId, "/blocked", CancellationToken.None));
            Assert.Equal(1, store.GetOrCreateCount(TenantId, "/blocked"));
            Assert.Equal(1, GetStateCount(manager, TenantId));
        }

        [Fact]
        public async Task Cancellation_WhileWaitingForCapacityRemovesWaiter()
        {
            var store = new InMemoryQuotaProjectionStore();
            var manager = CreateManager(store);
            var capacity = DirectoryQuotaManager.MaxStatesPerTenant;

            for (var i = 0; i < capacity; i++)
                await manager.IncrementFileCountAsync(TenantId, Key(i), CancellationToken.None);

            using var cts = new CancellationTokenSource();
            var canceled = manager.GetFileCountAsync(TenantId, Key(capacity), cts.Token);
            await WaitUntilAsync(() => GetCapacityWaiterCount(manager, TenantId) == 1);

            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled);
            Assert.Equal(0, GetCapacityWaiterCount(manager, TenantId));
            Assert.Equal(capacity, GetStateCount(manager, TenantId));

            await manager.DecrementFileCountAsync(TenantId, Key(0), CancellationToken.None);

            Assert.Equal(0, await manager.GetFileCountAsync(TenantId, Key(capacity + 1), CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(GetStateCount(manager, TenantId) <= capacity);
        }

        [Fact]
        public async Task ConcurrentChurn_StaysBoundedWithoutCountDrift()
        {
            var store = new InMemoryQuotaProjectionStore();
            var manager = CreateManager(store);
            var keys = DirectoryQuotaManager.MaxStatesPerTenant + 256;
            var tasks = new Task[keys];

            for (var i = 0; i < keys; i++)
            {
                var key = Key(i);
                tasks[i] = Task.Run(async () =>
                {
                    for (var round = 0; round < 2; round++)
                    {
                        await manager.IncrementFileCountAsync(TenantId, key, CancellationToken.None);
                        Assert.Equal(1, await manager.GetFileCountAsync(TenantId, key, CancellationToken.None));
                        await manager.DecrementFileCountAsync(TenantId, key, CancellationToken.None);
                        Assert.Equal(0, await manager.GetFileCountAsync(TenantId, key, CancellationToken.None));
                    }
                });
            }

            await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(30));

            Assert.True(GetStateCount(manager, TenantId) <= DirectoryQuotaManager.MaxStatesPerTenant);
            Assert.Equal(0, GetCapacityWaiterCount(manager, TenantId));
            Assert.Equal(0, await manager.GetFileCountAsync(TenantId, Key(0), CancellationToken.None));
            Assert.Equal(0, await manager.GetFileCountAsync(TenantId, Key(keys - 1), CancellationToken.None));
        }

        [Fact]
        public async Task SaturatedReservations_MaintenancePathsUseSingleOverflowAndKeepAdmissionBlocked()
        {
            var store = new InMemoryQuotaProjectionStore();
            var manager = CreateManager(store);
            var capacity = DirectoryQuotaManager.MaxStatesPerTenant;

            for (var i = 0; i < capacity; i++)
                await manager.IncrementFileCountAsync(TenantId, Key(i), CancellationToken.None);

            var admission = manager.GetFileCountAsync(TenantId, Key(capacity), CancellationToken.None);
            await WaitUntilAsync(() => GetCapacityWaiterCount(manager, TenantId) == 1);

            var holdEntered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var holdRelease = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            store.SetProjectedCountInterceptor = async (_, path, _, _) =>
            {
                if (path == "/maint/hold")
                {
                    holdEntered.TrySetResult(true);
                    await holdRelease.Task.ConfigureAwait(false);
                }
            };

            var first = manager.SetFileCountAsync(TenantId, "/maint/hold", 1, CancellationToken.None);
            await holdEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(capacity + 1, GetStateCount(manager, TenantId));

            var second = manager.ApplyAcceptedProjectionAsync(TenantId, "/maint/second", CancellationToken.None);
            await WaitUntilAsync(() => GetMaintenanceWaiterCount(manager, TenantId) == 1);

            Assert.False(second.IsCompleted);
            Assert.False(admission.IsCompleted);
            Assert.Equal(1, GetCapacityWaiterCount(manager, TenantId));

            holdRelease.TrySetResult(true);
            await first.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(await second.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, await GetStoreCountAsync(store, "/maint/hold"));
            Assert.Equal(1, await GetStoreCountAsync(store, "/maint/second"));
            Assert.Equal(capacity, GetStateCount(manager, TenantId));
            Assert.Equal(0, GetMaintenanceWaiterCount(manager, TenantId));

            store.SetProjectedCountInterceptor = null;

            await manager.RollbackAcceptedProjectionAsync(TenantId, "/maint/second", false, CancellationToken.None);
            Assert.Equal(0, await GetStoreCountAsync(store, "/maint/second"));
            Assert.Equal(capacity, GetStateCount(manager, TenantId));

            await manager.SetFileCountAsync(TenantId, "/maint/delete", 2, CancellationToken.None);
            await manager.ApplyDeleteSucceededProjectionAsync(TenantId, "/maint/delete", CancellationToken.None);
            Assert.Equal(1, await GetStoreCountAsync(store, "/maint/delete"));
            Assert.Equal(capacity, GetStateCount(manager, TenantId));

            await manager.RollbackDeleteSucceededProjectionAsync(TenantId, "/maint/rdelete", CancellationToken.None);
            Assert.Equal(1, await GetStoreCountAsync(store, "/maint/rdelete"));
            Assert.Equal(capacity, GetStateCount(manager, TenantId));

            await manager.RollbackAcceptedProjectionAsync(TenantId, "/maint/zero", false, CancellationToken.None)
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(capacity, GetStateCount(manager, TenantId));

            Assert.False(admission.IsCompleted);
            Assert.Equal(1, GetCapacityWaiterCount(manager, TenantId));

            await manager.DecrementFileCountAsync(TenantId, Key(0), CancellationToken.None);
            Assert.Equal(0, await admission.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(0, GetCapacityWaiterCount(manager, TenantId));
            Assert.Equal(capacity, GetStateCount(manager, TenantId));
        }

        [Fact]
        public async Task SaturatedOverflow_NormalReservationWaitsWithoutPinningUntilPromotable()
        {
            var store = new InMemoryQuotaProjectionStore();
            var manager = CreateManager(store);
            var capacity = DirectoryQuotaManager.MaxStatesPerTenant;
            const string overflowPath = "/overflow/x";
            const string projectionPath = "/overflow/y";

            for (var i = 0; i < capacity; i++)
                await manager.IncrementFileCountAsync(TenantId, Key(i), CancellationToken.None);

            var holdEntered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var holdRelease = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            store.SetProjectedCountInterceptor = async (_, path, _, _) =>
            {
                if (path == overflowPath)
                {
                    holdEntered.TrySetResult(true);
                    await holdRelease.Task.ConfigureAwait(false);
                }
            };

            var held = manager.SetFileCountAsync(TenantId, overflowPath, 3, CancellationToken.None);
            await holdEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(capacity + 1, GetStateCount(manager, TenantId));

            using var cts = new CancellationTokenSource();
            var canceled = manager.IncrementFileCountAsync(TenantId, overflowPath, cts.Token);
            await WaitUntilAsync(() => GetCapacityWaiterCount(manager, TenantId) == 1);
            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled);
            Assert.Equal(0, GetCapacityWaiterCount(manager, TenantId));
            Assert.Equal(1, GetPinCount(manager, TenantId, overflowPath));

            var increment = manager.IncrementFileCountAsync(TenantId, overflowPath, CancellationToken.None);
            await WaitUntilAsync(() => GetCapacityWaiterCount(manager, TenantId) == 1);

            Assert.False(increment.IsCompleted);
            Assert.Equal(1, GetPinCount(manager, TenantId, overflowPath));
            Assert.Equal(capacity + 1, GetStateCount(manager, TenantId));
            Assert.Equal(1, store.GetOrCreateCount(TenantId, overflowPath));

            var projection = manager.SetFileCountAsync(TenantId, projectionPath, 2, CancellationToken.None);
            await WaitUntilAsync(() => GetMaintenanceWaiterCount(manager, TenantId) == 1);
            Assert.False(projection.IsCompleted);

            holdRelease.TrySetResult(true);
            await held.WaitAsync(TimeSpan.FromSeconds(5));
            await projection.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(2, await GetStoreCountAsync(store, projectionPath));
            Assert.Equal(capacity, GetStateCount(manager, TenantId));
            Assert.False(increment.IsCompleted);
            Assert.Equal(1, GetCapacityWaiterCount(manager, TenantId));

            await manager.DecrementFileCountAsync(TenantId, Key(0), CancellationToken.None);
            await increment.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(4, await manager.GetFileCountAsync(TenantId, overflowPath, CancellationToken.None));
            Assert.Equal(3, await GetStoreCountAsync(store, overflowPath));
            Assert.Equal(capacity, GetStateCount(manager, TenantId));
            Assert.Equal(0, GetCapacityWaiterCount(manager, TenantId));
            Assert.Equal(0, GetMaintenanceWaiterCount(manager, TenantId));
        }

        [Fact]
        public async Task FailedProjectionPersistence_RevertsInMemoryStateAndRetryDoesNotDuplicate()
        {
            var store = new InMemoryQuotaProjectionStore();
            var manager = CreateManager(store);
            const string retryPath = "/retry/accepted";
            const string setPath = "/retry/set";

            await manager.IncrementFileCountAsync(TenantId, retryPath, CancellationToken.None);
            var failRetry = true;
            store.SetProjectedCountInterceptor = (_, path, _, _) =>
            {
                if (path == retryPath && failRetry)
                {
                    failRetry = false;
                    throw new InvalidOperationException("projection persistence failed");
                }

                return Task.CompletedTask;
            };

            await Assert.ThrowsAsync<InvalidOperationException>(
                () => manager.ApplyAcceptedProjectionAsync(TenantId, retryPath, CancellationToken.None));

            Assert.Equal(1, await manager.GetFileCountAsync(TenantId, retryPath, CancellationToken.None));
            Assert.Equal(0, await GetStoreCountAsync(store, retryPath));
            Assert.False(GetIsDirty(manager, TenantId, retryPath));

            Assert.True(await manager.ApplyAcceptedProjectionAsync(TenantId, retryPath, CancellationToken.None));
            Assert.Equal(1, await manager.GetFileCountAsync(TenantId, retryPath, CancellationToken.None));
            Assert.Equal(1, await GetStoreCountAsync(store, retryPath));

            await manager.SetFileCountAsync(TenantId, setPath, 3, CancellationToken.None);
            var failSet = true;
            store.SetProjectedCountInterceptor = (_, path, _, _) =>
            {
                if (path == setPath && failSet)
                {
                    failSet = false;
                    throw new InvalidOperationException("projection persistence failed");
                }

                return Task.CompletedTask;
            };

            await Assert.ThrowsAsync<InvalidOperationException>(
                () => manager.SetFileCountAsync(TenantId, setPath, 9, CancellationToken.None));

            Assert.Equal(3, await manager.GetFileCountAsync(TenantId, setPath, CancellationToken.None));
            Assert.Equal(3, await GetStoreCountAsync(store, setPath));
            Assert.False(GetIsDirty(manager, TenantId, setPath));

            await manager.SetFileCountAsync(TenantId, setPath, 9, CancellationToken.None);
            Assert.Equal(9, await manager.GetFileCountAsync(TenantId, setPath, CancellationToken.None));
            Assert.Equal(9, await GetStoreCountAsync(store, setPath));
        }

        private static string Key(int index) => $"/cache/dir-{index}";

        private static DirectoryQuotaManager CreateManager(IQuotaProjectionStore store)
            => new DirectoryQuotaManager(store, new Mock<ILogger<DirectoryQuotaManager>>().Object);

        private static async Task WaitUntilAsync(Func<bool> condition)
        {
            var deadline = DateTime.UtcNow.AddSeconds(5);
            while (!condition() && DateTime.UtcNow < deadline)
                await Task.Delay(10).ConfigureAwait(false);

            Assert.True(condition(), "Timed out waiting for expected manager state.");
        }

        private static object? GetTenantState(DirectoryQuotaManager manager, string tenantId)
        {
            var statesField = typeof(DirectoryQuotaManager).GetField("_states", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(statesField);
            var states = (IDictionary)statesField!.GetValue(manager)!;
            return states.Contains(tenantId) ? states[tenantId] : null;
        }

        private static IDictionary GetTenantStates(object tenant)
        {
            var property = tenant.GetType().GetProperty("States", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
            Assert.NotNull(property);
            return (IDictionary)property!.GetValue(tenant)!;
        }

        private static int GetStateCount(DirectoryQuotaManager manager, string tenantId)
        {
            var tenant = GetTenantState(manager, tenantId);
            return tenant == null ? 0 : GetTenantStates(tenant).Count;
        }

        private static int GetCapacityWaiterCount(DirectoryQuotaManager manager, string tenantId)
            => GetWaiterCount(manager, tenantId, "CapacityWaiters");

        private static int GetMaintenanceWaiterCount(DirectoryQuotaManager manager, string tenantId)
            => GetWaiterCount(manager, tenantId, "MaintenanceWaiters");

        private static int GetWaiterCount(DirectoryQuotaManager manager, string tenantId, string propertyName)
        {
            var tenant = GetTenantState(manager, tenantId);
            if (tenant == null)
                return 0;

            var property = tenant.GetType().GetProperty(propertyName, BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
            Assert.NotNull(property);
            var waiters = (ICollection)property!.GetValue(tenant)!;
            return waiters.Count;
        }

        private static bool GetIsDirty(DirectoryQuotaManager manager, string tenantId, string directoryPath)
        {
            var tenant = GetTenantState(manager, tenantId);
            Assert.NotNull(tenant);
            var states = GetTenantStates(tenant!);
            Assert.True(states.Contains(directoryPath));
            var state = states[directoryPath]!;
            var property = state.GetType().GetProperty("IsDirty", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
            Assert.NotNull(property);
            return (bool)property!.GetValue(state)!;
        }

        private static int GetPinCount(DirectoryQuotaManager manager, string tenantId, string directoryPath)
        {
            var tenant = GetTenantState(manager, tenantId);
            if (tenant == null)
                return 0;

            var states = GetTenantStates(tenant);
            if (!states.Contains(directoryPath))
                return 0;

            var state = states[directoryPath]!;
            var property = state.GetType().GetProperty("PinCount", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
            Assert.NotNull(property);
            return (int)property!.GetValue(state)!;
        }

        private static async Task<int> GetStoreCountAsync(InMemoryQuotaProjectionStore store, string directoryPath)
        {
            var quota = await store.GetQuotaAsync(TenantId, directoryPath, CancellationToken.None).ConfigureAwait(false);
            return quota?.CurrentCount ?? 0;
        }

        private sealed class InMemoryQuotaProjectionStore : IQuotaProjectionStore
        {
            private readonly object _sync = new object();
            private readonly Dictionary<(string Tenant, string Path), DirectoryQuota> _quotas = new Dictionary<(string Tenant, string Path), DirectoryQuota>();
            private readonly Dictionary<(string Tenant, string Path), int> _getOrCreateCounts = new Dictionary<(string Tenant, string Path), int>();

            public Func<string, string, CancellationToken, Task>? Interceptor { get; set; }

            public Func<string, string, int, CancellationToken, Task>? SetProjectedCountInterceptor { get; set; }

            public int GetOrCreateCount(string tenantId, string directoryPath)
            {
                lock (_sync)
                {
                    return _getOrCreateCounts.TryGetValue((tenantId, directoryPath), out var count) ? count : 0;
                }
            }

            public async Task<DirectoryQuota> GetOrCreateQuotaAsync(string tenantId, string directoryPath, CancellationToken ct = default)
            {
                lock (_sync)
                {
                    var key = (tenantId, directoryPath);
                    _getOrCreateCounts.TryGetValue(key, out var count);
                    _getOrCreateCounts[key] = count + 1;
                }

                var interceptor = Interceptor;
                if (interceptor != null)
                    await interceptor(tenantId, directoryPath, ct).ConfigureAwait(false);

                ct.ThrowIfCancellationRequested();
                lock (_sync)
                {
                    var key = (tenantId, directoryPath);
                    if (!_quotas.TryGetValue(key, out var quota))
                    {
                        quota = new DirectoryQuota
                        {
                            DirectoryPath = directoryPath,
                            CurrentCount = 0,
                            MaxCount = 0,
                            Enabled = false,
                            CreatedAt = DateTime.UtcNow,
                            LastUpdated = DateTime.UtcNow
                        };
                        _quotas[key] = quota;
                    }

                    return Clone(quota);
                }
            }

            public Task<DirectoryQuota?> GetQuotaAsync(string tenantId, string directoryPath, CancellationToken ct = default)
            {
                lock (_sync)
                {
                    if (_quotas.TryGetValue((tenantId, directoryPath), out var quota))
                        return Task.FromResult<DirectoryQuota?>(Clone(quota));

                    return Task.FromResult<DirectoryQuota?>(null);
                }
            }

            public Task UpdateQuotaAsync(string tenantId, DirectoryQuota quota, CancellationToken ct = default)
            {
                ct.ThrowIfCancellationRequested();
                lock (_sync)
                {
                    _quotas[(tenantId, quota.DirectoryPath)] = Clone(quota);
                }

                return Task.CompletedTask;
            }

            public async Task SetProjectedCountAsync(string tenantId, string directoryPath, int count, CancellationToken ct = default)
            {
                var interceptor = SetProjectedCountInterceptor;
                if (interceptor != null)
                    await interceptor(tenantId, directoryPath, count, ct).ConfigureAwait(false);

                ct.ThrowIfCancellationRequested();
                lock (_sync)
                {
                    var key = (tenantId, directoryPath);
                    if (!_quotas.TryGetValue(key, out var quota))
                    {
                        quota = new DirectoryQuota
                        {
                            DirectoryPath = directoryPath,
                            MaxCount = 0,
                            Enabled = false,
                            CreatedAt = DateTime.UtcNow,
                            LastUpdated = DateTime.UtcNow
                        };
                        _quotas[key] = quota;
                    }

                    quota.CurrentCount = count;
                    quota.LastUpdated = DateTime.UtcNow;
                }
            }

            private static DirectoryQuota Clone(DirectoryQuota quota)
            {
                return new DirectoryQuota
                {
                    DirectoryPath = quota.DirectoryPath,
                    CurrentCount = quota.CurrentCount,
                    MaxCount = quota.MaxCount,
                    Enabled = quota.Enabled,
                    CreatedAt = quota.CreatedAt,
                    LastUpdated = quota.LastUpdated
                };
            }
        }
    }
}
