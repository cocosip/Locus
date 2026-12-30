using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using Locus.Core.Models;
using Microsoft.Extensions.Logging;

namespace Locus.Storage.Data
{
    public partial class DirectoryQuotaRepository
    {
        private const int TenantCacheHighWatermark = 4096;
        private const int TenantCacheLowWatermark = 3072;
        private const int TenantCacheTrimInterval = TenantCacheHighWatermark - TenantCacheLowWatermark;
        private const int MaxPressureFlushAttempts = 2;

        private sealed class TenantBoundsState
        {
            public int QuotaCacheInsertions;
            public int AtomicCounterInsertions;
            public int TrimPending;
            public int Backpressured;
        }

        private readonly ConcurrentDictionary<string, TenantBoundsState> _boundsStates =
            new ConcurrentDictionary<string, TenantBoundsState>(StringComparer.Ordinal);

        private TenantBoundsState GetBoundsState(string tenantId)
        {
            return _boundsStates.GetOrAdd(tenantId, _ => new TenantBoundsState());
        }

        private void RecordQuotaCacheInsertion(string tenantId)
        {
            var state = GetBoundsState(tenantId);
            if (Interlocked.Increment(ref state.QuotaCacheInsertions) % TenantCacheTrimInterval == 0)
                Interlocked.Exchange(ref state.TrimPending, 1);
        }

        private void RecordAtomicCounterInsertion(string tenantId)
        {
            var state = GetBoundsState(tenantId);
            if (Interlocked.Increment(ref state.AtomicCounterInsertions) % TenantCacheTrimInterval == 0)
                Interlocked.Exchange(ref state.TrimPending, 1);
        }

        private void SetQuotaCacheEntry(
            string tenantId,
            ConcurrentDictionary<string, DirectoryQuota> cache,
            string directoryPath,
            DirectoryQuota quota,
            out bool added)
        {
            added = false;
            if (cache.ContainsKey(directoryPath))
            {
                cache[directoryPath] = quota;
                return;
            }

            if (IsTenantBackpressured(tenantId))
                return;

            if (cache.TryAdd(directoryPath, quota))
            {
                added = true;
                RecordQuotaCacheInsertion(tenantId);
                return;
            }

            cache[directoryPath] = quota;
        }

        private bool IsTenantBackpressured(string tenantId)
        {
            return _boundsStates.TryGetValue(tenantId, out var state)
                && Volatile.Read(ref state.Backpressured) != 0;
        }

        private void SetTenantBackpressure(string tenantId)
        {
            Interlocked.Exchange(ref GetBoundsState(tenantId).Backpressured, 1);
        }

        private void ClearTenantBackpressure(string tenantId)
        {
            if (_boundsStates.TryGetValue(tenantId, out var state))
            {
                Interlocked.Exchange(ref state.Backpressured, 0);
                Interlocked.Exchange(ref state.TrimPending, 0);
            }
        }

        private void ResetTenantBounds(string tenantId)
        {
            if (_boundsStates.TryRemove(tenantId, out var state))
            {
                Interlocked.Exchange(ref state.TrimPending, 0);
                Interlocked.Exchange(ref state.Backpressured, 0);
            }
        }

        private bool IsAtomicKeyBackpressured(string tenantId, string directoryPath)
        {
            if (_atomicCounters.TryGetValue(tenantId, out var counters)
                && counters.ContainsKey(directoryPath))
                return false;

            return IsTenantBackpressured(tenantId);
        }

        private void TrimTenantCachesIfPending(string tenantId)
        {
            if (!_boundsStates.TryGetValue(tenantId, out var state))
                return;

            if (Interlocked.Exchange(ref state.TrimPending, 0) == 0)
                return;

            TrimTenantCachesUnderPressure(tenantId);
        }

        private void TrimTenantCachesAfterFlush(string tenantId)
        {
            if (IsTenantCacheOverHigh(tenantId))
            {
                Interlocked.Exchange(ref GetBoundsState(tenantId).TrimPending, 1);
            }

            TrimTenantCachesIfPending(tenantId);
        }

        private bool TryRelieveBackpressureForNewKey(string tenantId)
        {
            if (!IsTenantBackpressured(tenantId))
                return true;

            TrimTenantCachesUnderPressure(tenantId);
            return !IsTenantBackpressured(tenantId);
        }

        private InvalidOperationException CreateTenantCachePressureException(string tenantId)
        {
            return new InvalidOperationException(
                $"Quota cache for tenant '{tenantId}' is under backpressure because dirty counters could not be durably flushed; new directory quota keys are temporarily rejected.");
        }

        private void TrimTenantCachesUnderPressure(string tenantId)
        {
            for (var attempt = 0; attempt < MaxPressureFlushAttempts; attempt++)
            {
                var needsFlush = false;
                var overLow = false;
                var cleared = false;
                var barrier = GetCounterBarrier(tenantId);
                barrier.EnterWriteLock();
                try
                {
                    lock (GetDatabaseLock(tenantId))
                    {
                        TrimTenantMapsNoLock(tenantId, out needsFlush);
                        overLow = IsTenantCacheOverLow(tenantId);
                        if (!overLow)
                        {
                            ClearTenantBackpressure(tenantId);
                            cleared = true;
                        }
                    }
                }
                finally
                {
                    barrier.ExitWriteLock();
                }

                if (cleared)
                    return;

                if (!needsFlush)
                    break;

                if (!FlushDirtyCountersForTenant(tenantId))
                {
                    SetTenantBackpressure(tenantId);
                    _logger.LogWarning(
                        "Quota cache pressure trim for tenant {TenantId} could not flush dirty counters; rejecting new quota keys until flush succeeds",
                        tenantId);
                    return;
                }
            }

            var finalBarrier = GetCounterBarrier(tenantId);
            finalBarrier.EnterWriteLock();
            try
            {
                lock (GetDatabaseLock(tenantId))
                {
                    TrimTenantMapsNoLock(tenantId, out _);
                    var overLow = IsTenantCacheOverLow(tenantId);
                    if (!overLow)
                        ClearTenantBackpressure(tenantId);
                    else if (HasDirtyCounters(tenantId))
                        SetTenantBackpressure(tenantId);
                }
            }
            finally
            {
                finalBarrier.ExitWriteLock();
            }
        }

        private void TrimTenantMapsNoLock(string tenantId, out bool needsDurableFlush)
        {
            needsDurableFlush = false;

            if (_quotaCache.TryGetValue(tenantId, out var cache))
            {
                var excess = cache.Count - TenantCacheLowWatermark;
                if (excess > 0)
                {
                    _atomicCounters.TryGetValue(tenantId, out var counters);
                    foreach (var key in cache.Keys)
                    {
                        if (excess <= 0)
                            break;

                        if (counters != null
                            && counters.TryGetValue(key, out var state)
                            && state.Dirty)
                        {
                            needsDurableFlush = true;
                            continue;
                        }

                        if (cache.TryGetValue(key, out var entry)
                            && ((ICollection<KeyValuePair<string, DirectoryQuota>>)cache)
                                .Remove(new KeyValuePair<string, DirectoryQuota>(key, entry)))
                        {
                            excess--;
                        }
                    }

                    if (excess > 0 && HasDirtyCounters(tenantId))
                        needsDurableFlush = true;
                }
            }

            if (_atomicCounters.TryGetValue(tenantId, out var atomics))
            {
                var excess = atomics.Count - TenantCacheLowWatermark;
                if (excess > 0)
                {
                    foreach (var key in atomics.Keys)
                    {
                        if (excess <= 0)
                            break;

                        if (!atomics.TryGetValue(key, out var state))
                            continue;

                        if (state.Dirty)
                        {
                            needsDurableFlush = true;
                            continue;
                        }

                        if (((ICollection<KeyValuePair<string, AtomicQuotaState>>)atomics)
                            .Remove(new KeyValuePair<string, AtomicQuotaState>(key, state)))
                        {
                            excess--;
                        }
                    }

                    if (excess > 0 && HasDirtyCounters(tenantId))
                        needsDurableFlush = true;
                }
            }
        }

        private bool HasDirtyCounters(string tenantId)
        {
            if (!_atomicCounters.TryGetValue(tenantId, out var counters))
                return false;

            foreach (var state in counters.Values)
            {
                if (state.Dirty)
                    return true;
            }

            return false;
        }

        private bool IsTenantCacheOverLow(string tenantId)
        {
            return (_quotaCache.TryGetValue(tenantId, out var cache) && cache.Count > TenantCacheLowWatermark)
                || (_atomicCounters.TryGetValue(tenantId, out var atomics) && atomics.Count > TenantCacheLowWatermark);
        }

        private bool IsTenantCacheOverHigh(string tenantId)
        {
            return (_quotaCache.TryGetValue(tenantId, out var cache) && cache.Count > TenantCacheHighWatermark)
                || (_atomicCounters.TryGetValue(tenantId, out var atomics) && atomics.Count > TenantCacheHighWatermark);
        }
    }
}
