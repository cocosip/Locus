using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    public partial class QueueEventProjectionService
    {
        private readonly ConcurrentDictionary<string, byte> _pendingCompletionChecked =
            new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);

        private async Task RecoverPendingProjectionCompletionsAsync(CancellationToken ct)
        {
            if (_projectionStore is not MetadataRepositoryQueueProjectionStore store)
                return;

            try
            {
                foreach (var tenantId in store.Repository.EnumeratePendingProjectionTenants(ct))
                {
                    ct.ThrowIfCancellationRequested();
                    try
                    {
                        var projectionLock = GetTenantProjectionLock(tenantId);
                        await projectionLock.WaitAsync(ct).ConfigureAwait(false);
                        try
                        {
                            await EnsureProjectionCompletionLockedAsync(tenantId, ct).ConfigureAwait(false);
                        }
                        finally
                        {
                            projectionLock.Release();
                        }
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(
                            ex,
                            "Failed to complete pending projection for tenant {TenantId}; retrying on a later operation",
                            tenantId);
                    }
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to scan pending projection completions");
            }
        }

        private async Task EnsureProjectionCompletionAsync(string tenantId, CancellationToken ct)
        {
            if (_projectionStore is not MetadataRepositoryQueueProjectionStore)
                return;
            if (_pendingCompletionChecked.ContainsKey(tenantId))
                return;

            var projectionLock = GetTenantProjectionLock(tenantId);
            await projectionLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await EnsureProjectionCompletionLockedAsync(tenantId, ct).ConfigureAwait(false);
            }
            finally
            {
                projectionLock.Release();
            }
        }

        private async Task EnsureProjectionCompletionLockedAsync(string tenantId, CancellationToken ct)
        {
            if (_projectionStore is not MetadataRepositoryQueueProjectionStore store)
                return;
            if (_pendingCompletionChecked.ContainsKey(tenantId))
                return;

            ct.ThrowIfCancellationRequested();
            var pending = store.Repository.ReadProjectionCompletion(tenantId);
            if (pending == null)
            {
                _pendingCompletionChecked[tenantId] = 0;
                return;
            }

            var completion = pending.Value;
            var payload = ParseProjectionCompletionPayload(tenantId, completion.Payload);
            var cursor = payload.ProjectionCursor!;
            var durable = store.Repository.ReadProjectionGeneration(tenantId);
            if (durable.HasValue)
            {
                if (durable.Value.Generation != cursor.Generation
                    || durable.Value.CursorOffset != cursor.Offset
                    || !string.Equals(durable.Value.CompletionId, completion.Id, StringComparison.Ordinal))
                {
                    throw new InvalidDataException(
                        $"Pending projection completion for tenant '{tenantId}' does not match durable projection generation metadata.");
                }
            }
            else if (cursor.Generation != 0)
            {
                throw new InvalidDataException(
                    $"Pending projection completion for tenant '{tenantId}' references projection generation {cursor.Generation} without durable generation metadata.");
            }

            var baseOffset = await _journal.GetBaseOffsetAsync(tenantId, ct).ConfigureAwait(false);
            var tailOffset = await _journal.GetTailOffsetAsync(tenantId, ct).ConfigureAwait(false);
            if (baseOffset < 0
                || tailOffset < baseOffset
                || cursor.Offset < baseOffset
                || cursor.Offset > tailOffset)
            {
                throw new InvalidDataException(
                    $"Pending projection completion for tenant '{tenantId}' has cursor offset {cursor.Offset} outside the journal range [{baseOffset}, {tailOffset}].");
            }

            await CompleteStagedProjectionAsync(
                tenantId,
                completion.Id,
                cursor,
                payload.Owner,
                payload.ReservationCounts,
                baselineCounts: null,
                ct).ConfigureAwait(false);
        }

        private string PrepareStagedProjectionCompletion(
            MetadataRepository.ProjectionRebuild stage,
            string tenantId,
            ProjectionCursor cursor,
            string? owner,
            Dictionary<string, int>? reservationCounts)
        {
            var completionId = Guid.NewGuid().ToString("N");
            var payload = new ProjectionCompletionPayload
            {
                TenantId = tenantId,
                ProjectionCursor = CloneCursor(cursor),
                Owner = owner,
                ReservationCounts = reservationCounts,
            };
            stage.SetCompletion(
                completionId,
                JsonSerializer.Serialize(payload, JsonOptions),
                cursor.Generation,
                cursor.Offset);
            _pendingCompletionChecked.TryRemove(tenantId, out _);
            return completionId;
        }

        private async Task CompleteStagedProjectionAsync(
            string tenantId,
            string completionId,
            ProjectionCursor cursor,
            string? owner,
            Dictionary<string, int>? reservationCounts,
            IReadOnlyDictionary<string, int>? baselineCounts,
            CancellationToken ct)
        {
            if (_projectionStore is not MetadataRepositoryQueueProjectionStore store)
                throw new InvalidOperationException("Projection completion requires the built-in metadata projection store.");

            _cursorCache.TryRemove(tenantId, out _);
            await ReconcileQuotaCountsAfterRebuildAsync(tenantId, ct, baselineCounts).ConfigureAwait(false);
            store.Repository.ReportProjectionProbe("after-quota");
            await PersistCursorStateAsync(tenantId, cursor, CancellationToken.None).ConfigureAwait(false);
            store.Repository.ReportProjectionProbe("after-cursor");
            store.Repository.AcknowledgeProjectionCompletion(tenantId, completionId);
            store.Repository.ReportProjectionProbe("after-ack");
            await ConsumeCompletionReservationsAsync(tenantId, owner, reservationCounts).ConfigureAwait(false);
            _pendingCompletionChecked[tenantId] = 0;
        }

        private async Task ConsumeCompletionReservationsAsync(
            string tenantId,
            string? owner,
            Dictionary<string, int>? reservationCounts)
        {
            if (reservationCounts == null || reservationCounts.Count == 0 || string.IsNullOrEmpty(owner))
                return;
            if (_tenantQuotaManager is not TenantQuotaManager tenantQuotaManager)
                return;
            if (!string.Equals(owner, tenantQuotaManager.ReservationOwner, StringComparison.Ordinal))
                return;

            await ConsumeRebuiltReservationsAsync(tenantId, reservationCounts).ConfigureAwait(false);
        }

        private static ProjectionCompletionPayload ParseProjectionCompletionPayload(string tenantId, string payloadJson)
        {
            if (string.IsNullOrWhiteSpace(payloadJson))
                throw new InvalidDataException($"Pending projection completion for tenant '{tenantId}' has an empty payload.");

            ProjectionCompletionPayload? payload;
            try
            {
                payload = JsonSerializer.Deserialize<ProjectionCompletionPayload>(payloadJson, JsonOptions);
            }
            catch (JsonException ex)
            {
                throw new InvalidDataException($"Pending projection completion for tenant '{tenantId}' has an invalid payload.", ex);
            }

            if (payload == null
                || !string.Equals(payload.TenantId, tenantId, StringComparison.Ordinal)
                || payload.ProjectionCursor == null
                || payload.ProjectionCursor.Offset < 0
                || payload.ProjectionCursor.Generation < 0)
            {
                throw new InvalidDataException($"Pending projection completion for tenant '{tenantId}' is invalid.");
            }

            if (payload.ReservationCounts != null)
            {
                foreach (var reservation in payload.ReservationCounts)
                {
                    if (reservation.Value < 0)
                    {
                        throw new InvalidDataException(
                            $"Pending projection completion for tenant '{tenantId}' has invalid reservation counts.");
                    }
                }
            }

            return payload;
        }

        private sealed class ProjectionCompletionPayload
        {
            public string TenantId { get; set; } = string.Empty;

            public ProjectionCursor? ProjectionCursor { get; set; }

            public string? Owner { get; set; }

            public Dictionary<string, int>? ReservationCounts { get; set; }
        }
    }
}
