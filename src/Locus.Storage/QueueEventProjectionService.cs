using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.IO;
using Locus.Core.Models;
using Locus.Core.Validation;
using Locus.Storage.Data;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// Replays durable queue events into the existing metadata/quota projections in bounded batches.
    /// </summary>
    public partial class QueueEventProjectionService : BackgroundService, IQueueProjectionMaintenanceService
    {
        private static readonly EventId SequenceGapDetectedEventId = new EventId(4201, nameof(SequenceGapDetectedEventId));
        private static readonly EventId SequenceGapRecoveryFailedEventId = new EventId(4202, nameof(SequenceGapRecoveryFailedEventId));
        private static readonly TimeSpan CursorPersistenceDebounce = TimeSpan.FromSeconds(1);
        private const int SnapshotFlushThresholdBytes = 64 * 1024;
        private static readonly JsonSerializerOptions JsonOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            WriteIndented = false,
        };
        private static readonly HashSet<string> RequiredSnapshotFileProperties = new HashSet<string>(StringComparer.Ordinal)
        {
            "tenantId",
            "fileKey",
            "volumeId",
            "physicalPath",
            "directoryPath",
            "createdAt",
            "status",
            "fileSize",
        };
        private static readonly JsonSerializerOptions SnapshotJsonOptions = new JsonSerializerOptions(JsonOptions)
        {
            TypeInfoResolver = new DefaultJsonTypeInfoResolver
            {
                Modifiers = { RequireSnapshotFileMetadataProperties },
            },
        };

        private readonly IQueueEventJournal _journal;
        private readonly IQueueProjectionStore _projectionStore;
        private readonly IQueueProjectionBatchStore? _projectionBatchStore;
        private readonly ITenantQuotaManager _tenantQuotaManager;
        private readonly IDirectoryQuotaManager _directoryQuotaManager;
        private readonly IFileSystem _fileSystem;
        private readonly QueueEventJournalOptions _options;
        private readonly ILogger<QueueEventProjectionService> _logger;
        private readonly IStorageCleanupService? _storageCleanupService;
        private readonly IQuotaProjectionMaintenanceStore? _quotaMaintenanceStore;
        private readonly LocusStartupCoordinator _startupCoordinator;
        private readonly ConcurrentDictionary<string, SemaphoreSlim> _tenantProjectionLocks;
        private readonly ConcurrentDictionary<string, SemaphoreSlim> _tenantMaintenanceLocks;
        private readonly ConcurrentDictionary<string, CachedProjectionCursor> _cursorCache;
        private readonly ConcurrentDictionary<string, ProjectionRecordFailureState> _recordFailureStates;
        private readonly ConcurrentDictionary<string, CachedProjectionSnapshotSummary> _snapshotSummaryCache =
            new ConcurrentDictionary<string, CachedProjectionSnapshotSummary>(StringComparer.Ordinal);
        private readonly AsyncLocal<IQueueProjectionBatch?> _currentProjectionBatch;
        private readonly AsyncLocal<ProjectionQuotaLedger?> _currentQuotaLedger;
        private string? _nextTenantProjectionCursor;

        internal bool SupportsStagedRebuild => _projectionStore is MetadataRepositoryQueueProjectionStore;

        /// <summary>
        /// Initializes a new instance of the <see cref="QueueEventProjectionService"/> class.
        /// </summary>
        public QueueEventProjectionService(
            IQueueEventJournal journal,
            MetadataRepository? metadataRepository,
            ITenantQuotaManager tenantQuotaManager,
            IDirectoryQuotaManager directoryQuotaManager,
            IFileSystem fileSystem,
            QueueEventJournalOptions options,
            ILogger<QueueEventProjectionService> logger,
            IStorageCleanupService? storageCleanupService = null,
            IQueueProjectionStore? projectionStore = null,
            IQuotaProjectionMaintenanceStore? quotaMaintenanceStore = null,
            LocusStartupCoordinator? startupCoordinator = null)
        {
            _journal = journal ?? throw new ArgumentNullException(nameof(journal));
            _projectionStore = projectionStore
                ?? (metadataRepository != null
                    ? new MetadataRepositoryQueueProjectionStore(metadataRepository)
                    : throw new ArgumentNullException(nameof(metadataRepository)));
            _projectionBatchStore = _projectionStore as IQueueProjectionBatchStore;
            _tenantQuotaManager = tenantQuotaManager ?? throw new ArgumentNullException(nameof(tenantQuotaManager));
            _directoryQuotaManager = directoryQuotaManager ?? throw new ArgumentNullException(nameof(directoryQuotaManager));
            _fileSystem = fileSystem ?? throw new ArgumentNullException(nameof(fileSystem));
            _options = options ?? throw new ArgumentNullException(nameof(options));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _storageCleanupService = storageCleanupService;
            _quotaMaintenanceStore = quotaMaintenanceStore;
            if (_storageCleanupService == null
                && _quotaMaintenanceStore == null
                && _projectionStore is MetadataRepositoryQueueProjectionStore
                && tenantQuotaManager is TenantQuotaManager builtInTenantQuotaManager
                && directoryQuotaManager is DirectoryQuotaManager builtInDirectoryQuotaManager)
            {
                var repository = builtInTenantQuotaManager.BuiltInRepository;
                if (repository != null && ReferenceEquals(repository, builtInDirectoryQuotaManager.BuiltInRepository))
                    _quotaMaintenanceStore = new DirectoryQuotaRepositoryProjectionMaintenanceStore(repository);
            }

            _startupCoordinator = startupCoordinator ?? LocusStartupCoordinator.Ready;
            _tenantProjectionLocks = new ConcurrentDictionary<string, SemaphoreSlim>(StringComparer.Ordinal);
            _tenantMaintenanceLocks = new ConcurrentDictionary<string, SemaphoreSlim>(StringComparer.Ordinal);
            _cursorCache = new ConcurrentDictionary<string, CachedProjectionCursor>(StringComparer.Ordinal);
            _recordFailureStates = new ConcurrentDictionary<string, ProjectionRecordFailureState>(StringComparer.Ordinal);
            _currentProjectionBatch = new AsyncLocal<IQueueProjectionBatch?>();
            _currentQuotaLedger = new AsyncLocal<ProjectionQuotaLedger?>();
            ConfigureQuotaAdmission();
        }

        /// <inheritdoc/>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _logger.LogInformation(
                "QueueEventProjectionService started (QueueDirectory={QueueDirectory}, MaxRecordsPerTenantPerCycle={MaxRecordsPerTenantPerCycle}, MaxTenantsPerCycle={MaxTenantsPerCycle}, MaxConcurrentTenantProjections={MaxConcurrentTenantProjections})",
                _options.QueueDirectory,
                _options.MaxRecordsPerTenantPerCycle,
                _options.MaxTenantsPerCycle,
                _options.MaxConcurrentTenantProjections);

            try
            {
                await _startupCoordinator.WaitForRuntimeReadyAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }

            try
            {
                await RecoverPendingProjectionCompletionsAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }

            while (!stoppingToken.IsCancellationRequested)
            {
                var cycleStopwatch = Stopwatch.StartNew();
                var processedAny = false;
                var backlogRemaining = false;
                var tenantFailed = false;

                try
                {
                    var tenantIds = RotateTenantIds(
                        await _journal.GetTenantIdsAsync(stoppingToken).ConfigureAwait(false));
                    var maxConcurrency = _options.MaxConcurrentTenantProjections > 0
                        ? _options.MaxConcurrentTenantProjections
                        : 1;

                    if (maxConcurrency <= 1)
                    {
                        var tenantsProcessed = 0;
                        string? lastTenantProcessed = null;
                        foreach (var tenantId in tenantIds)
                        {
                            stoppingToken.ThrowIfCancellationRequested();

                            if (tenantsProcessed >= _options.MaxTenantsPerCycle)
                                break;

                            if (cycleStopwatch.Elapsed >= _options.MaxProjectionTimePerCycle)
                                break;

                            // A failure in one tenant must never abort the cycle for the remaining
                            // tenants, and the rotation cursor below must still move forward.
                            var outcome = await ProjectTenantIsolatedAsync(tenantId, stoppingToken).ConfigureAwait(false);
                            processedAny |= outcome.Advanced;
                            backlogRemaining |= outcome.HasBacklog;
                            tenantFailed |= outcome.Failed;
                            tenantsProcessed++;
                            lastTenantProcessed = tenantId;
                        }

                        if (lastTenantProcessed != null)
                            _nextTenantProjectionCursor = GetNextTenantProjectionCursor(tenantIds, lastTenantProcessed);
                    }
                    else
                    {
                        var initialCapacity = Math.Max(
                            1,
                            Math.Min(maxConcurrency, Math.Min(tenantIds.Count, _options.MaxTenantsPerCycle)));
                        var inFlight = new List<Task<TenantProjectionOutcome>>(initialCapacity);
                        var tenantsScheduled = 0;
                        string? lastTenantScheduled = null;
                        try
                        {
                            foreach (var tenantId in tenantIds)
                            {
                                stoppingToken.ThrowIfCancellationRequested();

                                if (tenantsScheduled >= _options.MaxTenantsPerCycle)
                                    break;

                                if (cycleStopwatch.Elapsed >= _options.MaxProjectionTimePerCycle)
                                    break;

                                while (inFlight.Count >= maxConcurrency)
                                {
                                    var completed = await Task.WhenAny(inFlight).ConfigureAwait(false);
                                    inFlight.Remove(completed);
                                    var completedOutcome = await completed.ConfigureAwait(false);
                                    processedAny |= completedOutcome.Advanced;
                                    backlogRemaining |= completedOutcome.HasBacklog;
                                    tenantFailed |= completedOutcome.Failed;
                                }

                                if (cycleStopwatch.Elapsed >= _options.MaxProjectionTimePerCycle)
                                    break;

                                stoppingToken.ThrowIfCancellationRequested();

                                // Start each tenant independently so a synchronous call in one tenant
                                // cannot block the scheduler from advancing another tenant. Task.Run
                                // also gives each tenant its own execution context for the AsyncLocal
                                // projection batch and quota ledger.
                                var scheduledTenantId = tenantId;
                                inFlight.Add(Task.Run(
                                    () => ProjectTenantIsolatedAsync(scheduledTenantId, stoppingToken),
                                    CancellationToken.None));
                                tenantsScheduled++;
                                lastTenantScheduled = scheduledTenantId;
                            }

                            while (inFlight.Count > 0)
                            {
                                var completed = await Task.WhenAny(inFlight).ConfigureAwait(false);
                                inFlight.Remove(completed);
                                var completedOutcome = await completed.ConfigureAwait(false);
                                processedAny |= completedOutcome.Advanced;
                                backlogRemaining |= completedOutcome.HasBacklog;
                                tenantFailed |= completedOutcome.Failed;
                            }
                        }
                        finally
                        {
                            if (inFlight.Count > 0)
                                await ObserveTenantProjectionsAsync(inFlight).ConfigureAwait(false);
                        }

                        if (lastTenantScheduled != null)
                            _nextTenantProjectionCursor = GetNextTenantProjectionCursor(tenantIds, lastTenantScheduled);
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Queue event projection cycle failed");
                }

                if (backlogRemaining && !tenantFailed)
                {
                    // Do not sleep while the journal still has unread records; yielding keeps the
                    // loop responsive without burning a full cycle delay per small batch. When a
                    // tenant failed, fall through to the busy delay so the retry loop is not a spin.
                    await Task.Yield();
                    continue;
                }

                var delay = processedAny || tenantFailed ? _options.BusyCycleDelay : _options.IdleCycleDelay;
                if (delay > TimeSpan.Zero)
                    await Task.Delay(delay, stoppingToken).ConfigureAwait(false);
            }

            _logger.LogInformation("QueueEventProjectionService stopped");
        }

        private async Task<TenantProjectionOutcome> ProjectTenantIsolatedAsync(string tenantId, CancellationToken ct)
        {
            try
            {
                return await ProjectTenantAsync(tenantId, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                // ProjectTenantAsync only catches failures from the projection batch itself;
                // snapshot/compaction maintenance runs afterwards and can still fail. Isolate those
                // failures per tenant so the rest of the cycle continues.
                _logger.LogError(
                    ex,
                    "Queue projection failed for tenant {TenantId} during projection maintenance; retrying the tenant on a later cycle",
                    tenantId);
                return new TenantProjectionOutcome(advanced: false, hasBacklog: true, failed: true);
            }
        }

        private static async Task ObserveTenantProjectionsAsync(
            IReadOnlyList<Task<TenantProjectionOutcome>> inFlight)
        {
            try
            {
                await Task.WhenAll(inFlight).ConfigureAwait(false);
            }
            catch
            {
                // Failures and cancellation are already handled by the cycle scheduler; this wait
                // only guarantees started projections unwind before shutdown resumes.
            }
        }

        private IReadOnlyList<string> RotateTenantIds(IReadOnlyList<string> tenantIds)
        {
            var cursor = _nextTenantProjectionCursor;
            if (tenantIds.Count <= 1 || cursor == null || cursor.Length == 0)
                return tenantIds;

            var startIndex = IndexOfTenantAtOrAfter(tenantIds, cursor);
            if (startIndex <= 0)
                return tenantIds;

            var rotated = new string[tenantIds.Count];
            for (var i = 0; i < tenantIds.Count; i++)
                rotated[i] = tenantIds[(startIndex + i) % tenantIds.Count];

            return rotated;
        }

        private static int IndexOfTenantAtOrAfter(IReadOnlyList<string> tenantIds, string tenantId)
        {
            for (var i = 0; i < tenantIds.Count; i++)
            {
                if (string.CompareOrdinal(tenantIds[i], tenantId) >= 0)
                    return i;
            }

            return 0;
        }

        private static string? GetNextTenantProjectionCursor(IReadOnlyList<string> tenantIds, string lastTenantProcessed)
        {
            for (var i = 0; i < tenantIds.Count; i++)
            {
                if (!string.Equals(tenantIds[i], lastTenantProcessed, StringComparison.Ordinal))
                    continue;

                return tenantIds[(i + 1) % tenantIds.Count];
            }

            return null;
        }

        /// <inheritdoc/>
        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            await base.StopAsync(cancellationToken).ConfigureAwait(false);

            try
            {
                await FlushDirtyCursorStatesAsync(force: true, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to flush debounced projection cursor state during shutdown");
            }
        }

        /// <inheritdoc/>
        public async Task<QueueProjectionTenantState> GetTenantStateAsync(string tenantId, CancellationToken ct = default)
        {
            ValidateTenantId(tenantId);
            return await BuildTenantStateAsync(tenantId, ct).ConfigureAwait(false);
        }

        /// <inheritdoc/>
        public async Task<QueueProjectionTenantState> ReplayTenantAsync(string tenantId, CancellationToken ct = default)
        {
            ValidateTenantId(tenantId);

            ProjectionMaintenanceWork? maintenanceWork = null;
            GapRecoveryRequest? gapRecovery = null;
            long cursorOffset;
            var projectionLock = GetTenantProjectionLock(tenantId);
            await projectionLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await EnsureProjectionCompletionLockedAsync(tenantId, ct).ConfigureAwait(false);
                cursorOffset = await GetEffectiveCursorOffsetAsync(tenantId, ct).ConfigureAwait(false);
                try
                {
                    ProjectionCycleResult cycleResult;
                    while ((cycleResult = await ProjectTenantCoreAsync(tenantId, ct).ConfigureAwait(false)).AdvancedCursorOffset.HasValue)
                    {
                        cursorOffset = cycleResult.AdvancedCursorOffset.Value;
                        maintenanceWork = cycleResult.MaintenanceWork;
                        gapRecovery ??= cycleResult.GapRecovery;
                    }
                }
                catch (DeferredProjectionException ex)
                {
                    _logger.LogWarning(
                        ex,
                        "Deferred queue projection replay for tenant {TenantId}: {Reason}",
                        tenantId,
                        ex.Message);
                }

                await FlushDirtyCursorStateIfNeededAsync(tenantId, force: true, CancellationToken.None).ConfigureAwait(false);
            }
            finally
            {
                projectionLock.Release();
            }

            if (gapRecovery != null)
            {
                await TriggerGapRecoveryAsync(
                    tenantId,
                    gapRecovery.Value.ExpectedSequenceNumber,
                    gapRecovery.Value.ObservedSequenceNumber,
                    ct).ConfigureAwait(false);
            }

            if (maintenanceWork != null)
                await ExecuteProjectionMaintenanceAsync(maintenanceWork, ct).ConfigureAwait(false);

            return await BuildTenantStateAsync(tenantId, cursorOffset, ct).ConfigureAwait(false);
        }

        /// <inheritdoc/>
        public async Task<QueueProjectionTenantState> SnapshotTenantAsync(string tenantId, CancellationToken ct = default)
        {
            ValidateTenantId(tenantId);

            var maintenanceLock = GetTenantMaintenanceLock(tenantId);
            await maintenanceLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                ProjectionSnapshotCapture snapshotCapture;
                MetadataRepository.ProjectionSnapshotRows? snapshotRows = null;
                var projectionLock = GetTenantProjectionLock(tenantId);
                await projectionLock.WaitAsync(ct).ConfigureAwait(false);
                try
                {
                    await EnsureProjectionCompletionLockedAsync(tenantId, ct).ConfigureAwait(false);
                    var cursorOffset = await GetEffectiveCursorOffsetAsync(tenantId, ct).ConfigureAwait(false);
                    snapshotCapture = await CaptureProjectionSnapshotAsync(tenantId, cursorOffset, ct).ConfigureAwait(false);
                    snapshotRows = OpenBuiltInSnapshotRows(tenantId, ct);
                }
                catch
                {
                    snapshotRows?.Dispose();
                    throw;
                }
                finally
                {
                    projectionLock.Release();
                }

                // Release the projector lock before the long snapshot write so projection can keep
                // advancing, while the maintenance gate serializes the publish with rebuilds and compaction.
                try
                {
                    await PersistSnapshotAsync(snapshotCapture, snapshotRows, ct).ConfigureAwait(false);
                }
                finally
                {
                    snapshotRows?.Dispose();
                }
            }
            finally
            {
                maintenanceLock.Release();
            }

            return await BuildTenantStateAsync(tenantId, ct).ConfigureAwait(false);
        }

        /// <inheritdoc/>
        public async Task<QueueProjectionTenantState> RebuildTenantAsync(string tenantId, CancellationToken ct = default)
        {
            ValidateTenantId(tenantId);

            if (SupportsStagedRebuild)
                return await RebuildStagedAsync(tenantId, ct).ConfigureAwait(false);

            ProjectionMaintenanceWork? maintenanceWork = null;
            GapRecoveryRequest? gapRecovery = null;
            long cursorOffset;
            var maintenanceLock = GetTenantMaintenanceLock(tenantId);
            await maintenanceLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var projectionLock = GetTenantProjectionLock(tenantId);
                await projectionLock.WaitAsync(ct).ConfigureAwait(false);
                try
                {
                    var baseOffset = await _journal.GetBaseOffsetAsync(tenantId, ct).ConfigureAwait(false);
                    var tailOffset = await _journal.GetTailOffsetAsync(tenantId, ct).ConfigureAwait(false);
                    var snapshotPath = GetSnapshotPath(tenantId);
                    ProjectionSnapshot? snapshot = null;
                    if (_fileSystem.File.Exists(snapshotPath))
                    {
                        try
                        {
                            using (var stream = _fileSystem.File.Open(
                                snapshotPath,
                                FileMode.Open,
                                FileAccess.Read,
                                FileShare.ReadWrite | FileShare.Delete))
                            {
                                snapshot = await JsonSerializer
                                    .DeserializeAsync<ProjectionSnapshot>(stream, SnapshotJsonOptions, ct)
                                    .ConfigureAwait(false);
                            }
                        }
                        catch (Exception ex) when (ex is IOException || ex is JsonException || ex is UnauthorizedAccessException)
                        {
                            throw new InvalidDataException(
                                $"Projection snapshot for tenant '{tenantId}' could not be loaded.",
                                ex);
                        }

                        if (snapshot == null
                            || snapshot.Files == null
                            || !string.Equals(snapshot.TenantId, tenantId, StringComparison.Ordinal))
                        {
                            throw new InvalidDataException($"Projection snapshot for tenant '{tenantId}' is invalid.");
                        }

                        if (snapshot.CursorOffset < baseOffset || snapshot.CursorOffset > tailOffset)
                        {
                            throw new InvalidDataException(
                                $"Projection snapshot cursor {snapshot.CursorOffset} for tenant '{tenantId}' is outside the journal range [{baseOffset}, {tailOffset}].");
                        }

                        var fileKeys = new HashSet<string>(StringComparer.Ordinal);
                        foreach (var file in snapshot.Files)
                        {
                            var validatedFile = ValidateSnapshotRow(file, tenantId);
                            if (!fileKeys.Add(validatedFile.FileKey))
                                throw new InvalidDataException($"Projection snapshot for tenant '{tenantId}' contains an invalid or duplicate row.");
                        }
                    }
                    else if (baseOffset > 0)
                    {
                        throw new InvalidOperationException(
                            $"Projection rebuild for tenant '{tenantId}' requires a snapshot because the journal base offset is {baseOffset}.");
                    }

                    var hasRecoverySource = snapshot != null;
                    if (!hasRecoverySource && tailOffset > 0)
                    {
                        var firstBatch = await _journal
                            .ReadBatchAsync(tenantId, baseOffset, _options.MaxRecordsPerTenantPerCycle, ct)
                            .ConfigureAwait(false);

                        if (firstBatch.ReachedEndOfFile && firstBatch.NextOffset < tailOffset)
                        {
                            throw new InvalidDataException(
                                $"Queue journal replay for tenant '{tenantId}' reached the end of the journal at offset {firstBatch.NextOffset} before the captured tail {tailOffset}.");
                        }

                        if (firstBatch.NextOffset <= baseOffset)
                        {
                            throw new InvalidDataException(
                                $"Queue journal replay for tenant '{tenantId}' did not advance past offset {baseOffset}.");
                        }

                        if (firstBatch.NextOffset > tailOffset)
                        {
                            throw new InvalidDataException(
                                $"Queue journal replay for tenant '{tenantId}' advanced past the captured tail {tailOffset} to offset {firstBatch.NextOffset}.");
                        }

                        hasRecoverySource = firstBatch.Records.Count > 0;
                    }

                    await ClearTenantProjectionAsync(tenantId, hasRecoverySource, ct).ConfigureAwait(false);
                    if (_quotaMaintenanceStore != null)
                        await ResetQuotaProjectionAsync(tenantId, ct).ConfigureAwait(false);

                    var restoredCursorOffset = await TryRestoreSnapshotAsync(tenantId, snapshot, ct).ConfigureAwait(false);
                    cursorOffset = await NormalizeCursorOffsetAsync(tenantId, restoredCursorOffset ?? 0, ct).ConfigureAwait(false);
                    await SaveCursorAsync(tenantId, cursorOffset, ct).ConfigureAwait(false);

                    try
                    {
                        try
                        {
                            ProjectionCycleResult cycleResult;
                            while ((cycleResult = await ProjectTenantCoreAsync(tenantId, ct).ConfigureAwait(false)).AdvancedCursorOffset.HasValue)
                            {
                                cursorOffset = cycleResult.AdvancedCursorOffset.Value;
                                maintenanceWork = cycleResult.MaintenanceWork;
                                gapRecovery ??= cycleResult.GapRecovery;
                            }
                        }
                        catch (DeferredProjectionException ex)
                        {
                            _logger.LogWarning(
                                ex,
                                "Deferred queue projection rebuild for tenant {TenantId}: {Reason}",
                                tenantId,
                                ex.Message);
                        }

                        await ReconcileQuotaCountsAfterRebuildAsync(tenantId, ct).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
                    {
                        await TryReconcileQuotaCountsAfterFailedRebuildAsync(tenantId).ConfigureAwait(false);
                        throw;
                    }

                    await FlushDirtyCursorStateIfNeededAsync(tenantId, force: true, CancellationToken.None).ConfigureAwait(false);
                }
                finally
                {
                    projectionLock.Release();
                }
            }
            finally
            {
                maintenanceLock.Release();
            }

            if (gapRecovery != null)
            {
                await TriggerGapRecoveryAsync(
                    tenantId,
                    gapRecovery.Value.ExpectedSequenceNumber,
                    gapRecovery.Value.ObservedSequenceNumber,
                    ct).ConfigureAwait(false);
            }

            if (maintenanceWork != null)
                await ExecuteProjectionMaintenanceAsync(maintenanceWork, ct).ConfigureAwait(false);

            return await BuildTenantStateAsync(tenantId, cursorOffset, ct).ConfigureAwait(false);
        }

        private async Task<QueueProjectionTenantState> RebuildStagedAsync(string tenantId, CancellationToken ct)
        {
            GapRecoveryRequest? gapRecovery = null;
            long cursorOffset;
            var maintenanceLock = GetTenantMaintenanceLock(tenantId);
            await maintenanceLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var projectionLock = GetTenantProjectionLock(tenantId);
                await projectionLock.WaitAsync(ct).ConfigureAwait(false);
                try
                {
                    await EnsureProjectionCompletionLockedAsync(tenantId, ct).ConfigureAwait(false);
                    var store = (MetadataRepositoryQueueProjectionStore)_projectionStore;
                    using var stage = store.Repository.BeginProjectionRebuild(tenantId, ct);

                    var baseOffset = await _journal.GetBaseOffsetAsync(tenantId, ct).ConfigureAwait(false);
                    var tailOffset = await _journal.GetTailOffsetAsync(tenantId, ct).ConfigureAwait(false);
                    if (baseOffset < 0 || tailOffset < baseOffset)
                    {
                        throw new InvalidDataException(
                            $"Queue journal range for tenant '{tenantId}' is invalid: [{baseOffset}, {tailOffset}].");
                    }

                    var snapshotPath = GetSnapshotPath(tenantId);
                    var snapshotCursorOffset = baseOffset;
                    var loadedSnapshot = false;
                    var tenantQuotaManager = _tenantQuotaManager as TenantQuotaManager;
                    Dictionary<string, int>? rebuiltReservationCounts = null;

                    store.Repository.ReportProjectionProbe("stage-start");
                    if (_fileSystem.File.Exists(snapshotPath))
                    {
                        try
                        {
                            using (var stream = _fileSystem.File.Open(
                                snapshotPath,
                                FileMode.Open,
                                FileAccess.Read,
                                FileShare.ReadWrite | FileShare.Delete))
                            {
                                var stagedBaseline = false;
                                if (stream.CanSeek
                                    && stage.GetBaselineDigest(baseOffset, tailOffset, ct) != null)
                                {
                                    stream.Position = 0;
                                    var digest = await ComputeSnapshotDigestAsync(stream, ct).ConfigureAwait(false);
                                    if (stage.TryStageBaseline(digest, ct))
                                    {
                                        snapshotCursorOffset = stage.BaselineCursorOffset;
                                        loadedSnapshot = true;
                                        stagedBaseline = true;
                                    }
                                }

                                if (!stagedBaseline)
                                {
                                    if (stream.CanSeek)
                                        stream.Position = 0;

                                    var summary = await ProjectionSnapshotReader.ReadAsync(
                                        stream,
                                        SnapshotJsonOptions,
                                        file =>
                                        {
                                            var validatedFile = ValidateSnapshotRow(file, tenantId);
                                            stage.AddSnapshotFile(validatedFile);
                                        },
                                        ct).ConfigureAwait(false);

                                    if (!string.Equals(summary.TenantId, tenantId, StringComparison.Ordinal))
                                        throw new InvalidDataException($"Projection snapshot for tenant '{tenantId}' is invalid.");

                                    if (summary.CursorOffset < baseOffset || summary.CursorOffset > tailOffset)
                                    {
                                        throw new InvalidDataException(
                                            $"Projection snapshot cursor {summary.CursorOffset} for tenant '{tenantId}' is outside the journal range [{baseOffset}, {tailOffset}].");
                                    }

                                    snapshotCursorOffset = summary.CursorOffset;
                                    loadedSnapshot = true;
                                }
                            }
                        }
                        catch (Exception ex) when (ex is IOException || ex is JsonException || ex is UnauthorizedAccessException)
                        {
                            throw new InvalidDataException(
                                $"Projection snapshot for tenant '{tenantId}' could not be loaded.",
                                ex);
                        }
                    }
                    else if (baseOffset > 0)
                    {
                        throw new InvalidOperationException(
                            $"Projection rebuild for tenant '{tenantId}' requires a snapshot because the journal base offset is {baseOffset}.");
                    }

                    store.Repository.ReportProjectionProbe("snapshot-loaded");
                    var cursor = new ProjectionCursor { Offset = snapshotCursorOffset };
                    var offset = snapshotCursorOffset;
                    var replayedRecord = false;
                    var previousBatch = _currentProjectionBatch.Value;
                    _currentProjectionBatch.Value = stage;
                    try
                    {
                        while (offset < tailOffset)
                        {
                            ct.ThrowIfCancellationRequested();
                            var batch = await _journal
                                .ReadBatchAsync(tenantId, offset, _options.MaxRecordsPerTenantPerCycle, ct)
                                .ConfigureAwait(false);

                            if (batch.ReachedEndOfFile && batch.NextOffset < tailOffset)
                            {
                                throw new InvalidDataException(
                                    $"Queue journal replay for tenant '{tenantId}' reached the end of the journal at offset {batch.NextOffset} before the captured tail {tailOffset}.");
                            }

                            if (batch.NextOffset <= offset)
                            {
                                throw new InvalidDataException(
                                    $"Queue journal replay for tenant '{tenantId}' did not advance past offset {offset}.");
                            }

                            if (batch.NextOffset > tailOffset)
                            {
                                throw new InvalidDataException(
                                    $"Queue journal replay for tenant '{tenantId}' advanced past the captured tail {tailOffset} to offset {batch.NextOffset}.");
                            }

                            foreach (var record in batch.Records)
                            {
                                ct.ThrowIfCancellationRequested();
                                if (record == null
                                    || !string.Equals(record.TenantId, tenantId, StringComparison.Ordinal)
                                    || !Enum.IsDefined(typeof(QueueEventType), record.EventType)
                                    || string.IsNullOrWhiteSpace(record.FileKey))
                                {
                                    throw new InvalidDataException(
                                        $"Queue journal replay for tenant '{tenantId}' encountered an invalid record for tenant '{record?.TenantId}'.");
                                }

                                var recoveryRequest = ApplySequenceTracking(cursor, record);
                                gapRecovery ??= recoveryRequest;
                                await ProjectRecordAsync(record, ct).ConfigureAwait(false);
                                replayedRecord = true;
                            }

                            offset = batch.NextOffset;
                            cursor.Offset = offset;
                        }
                    }
                    finally
                    {
                        _currentProjectionBatch.Value = previousBatch;
                    }

                    if (!loadedSnapshot && !replayedRecord)
                    {
                        using var existing = store.Repository.OpenProjectionSnapshot(tenantId, ct);
                        if (existing.HasRows(ct))
                        {
                            throw new InvalidOperationException(
                                $"Projection rebuild for tenant '{tenantId}' has no snapshot and no journal records; existing projection rows are preserved.");
                        }
                    }

                    store.Repository.ReportProjectionProbe("replay-end");
                    await stage.FlushAsync(ct).ConfigureAwait(false);
                    store.Repository.ReportProjectionProbe("diff-end");
                    var previousGeneration = stage.ReadDurableProjectionGeneration();
                    try
                    {
                        cursor.Generation = checked(previousGeneration + 1);
                    }
                    catch (OverflowException ex)
                    {
                        throw new InvalidDataException(
                            $"Projection generation for tenant '{tenantId}' cannot be advanced beyond {previousGeneration}; an explicit projection rebuild is required.",
                            ex);
                    }
                    if (tenantQuotaManager != null && tenantQuotaManager.HasReservations(tenantId))
                    {
                        rebuiltReservationCounts = stage.GetRebuiltReservations(
                            tenantQuotaManager.ReservationOwner,
                            ct);
                    }
                    await EnsureJournalRangeUnchangedAsync(tenantId, baseOffset, tailOffset, ct).ConfigureAwait(false);
                    var reservationOwner = tenantQuotaManager?.ReservationOwner;
                    var completionId = PrepareStagedProjectionCompletion(
                        stage,
                        tenantId,
                        cursor,
                        reservationOwner,
                        rebuiltReservationCounts);
                    store.Repository.ReportProjectionProbe("publish-start");
                    await stage.PublishAsync(ct).ConfigureAwait(false);
                    store.Repository.ReportProjectionProbe("publish-end");

                    cursorOffset = offset;
                    _recordFailureStates.TryRemove(tenantId, out _);
                    _cursorCache.TryRemove(tenantId, out _);
                    var baselineCounts = !replayedRecord ? stage.BaselineCounts : null;
                    await CompleteStagedProjectionAsync(
                        tenantId,
                        completionId,
                        cursor,
                        reservationOwner,
                        rebuiltReservationCounts,
                        baselineCounts,
                        CancellationToken.None).ConfigureAwait(false);
                }
                finally
                {
                    projectionLock.Release();
                }
            }
            finally
            {
                maintenanceLock.Release();
            }

            if (gapRecovery != null)
            {
                await TriggerGapRecoveryAsync(
                    tenantId,
                    gapRecovery.Value.ExpectedSequenceNumber,
                    gapRecovery.Value.ObservedSequenceNumber,
                    ct).ConfigureAwait(false);
            }

            return await BuildTenantStateAsync(tenantId, cursorOffset, ct).ConfigureAwait(false);
        }

        private static FileMetadata ValidateSnapshotRow(FileMetadata? file, string tenantId)
        {
            if (file == null
                || string.IsNullOrWhiteSpace(file.FileKey)
                || string.IsNullOrWhiteSpace(file.VolumeId)
                || string.IsNullOrWhiteSpace(file.PhysicalPath)
                || string.IsNullOrWhiteSpace(file.DirectoryPath)
                || file.CreatedAt == default
                || file.FileSize < 0
#if NET8_0_OR_GREATER
                || !Enum.IsDefined(file.Status)
#else
                || !Enum.IsDefined(typeof(FileProcessingStatus), file.Status)
#endif
                || !string.Equals(file.TenantId, tenantId, StringComparison.Ordinal))
            {
                throw new InvalidDataException($"Projection snapshot for tenant '{tenantId}' contains an invalid or duplicate row.");
            }

            return file;
        }

        private static void RequireSnapshotFileMetadataProperties(JsonTypeInfo typeInfo)
        {
            if (typeInfo.Type != typeof(FileMetadata))
                return;

            foreach (var property in typeInfo.Properties)
            {
                if (RequiredSnapshotFileProperties.Contains(property.Name))
                    property.IsRequired = true;
            }
        }

        private async Task EnsureJournalRangeUnchangedAsync(
            string tenantId,
            long expectedBaseOffset,
            long expectedTailOffset,
            CancellationToken ct)
        {
            var currentBaseOffset = await _journal.GetBaseOffsetAsync(tenantId, ct).ConfigureAwait(false);
            var currentTailOffset = await _journal.GetTailOffsetAsync(tenantId, ct).ConfigureAwait(false);
            if (currentBaseOffset != expectedBaseOffset || currentTailOffset != expectedTailOffset)
            {
                throw new InvalidDataException(
                    $"Queue journal range for tenant '{tenantId}' changed during rebuild from [{expectedBaseOffset}, {expectedTailOffset}] to [{currentBaseOffset}, {currentTailOffset}].");
            }
        }

        private async Task<TenantProjectionOutcome> ProjectTenantAsync(string tenantId, CancellationToken ct)
        {
            ValidateTenantId(tenantId);

            ProjectionCycleResult? cycleResult = null;
            var projectionLock = GetTenantProjectionLock(tenantId);
            await projectionLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await EnsureProjectionCompletionLockedAsync(tenantId, ct).ConfigureAwait(false);
                cycleResult = await ProjectTenantCoreAsync(tenantId, ct).ConfigureAwait(false);
            }
            catch (DeferredProjectionException ex)
            {
                _logger.LogWarning(
                    ex,
                    "Deferred queue projection for tenant {TenantId}: {Reason}",
                    tenantId,
                    ex.Message);
                return new TenantProjectionOutcome(advanced: false, hasBacklog: true, failed: true);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                // One tenant's failing record must never stall the cycle for the other tenants.
                // The batch has already been rolled back by the projection batch dispose, so the
                // record is retried safely on the next cycle.
                _logger.LogError(
                    ex,
                    "Queue projection failed for tenant {TenantId}; retrying the tenant on a later cycle",
                    tenantId);
                return new TenantProjectionOutcome(advanced: false, hasBacklog: true, failed: true);
            }
            finally
            {
                projectionLock.Release();
            }

            var pendingGapRecovery = cycleResult?.GapRecovery;
            if (pendingGapRecovery.HasValue)
            {
                await TriggerGapRecoveryAsync(
                    tenantId,
                    pendingGapRecovery.Value.ExpectedSequenceNumber,
                    pendingGapRecovery.Value.ObservedSequenceNumber,
                    ct).ConfigureAwait(false);
            }

            if (cycleResult?.MaintenanceWork != null)
                await ExecuteProjectionMaintenanceAsync(cycleResult.MaintenanceWork, ct).ConfigureAwait(false);

            return new TenantProjectionOutcome(
                advanced: cycleResult?.AdvancedCursorOffset.HasValue == true,
                hasBacklog: cycleResult?.HasBacklog == true,
                failed: false);
        }

        private async Task<ProjectionCycleResult> ProjectTenantCoreAsync(string tenantId, CancellationToken ct)
        {
            var cursor = await LoadCursorStateAsync(tenantId, ct).ConfigureAwait(false);
            var offset = cursor.Offset;
            var batch = await _journal.ReadBatchAsync(tenantId, offset, _options.MaxRecordsPerTenantPerCycle, ct).ConfigureAwait(false);
            if (batch.Records.Count == 0)
            {
                await FlushDirtyCursorStateIfNeededAsync(tenantId, force: false, CancellationToken.None).ConfigureAwait(false);
                if (batch.NextOffset > offset)
                {
                    cursor.Offset = batch.NextOffset;
                    await QueueCursorStateAsync(tenantId, cursor, CancellationToken.None).ConfigureAwait(false);
                    return new ProjectionCycleResult(batch.NextOffset, maintenanceWork: null, hasBacklog: false, gapRecovery: null);
                }

                return new ProjectionCycleResult(null, maintenanceWork: null, hasBacklog: false, gapRecovery: null);
            }

            // Quota counters are updated outside the metadata projection batch, so every delta the
            // batch applied must be undone when the batch is rolled back; otherwise retrying the
            // batch re-applies the deltas and the counters drift upward (or downward for deletes).
            // The ledger only exists when the store actually stages a rollable batch.
            return await ProjectBatchCoreAsync(tenantId, batch, cursor, ct).ConfigureAwait(false);
        }

        private async Task<ProjectionCycleResult> ProjectBatchCoreAsync(
            string tenantId,
            QueueEventReadBatch batch,
            ProjectionCursor cursor,
            CancellationToken ct)
        {
            var projectionBatch = BeginProjectionBatch(tenantId);

            // The ledger only exists when the store stages a rollable batch. Without one, earlier
            // records were already handed to the write-behind store and must keep their quota delta.
            var quotaLedger = projectionBatch != null ? new ProjectionQuotaLedger() : null;
            var previousQuotaLedger = _currentQuotaLedger.Value;
            _currentQuotaLedger.Value = quotaLedger;
            try
            {
                return await ProjectBatchWithRollbackAsync(tenantId, batch, cursor, projectionBatch, quotaLedger, ct)
                    .ConfigureAwait(false);
            }
            catch (Exception)
            {
                if (quotaLedger != null)
                    await CompensateProjectionQuotaLedgerAsync(quotaLedger).ConfigureAwait(false);
                throw;
            }
            finally
            {
                _currentQuotaLedger.Value = previousQuotaLedger;
            }
        }

        private async Task<ProjectionCycleResult> ProjectBatchWithRollbackAsync(
            string tenantId,
            QueueEventReadBatch batch,
            ProjectionCursor cursor,
            IQueueProjectionBatch? projectionBatch,
            ProjectionQuotaLedger? quotaLedger,
            CancellationToken ct)
        {
            var offset = cursor.Offset;
            GapRecoveryRequest? gapRecovery = null;
            Exception? projectionFailure = null;
            try
            {
                try
                {
                    foreach (var record in batch.Records)
                    {
                        ct.ThrowIfCancellationRequested();
                        var recoveryRequest = ApplySequenceTracking(cursor, record);
                        gapRecovery ??= recoveryRequest;
                        await ProjectRecordAsync(record, ct).ConfigureAwait(false);
                    }

                    if (projectionBatch != null)
                    {
                        await projectionBatch.FlushAsync(ct).ConfigureAwait(false);

                        // The batch is committed at this point, so the quota deltas are durable too.
                        // A later failure (cursor save, maintenance) must not compensate them.
                        quotaLedger?.Clear();
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException && ex is not DeferredProjectionException)
                {
                    // Capture the failure and let the finally block roll the batch back before any
                    // quarantine replay runs on a clean projection state.
                    projectionFailure = ex;
                }
            }
            finally
            {
                EndProjectionBatch(projectionBatch);
            }

            if (projectionFailure != null)
            {
                // The batch below is rolled back as a whole (metadata was never committed), so the
                // quota deltas it applied must be compensated before the failure is retried or
                // quarantined. Compensating is idempotent because the ledger is cleared.
                if (quotaLedger != null)
                    await CompensateProjectionQuotaLedgerAsync(quotaLedger).ConfigureAwait(false);

                var attempts = IncrementProjectionFailureAttempts(tenantId, offset);
                if (attempts < _options.MaxProjectionAttemptsPerRecord)
                {
                    QueueJournalMetrics.RecordProjectionRecordFailed();
                    throw projectionFailure;
                }

                var advancedOffset = await QuarantineFailedBatchAsync(
                    tenantId,
                    cursor,
                    offset,
                    batch.NextOffset,
                    projectionFailure,
                    ct).ConfigureAwait(false);

                cursor.Offset = advancedOffset;
                await QueueCursorStateAsync(tenantId, cursor, CancellationToken.None).ConfigureAwait(false);
                _recordFailureStates.TryRemove(tenantId, out _);

                return new ProjectionCycleResult(
                    advancedOffset,
                    maintenanceWork: null,
                    hasBacklog: true,
                    gapRecovery: gapRecovery);
            }

            _recordFailureStates.TryRemove(tenantId, out _);

            var cursorOffset = batch.NextOffset;
            ProjectionMaintenanceWork? maintenanceWork = null;
            if (!IsSnapshotBlockShadowEnabled()
                && _options.EnableCompaction
                && batch.ReachedEndOfFile
                && await ShouldCompactTenantAsync(tenantId, cursorOffset, ct).ConfigureAwait(false))
            {
                var snapshotCapture = await CaptureProjectionSnapshotAsync(tenantId, cursorOffset, ct).ConfigureAwait(false);
                maintenanceWork = new ProjectionMaintenanceWork(snapshotCapture, compactAfterSnapshot: true);
            }

            if (maintenanceWork == null
                && batch.ReachedEndOfFile
                && await ShouldSaveAutomaticSnapshotAsync(tenantId, cursorOffset, ct).ConfigureAwait(false))
            {
                var snapshotCapture = await CaptureProjectionSnapshotAsync(tenantId, cursorOffset, ct).ConfigureAwait(false);
                maintenanceWork = new ProjectionMaintenanceWork(snapshotCapture, compactAfterSnapshot: false);
            }

            cursor.Offset = cursorOffset;
            await QueueCursorStateAsync(tenantId, cursor, CancellationToken.None).ConfigureAwait(false);
            return new ProjectionCycleResult(cursorOffset, maintenanceWork, hasBacklog: !batch.ReachedEndOfFile, gapRecovery: gapRecovery);
        }

        private int IncrementProjectionFailureAttempts(string tenantId, long offset)
        {
            var state = _recordFailureStates.AddOrUpdate(
                tenantId,
                _ => new ProjectionRecordFailureState(offset, 1),
                (_, existing) => existing.Offset == offset
                    ? existing.WithAttempt(existing.Attempts + 1)
                    : new ProjectionRecordFailureState(offset, 1));

            return state.Attempts;
        }

        /// <summary>
        /// Replays a batch that keeps failing one record at a time after the per-record retry budget
        /// is exhausted. Each failing record is written to a dead-letter file and skipped so that the
        /// tenant (and every other tenant) keeps making progress.
        /// </summary>
        private async Task<long> QuarantineFailedBatchAsync(
            string tenantId,
            ProjectionCursor cursor,
            long startOffset,
            long batchEndOffset,
            Exception failure,
            CancellationToken ct)
        {
            var offset = startOffset;

            // The replay below is not part of the failed batch: it writes metadata through the normal
            // write-behind path, so its quota deltas stay applied and must not be compensated when a
            // later deferred record aborts the replay. Detach the failed batch's ledger for it.
            _currentQuotaLedger.Value = null;

            while (offset < batchEndOffset)
            {
                ct.ThrowIfCancellationRequested();

                var single = await _journal.ReadBatchAsync(tenantId, offset, 1, ct).ConfigureAwait(false);
                if (single.Records.Count == 0)
                {
                    // No record at this position; stop instead of spinning.
                    offset = single.NextOffset > offset ? single.NextOffset : batchEndOffset;
                    break;
                }

                try
                {
                    // Keep the in-memory sequence cursor in step with the records that are being
                    // skipped as well as the ones that project successfully; otherwise a later real
                    // gap would be missed after a quarantine.
                    ApplySequenceTracking(cursor, single.Records[0]);
                    await ProjectRecordAsync(single.Records[0], ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    throw;
                }
                catch (DeferredProjectionException)
                {
                    // A missing physical file is not a poison record: let the tenant defer instead
                    // of dead-lettering data that will become projectable again.
                    throw;
                }
                catch (Exception quarantineFailure)
                {
                    await WriteProjectionDeadLetterAsync(
                        tenantId,
                        offset,
                        single.NextOffset,
                        single.Records[0],
                        quarantineFailure,
                        ct).ConfigureAwait(false);

                    QueueJournalMetrics.RecordProjectionRecordQuarantined();
                    _logger.LogError(
                        quarantineFailure,
                        "Quarantined queue journal record for tenant {TenantId} at offset {RecordOffset} after {MaxAttempts} failed projection attempts. Record written to projection.deadletter.jsonl. Original batch failure: {BatchFailure}",
                        tenantId,
                        offset,
                        _options.MaxProjectionAttemptsPerRecord,
                        failure.Message);
                }

                offset = single.NextOffset;
            }

            return offset;
        }

        private async Task WriteProjectionDeadLetterAsync(
            string tenantId,
            long recordOffset,
            long nextOffset,
            QueueEventRecord record,
            Exception failure,
            CancellationToken ct)
        {
            try
            {
                var tenantDirectory = _fileSystem.Path.Combine(_options.QueueDirectory, tenantId);
                if (!_fileSystem.Directory.Exists(tenantDirectory))
                    _fileSystem.Directory.CreateDirectory(tenantDirectory);

                var path = _fileSystem.Path.Combine(tenantDirectory, "projection.deadletter.jsonl");
                var payload = JsonSerializer.Serialize(
                    new ProjectionDeadLetterEntry
                    {
                        WrittenAtUtc = DateTime.UtcNow,
                        TenantId = tenantId,
                        RecordOffset = recordOffset,
                        NextOffset = nextOffset,
                        EventType = record.EventType.ToString(),
                        FileKey = record.FileKey,
                        Error = failure.Message,
                        ExceptionType = failure.GetType().FullName,
                    },
                    JsonOptions);

                _fileSystem.File.AppendAllText(path, payload + Environment.NewLine);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "Failed to write projection dead-letter entry for tenant {TenantId} at offset {RecordOffset}",
                    tenantId,
                    recordOffset);
            }
        }

        private IQueueProjectionBatch? BeginProjectionBatch(string tenantId)
        {
            if (_projectionBatchStore == null)
                return null;

            if (_currentProjectionBatch.Value != null)
                throw new InvalidOperationException("Nested projection batches are not supported.");

            var batch = _projectionBatchStore.BeginBatch(tenantId);
            _currentProjectionBatch.Value = batch;
            return batch;
        }

        private void EndProjectionBatch(IQueueProjectionBatch? batch)
        {
            if (batch == null)
                return;

            _currentProjectionBatch.Value = null;
            (batch as IDisposable)?.Dispose();
        }

        private Task UpsertProjectedFileAsync(FileMetadata metadata, CancellationToken ct)
        {
            var currentBatch = _currentProjectionBatch.Value;
            if (currentBatch != null)
                return currentBatch.UpsertProjectedFileAsync(metadata, ct);

            return _projectionStore.UpsertProjectedFileAsync(metadata, ct);
        }

        private Task<bool> RemoveProjectedFileAsync(string tenantId, string fileKey, CancellationToken ct)
        {
            var currentBatch = _currentProjectionBatch.Value;
            if (currentBatch != null)
            {
                if (!string.Equals(currentBatch.TenantId, tenantId, StringComparison.Ordinal))
                    throw new InvalidOperationException("Projection batch tenant does not match the projected mutation.");

                return currentBatch.RemoveProjectedFileAsync(fileKey, ct);
            }

            return _projectionStore.RemoveProjectedFileAsync(tenantId, fileKey, ct);
        }

        private GapRecoveryRequest? ApplySequenceTracking(
            ProjectionCursor cursor,
            QueueEventRecord record)
        {
            if (!record.SequenceNumber.HasValue || record.SequenceNumber.Value <= 0)
                return null;

            GapRecoveryRequest? request = null;
            var sequenceNumber = record.SequenceNumber.Value;
            if (cursor.LastSequenceNumber > 0 && sequenceNumber > cursor.LastSequenceNumber + 1)
            {
                var expectedSequence = cursor.LastSequenceNumber + 1;
                cursor.GapDetected = true;
                cursor.LastGapDetectedAtUtc = DateTime.UtcNow;
                cursor.GapExpectedSequenceNumber = expectedSequence;
                cursor.GapObservedSequenceNumber = sequenceNumber;
                QueueJournalMetrics.RecordSequenceGapDetected();

                _logger.LogWarning(
                    SequenceGapDetectedEventId,
                    "Queue journal sequence gap detected for tenant {TenantId}: expected {ExpectedSequenceNumber} but observed {ObservedSequenceNumber}. Orphan recovery will run after the current projection batch completes.",
                    record.TenantId,
                    expectedSequence,
                    sequenceNumber);

                // Recovery is deliberately deferred until the projection batch is closed and the
                // tenant projection lock is released; running a full orphan scan inside an open
                // batch blocks every writer for the tenant and can re-enter batch creation.
                request = new GapRecoveryRequest(expectedSequence, sequenceNumber);
            }

            if (sequenceNumber > cursor.LastSequenceNumber)
                cursor.LastSequenceNumber = sequenceNumber;

            return request;
        }

        private async Task TriggerGapRecoveryAsync(
            string tenantId,
            long expectedSequence,
            long observedSequence,
            CancellationToken ct)
        {
            if (_storageCleanupService == null)
                return;

            try
            {
                QueueJournalMetrics.RecordSequenceGapRecoveryAttempted();
                await _storageCleanupService
                    .RecoverOrphanedFilesAsync(new ProjectionRecoveryTenantContext(tenantId), ct)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                QueueJournalMetrics.RecordSequenceGapRecoveryFailed();
                _logger.LogWarning(
                    SequenceGapRecoveryFailedEventId,
                    ex,
                    "Automatic orphan recovery after queue sequence gap failed for tenant {TenantId} (expected {ExpectedSequenceNumber}, observed {ObservedSequenceNumber})",
                    tenantId,
                    expectedSequence,
                    observedSequence);
            }
        }

        private async Task ProjectRecordAsync(QueueEventRecord record, CancellationToken ct)
        {
            switch (record.EventType)
            {
                case QueueEventType.Accepted:
                    await ProjectAcceptedAsync(record, ct).ConfigureAwait(false);
                    return;
                case QueueEventType.ProcessingStarted:
                    await ProjectProcessingStartedAsync(record, ct).ConfigureAwait(false);
                    return;
                case QueueEventType.ProcessingFailed:
                    await ProjectProcessingFailedAsync(record, ct).ConfigureAwait(false);
                    return;
                case QueueEventType.ProcessingTimedOut:
                    await ProjectProcessingTimedOutAsync(record, ct).ConfigureAwait(false);
                    return;
                case QueueEventType.ProcessingCompleted:
                    await ProjectProcessingCompletedAsync(record, ct).ConfigureAwait(false);
                    return;
                case QueueEventType.DeleteRequested:
                    await ProjectDeleteRequestedAsync(record, ct).ConfigureAwait(false);
                    return;
                case QueueEventType.DeleteSucceeded:
                    await ProjectDeleteSucceededAsync(record, ct).ConfigureAwait(false);
                    return;
                case QueueEventType.DeadLettered:
                    await ProjectDeadLetteredAsync(record, ct).ConfigureAwait(false);
                    return;
                default:
                    return;
            }
        }

        private async Task ProjectAcceptedAsync(QueueEventRecord record, CancellationToken ct)
        {
            if (_tenantQuotaManager is TenantQuotaManager builtInTenantQuotaManager
                && builtInTenantQuotaManager.IsAcceptedProjectionInFlight(record.TenantId, record.FileKey))
            {
                throw new DeferredProjectionException(
                    record.TenantId,
                    record.FileKey,
                    record.PhysicalPath ?? string.Empty,
                    "Accepted projection is deferred because the originating queue enqueue is still in flight.");
            }

            var existing = await GetExistingMetadataAsync(record, ct).ConfigureAwait(false);
            if (existing != null)
            {
                if (QueueProjectionMetadataState.IsAcceptedProjectionApplied(existing))
                    return;

                var consumeReservation = ShouldConsumeBuiltInAcceptedReservation(existing);
                var tenantProjectionApplied = false;
                var directoryProjectionApplied = false;
                var tenantReservationConsumed = false;
                var directoryReservationConsumed = false;
                try
                {
                    tenantReservationConsumed = await ApplyAcceptedTenantProjectionAsync(record.TenantId, consumeReservation, ct).ConfigureAwait(false);
                    tenantProjectionApplied = true;
                    directoryReservationConsumed = await ApplyAcceptedDirectoryProjectionAsync(record.TenantId, existing.DirectoryPath, consumeReservation, ct).ConfigureAwait(false);
                    directoryProjectionApplied = true;

                    var updated = existing.Clone();
                    QueueProjectionMetadataState.MarkAcceptedProjectionApplied(updated);
                    await UpsertProjectedFileAsync(updated, ct).ConfigureAwait(false);
                    RecordAcceptedProjectionApplied(
                        record.TenantId,
                        existing.DirectoryPath,
                        tenantReservationConsumed,
                        directoryReservationConsumed);
                    return;
                }
                catch
                {
                    await RollbackAcceptedProjectionAsync(
                        record.TenantId,
                        existing.DirectoryPath,
                        tenantProjectionApplied,
                        tenantReservationConsumed,
                        directoryProjectionApplied,
                        directoryReservationConsumed).ConfigureAwait(false);
                    throw;
                }
            }

            await EnsureMetadataExistsAsync(record, record.Status ?? FileProcessingStatus.Pending, ct).ConfigureAwait(false);
        }

        private async Task ProjectProcessingStartedAsync(QueueEventRecord record, CancellationToken ct)
        {
            var eventProcessingStart = record.ProcessingStartTimeUtc ?? record.OccurredAtUtc;
            var existing = await GetExistingMetadataAsync(record, ct).ConfigureAwait(false);
            if (existing == null)
            {
                existing = await EnsureMetadataExistsAsync(record, FileProcessingStatus.Processing, ct).ConfigureAwait(false);
                if (existing == null)
                    return;
            }

            if (ShouldSkipStartedProjection(existing, eventProcessingStart))
                return;

            var updated = existing.Clone();
            updated.Status = FileProcessingStatus.Processing;
            updated.ProcessingStartTime = eventProcessingStart;
            updated.CompletedAt = null;
            updated.DeleteSucceededAt = null;
            updated.DeadLetteredAt = null;
            updated.AvailableForProcessingAt = null;
            updated.LastError = record.ErrorMessage ?? updated.LastError;
            QueueProjectionMetadataState.ClearDeadLetterProjection(updated);
            QueueProjectionMetadataState.ClearReleasedLease(updated);

            await UpsertProjectedFileAsync(updated, ct).ConfigureAwait(false);
        }

        private async Task ProjectProcessingFailedAsync(QueueEventRecord record, CancellationToken ct)
        {
            var status = record.Status ?? FileProcessingStatus.Pending;
            var existing = await GetExistingMetadataAsync(record, ct).ConfigureAwait(false);
            if (existing == null)
            {
                existing = await EnsureMetadataExistsAsync(record, status, ct).ConfigureAwait(false);
                if (existing == null)
                    return;
            }

            if (ShouldSkipFailedProjection(existing, record))
                return;

            var updated = existing.Clone();
            updated.Status = status;
            updated.ProcessingStartTime = null;
            updated.CompletedAt = null;
            updated.DeleteSucceededAt = null;
            updated.DeadLetteredAt = null;
            updated.RetryCount = record.RetryCount ?? updated.RetryCount;
            updated.LastError = record.ErrorMessage;
            updated.LastFailedAt = record.OccurredAtUtc;
            updated.AvailableForProcessingAt = status == FileProcessingStatus.Pending
                ? record.AvailableForProcessingAtUtc
                : null;
            QueueProjectionMetadataState.ClearDeadLetterProjection(updated);
            if (record.ProcessingStartTimeUtc.HasValue)
                QueueProjectionMetadataState.MarkReleasedLease(updated, record.ProcessingStartTimeUtc.Value);

            await UpsertProjectedFileAsync(updated, ct).ConfigureAwait(false);
        }

        private async Task ProjectProcessingTimedOutAsync(QueueEventRecord record, CancellationToken ct)
        {
            var existing = await GetExistingMetadataAsync(record, ct).ConfigureAwait(false);
            if (existing == null)
            {
                existing = await EnsureMetadataExistsAsync(record, FileProcessingStatus.Pending, ct).ConfigureAwait(false);
                if (existing == null)
                    return;
            }

            if (ShouldSkipTimedOutProjection(existing, record))
                return;

            var updated = existing.Clone();
            updated.Status = FileProcessingStatus.Pending;
            updated.ProcessingStartTime = null;
            updated.CompletedAt = null;
            updated.DeleteSucceededAt = null;
            updated.DeadLetteredAt = null;
            updated.AvailableForProcessingAt = record.AvailableForProcessingAtUtc ?? record.OccurredAtUtc;
            QueueProjectionMetadataState.ClearDeadLetterProjection(updated);
            if (record.ProcessingStartTimeUtc.HasValue)
                QueueProjectionMetadataState.MarkReleasedLease(updated, record.ProcessingStartTimeUtc.Value);

            await UpsertProjectedFileAsync(updated, ct).ConfigureAwait(false);
        }

        private async Task ProjectProcessingCompletedAsync(QueueEventRecord record, CancellationToken ct)
        {
            var existing = await GetExistingMetadataAsync(record, ct).ConfigureAwait(false);
            if (existing == null)
            {
                existing = await EnsureMetadataExistsAsync(record, FileProcessingStatus.Completed, ct).ConfigureAwait(false);
                if (existing == null)
                    return;
            }

            if (ShouldSkipCompletedProjection(existing, record))
                return;

            var updated = existing.Clone();
            updated.Status = FileProcessingStatus.Completed;
            updated.ProcessingStartTime = null;
            updated.CompletedAt = record.OccurredAtUtc;
            updated.DeleteSucceededAt = null;
            updated.DeadLetteredAt = null;
            updated.AvailableForProcessingAt = null;
            updated.LastError = null;
            QueueProjectionMetadataState.ClearDeadLetterProjection(updated);
            if (record.ProcessingStartTimeUtc.HasValue)
                QueueProjectionMetadataState.MarkReleasedLease(updated, record.ProcessingStartTimeUtc.Value);
            else
                QueueProjectionMetadataState.ClearReleasedLease(updated);

            await UpsertProjectedFileAsync(updated, ct).ConfigureAwait(false);
        }

        private async Task ProjectDeleteRequestedAsync(QueueEventRecord record, CancellationToken ct)
        {
            var existing = await GetExistingMetadataAsync(record, ct).ConfigureAwait(false);
            if (existing == null)
            {
                await EnsureMetadataExistsAsync(record, FileProcessingStatus.DeleteRequested, ct).ConfigureAwait(false);
                return;
            }

            if (existing.Status == FileProcessingStatus.DeleteRequested
                && existing.CompletedAt.HasValue
                && !existing.ProcessingStartTime.HasValue
                && !existing.AvailableForProcessingAt.HasValue
                && string.IsNullOrEmpty(existing.LastError))
            {
                return;
            }

            var updated = existing.Clone();
            updated.Status = FileProcessingStatus.DeleteRequested;
            updated.ProcessingStartTime = null;
            updated.CompletedAt = existing.CompletedAt ?? record.OccurredAtUtc;
            updated.DeleteSucceededAt = null;
            updated.DeadLetteredAt = null;
            updated.AvailableForProcessingAt = null;
            updated.LastError = null;
            QueueProjectionMetadataState.ClearDeadLetterProjection(updated);

            await UpsertProjectedFileAsync(updated, ct).ConfigureAwait(false);
        }

        private async Task ProjectDeleteSucceededAsync(QueueEventRecord record, CancellationToken ct)
        {
            var existing = await GetExistingMetadataAsync(record, ct).ConfigureAwait(false);
            if (existing == null)
                return;

            var directoryPath = DirectoryPathNormalizer.Normalize(existing.DirectoryPath);
            var tenantQuotaDecremented = false;
            var directoryQuotaDecremented = false;

            try
            {
                await ApplyDeleteSucceededDirectoryProjectionAsync(existing.TenantId, directoryPath, ct).ConfigureAwait(false);
                directoryQuotaDecremented = true;

                await ApplyDeleteSucceededTenantProjectionAsync(existing.TenantId, ct).ConfigureAwait(false);
                tenantQuotaDecremented = true;

                var metadataRemoved = await RemoveProjectedFileAsync(existing.TenantId, existing.FileKey, ct).ConfigureAwait(false);
                if (!metadataRemoved)
                {
                    if (await WasProjectedMetadataRemovedConcurrentlyAsync(record, ct).ConfigureAwait(false))
                        return;

                    throw new InvalidOperationException($"Failed to remove projected metadata for deleted file {existing.FileKey}.");
                }

                RecordDeleteSucceededProjectionApplied(existing.TenantId, directoryPath);
            }
            catch
            {
                await RollbackDeleteSucceededProjectionAsync(existing.TenantId, directoryPath, tenantQuotaDecremented, directoryQuotaDecremented).ConfigureAwait(false);
                throw;
            }
        }

        private async Task<bool> WasProjectedMetadataRemovedConcurrentlyAsync(QueueEventRecord record, CancellationToken ct)
        {
            var current = await GetExistingMetadataAsync(record, ct).ConfigureAwait(false);
            return current == null;
        }

        private async Task RollbackDeleteSucceededProjectionAsync(
            string tenantId,
            string directoryPath,
            bool tenantQuotaDecremented,
            bool directoryQuotaDecremented)
        {
            if (_currentProjectionBatch.Value is MetadataRepository.ProjectionRebuild)
                return;

            if (tenantQuotaDecremented)
            {
                try
                {
                    await RollbackDeleteSucceededTenantProjectionAsync(tenantId).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to rollback projected tenant quota decrement for tenant {TenantId}", tenantId);
                }
            }

            if (directoryQuotaDecremented)
            {
                try
                {
                    await RollbackDeleteSucceededDirectoryProjectionAsync(tenantId, directoryPath).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Failed to rollback projected directory quota decrement for tenant {TenantId}, directory {DirectoryPath}",
                        tenantId,
                        directoryPath);
                }
            }
        }

        private async Task<FileMetadata?> EnsureMetadataExistsAsync(
            QueueEventRecord record,
            FileProcessingStatus fallbackStatus,
            CancellationToken ct)
        {
            var physicalPath = record.PhysicalPath;
            if (string.IsNullOrWhiteSpace(physicalPath))
                return null;

            var confirmedPhysicalPath = physicalPath!;

            if (!TryConfirmPhysicalFileExists(confirmedPhysicalPath, out var physicalFileExists))
            {
                throw new DeferredProjectionException(
                    record.TenantId,
                    record.FileKey,
                    confirmedPhysicalPath,
                    "Physical file existence could not be verified.");
            }

            if (!physicalFileExists)
                return null;

            var metadata = BuildMetadata(record, fallbackStatus);
            // Older journal records without projected metadata have no owner proof for a live
            // reservation; in-flight accepted writes are deferred before reaching this path.
            const bool consumeReservation = false;
            var tenantProjectionApplied = false;
            var directoryProjectionApplied = false;
            var tenantReservationConsumed = false;
            var directoryReservationConsumed = false;
            try
            {
                tenantReservationConsumed = await ApplyAcceptedTenantProjectionAsync(record.TenantId, consumeReservation, ct).ConfigureAwait(false);
                tenantProjectionApplied = true;
                directoryReservationConsumed = await ApplyAcceptedDirectoryProjectionAsync(record.TenantId, metadata.DirectoryPath, consumeReservation, ct).ConfigureAwait(false);
                directoryProjectionApplied = true;

                QueueProjectionMetadataState.MarkAcceptedProjectionApplied(metadata);
                await UpsertProjectedFileAsync(metadata, ct).ConfigureAwait(false);
                RecordAcceptedProjectionApplied(
                    record.TenantId,
                    metadata.DirectoryPath,
                    tenantReservationConsumed,
                    directoryReservationConsumed);
                return metadata;
            }
            catch
            {
                await RollbackAcceptedProjectionAsync(
                    record.TenantId,
                    metadata.DirectoryPath,
                    tenantProjectionApplied,
                    tenantReservationConsumed,
                    directoryProjectionApplied,
                    directoryReservationConsumed).ConfigureAwait(false);
                throw;
            }
        }

        private async Task ProjectDeadLetteredAsync(QueueEventRecord record, CancellationToken ct)
        {
            var existing = await GetExistingMetadataAsync(record, ct).ConfigureAwait(false);
            if (existing == null)
            {
                existing = await EnsureMetadataExistsAsync(record, FileProcessingStatus.DeadLettered, ct).ConfigureAwait(false);
                if (existing == null)
                    return;
            }

            if (QueueProjectionMetadataState.IsDeadLetterProjectionApplied(existing)
                && existing.Status == FileProcessingStatus.DeadLettered
                && existing.DeadLetteredAt.HasValue
                && existing.DeadLetteredAt.Value >= record.OccurredAtUtc)
            {
                return;
            }

            var directoryPath = DirectoryPathNormalizer.Normalize(existing.DirectoryPath);
            var tenantQuotaDecremented = false;
            var directoryQuotaDecremented = false;

            try
            {
                await ApplyDeleteSucceededDirectoryProjectionAsync(existing.TenantId, directoryPath, ct).ConfigureAwait(false);
                directoryQuotaDecremented = true;

                await ApplyDeleteSucceededTenantProjectionAsync(existing.TenantId, ct).ConfigureAwait(false);
                tenantQuotaDecremented = true;

                var updated = existing.Clone();
                updated.Status = FileProcessingStatus.DeadLettered;
                updated.ProcessingStartTime = null;
                updated.CompletedAt = null;
                updated.DeleteSucceededAt = null;
                updated.DeadLetteredAt = record.OccurredAtUtc;
                updated.AvailableForProcessingAt = null;
                updated.PhysicalPath = record.PhysicalPath ?? existing.PhysicalPath;
                updated.VolumeId = record.VolumeId ?? existing.VolumeId;
                QueueProjectionMetadataState.MarkDeadLetterProjectionApplied(updated);

                await UpsertProjectedFileAsync(updated, ct).ConfigureAwait(false);
                RecordDeleteSucceededProjectionApplied(existing.TenantId, directoryPath);
            }
            catch
            {
                await RollbackDeleteSucceededProjectionAsync(existing.TenantId, directoryPath, tenantQuotaDecremented, directoryQuotaDecremented).ConfigureAwait(false);
                throw;
            }
        }

        private bool TryConfirmPhysicalFileExists(string physicalPath, out bool physicalFileExists)
        {
            return PhysicalFileProbe.TryConfirm(_fileSystem, physicalPath, out physicalFileExists);
        }

        private static FileMetadata BuildMetadata(QueueEventRecord record, FileProcessingStatus fallbackStatus)
        {
            var normalizedDirectoryPath = NormalizeDirectoryPath(record.DirectoryPath);

            var metadata = new FileMetadata
            {
                FileKey = record.FileKey,
                TenantId = record.TenantId,
                VolumeId = record.VolumeId ?? string.Empty,
                PhysicalPath = record.PhysicalPath ?? string.Empty,
                DirectoryPath = normalizedDirectoryPath,
                FileSize = record.FileSize ?? 0,
                CreatedAt = record.OccurredAtUtc,
                Status = record.Status ?? fallbackStatus,
                RetryCount = record.RetryCount ?? 0,
                ProcessingStartTime = record.ProcessingStartTimeUtc,
                CompletedAt = IsCompletedEvent(record) ? record.OccurredAtUtc : null,
                DeleteSucceededAt = record.EventType == QueueEventType.DeleteSucceeded
                    || record.Status == FileProcessingStatus.DeleteSucceeded
                    ? record.OccurredAtUtc
                    : null,
                DeadLetteredAt = record.EventType == QueueEventType.DeadLettered
                    || record.Status == FileProcessingStatus.DeadLettered
                    ? record.OccurredAtUtc
                    : null,
                AvailableForProcessingAt = record.AvailableForProcessingAtUtc,
                LastError = record.ErrorMessage,
                LastFailedAt = record.EventType == QueueEventType.ProcessingFailed ? record.OccurredAtUtc : null,
                OriginalFileName = record.OriginalFileName,
                FileExtension = record.FileExtension,
            };
            ImportOperationMetadata.SetOperationId(metadata, record.ImportOperationId);
            return metadata;
        }

        private Task<FileMetadata?> GetExistingMetadataAsync(QueueEventRecord record, CancellationToken ct)
        {
            var currentBatch = _currentProjectionBatch.Value;
            if (currentBatch != null)
            {
                if (!string.Equals(currentBatch.TenantId, record.TenantId, StringComparison.Ordinal))
                    throw new InvalidOperationException("Projection batch tenant does not match the projected record.");

                return currentBatch.TryGetProjectedFileAsync(record.FileKey, ct);
            }

            return _projectionStore.GetProjectedFileAsync(record.TenantId, record.FileKey, ct);
        }

        private bool ShouldSkipStartedProjection(FileMetadata existing, DateTime eventProcessingStart)
        {
            if (existing.ProcessingStartTime.HasValue && existing.ProcessingStartTime.Value >= eventProcessingStart)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingStarted projection for file {FileKey}: existing lease {ExistingLease} >= event lease {EventLease}",
                    existing.FileKey,
                    existing.ProcessingStartTime.Value,
                    eventProcessingStart);
                return true;
            }

            if (existing.LastFailedAt.HasValue && existing.LastFailedAt.Value >= eventProcessingStart)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingStarted projection for file {FileKey}: existing failure {LastFailedAt} >= event lease {EventLease}",
                    existing.FileKey,
                    existing.LastFailedAt.Value,
                    eventProcessingStart);
                return true;
            }

            if (existing.CompletedAt.HasValue && existing.CompletedAt.Value >= eventProcessingStart)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingStarted projection for file {FileKey}: existing completion {CompletedAt} >= event lease {EventLease}",
                    existing.FileKey,
                    existing.CompletedAt.Value,
                    eventProcessingStart);
                return true;
            }

            return false;
        }

        private bool ShouldSkipFailedProjection(FileMetadata existing, QueueEventRecord record)
        {
            var eventProcessingStart = record.ProcessingStartTimeUtc ?? record.OccurredAtUtc;
            if (existing.ProcessingStartTime.HasValue && existing.ProcessingStartTime.Value > eventProcessingStart)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingFailed projection for file {FileKey}: existing lease {ExistingLease} > event lease {EventLease}",
                    existing.FileKey,
                    existing.ProcessingStartTime.Value,
                    eventProcessingStart);
                return true;
            }

            if (existing.LastFailedAt.HasValue && existing.LastFailedAt.Value >= record.OccurredAtUtc)
            {
                _logger.LogDebug(
                    "Skipping duplicate/stale ProcessingFailed projection for file {FileKey}: existing failure {LastFailedAt} >= event failure {EventFailure}",
                    existing.FileKey,
                    existing.LastFailedAt.Value,
                    record.OccurredAtUtc);
                return true;
            }

            if (existing.CompletedAt.HasValue && existing.CompletedAt.Value >= record.OccurredAtUtc)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingFailed projection for file {FileKey}: existing completion {CompletedAt} >= event failure {EventFailure}",
                    existing.FileKey,
                    existing.CompletedAt.Value,
                    record.OccurredAtUtc);
                return true;
            }

            return false;
        }

        private bool ShouldSkipCompletedProjection(FileMetadata existing, QueueEventRecord record)
        {
            var eventProcessingStart = record.ProcessingStartTimeUtc ?? record.OccurredAtUtc;
            if (existing.ProcessingStartTime.HasValue && existing.ProcessingStartTime.Value > eventProcessingStart)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingCompleted projection for file {FileKey}: existing lease {ExistingLease} > event lease {EventLease}",
                    existing.FileKey,
                    existing.ProcessingStartTime.Value,
                    eventProcessingStart);
                return true;
            }

            if (existing.LastFailedAt.HasValue && existing.LastFailedAt.Value >= record.OccurredAtUtc)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingCompleted projection for file {FileKey}: existing failure {LastFailedAt} >= event completion {EventCompletion}",
                    existing.FileKey,
                    existing.LastFailedAt.Value,
                    record.OccurredAtUtc);
                return true;
            }

            if (existing.CompletedAt.HasValue && existing.CompletedAt.Value >= record.OccurredAtUtc)
            {
                _logger.LogDebug(
                    "Skipping duplicate/stale ProcessingCompleted projection for file {FileKey}: existing completion {CompletedAt} >= event completion {EventCompletion}",
                    existing.FileKey,
                    existing.CompletedAt.Value,
                    record.OccurredAtUtc);
                return true;
            }

            return false;
        }

        private bool ShouldSkipTimedOutProjection(FileMetadata existing, QueueEventRecord record)
        {
            var eventProcessingStart = record.ProcessingStartTimeUtc ?? record.OccurredAtUtc;
            if (existing.Status != FileProcessingStatus.Processing
                || !existing.ProcessingStartTime.HasValue)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingTimedOut projection for file {FileKey}: existing status {Status} has no active lease for event lease {EventLease}",
                    existing.FileKey,
                    existing.Status,
                    eventProcessingStart);
                return true;
            }

            if (existing.ProcessingStartTime.HasValue && existing.ProcessingStartTime.Value > eventProcessingStart)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingTimedOut projection for file {FileKey}: existing lease {ExistingLease} > event lease {EventLease}",
                    existing.FileKey,
                    existing.ProcessingStartTime.Value,
                    eventProcessingStart);
                return true;
            }

            if (existing.LastFailedAt.HasValue && existing.LastFailedAt.Value >= record.OccurredAtUtc)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingTimedOut projection for file {FileKey}: existing failure {LastFailedAt} >= event timeout {EventTimeout}",
                    existing.FileKey,
                    existing.LastFailedAt.Value,
                    record.OccurredAtUtc);
                return true;
            }

            if (existing.CompletedAt.HasValue && existing.CompletedAt.Value >= record.OccurredAtUtc)
            {
                _logger.LogDebug(
                    "Skipping stale ProcessingTimedOut projection for file {FileKey}: existing completion {CompletedAt} >= event timeout {EventTimeout}",
                    existing.FileKey,
                    existing.CompletedAt.Value,
                    record.OccurredAtUtc);
                return true;
            }

            return false;
        }

        private static bool IsCompletedEvent(QueueEventRecord record)
        {
            return record.EventType == QueueEventType.ProcessingCompleted
                || record.EventType == QueueEventType.DeleteRequested
                || record.EventType == QueueEventType.DeleteSucceeded
                || record.Status == FileProcessingStatus.Completed
                || record.Status == FileProcessingStatus.DeleteRequested
                || record.Status == FileProcessingStatus.DeleteSucceeded;
        }

        private async Task<ProjectionCursor> LoadCursorStateAsync(string tenantId, CancellationToken ct)
        {
            if (_cursorCache.TryGetValue(tenantId, out var cached))
                return CloneCursor(cached.Cursor);

            var builtInStore = _projectionStore as MetadataRepositoryQueueProjectionStore;
            var durableGeneration = 0L;
            var durableOffsetFloor = 0L;
            var hasDurableGeneration = false;
            if (builtInStore != null)
            {
                var durable = builtInStore.Repository.ReadProjectionGeneration(tenantId);
                if (durable.HasValue)
                {
                    durableGeneration = durable.Value.Generation;
                    durableOffsetFloor = durable.Value.CursorOffset;
                    hasDurableGeneration = true;
                }
            }

            var path = GetCursorPath(tenantId);
            ProjectionCursor cursor;
            if (!_fileSystem.File.Exists(path))
            {
                if (builtInStore != null && hasDurableGeneration)
                {
                    throw new InvalidDataException(
                        $"Projection cursor for tenant '{tenantId}' is missing; an explicit projection rebuild is required.");
                }

                cursor = new ProjectionCursor();
            }
            else
            {
                try
                {
                    using (var stream = _fileSystem.File.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
                    {
                        cursor = await JsonSerializer.DeserializeAsync<ProjectionCursor>(stream, JsonOptions, ct).ConfigureAwait(false)
                            ?? new ProjectionCursor();
                    }
                }
                catch (JsonException ex) when (builtInStore != null)
                {
                    throw new InvalidDataException(
                        $"Projection cursor for tenant '{tenantId}' is invalid; an explicit projection rebuild is required.",
                        ex);
                }
            }

            if (builtInStore != null)
            {
                var invalid = cursor.Generation != durableGeneration || cursor.Offset < durableOffsetFloor;
                if (!invalid && hasDurableGeneration)
                {
                    var tailOffset = await _journal.GetTailOffsetAsync(tenantId, ct).ConfigureAwait(false);
                    invalid = cursor.Offset > tailOffset;
                }

                if (invalid)
                {
                    throw new InvalidDataException(
                        $"Projection cursor for tenant '{tenantId}' does not match durable projection generation {durableGeneration}; an explicit projection rebuild is required.");
                }
            }

            var cachedCursor = new CachedProjectionCursor(CloneCursor(cursor), DateTime.UtcNow, dirty: false);
            _cursorCache.TryAdd(tenantId, cachedCursor);
            return CloneCursor(cachedCursor.Cursor);
        }

        private async Task<long> LoadCursorAsync(string tenantId, CancellationToken ct)
        {
            var cursor = await LoadCursorStateAsync(tenantId, ct).ConfigureAwait(false);
            return cursor.Offset;
        }

        private Task SaveCursorAsync(string tenantId, long offset, CancellationToken ct)
        {
            return PersistCursorStateAsync(tenantId, new ProjectionCursor { Offset = offset }, ct);
        }

        private async Task QueueCursorStateAsync(string tenantId, ProjectionCursor cursor, CancellationToken ct)
        {
            CacheCursorState(tenantId, cursor, markPersisted: false);
            await FlushDirtyCursorStateIfNeededAsync(tenantId, force: false, ct).ConfigureAwait(false);
        }

        private async Task FlushDirtyCursorStatesAsync(bool force, CancellationToken ct)
        {
            foreach (var tenantId in _cursorCache.Keys)
            {
                ct.ThrowIfCancellationRequested();
                var projectionLock = GetTenantProjectionLock(tenantId);
                await projectionLock.WaitAsync(ct).ConfigureAwait(false);
                try
                {
                    await FlushDirtyCursorStateIfNeededAsync(tenantId, force, ct).ConfigureAwait(false);
                }
                finally
                {
                    projectionLock.Release();
                }
            }
        }

        private async Task FlushDirtyCursorStateIfNeededAsync(string tenantId, bool force, CancellationToken ct)
        {
            if (!_cursorCache.TryGetValue(tenantId, out var cached) || !cached.Dirty)
                return;

            if (!force && DateTime.UtcNow - cached.LastPersistedAtUtc < CursorPersistenceDebounce)
                return;

            if (_projectionStore is MetadataRepositoryQueueProjectionStore store)
            {
                var durable = store.Repository.ReadProjectionGeneration(tenantId);
                var durableGeneration = durable?.Generation ?? 0L;
                var durableOffsetFloor = durable?.CursorOffset ?? 0L;
                if (cached.Cursor.Generation != durableGeneration || cached.Cursor.Offset < durableOffsetFloor)
                {
                    throw new InvalidDataException(
                        $"Refusing to persist stale projection cursor for tenant '{tenantId}' at generation {cached.Cursor.Generation}; durable generation is {durableGeneration} and an explicit projection rebuild is required.");
                }
            }

            await PersistCursorStateAsync(tenantId, cached.Cursor, ct).ConfigureAwait(false);
        }

        private async Task PersistCursorStateAsync(string tenantId, ProjectionCursor cursor, CancellationToken ct)
        {
            var path = GetCursorPath(tenantId);
            var directory = _fileSystem.Path.GetDirectoryName(path);
            if (directory is string cursorDirectory && cursorDirectory.Length > 0)
            {
                if (!_fileSystem.Directory.Exists(cursorDirectory))
                    _fileSystem.Directory.CreateDirectory(cursorDirectory);
            }

            var tempPath = path + ".tmp";
            using (var stream = _fileSystem.File.Open(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                await JsonSerializer.SerializeAsync(stream, cursor, JsonOptions, ct).ConfigureAwait(false);
                await DurableFileWrite.FlushToDiskAsync(stream, ct).ConfigureAwait(false);
            }

            await ReplaceFileAtomicallyAsync(tempPath, path, ct).ConfigureAwait(false);
            CacheCursorState(tenantId, cursor, markPersisted: true);
        }

        private SemaphoreSlim GetTenantProjectionLock(string tenantId)
        {
            return _tenantProjectionLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
        }

        private SemaphoreSlim GetTenantMaintenanceLock(string tenantId)
        {
            return _tenantMaintenanceLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
        }

        private string GetCursorPath(string tenantId)
        {
            return _fileSystem.Path.Combine(_options.QueueDirectory, tenantId, "projector.cursor.json");
        }

        private string GetJournalStatePath(string tenantId)
        {
            return _fileSystem.Path.Combine(_options.QueueDirectory, tenantId, "queue.state.json");
        }

        private string GetSnapshotPath(string tenantId)
        {
            return _fileSystem.Path.Combine(_options.QueueDirectory, tenantId, "projection.snapshot.json");
        }

        private async Task<JournalStateView?> LoadJournalStateViewAsync(string tenantId, CancellationToken ct)
        {
            var path = GetJournalStatePath(tenantId);
            if (!_fileSystem.File.Exists(path))
                return null;

            try
            {
                using (var stream = _fileSystem.File.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
                {
                    return await JsonSerializer.DeserializeAsync<JournalStateView>(stream, JsonOptions, ct).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is IOException || ex is JsonException || ex is UnauthorizedAccessException)
            {
                _logger.LogWarning(ex, "Failed to load queue journal state view for tenant {TenantId}", tenantId);
                return null;
            }
        }

        private static string NormalizeDirectoryPath(string? directoryPath)
        {
            return DirectoryPathNormalizer.Normalize(directoryPath);
        }

        private async Task<bool> ShouldCompactTenantAsync(string tenantId, long cursorOffset, CancellationToken ct)
        {
            if (IsSnapshotBlockShadowEnabled())
                return false;

            var tailOffset = await _journal.GetTailOffsetAsync(tenantId, ct).ConfigureAwait(false);
            var baseOffset = await _journal.GetBaseOffsetAsync(tenantId, ct).ConfigureAwait(false);
            return tailOffset >= cursorOffset
                && cursorOffset >= baseOffset
                && (cursorOffset - baseOffset) >= _options.MinBytesBeforeCompaction;
        }

        private async Task<bool> ShouldSaveAutomaticSnapshotAsync(string tenantId, long cursorOffset, CancellationToken ct)
        {
            if (!_options.EnableAutomaticSnapshots)
                return false;

            cursorOffset = await NormalizeCursorOffsetAsync(tenantId, cursorOffset, ct).ConfigureAwait(false);
            var snapshot = await LoadSnapshotSummaryAsync(tenantId, ct).ConfigureAwait(false);
            if (snapshot == null)
                return true;

            if (cursorOffset < snapshot.CursorOffset)
                return true;

            if (cursorOffset == snapshot.CursorOffset)
                return false;

            var advancedBytes = cursorOffset - snapshot.CursorOffset;
            if (advancedBytes >= _options.MinBytesBeforeAutomaticSnapshot)
                return true;

            if (_options.AutomaticSnapshotInterval == TimeSpan.Zero)
                return true;

            return DateTime.UtcNow - snapshot.CreatedAtUtc >= _options.AutomaticSnapshotInterval;
        }

        private async Task<QueueProjectionTenantState> BuildTenantStateAsync(string tenantId, CancellationToken ct)
        {
            var cursor = await GetEffectiveCursorStateAsync(tenantId, ct).ConfigureAwait(false);
            return await BuildTenantStateAsync(tenantId, cursor, ct).ConfigureAwait(false);
        }

        private async Task<QueueProjectionTenantState> BuildTenantStateAsync(string tenantId, long cursorOffset, CancellationToken ct)
        {
            var cursor = await GetEffectiveCursorStateAsync(tenantId, ct).ConfigureAwait(false);
            cursor.Offset = await NormalizeCursorOffsetAsync(tenantId, cursorOffset, ct).ConfigureAwait(false);
            return await BuildTenantStateAsync(tenantId, cursor, ct).ConfigureAwait(false);
        }

        private async Task<QueueProjectionTenantState> BuildTenantStateAsync(string tenantId, ProjectionCursor cursor, CancellationToken ct)
        {
            cursor.Offset = await NormalizeCursorOffsetAsync(tenantId, cursor.Offset, ct).ConfigureAwait(false);
            var journalSizeBytes = await _journal.GetTailOffsetAsync(tenantId, ct).ConfigureAwait(false);
            var snapshot = await LoadSnapshotSummaryAsync(tenantId, ct).ConfigureAwait(false);
            var journalState = await LoadJournalStateViewAsync(tenantId, ct).ConfigureAwait(false);
            return new QueueProjectionTenantState
            {
                TenantId = tenantId,
                CursorOffset = cursor.Offset,
                JournalSizeBytes = journalSizeBytes,
                LagBytes = Math.Max(0, journalSizeBytes - cursor.Offset),
                HasSnapshot = snapshot != null,
                SnapshotCreatedAtUtc = snapshot?.CreatedAtUtc,
                SnapshotCursorOffset = snapshot?.CursorOffset ?? 0,
                SnapshotFileCount = snapshot?.FileCount ?? 0,
                LastProjectedSequenceNumber = cursor.LastSequenceNumber,
                GapDetected = cursor.GapDetected,
                LastGapDetectedAtUtc = cursor.LastGapDetectedAtUtc,
                GapExpectedSequenceNumber = cursor.GapExpectedSequenceNumber,
                GapObservedSequenceNumber = cursor.GapObservedSequenceNumber,
                JournalFormat = journalState?.Format?.ToString(),
                JournalCorruptTailDetected = journalState?.CorruptTailDetected ?? false,
                LastJournalCorruptTailDetectedAtUtc = journalState?.LastCorruptTailDetectedAtUtc,
                LastJournalCorruptTailOffset = journalState?.LastCorruptTailOffset,
                JournalAutoRepairCount = journalState?.AutoRepairCount ?? 0,
            };
        }

        private async Task<ProjectionCursor> GetEffectiveCursorStateAsync(string tenantId, CancellationToken ct)
        {
            var projectionLock = GetTenantProjectionLock(tenantId);
            await projectionLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await EnsureProjectionCompletionLockedAsync(tenantId, ct).ConfigureAwait(false);
                var cursor = await LoadCursorStateAsync(tenantId, ct).ConfigureAwait(false);
                cursor.Offset = await NormalizeCursorOffsetAsync(tenantId, cursor.Offset, ct).ConfigureAwait(false);
                return cursor;
            }
            finally
            {
                projectionLock.Release();
            }
        }

        private async Task<long> GetEffectiveCursorOffsetAsync(string tenantId, CancellationToken ct)
        {
            var cursorOffset = await LoadCursorAsync(tenantId, ct).ConfigureAwait(false);
            return await NormalizeCursorOffsetAsync(tenantId, cursorOffset, ct).ConfigureAwait(false);
        }

        private async Task<long> NormalizeCursorOffsetAsync(string tenantId, long cursorOffset, CancellationToken ct)
        {
            var baseOffset = await _journal.GetBaseOffsetAsync(tenantId, ct).ConfigureAwait(false);
            return cursorOffset < baseOffset ? baseOffset : cursorOffset;
        }

        private async Task<ProjectionSnapshotCapture> CaptureProjectionSnapshotAsync(string tenantId, long cursorOffset, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();

            if (_projectionStore is MetadataRepositoryQueueProjectionStore)
            {
                // Built-in snapshots are streamed later from a pinned repository read transaction,
                // opened under the projection lock after the deferred cursor check.
                return new ProjectionSnapshotCapture(tenantId, cursorOffset, Array.Empty<FileMetadata>());
            }

            // Deliberately materialized for the fallback branch: a projection snapshot must describe a
            // single consistent instant. Streaming it page by page would let a concurrent write land
            // between pages and produce a snapshot that never existed. IProjectionSnapshotSource is the
            // atomic path for custom stores that offer a snapshot primitive.
            IReadOnlyList<FileMetadata> metadata = _projectionStore is IProjectionSnapshotSource snapshotSource
                ? snapshotSource.CaptureProjectedFilesSnapshot(tenantId)
                : (await _projectionStore.GetProjectedFilesAsync(tenantId, ct).ConfigureAwait(false)).ToArray();

            return new ProjectionSnapshotCapture(tenantId, cursorOffset, metadata);
        }

        private async Task ExecuteProjectionMaintenanceAsync(ProjectionMaintenanceWork maintenanceWork, CancellationToken ct)
        {
            var tenantId = maintenanceWork.SnapshotCapture.TenantId;
            var maintenanceLock = GetTenantMaintenanceLock(tenantId);
            await maintenanceLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await ExecuteProjectionMaintenanceCoreAsync(maintenanceWork, ct).ConfigureAwait(false);
            }
            finally
            {
                maintenanceLock.Release();
            }
        }

        private async Task ExecuteProjectionMaintenanceCoreAsync(ProjectionMaintenanceWork maintenanceWork, CancellationToken ct)
        {
            var snapshotCapture = maintenanceWork.SnapshotCapture;
            var tenantId = snapshotCapture.TenantId;
            MetadataRepository.ProjectionSnapshotRows? snapshotRows = null;
            var projectionLock = GetTenantProjectionLock(tenantId);
            await projectionLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await EnsureProjectionCompletionLockedAsync(tenantId, ct).ConfigureAwait(false);
                var baseOffset = await _journal.GetBaseOffsetAsync(tenantId, ct).ConfigureAwait(false);
                if (snapshotCapture.CursorOffset < baseOffset)
                    return;

                var currentCursorOffset = await LoadCursorAsync(tenantId, ct).ConfigureAwait(false);
                if (currentCursorOffset < baseOffset)
                    currentCursorOffset = baseOffset;
                if (currentCursorOffset != snapshotCapture.CursorOffset)
                    return;

                snapshotRows = OpenBuiltInSnapshotRows(tenantId, ct);
            }
            catch
            {
                snapshotRows?.Dispose();
                throw;
            }
            finally
            {
                projectionLock.Release();
            }

            try
            {
                await PersistSnapshotAsync(snapshotCapture, snapshotRows, ct).ConfigureAwait(false);
            }
            finally
            {
                snapshotRows?.Dispose();
            }

            if (maintenanceWork.CompactAfterSnapshot && !IsSnapshotBlockShadowEnabled())
            {
                await _journal
                    .CompactAsync(tenantId, snapshotCapture.CursorOffset, ct)
                    .ConfigureAwait(false);
            }
        }

        private MetadataRepository.ProjectionSnapshotRows? OpenBuiltInSnapshotRows(string tenantId, CancellationToken ct)
        {
            return _projectionStore is MetadataRepositoryQueueProjectionStore store
                ? store.Repository.OpenProjectionSnapshot(tenantId, ct)
                : null;
        }

        private async Task PersistSnapshotAsync(
            ProjectionSnapshotCapture snapshotCapture,
            MetadataRepository.ProjectionSnapshotRows? pinnedRows,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();

            var tenantId = snapshotCapture.TenantId;
            var snapshotPath = GetSnapshotPath(tenantId);
            var snapshotDirectory = _fileSystem.Path.GetDirectoryName(snapshotPath);
            if (snapshotDirectory is string directory && directory.Length > 0 && !_fileSystem.Directory.Exists(directory))
                _fileSystem.Directory.CreateDirectory(directory);

            IEnumerable<FileMetadata> rows;
            if (pinnedRows != null)
                rows = pinnedRows.ReadRows(ct);
            else if (_projectionStore is MetadataRepositoryQueueProjectionStore)
                throw new InvalidOperationException(
                    $"Projection snapshot for tenant '{tenantId}' requires pinned metadata rows.");
            else
            {
                // Custom stores may expose shared hot instances and do not guarantee ordering.
                rows = snapshotCapture.Metadata
                    .OrderBy(item => item.CreatedAt)
                    .ThenBy(item => item.FileKey, StringComparer.Ordinal)
                    .Select(item => item.Clone());
            }

            var tempPath = snapshotPath + ".tmp";
            var createdAtUtc = DateTime.UtcNow;
            var fileCount = 0;
            byte[]? snapshotDigest = null;
            var baselineCounts = pinnedRows != null ? new SnapshotBaselineDirectoryCounts() : null;
            var shadowModeEnabled = IsSnapshotBlockShadowEnabled();
            var shadowCompress = shadowModeEnabled && GetSnapshotBlockShadowCompress();
            var shadowGeneration = shadowModeEnabled
                ? await ResolveSnapshotBlockGenerationAsync(tenantId, ct).ConfigureAwait(false)
                : 0L;
            string? shadowTempPath = null;
            try
            {
                using (var stream = _fileSystem.File.Open(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
                using (var hashingStream = pinnedRows != null ? new SnapshotHashingWriteStream(stream) : null)
                {
                    var targetStream = hashingStream?.Stream ?? stream;
                    using (var writer = new Utf8JsonWriter(targetStream, new JsonWriterOptions { Indented = JsonOptions.WriteIndented }))
                    {
                        writer.WriteStartObject();
                        writer.WriteString("tenantId", tenantId);
                        writer.WriteString("createdAtUtc", createdAtUtc);
                        writer.WriteNumber("cursorOffset", snapshotCapture.CursorOffset);
                        writer.WritePropertyName("files");
                        writer.WriteStartArray();
                        foreach (var row in rows)
                        {
                            ct.ThrowIfCancellationRequested();
                            var validatedRow = ValidateSnapshotRow(row, tenantId);
                            var rowBytesBefore = writer.BytesCommitted + writer.BytesPending;
                            JsonSerializer.Serialize(writer, validatedRow, JsonOptions);
                            var rowBytes = writer.BytesCommitted + writer.BytesPending - rowBytesBefore;
                            if (fileCount > 0)
                                rowBytes--;
                            if (rowBytes > ProjectionSnapshotReader.MaxRowBytes)
                            {
                                throw new InvalidDataException(
                                    $"Projection snapshot row '{validatedRow.FileKey}' for tenant '{tenantId}' exceeds the maximum row size of {ProjectionSnapshotReader.MaxRowBytes} bytes.");
                            }

                            if (baselineCounts != null && ActiveQuotaMetadata.CountsTowardActiveQuota(validatedRow))
                                baselineCounts.Add(validatedRow.DirectoryPath);

                            fileCount = checked(fileCount + 1);
                            if (writer.BytesPending >= SnapshotFlushThresholdBytes)
                                await writer.FlushAsync(ct).ConfigureAwait(false);
                        }

                        writer.WriteEndArray();
                        writer.WriteEndObject();
                        await writer.FlushAsync(ct).ConfigureAwait(false);
                    }

                    if (hashingStream != null)
                        snapshotDigest = hashingStream.CompleteHash();
                    await DurableFileWrite.FlushToDiskAsync(stream, ct).ConfigureAwait(false);
                }

                if (shadowModeEnabled)
                {
                    shadowTempPath = await PrepareSnapshotBlockShadowAsync(
                        tenantId,
                        tempPath,
                        shadowGeneration,
                        snapshotCapture.CursorOffset,
                        fileCount,
                        shadowCompress,
                        ct).ConfigureAwait(false);
                }

                var tempStamp = TryReadSnapshotFileStamp(tempPath);
                await ReplaceFileAtomicallyAsync(tempPath, snapshotPath, ct).ConfigureAwait(false);
                if (shadowTempPath != null)
                {
                    await ReplaceFileAtomicallyAsync(shadowTempPath, GetSnapshotBlockPath(tenantId), ct).ConfigureAwait(false);
                }

                if (pinnedRows != null && snapshotDigest != null)
                {
                    pinnedRows.TryRegisterBaseline(
                        snapshotDigest,
                        snapshotCapture.CursorOffset,
                        fileCount,
                        baselineCounts?.Counts);
                }
                var finalStamp = tempStamp.HasValue ? TryReadSnapshotFileStamp(snapshotPath) : null;
                if (tempStamp.HasValue
                    && finalStamp.HasValue
                    && finalStamp.Value.Length == tempStamp.Value.Length
                    && finalStamp.Value.LastWriteTimeUtc == tempStamp.Value.LastWriteTimeUtc)
                {
                    _snapshotSummaryCache[tenantId] = new CachedProjectionSnapshotSummary(
                        new ProjectionSnapshotSummary(
                            tenantId,
                            createdAtUtc,
                            snapshotCapture.CursorOffset,
                            fileCount),
                        finalStamp.Value.Length,
                        finalStamp.Value.LastWriteTimeUtc);
                }
                else
                {
                    _snapshotSummaryCache.TryRemove(tenantId, out _);
                }
            }
            catch
            {
                TryDeleteSnapshotTempFile(tempPath);
                if (shadowTempPath != null)
                    TryDeleteSnapshotTempFile(shadowTempPath);
                throw;
            }
        }

        private (long Length, DateTime LastWriteTimeUtc)? TryReadSnapshotFileStamp(string path)
        {
            try
            {
                var fileInfo = _fileSystem.FileInfo.New(path);
                if (!fileInfo.Exists)
                    return null;

                return (fileInfo.Length, fileInfo.LastWriteTimeUtc);
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
            {
                return null;
            }
        }

        private void TryDeleteSnapshotTempFile(string tempPath)
        {
            try
            {
                if (_fileSystem.File.Exists(tempPath))
                    _fileSystem.File.Delete(tempPath);
            }
            catch
            {
                // Never mask the original snapshot persistence failure with temp cleanup failure.
            }
        }

        private async Task<long?> TryRestoreSnapshotAsync(
            string tenantId,
            ProjectionSnapshot? snapshot,
            CancellationToken ct)
        {
            if (snapshot == null)
                return null;

            var projectionBatch = BeginProjectionBatch(tenantId);
            try
            {
                foreach (var file in snapshot.Files)
                {
                    ct.ThrowIfCancellationRequested();
                    await UpsertProjectedFileAsync(file, ct).ConfigureAwait(false);
                }

                if (projectionBatch != null)
                    await projectionBatch.FlushAsync(ct).ConfigureAwait(false);
            }
            finally
            {
                EndProjectionBatch(projectionBatch);
            }

            return snapshot.CursorOffset;
        }

        private async Task<ProjectionSnapshotSummary?> LoadSnapshotSummaryAsync(string tenantId, CancellationToken ct)
        {
            var snapshotPath = GetSnapshotPath(tenantId);
            if (!_fileSystem.File.Exists(snapshotPath))
            {
                _snapshotSummaryCache.TryRemove(tenantId, out _);
                return null;
            }

            try
            {
                var before = _fileSystem.FileInfo.New(snapshotPath);
                if (!before.Exists)
                {
                    _snapshotSummaryCache.TryRemove(tenantId, out _);
                    return null;
                }

                var length = before.Length;
                var lastWriteTimeUtc = before.LastWriteTimeUtc;
                if (_snapshotSummaryCache.TryGetValue(tenantId, out var cached)
                    && cached.Length == length
                    && cached.LastWriteTimeUtc == lastWriteTimeUtc)
                {
                    return cached.Summary;
                }

                ProjectionSnapshotSummary summary;
                using (var stream = _fileSystem.File.Open(snapshotPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
                {
                    summary = await ProjectionSnapshotReader.ReadAsync(stream, JsonOptions, null, ct).ConfigureAwait(false);
                }

                if (!string.Equals(summary.TenantId, tenantId, StringComparison.Ordinal))
                {
                    _snapshotSummaryCache.TryRemove(tenantId, out _);
                    return null;
                }

                var after = _fileSystem.FileInfo.New(snapshotPath);
                if (after.Exists && after.Length == length && after.LastWriteTimeUtc == lastWriteTimeUtc)
                    _snapshotSummaryCache[tenantId] = new CachedProjectionSnapshotSummary(summary, length, lastWriteTimeUtc);
                else
                    _snapshotSummaryCache.TryRemove(tenantId, out _);

                return summary;
            }
            catch (Exception ex) when (ex is IOException || ex is JsonException || ex is UnauthorizedAccessException)
            {
                _logger.LogWarning(ex, "Failed to load projection snapshot for tenant {TenantId}", tenantId);
                _snapshotSummaryCache.TryRemove(tenantId, out _);
                return null;
            }
        }

        private async Task ClearTenantProjectionAsync(string tenantId, bool hasRecoverySource, CancellationToken ct)
        {
            // Two phases on purpose. Rows must not be removed while the pager is still walking them:
            // the offset fallback used by custom stores would shift rows into offsets it already
            // covered and silently skip records. Collecting the keys first keeps the pager read-only
            // and holds only keys (instead of whole FileMetadata instances) in memory.
            var fileKeys = new List<string>();
            await foreach (var page in ProjectionPageScan
                .EnumerateAsync(_projectionStore, tenantId, ProjectionPageScan.DefaultPageSize, ct)
                .ConfigureAwait(false))
            {
                foreach (var metadata in page)
                    fileKeys.Add(metadata.FileKey);
            }

            if (!hasRecoverySource && fileKeys.Count > 0)
            {
                throw new InvalidOperationException(
                    $"Projection rebuild for tenant '{tenantId}' has no snapshot and no journal records; existing projection rows are preserved.");
            }

            var projectionBatch = BeginProjectionBatch(tenantId);
            try
            {
                foreach (var fileKey in fileKeys)
                {
                    ct.ThrowIfCancellationRequested();
                    await RemoveProjectedFileAsync(tenantId, fileKey, ct).ConfigureAwait(false);
                }

                if (projectionBatch != null)
                    await projectionBatch.FlushAsync(ct).ConfigureAwait(false);
            }
            finally
            {
                EndProjectionBatch(projectionBatch);
            }
        }

        private static void ValidateTenantId(string tenantId)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));
        }

        private async Task ResetQuotaProjectionAsync(string tenantId, CancellationToken ct)
        {
            if (_quotaMaintenanceStore == null)
                return;

            using (var rebuildHandle = await BeginQuotaReconciliationAsync(_quotaMaintenanceStore, tenantId, ct).ConfigureAwait(false))
            {
                var quotaRows = await _quotaMaintenanceStore.GetQuotaRowsAsync(tenantId, ct).ConfigureAwait(false);
                foreach (var quota in quotaRows)
                {
                    ct.ThrowIfCancellationRequested();

                    if (string.IsNullOrWhiteSpace(quota.DirectoryPath))
                        continue;

                    if (HasExplicitQuotaLimit(quota) || string.Equals(quota.DirectoryPath, tenantId, StringComparison.Ordinal))
                    {
                        await _quotaMaintenanceStore
                            .SetProjectedCountForRebuildAsync(tenantId, quota.DirectoryPath, 0, ct)
                            .ConfigureAwait(false);
                    }
                    else
                    {
                        await _quotaMaintenanceStore.RemoveQuotaAsync(tenantId, quota.DirectoryPath, ct).ConfigureAwait(false);
                    }
                }

                await _quotaMaintenanceStore
                    .SetProjectedCountForRebuildAsync(tenantId, tenantId, 0, ct)
                    .ConfigureAwait(false);
            }
        }

        private async Task ReconcileQuotaCountsAfterRebuildAsync(
            string tenantId,
            CancellationToken ct,
            IReadOnlyDictionary<string, int>? baselineCounts = null)
        {
            if (_quotaMaintenanceStore != null)
            {
                if (baselineCounts != null
                    && _projectionStore is MetadataRepositoryQueueProjectionStore
                    && _quotaMaintenanceStore is DirectoryQuotaRepositoryProjectionMaintenanceStore builtIn)
                {
                    await builtIn.ReconcileSnapshotCountsAsync(tenantId, baselineCounts, ct).ConfigureAwait(false);
                    return;
                }

                await ReconcileQuotaCountsCoreAsync(tenantId, ct).ConfigureAwait(false);
                return;
            }

            if (_storageCleanupService != null)
            {
                await _storageCleanupService.ReconcileQuotaCountsAsync(tenantId, ct).ConfigureAwait(false);
                return;
            }

            if (SupportsStagedRebuild)
                await ReconcileQuotaCountsWithManagersAsync(tenantId, ct).ConfigureAwait(false);
        }

        private async Task TryReconcileQuotaCountsAfterFailedRebuildAsync(string tenantId)
        {
            try
            {
                await ReconcileQuotaCountsAfterRebuildAsync(tenantId, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception reconcileEx)
            {
                _logger.LogWarning(
                    reconcileEx,
                    "Projection rebuild left tenant {TenantId} in a partial state and quota reconciliation fallback also failed",
                    tenantId);
            }
        }

        private async Task ReconcileQuotaCountsCoreAsync(string tenantId, CancellationToken ct)
        {
            if (_quotaMaintenanceStore == null)
                return;

            if (_projectionStore is MetadataRepositoryQueueProjectionStore store
                && _quotaMaintenanceStore is DirectoryQuotaRepositoryProjectionMaintenanceStore builtIn)
            {
                using var snapshot = store.Repository.OpenProjectionSnapshot(tenantId, ct);
                await builtIn
                    .ReconcileSnapshotCountsAsync(tenantId, snapshot.ReadActiveQuotaGroups(ct), ct)
                    .ConfigureAwait(false);
                return;
            }

            // Built-in stores read one consistent projection snapshot, disposed before the quota
            // rebuild lock is taken. Custom stores fall back to a paged scan that accumulates both
            // counts in one pass instead of materializing the tenant plus a LINQ GroupBy; that scan is
            // not atomic, which is acceptable here because the counts repair quota drift and are
            // already best-effort against concurrent adds and deletes.
            var expectedDirectoryCounts = new Dictionary<string, int>(StringComparer.Ordinal);
            var expectedTenantCount = await AccumulateActiveQuotaCountsAsync(
                tenantId,
                expectedDirectoryCounts,
                ct).ConfigureAwait(false);

            using (var rebuildHandle = await BeginQuotaReconciliationAsync(_quotaMaintenanceStore, tenantId, ct).ConfigureAwait(false))
            {
                var quotaRows = await _quotaMaintenanceStore.GetQuotaRowsAsync(tenantId, ct).ConfigureAwait(false);
                foreach (var quota in quotaRows)
                {
                    ct.ThrowIfCancellationRequested();

                    var directoryPath = quota.DirectoryPath;
                    if (string.IsNullOrWhiteSpace(directoryPath)
                        || string.Equals(directoryPath, tenantId, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    if (expectedDirectoryCounts.TryGetValue(directoryPath, out var expectedDirectoryCount))
                    {
                        expectedDirectoryCounts.Remove(directoryPath);
                        await _quotaMaintenanceStore.SetProjectedCountForRebuildAsync(
                            tenantId,
                            directoryPath,
                            expectedDirectoryCount,
                            ct).ConfigureAwait(false);
                        continue;
                    }

                    if (!HasExplicitQuotaLimit(quota))
                    {
                        await _quotaMaintenanceStore.RemoveQuotaAsync(tenantId, directoryPath, ct).ConfigureAwait(false);
                        continue;
                    }

                    await _quotaMaintenanceStore.SetProjectedCountForRebuildAsync(
                        tenantId,
                        directoryPath,
                        0,
                        ct).ConfigureAwait(false);
                }

                foreach (var directoryCount in expectedDirectoryCounts)
                {
                    ct.ThrowIfCancellationRequested();
                    await _quotaMaintenanceStore.SetProjectedCountForRebuildAsync(
                        tenantId,
                        directoryCount.Key,
                        directoryCount.Value,
                        ct).ConfigureAwait(false);
                }

                await _quotaMaintenanceStore
                    .SetProjectedCountForRebuildAsync(tenantId, tenantId, expectedTenantCount, ct)
                    .ConfigureAwait(false);
            }
        }

        private async Task ReconcileQuotaCountsWithManagersAsync(string tenantId, CancellationToken ct)
        {
            var tenantReconciliationManager = _tenantQuotaManager as ITenantQuotaReconciliationManager;
            var directoryReconciliationManager = _directoryQuotaManager as IDirectoryQuotaReconciliationManager;
            if (tenantReconciliationManager == null && directoryReconciliationManager == null)
                return;

            var expectedDirectoryCounts = new Dictionary<string, int>(StringComparer.Ordinal);
            var expectedTenantCount = await AccumulateActiveQuotaCountsAsync(
                tenantId,
                expectedDirectoryCounts,
                ct).ConfigureAwait(false);

            if (directoryReconciliationManager != null)
            {
                foreach (var directoryCount in expectedDirectoryCounts)
                {
                    ct.ThrowIfCancellationRequested();
                    await directoryReconciliationManager
                        .SetFileCountAsync(tenantId, directoryCount.Key, directoryCount.Value, ct)
                        .ConfigureAwait(false);
                }
            }

            if (tenantReconciliationManager != null)
            {
                await tenantReconciliationManager
                    .SetFileCountAsync(tenantId, expectedTenantCount, ct)
                    .ConfigureAwait(false);
            }
        }

        private async Task ConsumeRebuiltReservationsAsync(
            string tenantId,
            Dictionary<string, int> rebuiltReservationCounts)
        {
            if (_tenantQuotaManager is not TenantQuotaManager tenantQuotaManager)
                return;

            var directoryQuotaManager = _directoryQuotaManager as DirectoryQuotaManager;
            var tenantReservationCount = 0;
            foreach (var reservationCount in rebuiltReservationCounts)
            {
                if (reservationCount.Value <= 0)
                    continue;

                tenantReservationCount = checked(tenantReservationCount + reservationCount.Value);
                if (directoryQuotaManager != null)
                {
                    await directoryQuotaManager
                        .ConsumeRebuiltReservationsAsync(tenantId, reservationCount.Key, reservationCount.Value)
                        .ConfigureAwait(false);
                }
            }

            if (tenantReservationCount > 0)
            {
                await tenantQuotaManager
                    .ConsumeRebuiltReservationsAsync(tenantId, tenantReservationCount)
                    .ConfigureAwait(false);
            }
        }

        private async Task<int> AccumulateActiveQuotaCountsAsync(
            string tenantId,
            Dictionary<string, int> expectedDirectoryCounts,
            CancellationToken ct)
        {
            if (_projectionStore is MetadataRepositoryQueueProjectionStore store)
            {
                using var snapshot = store.Repository.OpenProjectionSnapshot(tenantId, ct);
                return snapshot.AccumulateActiveQuotas(expectedDirectoryCounts, ct);
            }

            var expectedTenantCount = 0;
            await foreach (var page in ProjectionPageScan
                .EnumerateAsync(_projectionStore, tenantId, ProjectionPageScan.DefaultPageSize, ct)
                .ConfigureAwait(false))
            {
                foreach (var metadata in page)
                {
                    if (!ActiveQuotaMetadata.CountsTowardActiveQuota(metadata))
                        continue;

                    expectedTenantCount++;

                    var directoryPath = NormalizeDirectoryPath(metadata.DirectoryPath);
                    expectedDirectoryCounts.TryGetValue(directoryPath, out var existingCount);
                    expectedDirectoryCounts[directoryPath] = existingCount + 1;
                }
            }

            return expectedTenantCount;
        }

        private static Task<IDatabaseRebuildLockHandle> BeginQuotaReconciliationAsync(
            IQuotaProjectionMaintenanceStore store,
            string tenantId,
            CancellationToken ct)
            => store is DirectoryQuotaRepositoryProjectionMaintenanceStore builtIn
                ? builtIn.BeginCountReconciliationAsync(tenantId, ct)
                : store.BeginDatabaseRebuildAsync(tenantId, ct);

        private static bool HasExplicitQuotaLimit(DirectoryQuota quota)
        {
            if (quota == null)
                throw new ArgumentNullException(nameof(quota));

            // Disabled rows with MaxCount == 0 are still configured quotas and must survive a
            // non-destructive reconciliation; only untouched enabled/unlimited rows are stale.
            return quota.MaxCount > 0 || !quota.Enabled;
        }

        private async Task ReplaceFileAtomicallyAsync(string tempPath, string destinationPath, CancellationToken ct)
        {
            // Readers may still hold the previous file with FileShare.Delete while the replace is
            // attempted; retry briefly instead of surfacing a transient IOException to the caller.
            const int maxAttempts = 5;
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    if (_fileSystem.File.Exists(destinationPath))
                        _fileSystem.File.Replace(tempPath, destinationPath, null);
                    else
                        _fileSystem.File.Move(tempPath, destinationPath);
                    return;
                }
                catch (IOException ex) when (attempt < maxAttempts)
                {
                    _logger.LogDebug(
                        ex,
                        "Retrying atomic replace of {DestinationPath} (attempt {Attempt}/{MaxAttempts})",
                        destinationPath,
                        attempt,
                        maxAttempts);
                    await Task.Delay(TimeSpan.FromMilliseconds(20 * attempt), ct).ConfigureAwait(false);
                }
            }
        }

        private bool ShouldConsumeBuiltInAcceptedReservation(FileMetadata existing)
        {
            return _tenantQuotaManager is TenantQuotaManager builtInTenantQuotaManager
                && QueueProjectionMetadataState.IsAcceptedProjectionPending(existing)
                && QueueProjectionMetadataState.HasReservationOwner(existing, builtInTenantQuotaManager.ReservationOwner);
        }

        private async Task<bool> ApplyAcceptedTenantProjectionAsync(string tenantId, bool consumeReservation, CancellationToken ct)
        {
            if (_currentProjectionBatch.Value is MetadataRepository.ProjectionRebuild)
                return false;

            if (_tenantQuotaManager is TenantQuotaManager builtInTenantQuotaManager)
            {
                return await builtInTenantQuotaManager
                    .ApplyAcceptedProjectionAsync(tenantId, consumeReservation, ct)
                    .ConfigureAwait(false);
            }

            if (_tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
            {
                return await tenantQuotaProjectionManager.ApplyAcceptedProjectionAsync(tenantId, ct).ConfigureAwait(false);
            }

            if (_tenantQuotaManager is ITenantQuotaCompensationManager tenantQuotaCompensationManager)
            {
                await tenantQuotaCompensationManager.CompensateIncrementFileCountAsync(tenantId, ct).ConfigureAwait(false);
                return false;
            }

            await _tenantQuotaManager.IncrementFileCountAsync(tenantId, ct).ConfigureAwait(false);
            return false;
        }

        private void CacheCursorState(string tenantId, ProjectionCursor cursor, bool markPersisted)
        {
            var timestampUtc = DateTime.UtcNow;
            _cursorCache.AddOrUpdate(
                tenantId,
                _ => new CachedProjectionCursor(
                    CloneCursor(cursor),
                    markPersisted ? timestampUtc : DateTime.MinValue,
                    dirty: !markPersisted),
                (_, existing) => new CachedProjectionCursor(
                    CloneCursor(cursor),
                    markPersisted ? timestampUtc : existing.LastPersistedAtUtc,
                    dirty: !markPersisted));
        }

        private static ProjectionCursor CloneCursor(ProjectionCursor cursor)
        {
            return new ProjectionCursor
            {
                Generation = cursor.Generation,
                Offset = cursor.Offset,
                LastSequenceNumber = cursor.LastSequenceNumber,
                GapDetected = cursor.GapDetected,
                LastGapDetectedAtUtc = cursor.LastGapDetectedAtUtc,
                GapExpectedSequenceNumber = cursor.GapExpectedSequenceNumber,
                GapObservedSequenceNumber = cursor.GapObservedSequenceNumber,
            };
        }

        private async Task<bool> ApplyAcceptedDirectoryProjectionAsync(string tenantId, string directoryPath, bool consumeReservation, CancellationToken ct)
        {
            if (_currentProjectionBatch.Value is MetadataRepository.ProjectionRebuild)
                return false;

            if (_directoryQuotaManager is DirectoryQuotaManager builtInDirectoryQuotaManager)
            {
                return await builtInDirectoryQuotaManager
                    .ApplyAcceptedProjectionAsync(tenantId, directoryPath, consumeReservation, ct)
                    .ConfigureAwait(false);
            }

            if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
            {
                return await directoryQuotaProjectionManager
                    .ApplyAcceptedProjectionAsync(tenantId, directoryPath, ct)
                    .ConfigureAwait(false);
            }

            if (_directoryQuotaManager is IDirectoryQuotaCompensationManager directoryQuotaCompensationManager)
            {
                await directoryQuotaCompensationManager.CompensateIncrementFileCountAsync(tenantId, directoryPath, ct).ConfigureAwait(false);
                return false;
            }

            await _directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, ct).ConfigureAwait(false);
            return false;
        }

        private async Task ApplyDeleteSucceededTenantProjectionAsync(string tenantId, CancellationToken ct)
        {
            if (_currentProjectionBatch.Value is MetadataRepository.ProjectionRebuild)
                return;

            if (_tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
            {
                await tenantQuotaProjectionManager.ApplyDeleteSucceededProjectionAsync(tenantId, ct).ConfigureAwait(false);
                return;
            }

            await _tenantQuotaManager.DecrementFileCountAsync(tenantId, ct).ConfigureAwait(false);
        }

        private async Task ApplyDeleteSucceededDirectoryProjectionAsync(string tenantId, string directoryPath, CancellationToken ct)
        {
            if (_currentProjectionBatch.Value is MetadataRepository.ProjectionRebuild)
                return;

            if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
            {
                await directoryQuotaProjectionManager
                    .ApplyDeleteSucceededProjectionAsync(tenantId, directoryPath, ct)
                    .ConfigureAwait(false);
                return;
            }

            await _directoryQuotaManager.DecrementFileCountAsync(tenantId, directoryPath, ct).ConfigureAwait(false);
        }

        private async Task RollbackDeleteSucceededTenantProjectionAsync(string tenantId)
        {
            if (_tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
            {
                await tenantQuotaProjectionManager.RollbackDeleteSucceededProjectionAsync(tenantId, default).ConfigureAwait(false);
                return;
            }

            if (_tenantQuotaManager is ITenantQuotaCompensationManager tenantQuotaCompensationManager)
            {
                await tenantQuotaCompensationManager.CompensateIncrementFileCountAsync(tenantId, default).ConfigureAwait(false);
                return;
            }

            await _tenantQuotaManager.IncrementFileCountAsync(tenantId, default).ConfigureAwait(false);
        }

        private async Task RollbackDeleteSucceededDirectoryProjectionAsync(string tenantId, string directoryPath)
        {
            if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
            {
                await directoryQuotaProjectionManager
                    .RollbackDeleteSucceededProjectionAsync(tenantId, directoryPath, default)
                    .ConfigureAwait(false);
                return;
            }

            if (_directoryQuotaManager is IDirectoryQuotaCompensationManager directoryQuotaCompensationManager)
            {
                await directoryQuotaCompensationManager.CompensateIncrementFileCountAsync(tenantId, directoryPath, default).ConfigureAwait(false);
                return;
            }

            await _directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, default).ConfigureAwait(false);
        }

        private async Task RollbackAcceptedProjectionAsync(
            string tenantId,
            string directoryPath,
            bool tenantProjectionApplied,
            bool tenantRestoreReservation,
            bool directoryProjectionApplied,
            bool directoryRestoreReservation)
        {
            if (_currentProjectionBatch.Value is MetadataRepository.ProjectionRebuild)
                return;

            if (directoryProjectionApplied)
            {
                if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
                {
                    try
                    {
                        await directoryQuotaProjectionManager
                            .RollbackAcceptedProjectionAsync(tenantId, directoryPath, directoryRestoreReservation, default)
                            .ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(
                            ex,
                            "Failed to rollback projected directory quota increment for tenant {TenantId}, directory {DirectoryPath}",
                            tenantId,
                            directoryPath);
                    }
                }
                else if (directoryRestoreReservation)
                {
                    try
                    {
                        await _directoryQuotaManager.DecrementFileCountAsync(tenantId, directoryPath, default).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(
                            ex,
                            "Failed to rollback projected directory quota increment for tenant {TenantId}, directory {DirectoryPath}",
                            tenantId,
                            directoryPath);
                    }
                }
            }

            if (tenantProjectionApplied)
            {
                if (_tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
                {
                    try
                    {
                        await tenantQuotaProjectionManager
                            .RollbackAcceptedProjectionAsync(tenantId, tenantRestoreReservation, default)
                            .ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(
                            ex,
                            "Failed to rollback projected tenant quota increment for tenant {TenantId}",
                            tenantId);
                    }
                }
                else if (tenantRestoreReservation)
                {
                    try
                    {
                        await _tenantQuotaManager.DecrementFileCountAsync(tenantId, default).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(
                            ex,
                            "Failed to rollback projected tenant quota increment for tenant {TenantId}",
                            tenantId);
                    }
                }
            }
        }

        private void RecordAcceptedProjectionApplied(
            string tenantId,
            string directoryPath,
            bool tenantReservationConsumed,
            bool directoryReservationConsumed)
        {
            _currentQuotaLedger.Value?.RecordAccepted(
                tenantId,
                directoryPath,
                tenantReservationConsumed,
                directoryReservationConsumed);
        }

        private void RecordDeleteSucceededProjectionApplied(string tenantId, string directoryPath)
        {
            _currentQuotaLedger.Value?.RecordDeleteSucceeded(tenantId, directoryPath);
        }

        /// <summary>
        /// Compensates the quota deltas that a rolled-back projection batch had already applied.
        /// Quota counters live outside the projection batch, so rolling back the staged metadata
        /// alone would leave the counters ahead of the durable metadata and let every retry of the
        /// batch apply the same deltas again.
        /// </summary>
        private async Task CompensateProjectionQuotaLedgerAsync(ProjectionQuotaLedger ledger)
        {
            var entries = ledger.Entries;
            for (var index = entries.Count - 1; index >= 0; index--)
            {
                var entry = entries[index];
                if (entry.Kind == ProjectionQuotaEntryKind.Accepted)
                {
                    await RollbackAcceptedProjectionAsync(
                        entry.TenantId,
                        entry.DirectoryPath,
                        true,
                        entry.TenantReservationConsumed,
                        true,
                        entry.DirectoryReservationConsumed).ConfigureAwait(false);
                    continue;
                }

                // DeadLettered also frees the quota slot, so its delta is undone the same way as
                // DeleteSucceeded.
                await RollbackDeleteSucceededProjectionAsync(
                    entry.TenantId,
                    entry.DirectoryPath,
                    tenantQuotaDecremented: true,
                    directoryQuotaDecremented: true).ConfigureAwait(false);
            }

            ledger.Clear();
        }

        private sealed class ProjectionCursor
        {
            public long Generation { get; set; }

            public long Offset { get; set; }

            public long LastSequenceNumber { get; set; }

            public bool GapDetected { get; set; }

            public DateTime? LastGapDetectedAtUtc { get; set; }

            public long? GapExpectedSequenceNumber { get; set; }

            public long? GapObservedSequenceNumber { get; set; }
        }

        private sealed class CachedProjectionCursor
        {
            public CachedProjectionCursor(ProjectionCursor cursor, DateTime lastPersistedAtUtc, bool dirty)
            {
                Cursor = cursor ?? throw new ArgumentNullException(nameof(cursor));
                LastPersistedAtUtc = lastPersistedAtUtc;
                Dirty = dirty;
            }

            public ProjectionCursor Cursor { get; }

            public DateTime LastPersistedAtUtc { get; }

            public bool Dirty { get; }
        }

        private sealed class CachedProjectionSnapshotSummary
        {
            public CachedProjectionSnapshotSummary(ProjectionSnapshotSummary summary, long length, DateTime lastWriteTimeUtc)
            {
                Summary = summary ?? throw new ArgumentNullException(nameof(summary));
                Length = length;
                LastWriteTimeUtc = lastWriteTimeUtc;
            }

            public ProjectionSnapshotSummary Summary { get; }

            public long Length { get; }

            public DateTime LastWriteTimeUtc { get; }
        }

        private sealed class ProjectionSnapshot
        {
            public string TenantId { get; set; } = string.Empty;

            public DateTime CreatedAtUtc { get; set; }

            [JsonRequired]
            public long CursorOffset { get; set; }

            [JsonRequired]
            public System.Collections.Generic.List<FileMetadata> Files { get; set; } = new System.Collections.Generic.List<FileMetadata>();
        }

        private sealed class JournalStateView
        {
            [JsonConverter(typeof(JsonStringEnumConverter))]
            public JournalFormat? Format { get; set; }

            public bool CorruptTailDetected { get; set; }

            public DateTime? LastCorruptTailDetectedAtUtc { get; set; }

            public long? LastCorruptTailOffset { get; set; }

            public int AutoRepairCount { get; set; }
        }

        private sealed class ProjectionCycleResult
        {
            public ProjectionCycleResult(
                long? advancedCursorOffset,
                ProjectionMaintenanceWork? maintenanceWork,
                bool hasBacklog,
                GapRecoveryRequest? gapRecovery)
            {
                AdvancedCursorOffset = advancedCursorOffset;
                MaintenanceWork = maintenanceWork;
                HasBacklog = hasBacklog;
                GapRecovery = gapRecovery;
            }

            public long? AdvancedCursorOffset { get; }

            public ProjectionMaintenanceWork? MaintenanceWork { get; }

            public bool HasBacklog { get; }

            public GapRecoveryRequest? GapRecovery { get; }
        }

        private sealed class TenantProjectionOutcome
        {
            public TenantProjectionOutcome(bool advanced, bool hasBacklog, bool failed)
            {
                Advanced = advanced;
                HasBacklog = hasBacklog;
                Failed = failed;
            }

            public bool Advanced { get; }

            public bool HasBacklog { get; }

            public bool Failed { get; }
        }

        private readonly struct GapRecoveryRequest
        {
            public GapRecoveryRequest(long expectedSequenceNumber, long observedSequenceNumber)
            {
                ExpectedSequenceNumber = expectedSequenceNumber;
                ObservedSequenceNumber = observedSequenceNumber;
            }

            public long ExpectedSequenceNumber { get; }

            public long ObservedSequenceNumber { get; }
        }

        private readonly struct ProjectionRecordFailureState
        {
            public ProjectionRecordFailureState(long offset, int attempts)
            {
                Offset = offset;
                Attempts = attempts;
            }

            public long Offset { get; }

            public int Attempts { get; }

            public ProjectionRecordFailureState WithAttempt(int attempts) => new ProjectionRecordFailureState(Offset, attempts);
        }

        private sealed class ProjectionQuotaLedger
        {
            private readonly List<ProjectionQuotaEntry> _entries = new();

            public IReadOnlyList<ProjectionQuotaEntry> Entries => _entries;

            public void RecordAccepted(
                string tenantId,
                string directoryPath,
                bool tenantReservationConsumed,
                bool directoryReservationConsumed)
            {
                _entries.Add(new ProjectionQuotaEntry(
                    tenantId,
                    directoryPath,
                    ProjectionQuotaEntryKind.Accepted,
                    tenantReservationConsumed,
                    directoryReservationConsumed));
            }

            public void RecordDeleteSucceeded(string tenantId, string directoryPath)
            {
                _entries.Add(new ProjectionQuotaEntry(
                    tenantId,
                    directoryPath,
                    ProjectionQuotaEntryKind.DeleteSucceeded,
                    tenantReservationConsumed: false,
                    directoryReservationConsumed: false));
            }

            public void Clear() => _entries.Clear();
        }

        private readonly struct ProjectionQuotaEntry
        {
            public ProjectionQuotaEntry(
                string tenantId,
                string directoryPath,
                ProjectionQuotaEntryKind kind,
                bool tenantReservationConsumed,
                bool directoryReservationConsumed)
            {
                TenantId = tenantId;
                DirectoryPath = directoryPath;
                Kind = kind;
                TenantReservationConsumed = tenantReservationConsumed;
                DirectoryReservationConsumed = directoryReservationConsumed;
            }

            public string TenantId { get; }

            public string DirectoryPath { get; }

            public ProjectionQuotaEntryKind Kind { get; }

            public bool TenantReservationConsumed { get; }

            public bool DirectoryReservationConsumed { get; }
        }

        private enum ProjectionQuotaEntryKind
        {
            Accepted,
            DeleteSucceeded,
        }

        private sealed class ProjectionDeadLetterEntry
        {
            public DateTime WrittenAtUtc { get; set; }

            public string TenantId { get; set; } = string.Empty;

            public long RecordOffset { get; set; }

            public long NextOffset { get; set; }

            public string EventType { get; set; } = string.Empty;

            public string? FileKey { get; set; }

            public string? Error { get; set; }

            public string? ExceptionType { get; set; }
        }

        private sealed class ProjectionMaintenanceWork
        {
            public ProjectionMaintenanceWork(ProjectionSnapshotCapture snapshotCapture, bool compactAfterSnapshot)
            {
                SnapshotCapture = snapshotCapture ?? throw new ArgumentNullException(nameof(snapshotCapture));
                CompactAfterSnapshot = compactAfterSnapshot;
            }

            public ProjectionSnapshotCapture SnapshotCapture { get; }

            public bool CompactAfterSnapshot { get; }
        }

        private sealed class ProjectionSnapshotCapture
        {
            public ProjectionSnapshotCapture(string tenantId, long cursorOffset, IReadOnlyList<FileMetadata> metadata)
            {
                TenantId = tenantId ?? throw new ArgumentNullException(nameof(tenantId));
                CursorOffset = cursorOffset;
                Metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
            }

            public string TenantId { get; }

            public long CursorOffset { get; }

            public IReadOnlyList<FileMetadata> Metadata { get; }
        }

        private sealed class DeferredProjectionException : IOException
        {
            public DeferredProjectionException(string tenantId, string fileKey, string physicalPath, string message)
                : base(message)
            {
                TenantId = tenantId;
                FileKey = fileKey;
                PhysicalPath = physicalPath;
            }

            public string TenantId { get; }

            public string FileKey { get; }

            public string PhysicalPath { get; }
        }

        private sealed class ProjectionRecoveryTenantContext : ITenantContext
        {
            public ProjectionRecoveryTenantContext(string tenantId)
            {
                TenantId = tenantId ?? throw new ArgumentNullException(nameof(tenantId));
            }

            public string TenantId { get; }

            public TenantStatus Status => TenantStatus.Enabled;
        }
    }
}
