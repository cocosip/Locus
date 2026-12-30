using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Exceptions;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// File scheduler that manages concurrent file processing with retry logic.
    /// Ensures that different threads receive different files.
    /// </summary>
    public class FileScheduler : IFileScheduler, IQueueEventManagedFileScheduler, IFileSchedulerLeaseTransitionHandler, IDisposable
    {
        private static readonly StringComparer PhysicalPathComparer =
            RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
                ? StringComparer.OrdinalIgnoreCase
                : StringComparer.Ordinal;
        private readonly IQueueProjectionStore _projectionStore;
        private readonly bool _usesDefaultProjectionStore;
        private readonly IFileSystem _fileSystem;
        private readonly ILogger<FileScheduler> _logger;
        private readonly FileRetryPolicy _retryPolicy;
        private readonly StorageVolumeRegistry? _volumeRegistry;
        private readonly ITenantQuotaManager? _tenantQuotaManager;
        private readonly IDirectoryQuotaManager? _directoryQuotaManager;
        private readonly IQueueEventJournal? _queueEventJournal;
        private readonly IQueueProjectionMaintenanceService? _projectionMaintenanceService;
        private readonly SemaphoreSlim[] _transitionGuardStripes;
        private const int TransitionGuardStripeCount = 256;
        private readonly IProcessingTimeoutRecoveryService? _processingTimeoutRecoveryService;
        private readonly TimeSpan? _processingTimeout;
        private readonly int _emptyQueueTimedOutReclaimBatchSize;
        private readonly int _backgroundTimedOutReclaimBatchSize;
        private readonly TimeSpan _timedOutReclaimCooldown;
        private readonly bool _enableBackgroundTimedOutReclaim;
        private readonly ConcurrentDictionary<string, long> _nextBackgroundTimedOutReclaimTicks;
        private readonly ConcurrentDictionary<string, byte> _scheduledBackgroundTimedOutReclaims;
        private readonly bool _allowLegacyNonJournalMode;
        private readonly int _maxOrphanMetadataScanPerRun;
        // Resume position of the budgeted orphaned-metadata scan, per tenant. A completed tenant is
        // removed so its next pass starts from the beginning again.
        private readonly ConcurrentDictionary<string, OrphanScanCursor> _orphanScanCursors =
            new ConcurrentDictionary<string, OrphanScanCursor>(StringComparer.Ordinal);
        private int _orphanScanTenantRotation;

        /// <summary>
        /// Default batch size used when reclaiming timed-out Processing files after an empty lease attempt.
        /// </summary>
        public const int DefaultEmptyQueueTimedOutReclaimBatchSize = 32;

        /// <summary>
        /// Default batch size used for low-frequency background reclaim while normal leasing succeeds.
        /// </summary>
        public const int DefaultBackgroundTimedOutReclaimBatchSize = 8;

        /// <summary>
        /// Default cooldown between background timed-out reclaim attempts for the same tenant.
        /// </summary>
        public static readonly TimeSpan DefaultTimedOutReclaimCooldown = TimeSpan.FromSeconds(30);

        /// <summary>
        /// Default maximum number of metadata records the orphaned-metadata scan inspects per run.
        /// Zero means unlimited, which preserves the pre-2.2.1 unbounded behaviour.
        /// </summary>
        public const int DefaultMaxOrphanMetadataScanPerRun = 200_000;

        /// <summary>
        /// Number of metadata records the orphaned-metadata scan reads per page.
        /// </summary>
        /// <remarks>
        /// The scan saves its resume cursor once per completed page, so the per-run budget is
        /// rounded up to a whole number of pages. A budget smaller than one page would otherwise
        /// stop mid-page forever: the cursor would never advance and the tail of the table would
        /// never be reconciled.
        /// </remarks>
        internal const int OrphanScanPageSize = 500;

        /// <summary>
        /// Initializes a new instance of the <see cref="FileScheduler"/> class.
        /// </summary>
        public FileScheduler(
            IQueueProjectionStore projectionStore,
            IFileSystem fileSystem,
            ILogger<FileScheduler> logger,
            FileRetryPolicy? retryPolicy = null,
            StorageVolumeRegistry? volumeRegistry = null,
            ITenantQuotaManager? tenantQuotaManager = null,
            IDirectoryQuotaManager? directoryQuotaManager = null,
            IQueueEventJournal? queueEventJournal = null,
            bool allowLegacyNonJournalMode = false,
            IProcessingTimeoutRecoveryService? processingTimeoutRecoveryService = null,
            TimeSpan? processingTimeout = null,
            int emptyQueueTimedOutReclaimBatchSize = DefaultEmptyQueueTimedOutReclaimBatchSize,
            int backgroundTimedOutReclaimBatchSize = DefaultBackgroundTimedOutReclaimBatchSize,
            TimeSpan? timedOutReclaimCooldown = null,
            bool enableBackgroundTimedOutReclaim = true,
            IQueueProjectionMaintenanceService? projectionMaintenanceService = null,
            int maxOrphanMetadataScanPerRun = DefaultMaxOrphanMetadataScanPerRun)
        {
            _projectionStore = projectionStore ?? throw new ArgumentNullException(nameof(projectionStore));
            _usesDefaultProjectionStore = projectionStore is MetadataRepositoryQueueProjectionStore;
            _fileSystem = fileSystem ?? throw new ArgumentNullException(nameof(fileSystem));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _retryPolicy = retryPolicy ?? new FileRetryPolicy();
            _volumeRegistry = volumeRegistry;
            _tenantQuotaManager = tenantQuotaManager;
            _directoryQuotaManager = directoryQuotaManager;
            _queueEventJournal = queueEventJournal;
            _projectionMaintenanceService = projectionMaintenanceService;
            _allowLegacyNonJournalMode = allowLegacyNonJournalMode;
            _transitionGuardStripes = Enumerable.Range(0, TransitionGuardStripeCount)
                .Select(_ => new SemaphoreSlim(1, 1))
                .ToArray();
            _processingTimeoutRecoveryService = processingTimeoutRecoveryService;
            _processingTimeout = processingTimeout;
            _emptyQueueTimedOutReclaimBatchSize = Math.Max(0, emptyQueueTimedOutReclaimBatchSize);
            _backgroundTimedOutReclaimBatchSize = Math.Max(0, backgroundTimedOutReclaimBatchSize);
            _timedOutReclaimCooldown = timedOutReclaimCooldown ?? DefaultTimedOutReclaimCooldown;
            _enableBackgroundTimedOutReclaim = enableBackgroundTimedOutReclaim;
            _nextBackgroundTimedOutReclaimTicks = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);
            _scheduledBackgroundTimedOutReclaims = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
            if (maxOrphanMetadataScanPerRun < 0)
            {
                // Zero is the documented "unlimited" sentinel, so a negative value must not be
                // clamped to it: that would silently disable the bound instead of surfacing the
                // misconfiguration. Fail fast so it is caught at startup rather than in production.
                throw new ArgumentOutOfRangeException(
                    nameof(maxOrphanMetadataScanPerRun),
                    maxOrphanMetadataScanPerRun,
                    "MaxOrphanMetadataScanPerRun cannot be negative. Use 0 for unlimited.");
            }

            _maxOrphanMetadataScanPerRun = RoundUpToWholePages(maxOrphanMetadataScanPerRun);
            ValidateLegacyNonJournalMode();
            ValidateTimedOutReclaimOptions();
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="FileScheduler"/> class.
        /// </summary>
        public FileScheduler(
            MetadataRepository repository,
            IFileSystem fileSystem,
            ILogger<FileScheduler> logger,
            FileRetryPolicy? retryPolicy = null,
            StorageVolumeRegistry? volumeRegistry = null,
            ITenantQuotaManager? tenantQuotaManager = null,
            IDirectoryQuotaManager? directoryQuotaManager = null,
            IQueueEventJournal? queueEventJournal = null,
            IQueueProjectionStore? projectionStore = null,
            bool allowLegacyNonJournalMode = false,
            IProcessingTimeoutRecoveryService? processingTimeoutRecoveryService = null,
            TimeSpan? processingTimeout = null,
            int emptyQueueTimedOutReclaimBatchSize = DefaultEmptyQueueTimedOutReclaimBatchSize,
            int backgroundTimedOutReclaimBatchSize = DefaultBackgroundTimedOutReclaimBatchSize,
            TimeSpan? timedOutReclaimCooldown = null,
            bool enableBackgroundTimedOutReclaim = true,
            IQueueProjectionMaintenanceService? projectionMaintenanceService = null,
            int maxOrphanMetadataScanPerRun = DefaultMaxOrphanMetadataScanPerRun)
            : this(
                projectionStore ?? new MetadataRepositoryQueueProjectionStore(repository ?? throw new ArgumentNullException(nameof(repository))),
                fileSystem,
                logger,
                retryPolicy,
                volumeRegistry,
                tenantQuotaManager,
                directoryQuotaManager,
                queueEventJournal,
                allowLegacyNonJournalMode,
                processingTimeoutRecoveryService ?? CreateDefaultProcessingTimeoutRecoveryService(repository, queueEventJournal, processingTimeout),
                processingTimeout,
                emptyQueueTimedOutReclaimBatchSize,
                backgroundTimedOutReclaimBatchSize,
                timedOutReclaimCooldown,
                enableBackgroundTimedOutReclaim,
                projectionMaintenanceService,
                maxOrphanMetadataScanPerRun)
        {
        }

        /// <inheritdoc/>
        public bool HandlesQueueJournal => _queueEventJournal != null;

        private void ValidateLegacyNonJournalMode()
        {
            if (_queueEventJournal != null)
                return;

            if (!_allowLegacyNonJournalMode)
            {
                throw new InvalidOperationException(
                    "FileScheduler requires IQueueEventJournal unless legacy non-journal mode is explicitly allowed.");
            }

            _logger.LogWarning(
                "FileScheduler is running without IQueueEventJournal. This legacy non-journal mode should only be used for explicit compatibility or tests.");
        }

        private void ValidateTimedOutReclaimOptions()
        {
            if (_processingTimeout.HasValue && _processingTimeout.Value <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(_processingTimeout),
                    "Processing timeout must be greater than zero when timed-out reclaim is enabled.");
            }

            if (_timedOutReclaimCooldown < TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(_timedOutReclaimCooldown),
                    "Timed-out reclaim cooldown must be zero or greater.");
            }
        }

        /// <inheritdoc/>
        public async Task<FileLocation?> GetNextFileForProcessingAsync(ITenantContext tenant, CancellationToken ct = default)
        {
            if (tenant == null)
                throw new ArgumentNullException(nameof(tenant));

            var metadata = await LeaseNextPendingFileWithRecoveryAsync(tenant.TenantId, ct).ConfigureAwait(false);

            if (metadata == null)
                return null;

            if (_queueEventJournal != null)
            {
                try
                {
                    await _queueEventJournal.AppendAsync(QueueEventRecordFactory.CreateProcessingStarted(metadata), ct).ConfigureAwait(false);
                }
                catch
                {
                    await TryRollbackLeasedFilesAsync(new[] { metadata }).ConfigureAwait(false);
                    throw;
                }
            }

            // NOTE: File.Exists is intentionally omitted from this hot path.
            // The recovery service (RecoverOrphanedFilesAsync) periodically rebuilds metadata
            // for any orphaned physical files, so the in-memory cache stays consistent.
            // Doing a syscall on every allocation would add latency proportional to inode
            // lookup cost (significant on network volumes) and is not necessary at runtime.
            TryScheduleBackgroundTimedOutReclaim(tenant.TenantId);
            return MapToFileLocation(metadata);
        }

        /// <inheritdoc/>
        public async Task<IEnumerable<FileLocation>> GetNextBatchForProcessingAsync(
            ITenantContext tenant,
            int batchSize,
            CancellationToken ct = default)
        {
            if (tenant == null)
                throw new ArgumentNullException(nameof(tenant));

            if (batchSize <= 0)
                throw new ArgumentException("Batch size must be greater than zero", nameof(batchSize));

            var metadataList = (await LeaseNextPendingBatchWithRecoveryAsync(tenant.TenantId, batchSize, ct).ConfigureAwait(false)).ToList();

            if (_queueEventJournal != null && metadataList.Count > 0)
            {
                try
                {
                    await _queueEventJournal.AppendBatchAsync(
                        metadataList.Select(QueueEventRecordFactory.CreateProcessingStarted).ToArray(),
                        ct).ConfigureAwait(false);
                }
                catch
                {
                    await TryRollbackLeasedFilesAsync(
                        metadataList).ConfigureAwait(false);
                    throw;
                }
            }

            // NOTE: File.Exists is intentionally omitted - same rationale as GetNextFileForProcessingAsync.
            var locations = metadataList.Select(MapToFileLocation).ToList();

            if (locations.Count == 0)
                _logger.LogDebug("No pending files available for tenant: {TenantId}", tenant.TenantId);
            else
                TryScheduleBackgroundTimedOutReclaim(tenant.TenantId);

            return locations;
        }

        /// <inheritdoc/>
        public async Task MarkAsProcessingAsync(string tenantId, string fileKey, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            const int maxAttempts = 3;
            for (var attempt = 0; attempt < maxAttempts; attempt++)
            {
                var updated = await _projectionStore.TryMarkProjectedPendingFileAsProcessingAsync(
                    tenantId,
                    fileKey,
                    DateTime.UtcNow,
                    ct).ConfigureAwait(false);
                if (updated != null)
                {
                    _logger.LogDebug("Marked file as processing: {FileKey}", fileKey);
                    return;
                }
            }

            var latest = await _projectionStore.GetProjectedFileAsync(tenantId, fileKey, ct).ConfigureAwait(false);
            if (latest == null)
                throw new System.IO.FileNotFoundException($"File not found: {fileKey}");

            if (latest.Status == FileProcessingStatus.Processing)
                throw new FileAlreadyProcessingException($"File is already being processed: {fileKey}");

            if (latest.Status == FileProcessingStatus.Pending
                && latest.AvailableForProcessingAt.HasValue
                && latest.AvailableForProcessingAt.Value > DateTime.UtcNow)
            {
                throw new InvalidOperationException(
                    $"File {fileKey} is not available for processing until {latest.AvailableForProcessingAt.Value:O}.");
            }

            throw new InvalidOperationException(
                $"File {fileKey} changed state concurrently and is now {latest.Status}.");
        }

        /// <inheritdoc/>
        public async Task MarkAsCompletedAsync(FileProcessingLease lease, CancellationToken ct = default)
        {
            await CompleteLeaseCoreAsync(lease, null, ct).ConfigureAwait(false);
        }

        /// <inheritdoc/>
        public async Task MarkAsFailedAsync(FileProcessingLease lease, string errorMessage, CancellationToken ct = default)
        {
            await FailLeaseCoreAsync(lease, errorMessage, ct).ConfigureAwait(false);
        }

        bool IFileSchedulerLeaseTransitionHandler.UsesDefaultProjectionStore => _usesDefaultProjectionStore;

        IQueueProjectionStore IFileSchedulerLeaseTransitionHandler.ProjectionStore => _projectionStore;

        IQueueEventJournal? IFileSchedulerLeaseTransitionHandler.QueueEventJournal => _queueEventJournal;

        Task<FileMetadata?> IFileSchedulerLeaseTransitionHandler.CompleteLeaseAsync(
            FileProcessingLease lease,
            IQueueProjectionWriteStore? releasedLeaseWriteStore,
            CancellationToken ct)
        {
            return CompleteLeaseCoreAsync(lease, releasedLeaseWriteStore, ct);
        }

        Task IFileSchedulerLeaseTransitionHandler.FailLeaseAsync(
            FileProcessingLease lease,
            string errorMessage,
            CancellationToken ct)
        {
            return FailLeaseCoreAsync(lease, errorMessage, ct);
        }

        internal async Task<FileMetadata?> CompleteLeaseCoreAsync(
            FileProcessingLease lease,
            IQueueProjectionWriteStore? releasedLeaseWriteStore,
            CancellationToken ct)
        {
            FileLeaseTransitions.ValidateLease(lease);

            var transitionGuard = GetTransitionGuard(lease.FileKey);
            await transitionGuard.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (_queueEventJournal != null)
                {
                    var current = await _projectionStore.GetProjectedFileAsync(lease.TenantId, lease.FileKey, ct).ConfigureAwait(false);
                    if (current == null)
                        return null;

                    if (QueueEventRecordFactory.IsCompletionCommittedStatus(current.Status))
                        return null;

                    if (FileLeaseTransitions.IsSameLeaseAlreadyReleased(current, lease.ProcessingStartTimeUtc))
                    {
                        var releasedCompletedAtUtc = DateTime.UtcNow;
                        var completed = FileLeaseTransitions.CreateCompletedMetadata(
                            current,
                            lease.ProcessingStartTimeUtc,
                            releasedCompletedAtUtc);
                        await PersistReleasedLeaseCompletionAsync(
                            current,
                            completed,
                            lease.ProcessingStartTimeUtc,
                            releasedLeaseWriteStore,
                            ct).ConfigureAwait(false);
                        _logger.LogDebug("Marked released file as completed: {FileKey}", lease.FileKey);
                        return completed;
                    }

                    if (!FileLeaseTransitions.MatchesProcessingLease(current, lease))
                    {
                        throw FileLeaseTransitions.CreateLeaseMismatchException(
                            lease.FileKey,
                            lease.ProcessingStartTimeUtc,
                            current);
                    }

                    var eventCompletedAtUtc = DateTime.UtcNow;
                    await _queueEventJournal.AppendBatchAsync(
                        new[]
                        {
                            QueueEventRecordFactory.CreateProcessingCompleted(current, lease.ProcessingStartTimeUtc, eventCompletedAtUtc),
                            QueueEventRecordFactory.CreateDeleteRequested(current, eventCompletedAtUtc),
                        },
                        ct).ConfigureAwait(false);

                    var completedAtUtc = DateTime.UtcNow;
                    var updated = await TryUpdateProjectedCompletedAsync(lease, completedAtUtc, ct).ConfigureAwait(false);
                    if (updated != null)
                    {
                        _logger.LogDebug("Marked file as completed: {FileKey}", lease.FileKey);
                        return updated;
                    }

                    var metadata = await _projectionStore.GetProjectedFileAsync(lease.TenantId, lease.FileKey, ct).ConfigureAwait(false);
                    if (metadata != null && QueueEventRecordFactory.IsCompletionCommittedStatus(metadata.Status))
                        return null;

                    throw FileLeaseTransitions.CreateLeaseMismatchException(
                        lease.FileKey,
                        lease.ProcessingStartTimeUtc,
                        metadata);
                }

                var legacyCompletedAtUtc = DateTime.UtcNow;
                var legacyUpdated = await TryUpdateProjectedCompletedAsync(lease, legacyCompletedAtUtc, ct).ConfigureAwait(false);
                if (legacyUpdated != null)
                {
                    _logger.LogDebug("Marked file as completed: {FileKey}", lease.FileKey);
                    return legacyUpdated;
                }

                var legacyMetadata = await _projectionStore.GetProjectedFileAsync(lease.TenantId, lease.FileKey, ct).ConfigureAwait(false);
                if (legacyMetadata == null)
                {
                    throw FileLeaseTransitions.CreateLeaseMismatchException(
                        lease.FileKey,
                        lease.ProcessingStartTimeUtc,
                        null);
                }

                if (QueueEventRecordFactory.IsCompletionCommittedStatus(legacyMetadata.Status))
                    return null;

                if (FileLeaseTransitions.IsSameLeaseAlreadyReleased(legacyMetadata, lease.ProcessingStartTimeUtc))
                {
                    var releasedCompletedAtUtc = DateTime.UtcNow;
                    var completed = FileLeaseTransitions.CreateCompletedMetadata(
                        legacyMetadata,
                        lease.ProcessingStartTimeUtc,
                        releasedCompletedAtUtc);
                    await PersistReleasedLeaseCompletionAsync(
                        legacyMetadata,
                        completed,
                        lease.ProcessingStartTimeUtc,
                        releasedLeaseWriteStore,
                        ct).ConfigureAwait(false);
                    _logger.LogDebug("Marked released file as completed: {FileKey}", lease.FileKey);
                    return completed;
                }

                throw FileLeaseTransitions.CreateLeaseMismatchException(
                    lease.FileKey,
                    lease.ProcessingStartTimeUtc,
                    legacyMetadata);
            }
            finally
            {
                transitionGuard.Release();
            }
        }

        internal async Task FailLeaseCoreAsync(
            FileProcessingLease lease,
            string errorMessage,
            CancellationToken ct)
        {
            FileLeaseTransitions.ValidateLease(lease);

            var transitionGuard = GetTransitionGuard(lease.FileKey);
            await transitionGuard.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (_queueEventJournal != null)
                {
                    var current = await _projectionStore.GetProjectedFileAsync(lease.TenantId, lease.FileKey, ct).ConfigureAwait(false);
                    if (current == null)
                    {
                        throw FileLeaseTransitions.CreateLeaseMismatchException(
                            lease.FileKey,
                            lease.ProcessingStartTimeUtc,
                            null);
                    }

                    if (FileLeaseTransitions.IsSameLeaseAlreadyFailed(current, lease.ProcessingStartTimeUtc))
                        return;

                    if (QueueEventRecordFactory.IsCompletionCommittedStatus(current.Status))
                    {
                        if (FileLeaseTransitions.IsSameLeaseAlreadyCompleted(current, lease.ProcessingStartTimeUtc))
                            return;

                        throw FileLeaseTransitions.CreateLeaseMismatchException(
                            lease.FileKey,
                            lease.ProcessingStartTimeUtc,
                            current);
                    }

                    if (!FileLeaseTransitions.MatchesProcessingLease(current, lease))
                    {
                        throw FileLeaseTransitions.CreateLeaseMismatchException(
                            lease.FileKey,
                            lease.ProcessingStartTimeUtc,
                            current);
                    }

                    var projected = FileLeaseTransitions.CreateFailedMetadata(
                        current,
                        errorMessage,
                        lease.ProcessingStartTimeUtc,
                        _retryPolicy,
                        DateTime.UtcNow);
                    await _queueEventJournal.AppendAsync(
                        QueueEventRecordFactory.CreateProcessingFailed(projected, errorMessage, lease.ProcessingStartTimeUtc),
                        ct).ConfigureAwait(false);
                }

                var updated = await _projectionStore.TryUpdateProjectedProcessingFileAsync(
                    lease.TenantId,
                    lease.FileKey,
                    lease.ProcessingStartTimeUtc,
                    current =>
                    {
                        FileLeaseTransitions.ApplyFailedTransition(
                            current,
                            errorMessage,
                            lease.ProcessingStartTimeUtc,
                            _retryPolicy,
                            DateTime.UtcNow);
                        return current;
                    },
                    ct).ConfigureAwait(false);
                var metadata = updated == null
                    ? await _projectionStore.GetProjectedFileAsync(lease.TenantId, lease.FileKey, ct).ConfigureAwait(false)
                    : null;
                if (metadata != null && FileLeaseTransitions.IsSameLeaseAlreadyFailed(metadata, lease.ProcessingStartTimeUtc))
                    return;

                if (metadata != null
                    && QueueEventRecordFactory.IsCompletionCommittedStatus(metadata.Status)
                    && FileLeaseTransitions.IsSameLeaseAlreadyCompleted(metadata, lease.ProcessingStartTimeUtc))
                {
                    return;
                }

                if (updated == null)
                {
                    throw FileLeaseTransitions.CreateLeaseMismatchException(
                        lease.FileKey,
                        lease.ProcessingStartTimeUtc,
                        metadata);
                }

                if (updated.Status == FileProcessingStatus.PermanentlyFailed)
                {
                    _logger.LogError("File permanently failed after {RetryCount} retries: {FileKey}, Error: {Error}",
                        updated.RetryCount, lease.FileKey, errorMessage);
                }
                else
                {
                    var delay = updated.AvailableForProcessingAt!.Value - DateTime.UtcNow;
                    _logger.LogInformation("File marked as failed (retry {RetryCount}/{MaxRetries}), will retry after {Delay}: {FileKey}, Error: {Error}",
                        updated.RetryCount, _retryPolicy.MaxRetryCount, delay, lease.FileKey, errorMessage);
                }
            }
            finally
            {
                transitionGuard.Release();
            }
        }

        private Task<FileMetadata?> TryUpdateProjectedCompletedAsync(
            FileProcessingLease lease,
            DateTime completedAtUtc,
            CancellationToken ct)
        {
            return _projectionStore.TryUpdateProjectedProcessingFileAsync(
                lease.TenantId,
                lease.FileKey,
                lease.ProcessingStartTimeUtc,
                current =>
                {
                    FileLeaseTransitions.ApplyCompletedTransition(
                        current,
                        lease.ProcessingStartTimeUtc,
                        completedAtUtc);
                    return current;
                },
                ct);
        }

        private async Task PersistReleasedLeaseCompletionAsync(
            FileMetadata original,
            FileMetadata completed,
            DateTime processingStartTimeUtc,
            IQueueProjectionWriteStore? releasedLeaseWriteStore,
            CancellationToken ct)
        {
            if (releasedLeaseWriteStore != null)
                await releasedLeaseWriteStore.QueueProjectedFileAsync(completed, ct).ConfigureAwait(false);
            else
                await _projectionStore.UpsertProjectedFileAsync(completed, ct).ConfigureAwait(false);

            if (_queueEventJournal == null)
                return;

            var completedAtUtc = completed.CompletedAt ?? DateTime.UtcNow;
            try
            {
                await _queueEventJournal.AppendBatchAsync(
                    new[]
                    {
                        QueueEventRecordFactory.CreateProcessingCompleted(completed, processingStartTimeUtc, completedAtUtc),
                        QueueEventRecordFactory.CreateDeleteRequested(completed, completedAtUtc),
                    },
                    ct).ConfigureAwait(false);
            }
            catch
            {
                try
                {
                    if (releasedLeaseWriteStore != null)
                        await releasedLeaseWriteStore.QueueProjectedFileAsync(original.Clone(), default).ConfigureAwait(false);
                    else
                        await _projectionStore.UpsertProjectedFileAsync(original.Clone(), default).ConfigureAwait(false);
                }
                catch (Exception rollbackEx)
                {
                    _logger.LogError(
                        rollbackEx,
                        "Failed to restore projected metadata after queue journal append failure: Tenant={TenantId}, FileKey={FileKey}",
                        original.TenantId,
                        original.FileKey);
                    throw new InvalidOperationException(
                        $"Failed to restore projected metadata after queue journal append failure for file {original.FileKey}.",
                        rollbackEx);
                }

                throw;
            }
        }

        /// <inheritdoc/>
        public async Task ResetProcessingStatusAsync(string tenantId, string fileKey, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            const int maxAttempts = 3;
            for (var attempt = 0; attempt < maxAttempts; attempt++)
            {
                var updated = await _projectionStore.TryResetProjectedFileToPendingAsync(tenantId, fileKey, ct).ConfigureAwait(false);
                if (updated == null)
                    continue;

                if (updated.Status == FileProcessingStatus.Processing)
                    throw new FileAlreadyProcessingException($"File is already being processed: {fileKey}");

                _logger.LogInformation("Reset processing status for file: {FileKey}", fileKey);
                return;
            }

            var latest = await _projectionStore.GetProjectedFileAsync(tenantId, fileKey, ct).ConfigureAwait(false);
            if (latest == null)
            {
                _logger.LogWarning("Attempted to reset non-existent file: {FileKey}", fileKey);
                return;
            }

            if (latest.Status == FileProcessingStatus.Processing)
                throw new FileAlreadyProcessingException($"File is already being processed: {fileKey}");

            throw new InvalidOperationException(
                $"File {fileKey} changed state concurrently and is now {latest.Status}.");
        }

        /// <inheritdoc/>
        public async Task<FileProcessingStatus> GetFileStatusAsync(string tenantId, string fileKey, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            var metadata = await _projectionStore.GetProjectedFileAsync(tenantId, fileKey, ct).ConfigureAwait(false);

            if (metadata == null)
            {
                throw new System.IO.FileNotFoundException($"File not found: {fileKey}");
            }

            return metadata.Status;
        }

        private SemaphoreSlim GetTransitionGuard(string fileKey)
        {
            var hash = StringComparer.Ordinal.GetHashCode(fileKey) & int.MaxValue;
            return _transitionGuardStripes[hash % _transitionGuardStripes.Length];
        }

        private async Task<FileMetadata?> LeaseNextPendingFileWithRecoveryAsync(string tenantId, CancellationToken ct)
        {
            var metadata = await _projectionStore.LeaseNextPendingFileAsync(tenantId, ct).ConfigureAwait(false);
            if (metadata != null)
                return metadata;

            await TryRecoverTimedOutFilesImmediatelyAsync(tenantId, ct).ConfigureAwait(false);
            return await _projectionStore.LeaseNextPendingFileAsync(tenantId, ct).ConfigureAwait(false);
        }

        private async Task<IReadOnlyList<FileMetadata>> LeaseNextPendingBatchWithRecoveryAsync(
            string tenantId,
            int batchSize,
            CancellationToken ct)
        {
            var metadataList = await _projectionStore.LeaseNextPendingBatchAsync(tenantId, batchSize, ct).ConfigureAwait(false);
            if (metadataList.Count > 0)
                return metadataList;

            await TryRecoverTimedOutFilesImmediatelyAsync(tenantId, ct).ConfigureAwait(false);
            return await _projectionStore.LeaseNextPendingBatchAsync(tenantId, batchSize, ct).ConfigureAwait(false);
        }

        private async Task TryRecoverTimedOutFilesImmediatelyAsync(string tenantId, CancellationToken ct)
        {
            if (_processingTimeoutRecoveryService == null
                || !_processingTimeout.HasValue
                || _emptyQueueTimedOutReclaimBatchSize <= 0)
            {
                return;
            }

            var nowUtc = DateTime.UtcNow;
            NoteTimedOutReclaimAttempt(tenantId, nowUtc);
            await _processingTimeoutRecoveryService.RecoverTimedOutFilesAsync(
                tenantId,
                _emptyQueueTimedOutReclaimBatchSize,
                nowUtc,
                _processingTimeout.Value,
                ct).ConfigureAwait(false);
        }

        private void TryScheduleBackgroundTimedOutReclaim(string tenantId)
        {
            if (!_enableBackgroundTimedOutReclaim
                || _processingTimeoutRecoveryService == null
                || !_processingTimeout.HasValue
                || _backgroundTimedOutReclaimBatchSize <= 0)
            {
                return;
            }

            var nowUtc = DateTime.UtcNow;
            if (!TryReserveBackgroundTimedOutReclaim(tenantId, nowUtc))
                return;

            if (!_scheduledBackgroundTimedOutReclaims.TryAdd(tenantId, 0))
                return;

            _ = ExecuteBackgroundTimedOutReclaimAsync(tenantId);
        }

        private async Task ExecuteBackgroundTimedOutReclaimAsync(string tenantId)
        {
            try
            {
                await _processingTimeoutRecoveryService!.RecoverTimedOutFilesAsync(
                    tenantId,
                    _backgroundTimedOutReclaimBatchSize,
                    DateTime.UtcNow,
                    _processingTimeout!.Value,
                    CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "Background timed-out Processing reclaim failed for tenant {TenantId}",
                    tenantId);
            }
            finally
            {
                _scheduledBackgroundTimedOutReclaims.TryRemove(tenantId, out _);
            }
        }

        private bool TryReserveBackgroundTimedOutReclaim(string tenantId, DateTime nowUtc)
        {
            var nextAllowedTicks = unchecked(nowUtc.Add(_timedOutReclaimCooldown).Ticks + 1);
            var nowTicks = nowUtc.Ticks;

            while (true)
            {
                if (!_nextBackgroundTimedOutReclaimTicks.TryGetValue(tenantId, out var current))
                {
                    if (_nextBackgroundTimedOutReclaimTicks.TryAdd(tenantId, nextAllowedTicks))
                        return true;

                    continue;
                }

                if (current > nowTicks)
                    return false;

                if (_nextBackgroundTimedOutReclaimTicks.TryUpdate(tenantId, nextAllowedTicks, current))
                    return true;
            }
        }

        private void NoteTimedOutReclaimAttempt(string tenantId, DateTime nowUtc)
        {
            var nextAllowedTicks = unchecked(nowUtc.Add(_timedOutReclaimCooldown).Ticks + 1);
            _nextBackgroundTimedOutReclaimTicks.AddOrUpdate(tenantId, nextAllowedTicks, (_, __) => nextAllowedTicks);
        }

        private async Task TryRollbackLeasedFilesAsync(IEnumerable<FileMetadata> leasedFiles)
        {
            foreach (var leasedFile in leasedFiles
                .Where(file => file.ProcessingStartTime.HasValue)
                .GroupBy(file => file.FileKey, StringComparer.Ordinal)
                .Select(group => group.First()))
            {
                try
                {
                    await _projectionStore.TryUpdateProjectedProcessingFileAsync(
                        leasedFile.TenantId,
                        leasedFile.FileKey,
                        leasedFile.ProcessingStartTime!.Value,
                        current =>
                        {
                            current.Status = FileProcessingStatus.Pending;
                            current.ProcessingStartTime = null;
                            current.AvailableForProcessingAt = null;
                            return current;
                        },
                        CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Failed to rollback leased file after queue journal append failure: Tenant={TenantId}, FileKey={FileKey}",
                        leasedFile.TenantId,
                        leasedFile.FileKey);
                }
            }
        }

        private static int RoundUpToWholePages(int budget)
        {
            if (budget <= 0)
                return budget;

            var remainder = budget % OrphanScanPageSize;
            if (remainder == 0)
                return budget;

            var rounded = budget - remainder + OrphanScanPageSize;
            // Guard the addition above; a budget near int.MaxValue keeps its own bound instead.
            return rounded < budget ? budget : rounded;
        }

        /// <inheritdoc/>
        public async Task<int> CleanupOrphanedMetadataAsync(CancellationToken ct = default)
        {
            const int pageSize = OrphanScanPageSize;
            var removedCount = 0;
            var scannedCount = 0;
            var budgetReached = false;
            var useKeysetPaging = _projectionStore is IQueueProjectionKeysetStore;
            var tenantIds = (await _projectionStore.GetProjectedTenantIdsAsync(ct).ConfigureAwait(false)).ToList();
            if (tenantIds.Count == 0)
                return 0;

            // Drop cursors for tenants that no longer exist, so a tenant that disappears mid-scan
            // does not leak its resume position for the lifetime of the process.
            if (_orphanScanCursors.Count > 0)
            {
                var liveTenants = new HashSet<string>(tenantIds, StringComparer.Ordinal);
                foreach (var key in _orphanScanCursors.Keys)
                {
                    if (!liveTenants.Contains(key))
                        _orphanScanCursors.TryRemove(key, out _);
                }
            }

            // Process one tenant at a time to avoid allocating a single list of all files
            // across every tenant (O(total_files) memory spike -> O(max_tenant_files) peak).
            // Use all projected tenant IDs, not only hot in-memory tenants, so cold SQLite-only
            // tenants also have stale metadata reconciled before they are leased again.
            //
            // The scan is budgeted (MaxOrphanMetadataScanPerRun), so a run can stop part-way. Each
            // tenant therefore keeps its own resume cursor and the tenant order rotates between runs;
            // without both, a run that always starts at the first tenant would re-read the same head
            // of the table forever and the tail would never be reconciled.
            //
            // The budget is only checked between pages, never inside one. The cursor is a page
            // boundary, so stopping mid-page would leave it unchanged and the next run would re-read
            // the same rows forever. The constructor rounds the budget up to a whole number of pages
            // so this can never make a run unbounded in practice.
            // Rotation is folded modulo the tenant count up front so the (rotation + offset) sum below
            // cannot overflow, and the uint cast keeps a wrapped counter from turning negative.
            var rotation = (int)((uint)Interlocked.Increment(ref _orphanScanTenantRotation) % (uint)tenantIds.Count);
            for (var tenantOffset = 0; tenantOffset < tenantIds.Count; tenantOffset++)
            {
                ct.ThrowIfCancellationRequested();

                if (_maxOrphanMetadataScanPerRun > 0 && scannedCount >= _maxOrphanMetadataScanPerRun)
                {
                    budgetReached = true;
                    break;
                }

                var tenantIndex = (rotation + tenantOffset) % tenantIds.Count;
                var tenantId = tenantIds[tenantIndex];
                var resume = _orphanScanCursors.TryGetValue(tenantId, out var saved) ? saved : null;
                var skip = resume?.Skip ?? 0;
                var afterCreatedAt = resume?.CreatedAt;
                var afterFileKey = resume?.FileKey;
                var physicalPathExistsCache = new Dictionary<string, bool>(PhysicalPathComparer);
                var pendingAcceptedProjectionsReplayed = false;
                var tenantExhausted = false;

                while (true)
                {
                    if (_maxOrphanMetadataScanPerRun > 0 && scannedCount >= _maxOrphanMetadataScanPerRun)
                    {
                        budgetReached = true;
                        break;
                    }

                    var (page, nextCreatedAt, nextFileKey) = await GetOrphanScanPageAsync(
                        tenantId,
                        skip,
                        afterCreatedAt,
                        afterFileKey,
                        pageSize,
                        ct).ConfigureAwait(false);
                    if (page.Count == 0)
                    {
                        // Whole tenant reconciled: the next run starts it from the beginning again.
                        tenantExhausted = true;
                        break;
                    }

                    var removedFromPage = 0;

                    foreach (var candidateMetadata in page)
                    {
                        scannedCount++;
                        var metadata = candidateMetadata;

                        if (string.IsNullOrWhiteSpace(metadata.PhysicalPath))
                            continue;

                        var (shouldContinue, physicalFileMissing) = await TryConfirmPhysicalFileMissingAsync(
                            metadata,
                            physicalPathExistsCache,
                            ct).ConfigureAwait(false);
                        if (!shouldContinue)
                            continue;

                        if (physicalFileMissing)
                        {
                            var builtInTenantQuotaManager = _tenantQuotaManager as TenantQuotaManager;
                            if (builtInTenantQuotaManager != null
                                && builtInTenantQuotaManager.IsAcceptedProjectionInFlight(metadata.TenantId, metadata.FileKey))
                            {
                                _logger.LogDebug(
                                    "Skipping orphaned metadata cleanup because Accepted projection is still in flight. Tenant={TenantId}, FileKey={FileKey}",
                                    metadata.TenantId,
                                    metadata.FileKey);
                                continue;
                            }

                            var acceptedProjectionPending = QueueProjectionMetadataState.IsAcceptedProjectionPending(metadata);
                            if (acceptedProjectionPending && _projectionMaintenanceService != null)
                            {
                                // Settle queued events before removing the row. Cleanup must observe
                                // the applied Accepted projection instead of racing the projection
                                // worker, otherwise the reservation can be counted twice.
                                if (!pendingAcceptedProjectionsReplayed)
                                {
                                    await _projectionMaintenanceService
                                        .ReplayTenantAsync(metadata.TenantId, CancellationToken.None)
                                        .ConfigureAwait(false);
                                    pendingAcceptedProjectionsReplayed = true;
                                }

                                var refreshedMetadata = await _projectionStore
                                    .GetProjectedFileAsync(metadata.TenantId, metadata.FileKey, default)
                                    .ConfigureAwait(false);
                                if (refreshedMetadata == null)
                                    continue;

                                metadata = refreshedMetadata;
                                acceptedProjectionPending = QueueProjectionMetadataState.IsAcceptedProjectionPending(metadata);
                            }

                            if (metadata.Status == FileProcessingStatus.DeleteSucceeded)
                            {
                                _logger.LogDebug(
                                    "Finalizing delete-succeeded metadata for missing file: {FileKey}, Path: {PhysicalPath}",
                                    metadata.FileKey,
                                    metadata.PhysicalPath);
                            }
                            else
                            {
                                _logger.LogInformation("Removing orphaned metadata for missing file: {FileKey}, Path: {PhysicalPath}",
                                    metadata.FileKey, metadata.PhysicalPath);
                            }

                            var normalizedDirectoryPath = DirectoryPathNormalizer.Normalize(metadata.DirectoryPath);
                            var quotaApplied = false;
                            (bool TenantReservationConsumed, bool DirectoryReservationConsumed) quotaSettlement = default;

                            // Use default for the full cleanup sequence once a candidate orphan has
                            // been selected; otherwise a mid-flight cancellation could leave cleanup
                            // work half-applied.
                            if (ShouldApplyOrphanedMetadataDeleteProjection(metadata))
                            {
                                quotaSettlement = await ApplyOrphanedMetadataDeleteQuotaAsync(
                                    metadata.TenantId,
                                    metadata.FileKey,
                                    normalizedDirectoryPath,
                                    metadata).ConfigureAwait(false);
                                quotaApplied = true;
                            }

                            bool removed;
                            try
                            {
                                removed = await _projectionStore.RemoveProjectedFileAsync(
                                    metadata.TenantId,
                                    metadata.FileKey,
                                    default).ConfigureAwait(false);
                            }
                            catch
                            {
                                if (quotaApplied)
                                {
                                    await RollbackOrphanedMetadataDeleteQuotaAsync(
                                        metadata.TenantId,
                                        metadata.FileKey,
                                        normalizedDirectoryPath,
                                        true,
                                        true,
                                        acceptedProjectionPending,
                                        acceptedProjectionPending,
                                        quotaSettlement.TenantReservationConsumed,
                                        quotaSettlement.DirectoryReservationConsumed).ConfigureAwait(false);
                                }

                                throw;
                            }

                            if (!removed)
                            {
                                if (quotaApplied)
                                {
                                    await RollbackOrphanedMetadataDeleteQuotaAsync(
                                        metadata.TenantId,
                                        metadata.FileKey,
                                        normalizedDirectoryPath,
                                        true,
                                        true,
                                        acceptedProjectionPending,
                                        acceptedProjectionPending,
                                        quotaSettlement.TenantReservationConsumed,
                                        quotaSettlement.DirectoryReservationConsumed).ConfigureAwait(false);
                                }

                                _logger.LogDebug(
                                    "Skipped orphaned metadata cleanup for {FileKey} because the metadata row changed concurrently",
                                    metadata.FileKey);
                                continue;
                            }

                            removedCount++;
                            removedFromPage++;
                        }
                    }

                    // Advance after the whole page was processed. Pages are always processed
                    // completely, so the saved cursor always moves forward.
                    if (useKeysetPaging)
                    {
                        afterCreatedAt = nextCreatedAt;
                        afterFileKey = nextFileKey;
                    }
                    else if (removedFromPage == 0)
                    {
                        // Offset paging must not advance past rows it deleted: removals shift the
                        // remaining rows down into positions this page already covered.
                        skip += page.Count;
                    }

                    if (page.Count < pageSize)
                    {
                        // Partial page means the tenant is exhausted; start it over next run.
                        tenantExhausted = true;
                        break;
                    }

                    ct.ThrowIfCancellationRequested();

                    // Budget is enforced only at page boundaries, which is what keeps the cursor
                    // moving. Checked after the advance above so progress is always persisted.
                    if (_maxOrphanMetadataScanPerRun > 0 && scannedCount >= _maxOrphanMetadataScanPerRun)
                    {
                        budgetReached = true;
                        break;
                    }
                }

                if (budgetReached)
                {
                    if (tenantExhausted)
                        _orphanScanCursors.TryRemove(tenantId, out _);
                    else
                        _orphanScanCursors[tenantId] = new OrphanScanCursor(afterCreatedAt, afterFileKey, skip);

                    break;
                }

                if (tenantExhausted)
                    _orphanScanCursors.TryRemove(tenantId, out _);
            }

            if (removedCount > 0)
            {
                _logger.LogInformation("Cleaned up {Count} orphaned metadata records", removedCount);
            }

            if (budgetReached)
            {
                _logger.LogInformation(
                    "Orphaned metadata scan stopped after reaching MaxOrphanMetadataScanPerRun={Budget}; remaining records will be scanned on the next cleanup cycle",
                    _maxOrphanMetadataScanPerRun);
            }

            return removedCount;
        }

        private static bool ShouldApplyOrphanedMetadataDeleteProjection(FileMetadata metadata)
        {
            if (ActiveQuotaMetadata.CountsTowardActiveQuota(metadata))
                return true;

            return metadata.Status == FileProcessingStatus.DeleteSucceeded;
        }

        /// <summary>
        /// Saved resume position of the budgeted orphaned-metadata scan for one tenant.
        /// </summary>
        /// <remarks>
        /// Both cursor shapes are kept because a custom <see cref="IQueueProjectionStore"/> that does
        /// not implement keyset paging must still be able to resume mid-tenant.
        /// </remarks>
        private sealed class OrphanScanCursor
        {
            public OrphanScanCursor(string? createdAt, string? fileKey, int skip)
            {
                CreatedAt = createdAt;
                FileKey = fileKey;
                Skip = skip;
            }

            /// <summary>Gets the raw <c>created_at</c> to resume after, for keyset paging.</summary>
            public string? CreatedAt { get; }

            /// <summary>Gets the raw <c>file_key</c> to resume after, for keyset paging.</summary>
            public string? FileKey { get; }

            /// <summary>Gets the offset to resume at, for offset paging.</summary>
            public int Skip { get; }
        }

        /// <summary>
        /// Reads one page of the tenant's metadata in <c>created_at, file_key</c> order, preferring
        /// keyset pagination and falling back to offset paging for custom projection stores.
        /// </summary>
        /// <returns>
        /// The page, plus the cursor for the next call. The cursor is only meaningful for keyset
        /// paging and is <c>null</c> on the offset fallback.
        /// </returns>
        private async Task<(IReadOnlyList<FileMetadata> Page, string? NextCreatedAt, string? NextFileKey)> GetOrphanScanPageAsync(
            string tenantId,
            int skip,
            string? afterCreatedAt,
            string? afterFileKey,
            int pageSize,
            CancellationToken ct)
        {
            if (_projectionStore is IQueueProjectionKeysetStore keysetStore)
            {
                var keysetPage = await keysetStore.GetProjectedFilesAfterKeyAsync(
                    tenantId,
                    afterCreatedAt,
                    afterFileKey,
                    pageSize,
                    ct).ConfigureAwait(false);

                return (keysetPage.Files, keysetPage.NextCreatedAt, keysetPage.NextFileKey);
            }

            var page = await _projectionStore
                .GetProjectedFilesAsync(tenantId, skip, pageSize, ct)
                .ConfigureAwait(false);

            return (page, null, null);
        }

        private async Task<(bool TenantReservationConsumed, bool DirectoryReservationConsumed)> ApplyOrphanedMetadataDeleteQuotaAsync(
            string tenantId,
            string fileKey,
            string normalizedDirectoryPath,
            FileMetadata metadata)
        {
            var acceptedProjectionPending = QueueProjectionMetadataState.IsAcceptedProjectionPending(metadata);
            var builtInTenantQuotaManager = _tenantQuotaManager as TenantQuotaManager;
            var consumeReservation = acceptedProjectionPending
                && builtInTenantQuotaManager != null
                && QueueProjectionMetadataState.HasReservationOwner(metadata, builtInTenantQuotaManager.ReservationOwner);
            var tenantReservationConsumed = false;
            var directoryReservationConsumed = false;
            var tenantAcceptedApplied = false;
            var directoryAcceptedApplied = false;
            var tenantDeleteApplied = false;

            try
            {
                if (acceptedProjectionPending)
                {
                    // The Accepted queue event has not been projected yet, so this orphan still
                    // holds a quota reservation instead of a projected count. Apply the accepted
                    // projection first; otherwise the delete projection below observes a zero
                    // projected count, drops the decrement, and leaks the reservation forever.
                    if (builtInTenantQuotaManager != null)
                    {
                        tenantReservationConsumed = await builtInTenantQuotaManager
                            .ApplyAcceptedProjectionAsync(tenantId, consumeReservation, default).ConfigureAwait(false);
                        tenantAcceptedApplied = true;
                    }
                    else if (_tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
                    {
                        tenantReservationConsumed = await tenantQuotaProjectionManager
                            .ApplyAcceptedProjectionAsync(tenantId, default).ConfigureAwait(false);
                        tenantAcceptedApplied = true;
                    }

                    if (_directoryQuotaManager is DirectoryQuotaManager builtInDirectoryQuotaManager)
                    {
                        directoryReservationConsumed = await builtInDirectoryQuotaManager
                            .ApplyAcceptedProjectionAsync(tenantId, normalizedDirectoryPath, consumeReservation, default).ConfigureAwait(false);
                        directoryAcceptedApplied = true;
                    }
                    else if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
                    {
                        directoryReservationConsumed = await directoryQuotaProjectionManager
                            .ApplyAcceptedProjectionAsync(tenantId, normalizedDirectoryPath, default).ConfigureAwait(false);
                        directoryAcceptedApplied = true;
                    }
                }

                if (_tenantQuotaManager != null)
                {
                    await ApplyDeleteSucceededTenantProjectionAsync(tenantId).ConfigureAwait(false);
                    tenantDeleteApplied = true;
                }

                if (_directoryQuotaManager != null)
                {
                    await ApplyDeleteSucceededDirectoryProjectionAsync(tenantId, normalizedDirectoryPath).ConfigureAwait(false);
                }

                return (tenantReservationConsumed, directoryReservationConsumed);
            }
            catch (Exception ex)
            {
                await RollbackOrphanedMetadataDeleteQuotaAsync(
                    tenantId,
                    fileKey,
                    normalizedDirectoryPath,
                    tenantDeleteApplied,
                    false,
                    tenantAcceptedApplied,
                    directoryAcceptedApplied,
                    tenantReservationConsumed,
                    directoryReservationConsumed).ConfigureAwait(false);

                _logger.LogWarning(
                    ex,
                    "Failed to apply orphaned metadata quota cleanup for tenant {TenantId}, file {FileKey}",
                    tenantId,
                    fileKey);
                throw;
            }
        }

        private async Task RollbackOrphanedMetadataDeleteQuotaAsync(
            string tenantId,
            string fileKey,
            string normalizedDirectoryPath,
            bool tenantDeleteApplied,
            bool directoryDeleteApplied,
            bool tenantAcceptedApplied,
            bool directoryAcceptedApplied,
            bool tenantReservationConsumed,
            bool directoryReservationConsumed)
        {
            Exception? firstException = null;

            if (directoryDeleteApplied && _directoryQuotaManager != null)
            {
                try
                {
                    await RollbackDeleteSucceededDirectoryProjectionAsync(tenantId, normalizedDirectoryPath).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    firstException = ex;
                    _logger.LogError(
                        ex,
                        "Failed to rollback orphaned directory quota cleanup for tenant {TenantId}, file {FileKey}, directory {DirectoryPath}",
                        tenantId,
                        fileKey,
                        normalizedDirectoryPath);
                }
            }

            if (tenantDeleteApplied && _tenantQuotaManager != null)
            {
                try
                {
                    await RollbackDeleteSucceededTenantProjectionAsync(tenantId).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    if (firstException == null)
                        firstException = ex;

                    _logger.LogError(
                        ex,
                        "Failed to rollback orphaned tenant quota cleanup for tenant {TenantId}, file {FileKey}",
                        tenantId,
                        fileKey);
                }
            }

            if (directoryAcceptedApplied
                && _directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
            {
                try
                {
                    await directoryQuotaProjectionManager.RollbackAcceptedProjectionAsync(
                        tenantId,
                        normalizedDirectoryPath,
                        directoryReservationConsumed,
                        default).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    if (firstException == null)
                        firstException = ex;

                    _logger.LogError(
                        ex,
                        "Failed to rollback orphaned accepted directory projection for tenant {TenantId}, file {FileKey}, directory {DirectoryPath}",
                        tenantId,
                        fileKey,
                        normalizedDirectoryPath);
                }
            }

            if (tenantAcceptedApplied
                && _tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
            {
                try
                {
                    await tenantQuotaProjectionManager.RollbackAcceptedProjectionAsync(
                        tenantId,
                        tenantReservationConsumed,
                        default).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    if (firstException == null)
                        firstException = ex;

                    _logger.LogError(
                        ex,
                        "Failed to rollback orphaned accepted tenant projection for tenant {TenantId}, file {FileKey}",
                        tenantId,
                        fileKey);
                }
            }

            if (firstException != null)
            {
                throw new InvalidOperationException(
                    $"Failed to rollback orphaned metadata quota cleanup for tenant '{tenantId}', file '{fileKey}'.",
                    firstException);
            }
        }

        private async Task ApplyDeleteSucceededTenantProjectionAsync(string tenantId)
        {
            if (_tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
            {
                // DecrementFileCountAsync releases a reservation when one exists, which would
                // silently consume an in-flight upload's reservation; the projection API always
                // decrements the projected count instead.
                await tenantQuotaProjectionManager.ApplyDeleteSucceededProjectionAsync(tenantId, default).ConfigureAwait(false);
                return;
            }

            await _tenantQuotaManager!.DecrementFileCountAsync(tenantId, default).ConfigureAwait(false);
        }

        private async Task ApplyDeleteSucceededDirectoryProjectionAsync(string tenantId, string directoryPath)
        {
            if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
            {
                await directoryQuotaProjectionManager.ApplyDeleteSucceededProjectionAsync(tenantId, directoryPath, default).ConfigureAwait(false);
                return;
            }

            await _directoryQuotaManager!.DecrementFileCountAsync(tenantId, directoryPath, default).ConfigureAwait(false);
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

            await _tenantQuotaManager!.IncrementFileCountAsync(tenantId, default).ConfigureAwait(false);
        }

        private async Task RollbackDeleteSucceededDirectoryProjectionAsync(string tenantId, string directoryPath)
        {
            if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
            {
                await directoryQuotaProjectionManager.RollbackDeleteSucceededProjectionAsync(tenantId, directoryPath, default).ConfigureAwait(false);
                return;
            }

            if (_directoryQuotaManager is IDirectoryQuotaCompensationManager directoryQuotaCompensationManager)
            {
                await directoryQuotaCompensationManager.CompensateIncrementFileCountAsync(tenantId, directoryPath, default).ConfigureAwait(false);
                return;
            }

            await _directoryQuotaManager!.IncrementFileCountAsync(tenantId, directoryPath, default).ConfigureAwait(false);
        }

        private async Task<(bool ShouldContinue, bool PhysicalFileMissing)> TryConfirmPhysicalFileMissingAsync(
            FileMetadata metadata,
            IDictionary<string, bool> physicalPathExistsCache,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();

            if (_volumeRegistry != null && !string.IsNullOrWhiteSpace(metadata.VolumeId))
            {
                if (!_volumeRegistry.TryGetVolume(metadata.VolumeId, out var volume))
                {
                    _logger.LogWarning(
                        "Skipping orphaned metadata cleanup because volume {VolumeId} is unavailable for file {FileKey}",
                        metadata.VolumeId,
                        metadata.FileKey);
                    return (false, false);
                }

                if (!volume.IsHealthy)
                {
                    _logger.LogWarning(
                        "Skipping orphaned metadata cleanup because volume {VolumeId} is unhealthy for file {FileKey}",
                        metadata.VolumeId,
                        metadata.FileKey);
                    return (false, false);
                }
            }

            if (physicalPathExistsCache.TryGetValue(metadata.PhysicalPath, out var physicalFileExists))
            {
                return (true, !physicalFileExists);
            }

            physicalFileExists = _fileSystem.File.Exists(metadata.PhysicalPath);
            if (physicalFileExists)
            {
                physicalPathExistsCache[metadata.PhysicalPath] = true;
                return (true, false);
            }

            if (_volumeRegistry != null
                && !string.IsNullOrWhiteSpace(metadata.VolumeId)
                && _volumeRegistry.TryGetVolume(metadata.VolumeId, out var correctionVolume))
            {
                var correctedPath = correctionVolume.BuildPhysicalPath(
                    metadata.TenantId,
                    metadata.FileKey,
                    metadata.FileExtension);
                if (!PathsEqual(metadata.PhysicalPath, correctedPath) && _fileSystem.File.Exists(correctedPath))
                {
                    var correctedMetadata = metadata.Clone();
                    correctedMetadata.PhysicalPath = correctedPath;
                    await _projectionStore.UpsertProjectedFileAsync(correctedMetadata, ct).ConfigureAwait(false);

                    physicalPathExistsCache[metadata.PhysicalPath] = false;
                    physicalPathExistsCache[correctedPath] = true;
                    return (false, false);
                }
            }

            try
            {
                using (var stream = _fileSystem.File.Open(
                    metadata.PhysicalPath,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.ReadWrite | FileShare.Delete))
                {
                }

                physicalPathExistsCache[metadata.PhysicalPath] = true;
                return (true, false);
            }
            catch (System.IO.FileNotFoundException)
            {
                physicalPathExistsCache[metadata.PhysicalPath] = false;
                return (true, true);
            }
            catch (System.IO.DirectoryNotFoundException)
            {
                physicalPathExistsCache[metadata.PhysicalPath] = false;
                return (true, true);
            }
            catch (UnauthorizedAccessException ex)
            {
                _logger.LogWarning(
                    ex,
                    "Skipping orphaned metadata cleanup because physical-path access could not be verified for {FileKey}",
                    metadata.FileKey);
                return (false, false);
            }
            catch (IOException ex)
            {
                _logger.LogWarning(
                    ex,
                    "Skipping orphaned metadata cleanup because physical-path access could not be verified for {FileKey}",
                    metadata.FileKey);
                return (false, false);
            }
        }

        private bool PathsEqual(string left, string right)
        {
            var normalizedLeft = _fileSystem.Path.GetFullPath(left);
            var normalizedRight = _fileSystem.Path.GetFullPath(right);
            return string.Equals(normalizedLeft, normalizedRight, RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
                ? StringComparison.OrdinalIgnoreCase
                : StringComparison.Ordinal);
        }

        /// <summary>
        /// Maps FileMetadata to FileLocation.
        /// </summary>
        private FileLocation MapToFileLocation(FileMetadata metadata)
        {
            var lease = metadata.ProcessingStartTime.HasValue
                ? new FileProcessingLease
                {
                    TenantId = metadata.TenantId,
                    FileKey = metadata.FileKey,
                    ProcessingStartTimeUtc = metadata.ProcessingStartTime.Value
                }
                : null;

            return new FileLocation
            {
                FileKey = metadata.FileKey,
                TenantId = metadata.TenantId,
                VolumeId = metadata.VolumeId,
                PhysicalPath = metadata.PhysicalPath,
                DirectoryPath = metadata.DirectoryPath,
                FileSize = metadata.FileSize,
                CreatedAt = metadata.CreatedAt,
                Status = metadata.Status,
                RetryCount = metadata.RetryCount,
                LastFailedAt = metadata.LastFailedAt,
                LastError = metadata.LastError,
                ProcessingStartTime = metadata.ProcessingStartTime,
                Lease = lease
            };
        }

        private static IProcessingTimeoutRecoveryService? CreateDefaultProcessingTimeoutRecoveryService(
            MetadataRepository repository,
            IQueueEventJournal? queueEventJournal,
            TimeSpan? processingTimeout)
        {
            if (!processingTimeout.HasValue)
                return null;

            return new ProcessingTimeoutRecoveryService(
                new MetadataRepositoryQueueProjectionCleanupStore(repository),
                new ProcessingTimeoutRecoveryCoordinator(),
                NullLogger<ProcessingTimeoutRecoveryService>.Instance,
                queueEventJournal);
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            foreach (var stripe in _transitionGuardStripes)
                stripe.Dispose();
        }
    }
}
