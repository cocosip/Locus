using System;
using System.Collections.Concurrent;
using System.Diagnostics;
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
using Locus.FileSystem;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// Provides automatic cleanup services for the storage pool.
    /// </summary>
    public class StorageCleanupService : IStorageCleanupService
    {
        private readonly IQueueProjectionStore _projectionStore;
        private readonly IQueueProjectionCleanupStore _projectionCleanupStore;
        private readonly IMetadataProjectionMaintenanceStore _metadataMaintenanceStore;
        private readonly IQuotaProjectionMaintenanceStore _quotaMaintenanceStore;
        private readonly ITenantQuotaManager _tenantQuotaManager;
        private readonly IDirectoryQuotaManager? _directoryQuotaManager;
        private readonly ITenantManager? _tenantManager;
        private readonly IQueueEventJournal? _queueEventJournal;
        private readonly IProcessingTimeoutRecoveryService _processingTimeoutRecoveryService;
        private readonly bool _allowLegacyNonJournalMode;
        private readonly IFileSystem _fileSystem;
        private readonly ILogger<StorageCleanupService> _logger;
        private readonly ConcurrentDictionary<string, IStorageVolume> _volumes;
        private readonly StorageVolumeRegistry _volumeRegistry;
        private readonly string _metadataDirectory;
        private readonly string _quotaDirectory;
        private readonly int _statusCleanupBatchSizePerTenant;
        private readonly int _databaseOptimizationTenantBatchSize;
        private readonly TimeSpan _databaseOptimizationPauseBetweenBatches;
        private readonly int _maxOrphanFilesPerRun;
        private readonly int _orphanRebuildLookupCacheSize;
        private readonly PermanentlyFailedDisposition _permanentlyFailedDisposition;
        private readonly DeadLetterOptions _deadLetterOptions;
        private readonly IReadOnlyDictionary<string, RetiredVolumeDisposition> _retiredVolumeDispositions;
        private readonly StringComparer _pathComparer;
        private readonly StringComparison _pathComparison;
        private readonly ConcurrentDictionary<string, ConcurrentQueue<string>> _orphanScanQueues;
        private readonly ConcurrentDictionary<string, SemaphoreSlim> _orphanScanLocks;
        private readonly ConcurrentDictionary<string, OrphanDirectoryScanState> _orphanDirectoryScanStates;
        private readonly IOrphanPhysicalPathLookupStore? _orphanPhysicalPathLookup;
        private readonly SemaphoreSlim _volumeScanGate;
        private long _statusCleanupIterationCount;
        private long _statusCleanupIterationStopwatchTicks;
        private int _emptyDirectoriesRemoved;
        private int _completedRecordsRemoved;
        private int _permanentlyFailedFilesRemoved;
        private int _orphanedFilesRecovered;
        private int _timedOutFilesReset;
        private long _spaceFreed;
        
        /// <summary>
        /// System files that should be ignored when checking if a directory is empty.
        /// If a directory contains only these files, they will be deleted and the directory removed.
        /// </summary>
        private static readonly HashSet<string> _ignoredFilenames = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "Thumbs.db",
            ".DS_Store",
            "desktop.ini"
        };

        /// <summary>
        /// Initializes a new instance of the <see cref="StorageCleanupService"/> class.
        /// </summary>
        public StorageCleanupService(
            MetadataRepository metadataRepository,
            DirectoryQuotaRepository quotaRepository,
            ITenantQuotaManager tenantQuotaManager,
            IFileSystem fileSystem,
            ILogger<StorageCleanupService> logger,
            string metadataDirectory,
            string quotaDirectory,
            CleanupOptions? cleanupOptions = null,
            StorageVolumeRegistry? volumeRegistry = null,
            ITenantManager? tenantManager = null,
            IQueueEventJournal? queueEventJournal = null,
            IDirectoryQuotaManager? directoryQuotaManager = null,
            IQueueProjectionStore? projectionStore = null,
            IQueueProjectionCleanupStore? projectionCleanupStore = null,
            IMetadataProjectionMaintenanceStore? metadataMaintenanceStore = null,
            IQuotaProjectionMaintenanceStore? quotaMaintenanceStore = null,
            bool allowLegacyNonJournalMode = false,
            IProcessingTimeoutRecoveryService? processingTimeoutRecoveryService = null)
        {
            if (metadataRepository == null)
                throw new ArgumentNullException(nameof(metadataRepository));
            if (quotaRepository == null)
                throw new ArgumentNullException(nameof(quotaRepository));

            _projectionStore = projectionStore ?? new MetadataRepositoryQueueProjectionStore(metadataRepository);
            _projectionCleanupStore = projectionCleanupStore ?? new MetadataRepositoryQueueProjectionCleanupStore(metadataRepository);
            _metadataMaintenanceStore = metadataMaintenanceStore ?? new MetadataRepositoryProjectionMaintenanceStore(metadataRepository);
            _quotaMaintenanceStore = quotaMaintenanceStore ?? new DirectoryQuotaRepositoryProjectionMaintenanceStore(quotaRepository);
            _tenantQuotaManager = tenantQuotaManager ?? throw new ArgumentNullException(nameof(tenantQuotaManager));
            _directoryQuotaManager = directoryQuotaManager;
            _tenantManager = tenantManager;
            _queueEventJournal = queueEventJournal;
            _allowLegacyNonJournalMode = allowLegacyNonJournalMode;
            _fileSystem = fileSystem ?? throw new ArgumentNullException(nameof(fileSystem));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _volumes = new ConcurrentDictionary<string, IStorageVolume>();
            _volumeRegistry = volumeRegistry ?? new StorageVolumeRegistry();
            _orphanScanQueues = new ConcurrentDictionary<string, ConcurrentQueue<string>>();
            _orphanScanLocks = new ConcurrentDictionary<string, SemaphoreSlim>();
            _orphanDirectoryScanStates = new ConcurrentDictionary<string, OrphanDirectoryScanState>();
            // Custom projection stores keep the page-scan fallback so their metadata remains the
            // source of truth. The built-in store is backed by this repository, which can answer
            // bounded indexed physical-path lookups directly.
            _orphanPhysicalPathLookup =
                (projectionStore == null || projectionStore is MetadataRepositoryQueueProjectionStore)
                && metadataRepository is IOrphanPhysicalPathLookupStore physicalPathLookupStore
                    ? physicalPathLookupStore
                    : null;
            _volumeScanGate = new SemaphoreSlim(1, 1);

            if (string.IsNullOrWhiteSpace(metadataDirectory))
                throw new ArgumentException("Metadata directory cannot be empty", nameof(metadataDirectory));
            if (string.IsNullOrWhiteSpace(quotaDirectory))
                throw new ArgumentException("Quota directory cannot be empty", nameof(quotaDirectory));

            _metadataDirectory = metadataDirectory;
            _quotaDirectory = quotaDirectory;

            var options = cleanupOptions ?? new CleanupOptions();
            _statusCleanupBatchSizePerTenant = options.CleanupBatchSizePerTenant > 0
                ? options.CleanupBatchSizePerTenant
                : 500;
            _databaseOptimizationTenantBatchSize = options.DatabaseOptimizationTenantBatchSize > 0
                ? options.DatabaseOptimizationTenantBatchSize
                : 10;
            _databaseOptimizationPauseBetweenBatches = options.DatabaseOptimizationPauseBetweenBatches >= TimeSpan.Zero
                ? options.DatabaseOptimizationPauseBetweenBatches
                : TimeSpan.Zero;
            _maxOrphanFilesPerRun = options.MaxOrphanFilesPerRun > 0
                ? options.MaxOrphanFilesPerRun
                : int.MaxValue;
            _orphanRebuildLookupCacheSize = options.OrphanRebuildLookupCacheSize > 0
                ? options.OrphanRebuildLookupCacheSize
                : 0;
            _permanentlyFailedDisposition = options.PermanentlyFailedDisposition;
            _deadLetterOptions = options.DeadLetter ?? new DeadLetterOptions();
            _retiredVolumeDispositions = BuildRetiredVolumeDispositionMap(options.RetiredVolumes);
            _pathComparer = RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
                ? StringComparer.OrdinalIgnoreCase
                : StringComparer.Ordinal;
            _pathComparison = RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
                ? StringComparison.OrdinalIgnoreCase
                : StringComparison.Ordinal;
            _processingTimeoutRecoveryService = processingTimeoutRecoveryService
                ?? new ProcessingTimeoutRecoveryService(
                    _projectionCleanupStore,
                    new ProcessingTimeoutRecoveryCoordinator(),
                    NullLogger<ProcessingTimeoutRecoveryService>.Instance,
                    _queueEventJournal);
            ValidateLegacyNonJournalMode();
        }

        private void ValidateLegacyNonJournalMode()
        {
            if (_queueEventJournal != null)
                return;

            if (!_allowLegacyNonJournalMode)
            {
                throw new InvalidOperationException(
                    "StorageCleanupService requires IQueueEventJournal unless legacy non-journal mode is explicitly allowed.");
            }

            _logger.LogWarning(
                "StorageCleanupService is running without IQueueEventJournal. This legacy non-journal mode should only be used for explicit compatibility or tests.");
        }

        /// <summary>
        /// Registers a storage volume with the cleanup service.
        /// This should be called for each volume that needs cleanup support.
        /// </summary>
        /// <param name="volume">The storage volume to register.</param>
        /// <exception cref="ArgumentNullException">Thrown when volume is null.</exception>
        public void RegisterVolume(IStorageVolume volume)
        {
            if (volume == null)
                throw new ArgumentNullException(nameof(volume));

            _volumes.TryAdd(volume.VolumeId, volume);
            _volumeRegistry.Register(volume);

            _logger.LogDebug("Registered volume {VolumeId} with cleanup service, mount path: {MountPath}",
                volume.VolumeId, volume.MountPath);
        }

        /// <inheritdoc/>
        public async Task CleanupEmptyDirectoriesAsync(ITenantContext tenant, CancellationToken ct = default)
        {
            if (tenant == null)
                throw new ArgumentNullException(nameof(tenant));

            await CleanupEmptyDirectoriesAsync(tenant.TenantId, ct);
        }

        /// <inheritdoc/>
        public async Task CleanupEmptyDirectoriesAsync(string tenantId, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("Tenant ID cannot be empty", nameof(tenantId));

            if (!await TryEnterVolumeScanAsync("junk-file sweep", tenantId, ct).ConfigureAwait(false))
                return;

            _logger.LogInformation("Starting junk-file sweep for tenant: {TenantId}", tenantId);

            var removedCount = 0;

            try
            {
                foreach (var volume in _volumes.Values)
                {
                    var tenantPath = _fileSystem.Path.Combine(volume.MountPath, tenantId);
                    if (_fileSystem.Directory.Exists(tenantPath))
                    {
                        // isProtectedRoot=true: never delete the tenant root directory itself.
                        // Pass shardingDepth so shard directories are also protected.
                        removedCount += await CleanupJunkFilesRecursiveAsync(tenantPath, ct, isProtectedRoot: true, shardingDepth: volume.ShardingDepth);
                    }
                }
            }
            finally
            {
                _volumeScanGate.Release();
            }

            Interlocked.Add(ref _emptyDirectoriesRemoved, removedCount);
            _logger.LogInformation(
                "Junk-file sweep completed for tenant {TenantId}: removed {Count} empty directories",
                tenantId,
                removedCount);
        }

        /// <inheritdoc/>
        public async Task CleanupAllEmptyDirectoriesAsync(CancellationToken ct = default)
        {
            if (!await TryEnterVolumeScanAsync("junk-file sweep", tenantId: null, ct).ConfigureAwait(false))
                return;

            _logger.LogInformation("Starting junk-file sweep for all tenants");

            var removedCount = 0;

            try
            {
                foreach (var volume in _volumes.Values)
                {
                    if (_fileSystem.Directory.Exists(volume.MountPath))
                    {
                        foreach (var subdirectory in EnumerateDirectoriesSafe(volume.MountPath, ct))
                        {
                            // Each subdirectory is a tenant root -- protect it from deletion.
                            // Pass shardingDepth so shard directories are also protected.
                            removedCount += await CleanupJunkFilesRecursiveAsync(subdirectory, ct, isProtectedRoot: true, shardingDepth: volume.ShardingDepth);
                        }
                    }
                }
            }
            finally
            {
                _volumeScanGate.Release();
            }

            Interlocked.Add(ref _emptyDirectoriesRemoved, removedCount);
            _logger.LogInformation(
                "Junk-file sweep completed across all tenants: removed {Count} empty directories",
                removedCount);
        }

        /// <inheritdoc/>
        public async Task CleanupPermanentlyFailedFilesAsync(TimeSpan olderThan, CancellationToken ct = default)
        {
            if (_permanentlyFailedDisposition == PermanentlyFailedDisposition.Keep)
            {
                _logger.LogInformation("Skipping permanently failed disposition because the configured strategy is Keep");
                return;
            }

            _logger.LogInformation("Starting cleanup of permanently failed files older than {TimeSpan}", olderThan);

            var cutoffTime = DateTime.UtcNow - olderThan;
            var removedCount = 0;
            long spaceFreed = 0;

            var tenantIds = await GetMetadataTenantIdsSnapshotAsync(ct);
            foreach (var tenantId in tenantIds)
            {
                ct.ThrowIfCancellationRequested();
                var tenantResult = await CleanupPermanentlyFailedForTenantAsync(tenantId, cutoffTime, ct);
                removedCount += tenantResult.RemovedCount;
                spaceFreed += tenantResult.SpaceFreed;
            }

            Interlocked.Add(ref _permanentlyFailedFilesRemoved, removedCount);
            Interlocked.Add(ref _spaceFreed, spaceFreed);
            _logger.LogInformation("Applied permanent-failure disposition to {Count} file(s), freed {Size} bytes",
                removedCount, spaceFreed);
        }

        /// <inheritdoc/>
        public async Task CleanupCompletedFilesAsync(TimeSpan olderThan, CancellationToken ct = default)
        {
            _logger.LogInformation("Starting cleanup of completed files older than {TimeSpan}", olderThan);

            var cutoffTime = DateTime.UtcNow - olderThan;
            var removedCount = 0;
            long spaceFreed = 0;

            var tenantIds = await GetMetadataTenantIdsSnapshotAsync(ct);
            foreach (var tenantId in tenantIds)
            {
                ct.ThrowIfCancellationRequested();
                var tenantResult = await CleanupCompletedForTenantAsync(tenantId, cutoffTime, ct);
                removedCount += tenantResult.RemovedCount;
                spaceFreed += tenantResult.SpaceFreed;
            }

            Interlocked.Add(ref _completedRecordsRemoved, removedCount);
            Interlocked.Add(ref _spaceFreed, spaceFreed);
            _logger.LogInformation("Cleaned up {Count} completed files, freed {Size} bytes",
                removedCount, spaceFreed);
        }

        /// <inheritdoc/>
        public async Task RecoverOrphanedFilesAsync(ITenantContext tenant, CancellationToken ct = default)
        {
            if (tenant == null)
                throw new ArgumentNullException(nameof(tenant));

            if (!await TryEnterVolumeScanAsync("orphaned file recovery", tenant.TenantId, ct).ConfigureAwait(false))
                return;

            try
            {
                await RecoverOrphanedFilesCoreAsync(tenant, ct).ConfigureAwait(false);
            }
            finally
            {
                _volumeScanGate.Release();
            }
        }

        private async Task RecoverOrphanedFilesCoreAsync(ITenantContext tenant, CancellationToken ct)
        {
            _logger.LogInformation("Starting orphaned file metadata rebuild for tenant: {TenantId}", tenant.TenantId);

            var rebuiltCount = 0;
            HashSet<string>? knownPhysicalPaths = null;
            Dictionary<string, bool>? existenceCache = null;

                foreach (var volume in _volumes.Values)
                {
                    var tenantPath = _fileSystem.Path.Combine(volume.MountPath, tenant.TenantId);
                    if (!_fileSystem.Directory.Exists(tenantPath))
                        continue;

                    var scanKey = GetOrphanScanKey(tenant.TenantId, volume.VolumeId);
                    var scanLock = _orphanScanLocks.GetOrAdd(scanKey, _ => new SemaphoreSlim(1, 1));
                    if (_orphanPhysicalPathLookup == null && knownPhysicalPaths == null)
                        knownPhysicalPaths = await BuildKnownPhysicalPathSetAsync(tenant.TenantId, ct).ConfigureAwait(false);

                    if (existenceCache == null && _orphanRebuildLookupCacheSize > 0)
                        existenceCache = new Dictionary<string, bool>(_orphanRebuildLookupCacheSize, _pathComparer);

                    await scanLock.WaitAsync(ct);
                    try
                    {
                        var scanQueue = GetOrphanScanQueue(scanKey, tenantPath);
                        var scannedThisRun = 0;
                        var budgetReached = false;

                        while (scannedThisRun < _maxOrphanFilesPerRun && scanQueue.TryDequeue(out var directory))
                        {
                            ct.ThrowIfCancellationRequested();

                            if (!_fileSystem.Directory.Exists(directory))
                            {
                                ClearOrphanDirectoryScanState(scanKey, directory);
                                continue;
                            }

                            try
                            {
                                var directoryScanState = GetOrphanDirectoryScanState(scanKey, directory);
                                var remainingBudget = _maxOrphanFilesPerRun - scannedThisRun;
                                if (remainingBudget <= 0)
                                {
                                    scanQueue.Enqueue(directory);
                                    budgetReached = true;
                                    break;
                                }

                                var batchLimit = Math.Min(remainingBudget, OrphanDirectoryScanBatchSize);
                                var fileBatch = EnumerateOrphanScanBatch(
                                    directory,
                                    directoryScanState.ResumeAfterPath,
                                    batchLimit,
                                    ct);
                                var directoryFullyScanned = !fileBatch.HasMore;

                                var batchExistence = await ResolveBatchPhysicalPathExistenceAsync(
                                    tenant.TenantId,
                                    fileBatch.Entries,
                                    knownPhysicalPaths,
                                    existenceCache,
                                    ct).ConfigureAwait(false);

                                foreach (var fileEntry in fileBatch.Entries)
                                {
                                    ct.ThrowIfCancellationRequested();
                                    scannedThisRun++;

                                    directoryScanState.ResumeAfterPath = fileEntry.NormalizedPath;

                                    var physicalPath = fileEntry.PhysicalPath;
                                    var normalizedPhysical = fileEntry.NormalizedPath;
                                    var metadataExists = batchExistence.TryGetValue(normalizedPhysical, out var resolvedExists)
                                        && resolvedExists;

                                    if (metadataExists)
                                        continue;

                                    // Orphaned physical file -- reconstruct metadata and re-queue for processing.
                                    // DO NOT delete the file: it contains real data that was uploaded but whose
                                    // metadata record was lost (e.g. process crash during write-behind flush, or
                                    // persistence queue overflow).  Rebuilding brings it back into the Pending
                                    // queue so that normal consumers can process it on the next scheduling cycle.
                                    try
                                    {
                                        var metadata = RebuildMetadataFromPath(physicalPath, volume, tenant.TenantId);

                                        if (metadata == null)
                                        {
                                            _logger.LogWarning(
                                                "Skipping orphaned file whose path does not match the expected storage layout: {PhysicalPath}",
                                                physicalPath);
                                            continue;
                                        }

                                        var existingMetadata = await _projectionStore
                                            .GetProjectedFileAsync(metadata.TenantId, metadata.FileKey, ct)
                                            .ConfigureAwait(false);
                                        if (existingMetadata != null
                                            && PathsEqual(existingMetadata.PhysicalPath, metadata.PhysicalPath))
                                        {
                                            MarkPhysicalPathKnown(
                                                normalizedPhysical,
                                                batchExistence,
                                                existenceCache,
                                                knownPhysicalPaths);
                                            continue;
                                        }
                                        if (existingMetadata != null
                                            && !PathsEqual(existingMetadata.PhysicalPath, metadata.PhysicalPath))
                                        {
                                            if (ShouldRepairExistingMetadataPath(existingMetadata.PhysicalPath, metadata.PhysicalPath))
                                            {
                                                var correctedMetadata = CreatePathCorrectedMetadata(existingMetadata, metadata);
                                                await _projectionStore.UpsertProjectedFileAsync(correctedMetadata, ct).ConfigureAwait(false);

                                                MarkPhysicalPathKnown(
                                                    normalizedPhysical,
                                                    batchExistence,
                                                    existenceCache,
                                                    knownPhysicalPaths);

                                                _logger.LogInformation(
                                                    "Corrected metadata path casing for file key {FileKey} in tenant {TenantId}: {ExistingPath} -> {CorrectedPath}",
                                                    correctedMetadata.FileKey,
                                                    correctedMetadata.TenantId,
                                                    existingMetadata.PhysicalPath,
                                                    correctedMetadata.PhysicalPath);
                                                continue;
                                            }

                                            _logger.LogWarning(
                                                "Skipping orphaned file rebuild because file key {FileKey} for tenant {TenantId} already points to {ExistingPath}; orphan path was {OrphanPath}",
                                                metadata.FileKey,
                                                metadata.TenantId,
                                                existingMetadata.PhysicalPath,
                                                metadata.PhysicalPath);
                                            continue;
                                        }

                                        if (!(_projectionStore is IQueueProjectionRecoveryStore recoveryStore))
                                        {
                                            _logger.LogWarning("Deferring orphan recovery: projection store has no atomic creation capability. Tenant={TenantId}, FileKey={FileKey}", metadata.TenantId, metadata.FileKey);
                                            continue;
                                        }

                                        var tenantReservationConsumed = false;
                                        var directoryReservationConsumed = false;
                                        var tenantCompensationApplied = false;
                                        var directoryCompensationApplied = false;
                                        try
                                        {
                                            if (_tenantQuotaManager is TenantQuotaManager builtInTenantQuotaManager
                                                && builtInTenantQuotaManager.IsAcceptedProjectionInFlight(metadata.TenantId, metadata.FileKey))
                                            {
                                                _logger.LogDebug(
                                                    "Deferring orphan recovery because Accepted projection is still in flight. Tenant={TenantId}, FileKey={FileKey}",
                                                    metadata.TenantId,
                                                    metadata.FileKey);
                                                continue;
                                            }

                                            tenantReservationConsumed = await ApplyAcceptedTenantProjectionAsync(metadata.TenantId, default);
                                            tenantCompensationApplied = true;
                                            directoryReservationConsumed = await ApplyAcceptedDirectoryProjectionAsync(
                                                metadata.TenantId,
                                                metadata.DirectoryPath,
                                                default);
                                            directoryCompensationApplied = true;
                                            QueueProjectionMetadataState.MarkAcceptedProjectionApplied(metadata);

                                            // Persist rebuilt metadata only after quota compensation succeeds so we never
                                            // re-queue a file whose quota counters still under-report real usage.
                                            if (!await recoveryStore.TryAddRecoveredFileAsync(metadata, ct).ConfigureAwait(false))
                                            {
                                                await RollbackRebuiltFileQuotaCompensationAsync(
                                                    metadata, tenantReservationConsumed, directoryReservationConsumed,
                                                    tenantCompensationApplied, directoryCompensationApplied);
                                                continue;
                                            }
                                        }
                                        catch
                                        {
                                            await RollbackRebuiltFileQuotaCompensationAsync(
                                                metadata,
                                                tenantReservationConsumed,
                                                directoryReservationConsumed,
                                                tenantCompensationApplied,
                                                directoryCompensationApplied);
                                            throw;
                                        }

                                        MarkPhysicalPathKnown(
                                            normalizedPhysical,
                                            batchExistence,
                                            existenceCache,
                                            knownPhysicalPaths);

                                        rebuiltCount++;
                                        _logger.LogInformation(
                                            "Rebuilt metadata and compensated quota for orphaned file: fileKey={FileKey}, tenant={TenantId}, path={PhysicalPath}",
                                            metadata.FileKey, metadata.TenantId, physicalPath);
                                    }
                                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                                    {
                                        throw;
                                    }
                                    catch (Exception ex)
                                    {
                                        _logger.LogWarning(ex, "Failed to rebuild metadata for orphaned file {PhysicalPath}", physicalPath);
                                    }
                                }

                                if (directoryFullyScanned)
                                {
                                    ClearOrphanDirectoryScanState(scanKey, directory);
                                    EnqueueOrphanSubdirectories(scanQueue, directory, ct);
                                }
                                else
                                {
                                    scanQueue.Enqueue(directory);
                                }

                                if (scannedThisRun >= _maxOrphanFilesPerRun)
                                {
                                    budgetReached = true;
                                    break;
                                }
                            }
                            catch (OperationCanceledException) when (ct.IsCancellationRequested)
                            {
                                throw;
                            }
                            catch (Exception ex)
                            {
                                ClearOrphanDirectoryScanState(scanKey, directory);
                                _logger.LogWarning(ex, "Failed to enumerate files in directory {DirectoryPath}", directory);

                                if (scannedThisRun >= _maxOrphanFilesPerRun)
                                {
                                    budgetReached = true;
                                    break;
                                }

                                EnqueueOrphanSubdirectories(scanQueue, directory, ct);
                            }
                        }

                        if (budgetReached)
                        {
                            _logger.LogInformation(
                                "Orphaned file scan budget reached for tenant {TenantId} on volume {VolumeId}; remaining directories will be scanned next run",
                                tenant.TenantId, volume.VolumeId);
                        }
                    }
                    finally
                    {
                        scanLock.Release();
                    }

                }
            Interlocked.Add(ref _orphanedFilesRecovered, rebuiltCount);

            if (rebuiltCount > 0)
            {
                await PruneZeroCountUnlimitedQuotaEntriesAsync(tenant.TenantId, ct);
                _logger.LogInformation(
                    "Orphaned file rebuild complete for tenant {TenantId}: {Count} file(s) re-queued as Pending",
                    tenant.TenantId, rebuiltCount);
            }
            else
            {
                _logger.LogDebug("No orphaned files found for tenant {TenantId}", tenant.TenantId);
            }
        }

        /// <inheritdoc/>
        public async Task RecoverAllOrphanedFilesAsync(CancellationToken ct = default)
        {
            if (!await TryEnterVolumeScanAsync("orphaned file recovery", tenantId: null, ct).ConfigureAwait(false))
                return;

            try
            {
                _logger.LogInformation("Starting orphaned file metadata rebuild across all registered volumes");

                var tenantIds = new HashSet<string>(StringComparer.Ordinal);
                foreach (var volume in _volumes.Values)
                {
                    ct.ThrowIfCancellationRequested();

                    if (!_fileSystem.Directory.Exists(volume.MountPath))
                        continue;

                    try
                    {
                        foreach (var tenantDirectory in _fileSystem.Directory.EnumerateDirectories(volume.MountPath))
                        {
                            ct.ThrowIfCancellationRequested();

                            var tenantId = _fileSystem.Path.GetFileName(tenantDirectory);
                            if (!string.IsNullOrWhiteSpace(tenantId))
                                tenantIds.Add(tenantId);
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Failed to enumerate tenant directories under volume {VolumeId}", volume.VolumeId);
                        continue;
                    }
                }

                foreach (var tenantId in tenantIds)
                {
                    ct.ThrowIfCancellationRequested();
                    var tenant = await ResolveCleanupTenantAsync(tenantId, ct);
                    if (tenant == null)
                        continue;

                    await RecoverOrphanedFilesCoreAsync(tenant, ct).ConfigureAwait(false);
                }
            }
            finally
            {
                _volumeScanGate.Release();
            }
        }

        private async Task<bool> TryEnterVolumeScanAsync(string operation, string? tenantId, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();

            // Wait briefly for a running volume scan instead of skipping the pass outright: a long
            // junk-file sweep would otherwise starve orphaned-file recovery for a whole interval.
            if (await _volumeScanGate.WaitAsync(VolumeScanWaitTimeout, ct).ConfigureAwait(false))
                return true;

            _logger.LogInformation(
                "Skipping {Operation}{TenantSuffix} because another volume scan is already running",
                operation,
                string.IsNullOrWhiteSpace(tenantId) ? string.Empty : $" for tenant {tenantId}");
            return false;
        }

        private async Task<ITenantContext?> ResolveCleanupTenantAsync(string tenantId, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                return null;

            if (_tenantManager == null)
                return new CleanupTenantContext(tenantId);

            var tenant = await _tenantManager.TryGetTenantAsync(tenantId, ct);
            if (tenant == null)
            {
                _logger.LogInformation(
                    "Skipping orphaned-file rebuild for tenant {TenantId} because tenant metadata was not found",
                    tenantId);
                return null;
            }

            if (tenant.Status != TenantStatus.Enabled)
            {
                _logger.LogInformation(
                    "Skipping orphaned-file rebuild for tenant {TenantId} because tenant status is {Status}",
                    tenantId,
                    tenant.Status);
                return null;
            }

            return tenant;
        }

        private string GetOrphanScanKey(string tenantId, string volumeId)
        {
            return $"{tenantId}\u001F{volumeId}";
        }

        private string GetOrphanDirectoryScanStateKey(string scanKey, string directoryPath)
        {
            return $"{scanKey}\u001F{NormalizePath(directoryPath) ?? directoryPath}";
        }

        private ConcurrentQueue<string> GetOrphanScanQueue(string scanKey, string tenantPath)
        {
            var queue = _orphanScanQueues.GetOrAdd(scanKey, _ => new ConcurrentQueue<string>());
            if (queue.IsEmpty)
                queue.Enqueue(tenantPath);
            return queue;
        }

        private OrphanDirectoryScanState GetOrphanDirectoryScanState(string scanKey, string directoryPath)
        {
            return _orphanDirectoryScanStates.GetOrAdd(
                GetOrphanDirectoryScanStateKey(scanKey, directoryPath),
                _ => new OrphanDirectoryScanState());
        }

        private void ClearOrphanDirectoryScanState(string scanKey, string directoryPath)
        {
            _orphanDirectoryScanStates.TryRemove(GetOrphanDirectoryScanStateKey(scanKey, directoryPath), out _);
        }

        private string? NormalizePath(string? path)
        {
            if (string.IsNullOrWhiteSpace(path))
                return null;

            try
            {
                return _fileSystem.Path.GetFullPath(path!);
            }
            catch
            {
                return path;
            }
        }

        private sealed class OrphanDirectoryScanState
        {
            public string? ResumeAfterPath { get; set; }
        }

        /// <summary>
        /// Reconstructs <see cref="FileMetadata"/> from the physical path of an orphaned file.
        /// Returns null if the path does not conform to the expected storage layout:
        ///   {mountPath}/{tenantId}/[shardDirs.../{fileKey}{extension}
        /// </summary>
        private FileMetadata? RebuildMetadataFromPath(string physicalPath, IStorageVolume volume, string expectedTenantId)
        {
            var normalizedPhysical = _fileSystem.Path.GetFullPath(physicalPath);
            var normalizedMount   = _fileSystem.Path.GetFullPath(volume.MountPath);

            // Ensure the file is actually inside this volume's mount path.
            var mountPrefix = normalizedMount.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
                              + Path.DirectorySeparatorChar;
            if (!normalizedPhysical.StartsWith(mountPrefix, _pathComparison))
                return null;

            // Relative path segments after the mount: [tenantId, shard?, shard?, ..., filename]
            var relativePath = normalizedPhysical.Substring(mountPrefix.Length);
            var segments = relativePath.Split(
                new[] { Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar },
                StringSplitOptions.RemoveEmptyEntries);

            // Minimum viable path: tenantId/fileKey (2 segments)
            if (segments.Length < 2)
                return null;

            var tenantId = segments[0];
            if (!string.Equals(tenantId, expectedTenantId, StringComparison.Ordinal))
                return null;

            // Last segment is the file name: {fileKey}{extension}
            var filename      = segments[segments.Length - 1];
            var fileExtension = Path.GetExtension(filename);
            var fileKey       = Path.GetFileNameWithoutExtension(filename);

            if (string.IsNullOrWhiteSpace(fileKey))
                return null;

            var fileInfo = _fileSystem.FileInfo.New(physicalPath);
            var directoryPath = DirectoryPathNormalizer.NormalizeRecoveredLogicalDirectoryPath(
                _fileSystem.Path.Combine(volume.MountPath, tenantId),
                physicalPath,
                fileKey);

            return new FileMetadata
            {
                FileKey       = fileKey,
                TenantId      = tenantId,
                VolumeId      = volume.VolumeId,
                PhysicalPath  = physicalPath,
                DirectoryPath = directoryPath,
                FileSize      = fileInfo.Length,
                // Prefer the file's own creation time; fall back to now if unavailable.
                CreatedAt     = fileInfo.CreationTimeUtc > DateTime.MinValue
                                    ? fileInfo.CreationTimeUtc
                                    : DateTime.UtcNow,
                Status        = FileProcessingStatus.Pending,
                RetryCount    = 0,
                FileExtension = string.IsNullOrEmpty(fileExtension) ? null : fileExtension,
                // Original file name is unknown for orphaned files.
                OriginalFileName = null,
            };
        }

        private async Task<bool> ApplyAcceptedTenantProjectionAsync(string tenantId, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (_tenantQuotaManager is TenantQuotaManager builtInTenantQuotaManager)
            {
                await builtInTenantQuotaManager.ApplyAcceptedProjectionAsync(tenantId, consumeReservation: false, ct: ct).ConfigureAwait(false);
                return false;
            }

            if (_tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
            {
                return await tenantQuotaProjectionManager.ApplyAcceptedProjectionAsync(tenantId, ct);
            }

            if (_tenantQuotaManager is ITenantQuotaCompensationManager tenantQuotaCompensationManager)
            {
                await tenantQuotaCompensationManager.CompensateIncrementFileCountAsync(tenantId, ct);
                return false;
            }

            await _tenantQuotaManager.IncrementFileCountAsync(tenantId, ct);
            return false;
        }

        private async Task<bool> ApplyAcceptedDirectoryProjectionAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            var normalizedDirectoryPath = DirectoryPathNormalizer.Normalize(directoryPath);
            if (_directoryQuotaManager is DirectoryQuotaManager builtInDirectoryQuotaManager)
            {
                await builtInDirectoryQuotaManager.ApplyAcceptedProjectionAsync(tenantId, normalizedDirectoryPath, consumeReservation: false, ct: ct).ConfigureAwait(false);
                return false;
            }

            if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
            {
                return await directoryQuotaProjectionManager.ApplyAcceptedProjectionAsync(tenantId, normalizedDirectoryPath, ct);
            }

            if (_directoryQuotaManager is IDirectoryQuotaCompensationManager directoryQuotaCompensationManager)
            {
                await directoryQuotaCompensationManager.CompensateIncrementFileCountAsync(tenantId, normalizedDirectoryPath, ct);
                return false;
            }

            await _quotaMaintenanceStore.ForceIncrementAsync(tenantId, normalizedDirectoryPath, ct);
            return false;
        }

        private async Task RollbackAcceptedTenantProjectionAsync(
            string tenantId,
            bool restoreReservation,
            CancellationToken ct = default)
        {
            if (_tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
            {
                await tenantQuotaProjectionManager.RollbackAcceptedProjectionAsync(tenantId, restoreReservation, ct);
                return;
            }

            if (restoreReservation)
                await _tenantQuotaManager.DecrementFileCountAsync(tenantId, ct);
        }

        private async Task RollbackAcceptedDirectoryProjectionAsync(
            string tenantId,
            string directoryPath,
            bool restoreReservation,
            CancellationToken ct = default)
        {
            var normalizedDirectoryPath = DirectoryPathNormalizer.Normalize(directoryPath);
            if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
            {
                await directoryQuotaProjectionManager.RollbackAcceptedProjectionAsync(
                    tenantId,
                    normalizedDirectoryPath,
                    restoreReservation,
                    ct);
                return;
            }

            if (restoreReservation)
                await _quotaMaintenanceStore.DecrementAsync(tenantId, normalizedDirectoryPath, ct);
        }

        private async Task ApplyDeleteSucceededTenantProjectionAsync(string tenantId, CancellationToken ct = default)
        {
            if (_tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
            {
                await tenantQuotaProjectionManager.ApplyDeleteSucceededProjectionAsync(tenantId, ct);
                return;
            }

            await _tenantQuotaManager.DecrementFileCountAsync(tenantId, ct);
        }

        private async Task ApplyDeleteSucceededDirectoryProjectionAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            var normalizedDirectoryPath = DirectoryPathNormalizer.Normalize(directoryPath);
            if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
            {
                await directoryQuotaProjectionManager.ApplyDeleteSucceededProjectionAsync(tenantId, normalizedDirectoryPath, ct);
                return;
            }

            await _quotaMaintenanceStore.DecrementAsync(tenantId, normalizedDirectoryPath, ct);
        }

        private async Task RollbackDeleteSucceededTenantProjectionAsync(string tenantId, CancellationToken ct = default)
        {
            if (_tenantQuotaManager is ITenantQuotaProjectionManager tenantQuotaProjectionManager)
            {
                await tenantQuotaProjectionManager.RollbackDeleteSucceededProjectionAsync(tenantId, ct);
                return;
            }

            if (_tenantQuotaManager is ITenantQuotaCompensationManager tenantQuotaCompensationManager)
            {
                await tenantQuotaCompensationManager.CompensateIncrementFileCountAsync(tenantId, ct);
                return;
            }

            await _tenantQuotaManager.IncrementFileCountAsync(tenantId, ct);
        }

        private async Task RollbackDeleteSucceededDirectoryProjectionAsync(string tenantId, string directoryPath, CancellationToken ct = default)
        {
            var normalizedDirectoryPath = DirectoryPathNormalizer.Normalize(directoryPath);
            if (_directoryQuotaManager is IDirectoryQuotaProjectionManager directoryQuotaProjectionManager)
            {
                await directoryQuotaProjectionManager.RollbackDeleteSucceededProjectionAsync(tenantId, normalizedDirectoryPath, ct);
                return;
            }

            await _quotaMaintenanceStore.ForceIncrementAsync(tenantId, normalizedDirectoryPath, ct);
        }

        private async Task RollbackRebuiltFileQuotaCompensationAsync(
            FileMetadata metadata,
            bool tenantRestoreReservation,
            bool directoryRestoreReservation,
            bool tenantCompensationApplied,
            bool directoryCompensationApplied)
        {
            var normalizedDirectoryPath = DirectoryPathNormalizer.Normalize(metadata.DirectoryPath);

            if (directoryCompensationApplied)
            {
                try
                {
                    if (_directoryQuotaManager is IDirectoryQuotaProjectionManager)
                        await RollbackAcceptedDirectoryProjectionAsync(
                        metadata.TenantId,
                        normalizedDirectoryPath,
                        directoryRestoreReservation,
                        default);
                    else
                        await _quotaMaintenanceStore.DecrementAsync(metadata.TenantId, normalizedDirectoryPath, default);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Failed to rollback directory quota compensation for orphaned file rebuild. Tenant={TenantId}, Directory={DirectoryPath}, FileKey={FileKey}",
                        metadata.TenantId,
                        normalizedDirectoryPath,
                        metadata.FileKey);
                }
            }

            if (tenantCompensationApplied)
            {
                try
                {
                    if (_tenantQuotaManager is ITenantQuotaProjectionManager)
                        await RollbackAcceptedTenantProjectionAsync(metadata.TenantId, tenantRestoreReservation, default);
                    else
                        await _tenantQuotaManager.DecrementFileCountAsync(metadata.TenantId, default);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Failed to rollback tenant quota compensation for orphaned file rebuild. Tenant={TenantId}, FileKey={FileKey}",
                        metadata.TenantId,
                        metadata.FileKey);
                }
            }
        }

        /// <inheritdoc/>
        public async Task ReconcileQuotaCountsAsync(string tenantId, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            // When the built-in projection, quota maintenance store, and both quota managers share
            // one repository, reconcile directly from a single pinned snapshot using disk-based
            // active-directory aggregation. Other combinations fall back to the paged scan.
            if (_projectionStore is MetadataRepositoryQueueProjectionStore metadataProjectionStore
                && _quotaMaintenanceStore is DirectoryQuotaRepositoryProjectionMaintenanceStore builtInQuotaMaintenanceStore
                && _tenantQuotaManager is TenantQuotaManager builtInTenantQuotaManager
                && _directoryQuotaManager is DirectoryQuotaManager builtInDirectoryQuotaManager
                && ReferenceEquals(builtInTenantQuotaManager.BuiltInRepository, builtInQuotaMaintenanceStore.Repository)
                && ReferenceEquals(builtInDirectoryQuotaManager.BuiltInRepository, builtInQuotaMaintenanceStore.Repository))
            {
                using (var snapshot = metadataProjectionStore.Repository.OpenProjectionSnapshot(tenantId, ct))
                {
                    await builtInQuotaMaintenanceStore
                        .ReconcileSnapshotCountsAsync(tenantId, snapshot.ReadActiveQuotaGroups(ct), ct)
                        .ConfigureAwait(false);
                }

                return;
            }

            // Custom stores fall back to a paged scan that accumulates both counts in one
            // pass; that scan is not atomic, which is acceptable here because the counts repair quota
            // drift and are already best-effort against concurrent adds and deletes.
            var expectedTenantCount = 0;
            var expectedDirectoryCounts = new Dictionary<string, int>(StringComparer.Ordinal);

            if (_projectionStore is MetadataRepositoryQueueProjectionStore store)
            {
                using (var snapshot = store.Repository.OpenProjectionSnapshot(tenantId, ct))
                {
                    expectedTenantCount = snapshot.AccumulateActiveQuotas(expectedDirectoryCounts, ct);
                }
            }
            else
            {
                await foreach (var page in ProjectionPageScan
                    .EnumerateAsync(_projectionStore, tenantId, ProjectionPageScan.DefaultPageSize, ct)
                    .ConfigureAwait(false))
                {
                    foreach (var metadata in page)
                    {
                        if (!ActiveQuotaMetadata.CountsTowardActiveQuota(metadata))
                            continue;

                        expectedTenantCount++;

                        var directoryPath = DirectoryPathNormalizer.Normalize(metadata.DirectoryPath);
                        expectedDirectoryCounts.TryGetValue(directoryPath, out var existingCount);
                        expectedDirectoryCounts[directoryPath] = existingCount + 1;
                    }
                }
            }

            var directoryQuotaReconciliationManager = _directoryQuotaManager as IDirectoryQuotaReconciliationManager;

            async Task SetDirectoryCountAsync(string directoryPath, int expectedCount)
            {
                if (directoryQuotaReconciliationManager != null)
                {
                    await directoryQuotaReconciliationManager.SetFileCountAsync(tenantId, directoryPath, expectedCount, ct);
                }
                else
                {
                    await _quotaMaintenanceStore.SetProjectedCountAsync(tenantId, directoryPath, expectedCount, ct);
                }
            }

            foreach (var existingQuota in await _quotaMaintenanceStore.GetQuotaRowsAsync(tenantId, ct))
            {
                if (string.IsNullOrWhiteSpace(existingQuota.DirectoryPath)
                    || string.Equals(existingQuota.DirectoryPath, tenantId, StringComparison.Ordinal))
                {
                    continue;
                }

                var directoryPath = existingQuota.DirectoryPath;
                if (expectedDirectoryCounts.TryGetValue(directoryPath, out var expectedDirectoryCount))
                {
                    expectedDirectoryCounts.Remove(directoryPath);
                    await SetDirectoryCountAsync(directoryPath, expectedDirectoryCount);
                    continue;
                }

                if (!HasExplicitQuotaLimit(existingQuota))
                {
                    if (existingQuota.CurrentCount != 0 && directoryQuotaReconciliationManager != null)
                        await directoryQuotaReconciliationManager.SetFileCountAsync(tenantId, directoryPath, 0, ct);

                    await _quotaMaintenanceStore.RemoveQuotaAsync(tenantId, directoryPath, ct);
                    continue;
                }

                await SetDirectoryCountAsync(directoryPath, 0);
            }

            foreach (var expectedDirectory in expectedDirectoryCounts)
                await SetDirectoryCountAsync(expectedDirectory.Key, expectedDirectory.Value);

            if (_tenantQuotaManager is ITenantQuotaReconciliationManager tenantQuotaReconciliationManager)
                await tenantQuotaReconciliationManager.SetFileCountAsync(tenantId, expectedTenantCount, ct);
        }

        /// <inheritdoc/>
        public async Task ReconcileAllQuotaCountsAsync(CancellationToken ct = default)
        {
            var reconcileTenantIds = new HashSet<string>(
                await GetMetadataTenantIdsSnapshotAsync(ct),
                StringComparer.Ordinal);

            if (_tenantManager != null)
            {
                foreach (var quotaTenantId in await GetQuotaTenantIdsSnapshotAsync(ct))
                {
                    ct.ThrowIfCancellationRequested();
                    var tenant = await _tenantManager.TryGetTenantAsync(quotaTenantId, ct);
                    if (tenant != null)
                        reconcileTenantIds.Add(quotaTenantId);
                }
            }

            foreach (var tenantId in reconcileTenantIds)
            {
                ct.ThrowIfCancellationRequested();
                await ReconcileQuotaCountsAsync(tenantId, ct);
            }
        }

        private async Task PruneZeroCountUnlimitedQuotaEntriesAsync(string tenantId, CancellationToken ct = default)
        {
            if (_quotaMaintenanceStore is DirectoryQuotaRepositoryProjectionMaintenanceStore builtInQuotaMaintenanceStore)
            {
                await builtInQuotaMaintenanceStore.Repository.PruneDefaultZeroCountsAsync(tenantId, ct).ConfigureAwait(false);
                return;
            }

            var quotas = (await _quotaMaintenanceStore.GetQuotaRowsAsync(tenantId, ct)).ToArray();

            foreach (var quota in quotas)
            {
                ct.ThrowIfCancellationRequested();

                if (string.IsNullOrWhiteSpace(quota.DirectoryPath))
                    continue;

                if (quota.CurrentCount != 0)
                    continue;

                if (HasExplicitQuotaLimit(quota))
                    continue;

                    await _quotaMaintenanceStore.RemoveQuotaAsync(tenantId, quota.DirectoryPath, ct);
            }
        }

        private static bool HasExplicitQuotaLimit(DirectoryQuota quota)
        {
            if (quota == null)
                throw new ArgumentNullException(nameof(quota));

            // Disabled rows with MaxCount == 0 are still configured quotas and must survive
            // pruning; only untouched enabled/unlimited rows are stale.
            return quota.MaxCount > 0 || !quota.Enabled;
        }

        /// <inheritdoc/>
        public async Task CleanupTimedOutProcessingFilesAsync(TimeSpan timeout, CancellationToken ct = default)
        {
            _logger.LogInformation("Starting cleanup of timed-out processing files (timeout: {Timeout})", timeout);

            var resetCount = 0;
            var tenantIds = await GetMetadataTenantIdsSnapshotAsync(ct);
            var nowUtc = DateTime.UtcNow;

            foreach (var tenantId in tenantIds)
            {
                ct.ThrowIfCancellationRequested();
                resetCount += await ResetTimedOutForTenantAsync(tenantId, timeout, nowUtc, ct);
            }

            Interlocked.Add(ref _timedOutFilesReset, resetCount);
            _logger.LogInformation("Reset {Count} timed-out processing files to Pending", resetCount);
        }

        /// <inheritdoc/>
        public async Task CleanupFilesByStatusAsync(
            TimeSpan? processingTimeout,
            TimeSpan? failedRetentionPeriod,
            CancellationToken ct = default)
        {
            if (processingTimeout == null && failedRetentionPeriod == null)
                return;

            _logger.LogInformation(
                "Starting combined file status cleanup (timeout={Timeout}, failedRetention={Failed})",
                processingTimeout, failedRetentionPeriod);

            var now = DateTime.UtcNow;
            var failedCutoff = failedRetentionPeriod.HasValue && _permanentlyFailedDisposition != PermanentlyFailedDisposition.Keep
                ? now - failedRetentionPeriod.Value
                : (DateTime?)null;

            int resetCount = 0, removedFailed = 0;
            long spaceFreed = 0;

            var tenantIds = await GetMetadataTenantIdsSnapshotAsync(ct);
            foreach (var tenantId in tenantIds)
            {
                ct.ThrowIfCancellationRequested();
                if (processingTimeout.HasValue)
                    resetCount += await ResetTimedOutForTenantAsync(tenantId, processingTimeout.Value, now, ct);

                if (failedCutoff.HasValue)
                {
                    var tenantResult = await CleanupPermanentlyFailedForTenantAsync(tenantId, failedCutoff.Value, ct);
                    removedFailed += tenantResult.RemovedCount;
                    spaceFreed += tenantResult.SpaceFreed;
                }
            }

            Interlocked.Add(ref _timedOutFilesReset, resetCount);
            Interlocked.Add(ref _permanentlyFailedFilesRemoved, removedFailed);
            Interlocked.Add(ref _spaceFreed, spaceFreed);

            _logger.LogInformation(
                "Combined cleanup completed: {TimedOut} timed-out reset, {Failed} permanently failed disposition applied, {SpaceFreed} bytes freed",
                resetCount, removedFailed, spaceFreed);
        }

        private async Task<int> ResetTimedOutForTenantAsync(
            string tenantId,
            TimeSpan timeout,
            DateTime nowUtc,
            CancellationToken ct = default)
        {
            int resetCount = 0;

            while (true)
            {
                var iterationStartedAt = Stopwatch.GetTimestamp();
                var result = await _processingTimeoutRecoveryService.RecoverTimedOutFilesAsync(
                    tenantId,
                    _statusCleanupBatchSizePerTenant,
                    nowUtc,
                    timeout,
                    ct).ConfigureAwait(false);
                RecordStatusCleanupIteration("timeout_reset", tenantId, result.CandidateCount, iterationStartedAt);
                resetCount += result.RecoveredCount;

                // A full batch that did not fully recover would keep the same candidates eligible,
                // so stop instead of re-reading the same batch for the rest of the cleanup cycle.
                if (!result.GateAcquired
                    || result.CandidateCount < _statusCleanupBatchSizePerTenant
                    || result.RecoveredCount < result.CandidateCount)
                    break;
            }

            return resetCount;
        }

        private async Task<(int RemovedCount, long SpaceFreed)> CleanupCompletedForTenantAsync(
            string tenantId,
            DateTime completedCutoffUtc,
            CancellationToken ct = default)
        {
            int removedCount = 0;
            long spaceFreed = 0;
            var physicalPathExistsCache = new Dictionary<string, PhysicalFilePresence>(_pathComparer);
            var blockedFileKeys = new HashSet<string>(StringComparer.Ordinal);

            while (true)
            {
                var iterationStartedAt = Stopwatch.GetTimestamp();
                var batch = _queueEventJournal != null
                    ? await GetJournalCompletedCleanupBatchAsync(
                        tenantId,
                        completedCutoffUtc,
                        blockedFileKeys,
                        ct).ConfigureAwait(false)
                    : await _projectionCleanupStore.GetCompletedFilesOlderThanAsync(
                        tenantId,
                        completedCutoffUtc,
                        _statusCleanupBatchSizePerTenant,
                        blockedFileKeys,
                        ct).ConfigureAwait(false);
                if (batch.Count == 0)
                {
                    RecordStatusCleanupIteration("completed_cleanup", tenantId, 0, iterationStartedAt);
                    break;
                }

                foreach (var metadata in batch)
                {
                    if (!metadata.CompletedAt.HasValue)
                    {
                        blockedFileKeys.Add(metadata.FileKey);
                        continue;
                    }

                    var physicalFilePresence = GetCachedPhysicalFilePresence(metadata, physicalPathExistsCache);
                    if (physicalFilePresence == PhysicalFilePresence.Unknown)
                    {
                        if (IsPurgeMetadataOnlyRetiredVolume(metadata.VolumeId))
                        {
                            try
                            {
                                await PurgeCompletedMetadataOnlyForRetiredVolumeAsync(metadata, ct).ConfigureAwait(false);
                                removedCount++;
                                continue;
                            }
                            catch (OperationCanceledException) when (ct.IsCancellationRequested)
                            {
                                throw;
                            }
                            catch (Exception ex)
                            {
                                _logger.LogWarning(
                                    ex,
                                    "Failed to purge metadata for completed file on retired volume. Tenant={TenantId}, Volume={VolumeId}, FileKey={FileKey}",
                                    metadata.TenantId,
                                    metadata.VolumeId,
                                    metadata.FileKey);
                            }
                        }

                        blockedFileKeys.Add(metadata.FileKey);
                        continue;
                    }

                    if (!_volumes.TryGetValue(metadata.VolumeId, out var volume))
                    {
                        blockedFileKeys.Add(metadata.FileKey);
                        continue;
                    }

                    var physicalFileExists = physicalFilePresence == PhysicalFilePresence.Exists;

                    try
                    {
                        if (physicalFileExists)
                        {
                            try
                            {
                                await volume.DeleteAsync(metadata.PhysicalPath, ct);
                                physicalPathExistsCache[metadata.PhysicalPath] = PhysicalFilePresence.Missing;
                            }
                            catch (Exception ex) when (!RefreshCachedPhysicalFileExists(metadata.PhysicalPath, physicalPathExistsCache))
                            {
                                _logger.LogDebug(
                                    ex,
                                    "DeleteAsync threw after removing completed file {PhysicalPath}",
                                    metadata.PhysicalPath);
                            }

                            if (RefreshCachedPhysicalFileExists(metadata.PhysicalPath, physicalPathExistsCache))
                                throw new IOException($"Failed to delete physical file {metadata.PhysicalPath}");

                            spaceFreed += metadata.FileSize;
                        }

                        if (_queueEventJournal != null)
                        {
                            var deleteSucceededAtUtc = DateTime.UtcNow;
                            if (metadata.Status == FileProcessingStatus.DeleteRequested)
                            {
                                await _queueEventJournal.AppendAsync(
                                    CreateDeleteSucceededEvent(metadata, deleteSucceededAtUtc),
                                    ct).ConfigureAwait(false);
                            }
                            else
                            {
                                var deleteRequestedAtUtc = deleteSucceededAtUtc.AddTicks(-1);
                                await _queueEventJournal.AppendBatchAsync(
                                    new[]
                                    {
                                        CreateDeleteRequestedEvent(metadata, deleteRequestedAtUtc),
                                        CreateDeleteSucceededEvent(metadata, deleteSucceededAtUtc),
                                    },
                                    ct).ConfigureAwait(false);
                            }

                            var metadataTransitionApplied = await _projectionCleanupStore.TryMarkDeleteSucceededAsync(
                                metadata.TenantId,
                                metadata.FileKey,
                                metadata.CompletedAt.Value,
                                deleteSucceededAtUtc,
                                ct).ConfigureAwait(false);
                            if (!metadataTransitionApplied
                                && !await WasMetadataDeleteSucceededConcurrentlyAsync(metadata, deleteSucceededAtUtc, ct).ConfigureAwait(false)
                                && !await TryConvergeMissingFileToDeleteSucceededAsync(metadata, deleteSucceededAtUtc, ct).ConfigureAwait(false))
                            {
                                throw new InvalidOperationException($"Failed to mark completed file {metadata.FileKey} as delete-succeeded after physical deletion.");
                            }
                        }
                        else
                        {
                            await FinalizeCompletedWithoutJournalAsync(metadata, ct).ConfigureAwait(false);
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
                            "Failed to cleanup completed file. Tenant={TenantId}, FileKey={FileKey}",
                            metadata.TenantId,
                            metadata.FileKey);
                        blockedFileKeys.Add(metadata.FileKey);
                        continue;
                    }

                    blockedFileKeys.Add(metadata.FileKey);
                    removedCount++;
                }

                RecordStatusCleanupIteration("completed_cleanup", tenantId, batch.Count, iterationStartedAt);

                if (batch.Count < _statusCleanupBatchSizePerTenant)
                    break;
            }

            return (removedCount, spaceFreed);
        }

        private async Task<IReadOnlyList<FileMetadata>> GetJournalCompletedCleanupBatchAsync(
            string tenantId,
            DateTime completedCutoffUtc,
            ISet<string> blockedFileKeys,
            CancellationToken ct)
        {
            var deleteRequestedBatch = await _projectionCleanupStore.GetDeleteRequestedFilesOlderThanAsync(
                tenantId,
                completedCutoffUtc,
                _statusCleanupBatchSizePerTenant,
                blockedFileKeys,
                ct).ConfigureAwait(false);
            if (deleteRequestedBatch.Count >= _statusCleanupBatchSizePerTenant)
                return deleteRequestedBatch;

            var excludedFileKeys = new HashSet<string>(blockedFileKeys, StringComparer.Ordinal);
            foreach (var metadata in deleteRequestedBatch)
            {
                if (!string.IsNullOrWhiteSpace(metadata.FileKey))
                    excludedFileKeys.Add(metadata.FileKey);
            }

            var completedBatch = await _projectionCleanupStore.GetCompletedFilesOlderThanAsync(
                tenantId,
                completedCutoffUtc,
                _statusCleanupBatchSizePerTenant - deleteRequestedBatch.Count,
                excludedFileKeys,
                ct).ConfigureAwait(false);

            if (completedBatch.Count == 0)
                return deleteRequestedBatch;

            return deleteRequestedBatch.Concat(completedBatch).ToArray();
        }

        private async Task<(int RemovedCount, long SpaceFreed)> CleanupPermanentlyFailedForTenantAsync(
            string tenantId,
            DateTime failedCutoffUtc,
            CancellationToken ct = default)
        {
            int removedCount = 0;
            long spaceFreed = 0;
            var physicalPathExistsCache = new Dictionary<string, PhysicalFilePresence>(_pathComparer);
            var blockedFileKeys = new HashSet<string>(StringComparer.Ordinal);

            while (true)
            {
                var iterationStartedAt = Stopwatch.GetTimestamp();
                var batch = await _projectionCleanupStore.GetPermanentlyFailedFilesOlderThanAsync(
                    tenantId,
                    failedCutoffUtc,
                    _statusCleanupBatchSizePerTenant,
                    blockedFileKeys,
                    ct);
                if (batch.Count == 0)
                {
                    RecordStatusCleanupIteration("failed_cleanup", tenantId, 0, iterationStartedAt);
                    break;
                }

                foreach (var metadata in batch)
                {
                    if (!metadata.LastFailedAt.HasValue)
                    {
                        blockedFileKeys.Add(metadata.FileKey);
                        continue;
                    }

                    var normalizedDirectoryPath = DirectoryPathNormalizer.Normalize(metadata.DirectoryPath);
                    if (string.IsNullOrWhiteSpace(metadata.DirectoryPath))
                    {
                        _logger.LogWarning(
                            "Encountered empty directory path in metadata during cleanup. Falling back to root '/'. Tenant={TenantId}, FileKey={FileKey}",
                            metadata.TenantId,
                            metadata.FileKey);
                    }

                    var physicalFilePresence = GetCachedPhysicalFilePresence(metadata, physicalPathExistsCache);
                    if (physicalFilePresence == PhysicalFilePresence.Unknown)
                    {
                        if (IsPurgeMetadataOnlyRetiredVolume(metadata.VolumeId))
                        {
                            try
                            {
                                if (!await PurgePermanentlyFailedMetadataOnlyForRetiredVolumeAsync(
                                    metadata,
                                    normalizedDirectoryPath,
                                    ct).ConfigureAwait(false))
                                {
                                    blockedFileKeys.Add(metadata.FileKey);
                                    continue;
                                }

                                removedCount++;
                                continue;
                            }
                            catch (OperationCanceledException) when (ct.IsCancellationRequested)
                            {
                                throw;
                            }
                            catch (Exception ex)
                            {
                                _logger.LogWarning(
                                    ex,
                                    "Failed to purge metadata for permanently-failed file on retired volume. Tenant={TenantId}, Volume={VolumeId}, FileKey={FileKey}",
                                    metadata.TenantId,
                                    metadata.VolumeId,
                                    metadata.FileKey);
                            }
                        }

                        blockedFileKeys.Add(metadata.FileKey);
                        continue;
                    }

                    if (!_volumes.TryGetValue(metadata.VolumeId, out var volume))
                    {
                        blockedFileKeys.Add(metadata.FileKey);
                        continue;
                    }

                    var physicalFileExists = physicalFilePresence == PhysicalFilePresence.Exists;

                    var directoryQuotaDecremented = false;
                    var tenantQuotaDecremented = false;
                    var metadataTransitionApplied = false;
                    var deadLetterMoveApplied = false;
                    string? deadLetterPhysicalPath = null;
                    try
                    {
                        switch (_permanentlyFailedDisposition)
                        {
                            case PermanentlyFailedDisposition.Keep:
                                blockedFileKeys.Add(metadata.FileKey);
                                continue;

                            case PermanentlyFailedDisposition.Delete:
                            {
                                if (physicalFileExists)
                                {
                                    try
                                    {
                                        await volume.DeleteAsync(metadata.PhysicalPath, ct);
                                        physicalPathExistsCache[metadata.PhysicalPath] = PhysicalFilePresence.Missing;
                                    }
                                    catch (Exception ex) when (!RefreshCachedPhysicalFileExists(metadata.PhysicalPath, physicalPathExistsCache))
                                    {
                                        _logger.LogDebug(
                                            ex,
                                            "DeleteAsync threw after removing permanently-failed file {PhysicalPath}",
                                            metadata.PhysicalPath);
                                    }

                                    if (RefreshCachedPhysicalFileExists(metadata.PhysicalPath, physicalPathExistsCache))
                                        throw new IOException($"Failed to delete physical file {metadata.PhysicalPath}");

                                    spaceFreed += metadata.FileSize;
                                }

                                if (_queueEventJournal != null)
                                {
                                    var deleteRequestedAtUtc = DateTime.UtcNow;
                                    var deleteSucceededAtUtc = deleteRequestedAtUtc.AddTicks(1);
                                    await _queueEventJournal.AppendBatchAsync(
                                        new[]
                                        {
                                            CreateDeleteRequestedEvent(metadata, deleteRequestedAtUtc),
                                            CreateDeleteSucceededEvent(metadata, deleteSucceededAtUtc),
                                        },
                                        ct).ConfigureAwait(false);

                                    metadataTransitionApplied = await _projectionCleanupStore.TryMarkPermanentlyFailedDeleteSucceededAsync(
                                        metadata.TenantId,
                                        metadata.FileKey,
                                        metadata.LastFailedAt.Value,
                                        deleteSucceededAtUtc,
                                        ct).ConfigureAwait(false);
                                    if (!metadataTransitionApplied
                                        && !await WasMetadataDeleteSucceededConcurrentlyAsync(metadata, deleteSucceededAtUtc, ct).ConfigureAwait(false)
                                        && !await TryConvergeMissingFileToDeleteSucceededAsync(metadata, deleteSucceededAtUtc, ct).ConfigureAwait(false))
                                    {
                                        throw new InvalidOperationException($"Failed to mark permanently-failed file {metadata.FileKey} as delete-succeeded after physical deletion.");
                                    }
                                }

                                else
                                {
                                    await ApplyDeleteSucceededDirectoryProjectionAsync(metadata.TenantId, normalizedDirectoryPath, default);
                                    directoryQuotaDecremented = true;

                                    await ApplyDeleteSucceededTenantProjectionAsync(metadata.TenantId, default);
                                    tenantQuotaDecremented = true;

                                    metadataTransitionApplied = await _projectionCleanupStore.TryRemovePermanentlyFailedFileAsync(
                                        metadata.TenantId,
                                        metadata.FileKey,
                                        metadata.LastFailedAt.Value,
                                        ct);
                                    if (!metadataTransitionApplied)
                                    {
                                        if (await WasMetadataRemovedConcurrentlyAsync(metadata, ct).ConfigureAwait(false))
                                        {
                                            metadataTransitionApplied = true;
                                            _logger.LogDebug(
                                                "Metadata for permanently-failed file {FileKey} was already removed concurrently after physical deletion",
                                                metadata.FileKey);
                                        }
                                        else
                                        {
                                            blockedFileKeys.Add(metadata.FileKey);
                                            await RollbackProjectionCleanupAsync(
                                                metadata,
                                                normalizedDirectoryPath,
                                                restoreMetadata: false,
                                                tenantQuotaDecremented,
                                                directoryQuotaDecremented);
                                            continue;
                                        }
                                    }
                                }

                                break;
                            }

                            case PermanentlyFailedDisposition.MoveToDeadLetter:
                            {
                                var deadLetteredAtUtc = DateTime.UtcNow;
                                deadLetterPhysicalPath = physicalFileExists
                                    ? BuildDeadLetterPath(metadata, volume!, deadLetteredAtUtc)
                                    : metadata.PhysicalPath;

                                if (physicalFileExists && !PathsEqual(metadata.PhysicalPath, deadLetterPhysicalPath))
                                {
                                    await MoveFileAsync(metadata.PhysicalPath, deadLetterPhysicalPath, ct).ConfigureAwait(false);
                                    deadLetterMoveApplied = true;
                                    physicalPathExistsCache[metadata.PhysicalPath] = PhysicalFilePresence.Missing;
                                    physicalPathExistsCache[deadLetterPhysicalPath] = PhysicalFilePresence.Exists;
                                }
                                else if (!physicalFileExists)
                                {
                                    _logger.LogWarning(
                                        "Permanently failed file {FileKey} was already missing before dead-letter disposition; metadata will be transitioned without moving the file",
                                        metadata.FileKey);
                                }

                                if (_queueEventJournal != null)
                                {
                                    metadataTransitionApplied = await _projectionCleanupStore.TryMarkPermanentlyFailedDeadLetteredAsync(
                                        metadata.TenantId,
                                        metadata.FileKey,
                                        metadata.LastFailedAt.Value,
                                        deadLetteredAtUtc,
                                        deadLetterPhysicalPath,
                                        metadata.VolumeId,
                                        projectionApplied: false,
                                        ct).ConfigureAwait(false);
                                    if (!metadataTransitionApplied)
                                    {
                                        if (await WasMetadataDeadLetteredConcurrentlyAsync(metadata, deadLetterPhysicalPath, deadLetteredAtUtc, ct).ConfigureAwait(false))
                                        {
                                            metadataTransitionApplied = true;
                                        }
                                        else
                                        {
                                            throw new InvalidOperationException($"Failed to mark permanently-failed file {metadata.FileKey} as dead-lettered before journal append.");
                                        }
                                    }

                                    await _queueEventJournal.AppendAsync(
                                        CreateDeadLetteredEvent(metadata, deadLetterPhysicalPath, deadLetteredAtUtc),
                                        ct).ConfigureAwait(false);
                                }
                                else
                                {
                                    await ApplyDeleteSucceededDirectoryProjectionAsync(metadata.TenantId, normalizedDirectoryPath, default);
                                    directoryQuotaDecremented = true;

                                    await ApplyDeleteSucceededTenantProjectionAsync(metadata.TenantId, default);
                                    tenantQuotaDecremented = true;

                                    metadataTransitionApplied = await _projectionCleanupStore.TryMarkPermanentlyFailedDeadLetteredAsync(
                                        metadata.TenantId,
                                        metadata.FileKey,
                                        metadata.LastFailedAt.Value,
                                        deadLetteredAtUtc,
                                        deadLetterPhysicalPath,
                                        metadata.VolumeId,
                                        projectionApplied: true,
                                        ct).ConfigureAwait(false);
                                    if (!metadataTransitionApplied)
                                    {
                                        if (await WasMetadataDeadLetteredConcurrentlyAsync(metadata, deadLetterPhysicalPath, deadLetteredAtUtc, ct).ConfigureAwait(false))
                                        {
                                            metadataTransitionApplied = true;
                                        }
                                        else
                                        {
                                            throw new InvalidOperationException($"Failed to transition permanently-failed file {metadata.FileKey} to dead letter.");
                                        }
                                    }
                                }

                                break;
                            }

                            default:
                                throw new InvalidOperationException($"Unsupported permanently failed disposition: {_permanentlyFailedDisposition}");
                        }
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex,
                            "Failed to apply permanent-failure disposition. Tenant={TenantId}, Directory={DirectoryPath}, FileKey={FileKey}",
                            metadata.TenantId, normalizedDirectoryPath, metadata.FileKey);
                        blockedFileKeys.Add(metadata.FileKey);
                        await RollbackProjectionCleanupAsync(
                            metadata,
                            normalizedDirectoryPath,
                            restoreMetadata: metadataTransitionApplied,
                            tenantQuotaDecremented,
                            directoryQuotaDecremented);
                        if (deadLetterMoveApplied && deadLetterPhysicalPath != null)
                            await TryRollbackDeadLetterMoveAsync(metadata.PhysicalPath, deadLetterPhysicalPath);
                        continue;
                    }

                    removedCount++;
                }

                RecordStatusCleanupIteration("failed_cleanup", tenantId, batch.Count, iterationStartedAt);

                if (batch.Count < _statusCleanupBatchSizePerTenant)
                    break;
            }

            return (removedCount, spaceFreed);
        }

        private async Task FinalizeCompletedWithoutJournalAsync(FileMetadata metadata, CancellationToken ct)
        {
            var normalizedDirectoryPath = DirectoryPathNormalizer.Normalize(metadata.DirectoryPath);
            var directoryQuotaDecremented = false;
            var tenantQuotaDecremented = false;
            var metadataRemoved = false;

            try
            {
                await ApplyDeleteSucceededDirectoryProjectionAsync(metadata.TenantId, normalizedDirectoryPath, default);
                directoryQuotaDecremented = true;

                await ApplyDeleteSucceededTenantProjectionAsync(metadata.TenantId, default);
                tenantQuotaDecremented = true;

                metadataRemoved = await _projectionCleanupStore.TryRemoveCompletedFileAsync(
                    metadata.TenantId,
                    metadata.FileKey,
                    metadata.CompletedAt!.Value,
                    ct);
                if (!metadataRemoved)
                {
                    if (await WasMetadataRemovedConcurrentlyAsync(metadata, ct).ConfigureAwait(false))
                        return;

                    throw new InvalidOperationException($"Failed to remove completed metadata for file {metadata.FileKey}.");
                }
            }
            catch
            {
                await RollbackProjectionCleanupAsync(
                    metadata,
                    normalizedDirectoryPath,
                    restoreMetadata: metadataRemoved,
                    tenantQuotaDecremented,
                    directoryQuotaDecremented);
                throw;
            }
        }

        private async Task<bool> WasMetadataRemovedConcurrentlyAsync(FileMetadata metadata, CancellationToken ct)
        {
            var current = await _projectionStore.GetProjectedFileAsync(metadata.TenantId, metadata.FileKey, ct).ConfigureAwait(false);
            return current == null;
        }

        private async Task PurgeCompletedMetadataOnlyForRetiredVolumeAsync(FileMetadata metadata, CancellationToken ct)
        {
            if (_queueEventJournal != null)
            {
                var deleteSucceededAtUtc = DateTime.UtcNow;
                await _queueEventJournal.AppendBatchAsync(
                    new[]
                    {
                        CreateDeleteRequestedEvent(metadata, deleteSucceededAtUtc.AddTicks(-1)),
                        CreateDeleteSucceededEvent(metadata, deleteSucceededAtUtc),
                    },
                    ct).ConfigureAwait(false);

                var metadataTransitionApplied = await _projectionCleanupStore.TryMarkDeleteSucceededAsync(
                    metadata.TenantId,
                    metadata.FileKey,
                    metadata.CompletedAt!.Value,
                    deleteSucceededAtUtc,
                    ct).ConfigureAwait(false);
                if (!metadataTransitionApplied
                    && !await WasMetadataDeleteSucceededConcurrentlyAsync(metadata, deleteSucceededAtUtc, ct).ConfigureAwait(false))
                {
                    throw new InvalidOperationException($"Failed to mark completed file {metadata.FileKey} as delete-succeeded for retired volume metadata purge.");
                }

                return;
            }

            await FinalizeCompletedWithoutJournalAsync(metadata, ct).ConfigureAwait(false);
        }

        private async Task<bool> PurgePermanentlyFailedMetadataOnlyForRetiredVolumeAsync(
            FileMetadata metadata,
            string normalizedDirectoryPath,
            CancellationToken ct)
        {
            if (_queueEventJournal != null)
            {
                var deleteRequestedAtUtc = DateTime.UtcNow;
                var deleteSucceededAtUtc = deleteRequestedAtUtc.AddTicks(1);
                await _queueEventJournal.AppendBatchAsync(
                    new[]
                    {
                        CreateDeleteRequestedEvent(metadata, deleteRequestedAtUtc),
                        CreateDeleteSucceededEvent(metadata, deleteSucceededAtUtc),
                    },
                    ct).ConfigureAwait(false);

                var metadataTransitionApplied = await _projectionCleanupStore.TryMarkPermanentlyFailedDeleteSucceededAsync(
                    metadata.TenantId,
                    metadata.FileKey,
                    metadata.LastFailedAt!.Value,
                    deleteSucceededAtUtc,
                    ct).ConfigureAwait(false);
                if (!metadataTransitionApplied
                    && !await WasMetadataDeleteSucceededConcurrentlyAsync(metadata, deleteSucceededAtUtc, ct).ConfigureAwait(false))
                {
                    throw new InvalidOperationException($"Failed to mark permanently-failed file {metadata.FileKey} as delete-succeeded for retired volume metadata purge.");
                }

                return true;
            }

            var directoryQuotaDecremented = false;
            var tenantQuotaDecremented = false;
            try
            {
                await ApplyDeleteSucceededDirectoryProjectionAsync(metadata.TenantId, normalizedDirectoryPath, default);
                directoryQuotaDecremented = true;

                await ApplyDeleteSucceededTenantProjectionAsync(metadata.TenantId, default);
                tenantQuotaDecremented = true;

                var metadataRemoved = await _projectionCleanupStore.TryRemovePermanentlyFailedFileAsync(
                    metadata.TenantId,
                    metadata.FileKey,
                    metadata.LastFailedAt!.Value,
                    ct).ConfigureAwait(false);
                if (metadataRemoved || await WasMetadataRemovedConcurrentlyAsync(metadata, ct).ConfigureAwait(false))
                    return true;

                await RollbackProjectionCleanupAsync(
                    metadata,
                    normalizedDirectoryPath,
                    restoreMetadata: false,
                    tenantQuotaDecremented,
                    directoryQuotaDecremented).ConfigureAwait(false);
                return false;
            }
            catch
            {
                await RollbackProjectionCleanupAsync(
                    metadata,
                    normalizedDirectoryPath,
                    restoreMetadata: false,
                    tenantQuotaDecremented,
                    directoryQuotaDecremented).ConfigureAwait(false);
                throw;
            }
        }

        private async Task<bool> WasMetadataDeleteSucceededConcurrentlyAsync(
            FileMetadata metadata,
            DateTime deleteSucceededAtUtc,
            CancellationToken ct)
        {
            var current = await _projectionStore.GetProjectedFileAsync(metadata.TenantId, metadata.FileKey, ct).ConfigureAwait(false);
            if (current == null)
                return true;

            return current.Status == FileProcessingStatus.DeleteSucceeded
                && current.DeleteSucceededAt.HasValue
                && current.DeleteSucceededAt.Value >= deleteSucceededAtUtc;
        }

        private async Task<bool> TryConvergeMissingFileToDeleteSucceededAsync(
            FileMetadata metadata,
            DateTime deleteSucceededAtUtc,
            CancellationToken ct)
        {
            var current = await _projectionStore.GetProjectedFileAsync(metadata.TenantId, metadata.FileKey, ct).ConfigureAwait(false);
            if (current == null)
                return false;

            if (!PathsEqual(current.PhysicalPath, metadata.PhysicalPath))
                return false;

            if (TryConfirmPhysicalFileExists(current.PhysicalPath, out var physicalFileExists) && physicalFileExists)
                return false;

            if (!await _projectionCleanupStore.TryConvergeMissingFileToDeleteSucceededAsync(
                    metadata.TenantId,
                    metadata.FileKey,
                    metadata.PhysicalPath,
                    deleteSucceededAtUtc,
                    ct).ConfigureAwait(false))
            {
                return false;
            }

            _logger.LogWarning(
                "Converged metadata to DeleteSucceeded after physical deletion was confirmed but conditional cleanup projection was rejected. Tenant={TenantId}, FileKey={FileKey}, Path={PhysicalPath}",
                metadata.TenantId,
                metadata.FileKey,
                metadata.PhysicalPath);

            return true;
        }

        private static QueueEventRecord CreateDeleteSucceededEvent(FileMetadata metadata, DateTime deleteSucceededAtUtc)
        {
            return new QueueEventRecord
            {
                TenantId = metadata.TenantId,
                FileKey = metadata.FileKey,
                EventType = QueueEventType.DeleteSucceeded,
                OccurredAtUtc = deleteSucceededAtUtc,
                VolumeId = metadata.VolumeId,
                PhysicalPath = metadata.PhysicalPath,
                DirectoryPath = metadata.DirectoryPath,
                FileSize = metadata.FileSize,
                Status = FileProcessingStatus.DeleteSucceeded,
                ProcessingStartTimeUtc = metadata.ProcessingStartTime,
                RetryCount = metadata.RetryCount,
                OriginalFileName = metadata.OriginalFileName,
                FileExtension = metadata.FileExtension,
                ImportOperationId = ImportOperationMetadata.GetOperationId(metadata)
            };
        }

        private static QueueEventRecord CreateDeadLetteredEvent(
            FileMetadata metadata,
            string deadLetterPhysicalPath,
            DateTime deadLetteredAtUtc)
        {
            return new QueueEventRecord
            {
                TenantId = metadata.TenantId,
                FileKey = metadata.FileKey,
                EventType = QueueEventType.DeadLettered,
                OccurredAtUtc = deadLetteredAtUtc,
                VolumeId = metadata.VolumeId,
                PhysicalPath = deadLetterPhysicalPath,
                DirectoryPath = metadata.DirectoryPath,
                FileSize = metadata.FileSize,
                Status = FileProcessingStatus.DeadLettered,
                RetryCount = metadata.RetryCount,
                ErrorMessage = metadata.LastError,
                OriginalFileName = metadata.OriginalFileName,
                FileExtension = metadata.FileExtension,
                ImportOperationId = ImportOperationMetadata.GetOperationId(metadata)
            };
        }

        private static QueueEventRecord CreateDeleteRequestedEvent(FileMetadata metadata, DateTime deleteRequestedAtUtc)
        {
            return new QueueEventRecord
            {
                TenantId = metadata.TenantId,
                FileKey = metadata.FileKey,
                EventType = QueueEventType.DeleteRequested,
                OccurredAtUtc = deleteRequestedAtUtc,
                VolumeId = metadata.VolumeId,
                PhysicalPath = metadata.PhysicalPath,
                DirectoryPath = metadata.DirectoryPath,
                FileSize = metadata.FileSize,
                Status = FileProcessingStatus.DeleteRequested,
                ProcessingStartTimeUtc = metadata.ProcessingStartTime,
                RetryCount = metadata.RetryCount,
                OriginalFileName = metadata.OriginalFileName,
                FileExtension = metadata.FileExtension,
                ImportOperationId = ImportOperationMetadata.GetOperationId(metadata)
            };
        }

        private PhysicalFilePresence GetCachedPhysicalFilePresence(
            FileMetadata metadata,
            IDictionary<string, PhysicalFilePresence> cache)
        {
            if (cache.TryGetValue(metadata.PhysicalPath, out var presence))
                return presence;

            if (!_volumes.TryGetValue(metadata.VolumeId, out var volume))
            {
                _logger.LogWarning(
                    "Skipping cleanup because volume {VolumeId} is unavailable for file {FileKey}",
                    metadata.VolumeId,
                    metadata.FileKey);
                cache[metadata.PhysicalPath] = PhysicalFilePresence.Unknown;
                return PhysicalFilePresence.Unknown;
            }

            if (!volume.IsHealthy)
            {
                _logger.LogWarning(
                    "Skipping cleanup because volume {VolumeId} is unhealthy for file {FileKey}",
                    metadata.VolumeId,
                    metadata.FileKey);
                cache[metadata.PhysicalPath] = PhysicalFilePresence.Unknown;
                return PhysicalFilePresence.Unknown;
            }

            if (!TryConfirmPhysicalFileExists(metadata.PhysicalPath, out var exists))
            {
                _logger.LogWarning(
                    "Skipping cleanup because physical file existence could not be confirmed for file {FileKey}: {PhysicalPath}",
                    metadata.FileKey,
                    metadata.PhysicalPath);
                cache[metadata.PhysicalPath] = PhysicalFilePresence.Unknown;
                return PhysicalFilePresence.Unknown;
            }

            presence = exists ? PhysicalFilePresence.Exists : PhysicalFilePresence.Missing;
            cache[metadata.PhysicalPath] = presence;
            return presence;
        }

        private bool RefreshCachedPhysicalFileExists(string physicalPath, IDictionary<string, PhysicalFilePresence> cache)
        {
            if (!TryConfirmPhysicalFileExists(physicalPath, out var exists))
            {
                cache[physicalPath] = PhysicalFilePresence.Unknown;
                return true;
            }

            cache[physicalPath] = exists ? PhysicalFilePresence.Exists : PhysicalFilePresence.Missing;
            return exists;
        }

        private static IReadOnlyDictionary<string, RetiredVolumeDisposition> BuildRetiredVolumeDispositionMap(
            IEnumerable<RetiredVolumeOptions> retiredVolumes)
        {
            var map = new Dictionary<string, RetiredVolumeDisposition>(StringComparer.Ordinal);
            if (retiredVolumes == null)
                return map;

            foreach (var retiredVolume in retiredVolumes)
            {
                if (retiredVolume == null || string.IsNullOrWhiteSpace(retiredVolume.VolumeId))
                    continue;

                map[retiredVolume.VolumeId] = retiredVolume.Disposition;
            }

            return map;
        }

        private bool IsPurgeMetadataOnlyRetiredVolume(string volumeId)
        {
            return !string.IsNullOrWhiteSpace(volumeId)
                && _retiredVolumeDispositions.TryGetValue(volumeId, out var disposition)
                && disposition == RetiredVolumeDisposition.PurgeMetadataOnly;
        }

        private bool TryConfirmPhysicalFileExists(string physicalPath, out bool physicalFileExists)
        {
            return PhysicalFileProbe.TryConfirm(_fileSystem, physicalPath, out physicalFileExists);
        }

        private async Task RollbackProjectionCleanupAsync(
            FileMetadata metadata,
            string normalizedDirectoryPath,
            bool restoreMetadata,
            bool tenantQuotaDecremented,
            bool directoryQuotaDecremented)
        {
            if (directoryQuotaDecremented)
            {
                try
                {
                    await RollbackDeleteSucceededDirectoryProjectionAsync(metadata.TenantId, normalizedDirectoryPath, default);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Failed to restore directory quota after permanently-failed cleanup rollback. Tenant={TenantId}, Directory={DirectoryPath}, FileKey={FileKey}",
                        metadata.TenantId,
                        normalizedDirectoryPath,
                        metadata.FileKey);
                }
            }

            if (tenantQuotaDecremented)
            {
                try
                {
                    await RollbackDeleteSucceededTenantProjectionAsync(metadata.TenantId, default);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Failed to restore tenant quota after permanently-failed cleanup rollback. Tenant={TenantId}, FileKey={FileKey}",
                        metadata.TenantId,
                        metadata.FileKey);
                }
            }

            if (restoreMetadata)
            {
                try
                {
                    await _projectionStore.UpsertProjectedFileAsync(metadata, default).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Failed to restore metadata after permanently-failed cleanup rollback. Tenant={TenantId}, FileKey={FileKey}",
                        metadata.TenantId,
                        metadata.FileKey);
                }
            }
        }

        private async Task TryRollbackDeadLetterMoveAsync(string originalPath, string deadLetterPath)
        {
            try
            {
                if (!_fileSystem.File.Exists(deadLetterPath))
                    return;

                if (_fileSystem.File.Exists(originalPath))
                    return;

                await MoveFileAsync(deadLetterPath, originalPath, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogError(
                    ex,
                    "Failed to rollback dead-letter move from {DeadLetterPath} back to {OriginalPath}",
                    deadLetterPath,
                    originalPath);
            }
        }

        private async Task MoveFileAsync(string sourcePath, string destinationPath, CancellationToken ct)
        {
            if (PathsEqual(sourcePath, destinationPath))
                return;

            EnsureFileMoveStaysWithinRegisteredVolumeBoundary(sourcePath, destinationPath);

            var destinationDirectory = _fileSystem.Path.GetDirectoryName(destinationPath);
            if (!string.IsNullOrWhiteSpace(destinationDirectory) && !_fileSystem.Directory.Exists(destinationDirectory))
            {
                var destinationDirectoryPath = destinationDirectory!;
                _fileSystem.Directory.CreateDirectory(destinationDirectoryPath);
            }

            try
            {
                _fileSystem.File.Move(sourcePath, destinationPath);
                return;
            }
            catch (IOException) when (!_fileSystem.File.Exists(destinationPath))
            {
                using (var source = _fileSystem.File.Open(sourcePath, FileMode.Open, FileAccess.Read, FileShare.Read))
                using (var destination = _fileSystem.File.Open(destinationPath, FileMode.CreateNew, FileAccess.Write, FileShare.None))
                {
                    await source.CopyToAsync(destination, 81920, ct).ConfigureAwait(false);
                    await destination.FlushAsync(ct).ConfigureAwait(false);
                }

                _fileSystem.File.Delete(sourcePath);
            }
        }

        private string BuildDeadLetterPath(FileMetadata metadata, IStorageVolume volume, DateTime deadLetteredAtUtc)
        {
            var rootPath = _deadLetterOptions.RootPath;
            if (string.IsNullOrWhiteSpace(rootPath))
                rootPath = ".deadletter";

            if (_fileSystem.Path.IsPathRooted(rootPath))
            {
                throw new InvalidOperationException(
                    $"Dead-letter root path '{rootPath}' must be relative to the storage volume mount path.");
            }

            var deadLetterRoot = _fileSystem.Path.GetFullPath(_fileSystem.Path.Combine(volume.MountPath, rootPath));
            EnsurePathWithinVolumeMountPath(volume, deadLetterRoot, "dead-letter root");

            var parts = new List<string> { deadLetterRoot };

            if (_deadLetterOptions.IncludeTenantInPath)
                parts.Add(metadata.TenantId);

            if (_deadLetterOptions.IncludeDatePartition)
                parts.Add(deadLetteredAtUtc.ToString("yyyyMMdd"));

            var shardingDepth = Math.Max(0, _deadLetterOptions.ShardingDepth);
            for (var i = 0; i < shardingDepth; i++)
            {
                var start = i * 2;
                if (start + 1 >= metadata.FileKey.Length)
                    break;

                parts.Add(metadata.FileKey.Substring(start, 2));
            }

            var fileExtension = metadata.FileExtension ?? string.Empty;
            parts.Add(metadata.FileKey + fileExtension);
            var deadLetterPath = _fileSystem.Path.Combine(parts.ToArray());
            EnsurePathWithinVolumeMountPath(volume, deadLetterPath, "dead-letter path");
            return deadLetterPath;
        }

        private void EnsureFileMoveStaysWithinRegisteredVolumeBoundary(string sourcePath, string destinationPath)
        {
            var sourceVolume = FindVolumeContainingPath(sourcePath);
            if (sourceVolume == null)
                return;

            EnsurePathWithinVolumeMountPath(sourceVolume, destinationPath, "file move destination");
        }

        private IStorageVolume? FindVolumeContainingPath(string path)
        {
            foreach (var volume in _volumes.Values)
            {
                if (IsPathWithinVolumeMountPath(volume, path))
                    return volume;
            }

            return null;
        }

        private bool IsPathWithinVolumeMountPath(IStorageVolume volume, string path)
        {
            return FileSystemPathSanitizer.IsPathWithinBase(volume.MountPath, path);
        }

        private void EnsurePathWithinVolumeMountPath(IStorageVolume volume, string path, string pathRole)
        {
            if (IsPathWithinVolumeMountPath(volume, path))
                return;

            throw new InvalidOperationException(
                $"The {pathRole} '{path}' must stay within the mount path '{volume.MountPath}' for volume '{volume.VolumeId}'.");
        }

        private bool PathsEqual(string left, string right)
        {
            var normalizedLeft = _fileSystem.Path.GetFullPath(left);
            var normalizedRight = _fileSystem.Path.GetFullPath(right);
            return string.Equals(normalizedLeft, normalizedRight, _pathComparison);
        }

        private bool ShouldRepairExistingMetadataPath(string existingPath, string discoveredPath)
        {
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                return false;

            var normalizedExistingPath = NormalizePath(existingPath);
            var normalizedDiscoveredPath = NormalizePath(discoveredPath);
            if (normalizedExistingPath == null || normalizedDiscoveredPath == null)
                return false;

            if (!string.Equals(normalizedExistingPath, normalizedDiscoveredPath, StringComparison.OrdinalIgnoreCase))
                return false;

            if (string.Equals(normalizedExistingPath, normalizedDiscoveredPath, StringComparison.Ordinal))
                return false;

            return !_fileSystem.File.Exists(existingPath) && _fileSystem.File.Exists(discoveredPath);
        }

        private static FileMetadata CreatePathCorrectedMetadata(FileMetadata existingMetadata, FileMetadata recoveredMetadata)
        {
            var correctedMetadata = existingMetadata.Clone();
            correctedMetadata.VolumeId = recoveredMetadata.VolumeId;
            correctedMetadata.PhysicalPath = recoveredMetadata.PhysicalPath;
            correctedMetadata.DirectoryPath = recoveredMetadata.DirectoryPath;
            correctedMetadata.FileSize = recoveredMetadata.FileSize;
            correctedMetadata.FileExtension = recoveredMetadata.FileExtension;
            return correctedMetadata;
        }

        private async Task<bool> WasMetadataDeadLetteredConcurrentlyAsync(
            FileMetadata metadata,
            string deadLetterPhysicalPath,
            DateTime deadLetteredAtUtc,
            CancellationToken ct)
        {
            var current = await _projectionStore.GetProjectedFileAsync(metadata.TenantId, metadata.FileKey, ct).ConfigureAwait(false);
            if (current == null)
                return false;

            return current.Status == FileProcessingStatus.DeadLettered
                && current.DeadLetteredAt.HasValue
                && current.DeadLetteredAt.Value >= deadLetteredAtUtc
                && PathsEqual(current.PhysicalPath, deadLetterPhysicalPath);
        }

        private void RecordStatusCleanupIteration(
            string operation,
            string tenantId,
            int batchSize,
            long iterationStartedAt)
        {
            var elapsedStopwatchTicks = Stopwatch.GetTimestamp() - iterationStartedAt;
            var iteration = Interlocked.Increment(ref _statusCleanupIterationCount);
            Interlocked.Add(ref _statusCleanupIterationStopwatchTicks, elapsedStopwatchTicks);

            if (iteration % 128 != 1)
                return;

            var totalTicks = Interlocked.Read(ref _statusCleanupIterationStopwatchTicks);
            var avgMs = iteration > 0
                ? (totalTicks * 1000.0 / Stopwatch.Frequency) / iteration
                : 0;
            var elapsedMs = elapsedStopwatchTicks * 1000.0 / Stopwatch.Frequency;

            _logger.LogInformation(
                "Status cleanup iteration metrics: Operation={Operation}, Tenant={TenantId}, BatchSize={BatchSize}, IterationMs={IterationMs:F3}, AvgIterationMs={AvgIterationMs:F3}, TotalIterations={TotalIterations}",
                operation,
                tenantId,
                batchSize,
                elapsedMs,
                avgMs,
                iteration);
        }

        /// <inheritdoc/>
        public Task<CleanupStatistics> GetCleanupStatisticsAsync(CancellationToken ct = default)
        {
            return Task.FromResult(new CleanupStatistics
            {
                EmptyDirectoriesRemoved = Volatile.Read(ref _emptyDirectoriesRemoved),
                CompletedRecordsRemoved = Volatile.Read(ref _completedRecordsRemoved),
                PermanentlyFailedFilesRemoved = Volatile.Read(ref _permanentlyFailedFilesRemoved),
                // Orphaned files are recovered and re-queued, never deleted by cleanup.
                OrphanedFilesRemoved = 0,
                OrphanedFilesRecovered = Volatile.Read(ref _orphanedFilesRecovered),
                TimedOutFilesReset = Volatile.Read(ref _timedOutFilesReset),
                SpaceFreed = Interlocked.Read(ref _spaceFreed)
            });
        }

        /// <inheritdoc/>
        public async Task<DatabaseOptimizationResult> OptimizeDatabasesAsync(CancellationToken ct = default)
        {
            _logger.LogWarning("Starting database optimization. This operation can be time-consuming for large databases.");
            _logger.LogWarning("Tenant operations will be BLOCKED during optimization. Run during low-activity periods.");

            var result = new DatabaseOptimizationResult
            {
                MetadataDatabasesOptimized = 0,
                QuotaDatabasesOptimized = 0,
                SpaceReclaimed = 0,
                SizeBefore = 0,
                SizeAfter = 0
            };

            // Get all tenant IDs from metadata databases
            var metadataTenantIds = await GetMetadataTenantIdsSnapshotAsync(ct);

            // Optimize metadata databases (per-tenant, thread-safe)
            var metadataProcessed = 0;
            foreach (var tenantId in metadataTenantIds)
            {
                ct.ThrowIfCancellationRequested();

                try
                {
                    var (sizeBefore, sizeAfter) = await _metadataMaintenanceStore.OptimizeDatabaseAsync(tenantId, ct);

                    if (sizeBefore > 0) // Only count if database exists
                    {
                        result.SizeBefore += sizeBefore;
                        result.SizeAfter += sizeAfter;
                        result.SpaceReclaimed += (sizeBefore - sizeAfter);
                        result.MetadataDatabasesOptimized++;
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to optimize metadata database for tenant {TenantId}", tenantId);
                }

                metadataProcessed++;
                if (_databaseOptimizationPauseBetweenBatches > TimeSpan.Zero
                    && metadataProcessed % _databaseOptimizationTenantBatchSize == 0)
                {
                    await Task.Delay(_databaseOptimizationPauseBetweenBatches, ct);
                }
            }

            // Get all tenant IDs from quota databases
            var quotaTenantIds = await GetQuotaTenantIdsSnapshotAsync(ct);

            // Optimize quota databases (per-tenant, thread-safe)
            var quotaProcessed = 0;
            foreach (var tenantId in quotaTenantIds)
            {
                ct.ThrowIfCancellationRequested();

                try
                {
                    var (sizeBefore, sizeAfter) = await _quotaMaintenanceStore.OptimizeDatabaseAsync(tenantId, ct);

                    if (sizeBefore > 0) // Only count if database exists
                    {
                        result.SizeBefore += sizeBefore;
                        result.SizeAfter += sizeAfter;
                        result.SpaceReclaimed += (sizeBefore - sizeAfter);
                        result.QuotaDatabasesOptimized++;
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to optimize quota database for tenant {TenantId}", tenantId);
                }

                quotaProcessed++;
                if (_databaseOptimizationPauseBetweenBatches > TimeSpan.Zero
                    && quotaProcessed % _databaseOptimizationTenantBatchSize == 0)
                {
                    await Task.Delay(_databaseOptimizationPauseBetweenBatches, ct);
                }
            }

            _logger.LogInformation("Database optimization completed. Total databases: {Total}, Metadata: {Metadata}, Quota: {Quota}, Space reclaimed: {SpaceMB:F2} MB ({Percentage:F1}%)",
                result.MetadataDatabasesOptimized + result.QuotaDatabasesOptimized,
                result.MetadataDatabasesOptimized,
                result.QuotaDatabasesOptimized,
                result.SpaceReclaimedMB,
                result.PercentageReclaimed);

            return result;
        }

        /// <summary>
        /// Cleans up SQLite corruption backup files left over from database rebuild operations.
        /// These are files named like "metadata.db.corrupted.{timestamp}" or "quotas.db.corrupted.{timestamp}"
        /// that accumulate inside each tenant's subdirectory when a corrupted database is rebuilt.
        /// </summary>
        /// <param name="ct">Cancellation token.</param>
        /// <returns>Number of backup files removed and space freed in bytes.</returns>
        public Task<(int FilesRemoved, long SpaceFreed)> CleanupInvalidDatabaseFilesAsync(CancellationToken ct = default)
        {
            _logger.LogInformation("Starting cleanup of SQLite corruption backup files...");

            var (metaFiles, metaSpace) = CleanupCorruptedDatabaseBackups(_metadataDirectory, ct);
            var (quotaFiles, quotaSpace) = CleanupCorruptedDatabaseBackups(_quotaDirectory, ct);

            var filesRemoved = metaFiles + quotaFiles;
            var spaceFreed = metaSpace + quotaSpace;

            _logger.LogInformation("Corruption backup cleanup completed. Files removed: {FilesRemoved}, Space freed: {SpaceMB:F2} MB",
                filesRemoved, spaceFreed / 1024.0 / 1024.0);

            return Task.FromResult((filesRemoved, spaceFreed));
        }

        /// <summary>
        /// Cleans up SQLite corruption backup files (*.corrupted.*) inside each tenant subdirectory.
        /// Each tenant directory lives under <paramref name="rootDirectory"/>/{tenantId}/.
        /// </summary>
        private (int FilesRemoved, long SpaceFreed) CleanupCorruptedDatabaseBackups(string rootDirectory, CancellationToken ct = default)
        {
            var filesRemoved = 0;
            long spaceFreed = 0;

            if (!_fileSystem.Directory.Exists(rootDirectory))
                return (0, 0);

            // Each tenant has its own subdirectory; scan all of them.
            foreach (var tenantDir in _fileSystem.Directory.EnumerateDirectories(rootDirectory))
            {
                ct.ThrowIfCancellationRequested();

                foreach (var filePath in _fileSystem.Directory.EnumerateFiles(tenantDir))
                {
                    ct.ThrowIfCancellationRequested();

                    var fileName = _fileSystem.Path.GetFileName(filePath);

                    // Corruption backup files: metadata.db.corrupted.{yyyyMMddHHmmss}
                    if (fileName.IndexOf(".corrupted.", StringComparison.OrdinalIgnoreCase) >= 0)
                    {
                        try
                        {
                            var fileSize = _fileSystem.FileInfo.New(filePath).Length;
                            _fileSystem.File.Delete(filePath);
                            filesRemoved++;
                            spaceFreed += fileSize;
                            _logger.LogDebug("Deleted corruption backup file: {FileName} ({SizeKB:F2} KB)", fileName, fileSize / 1024.0);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogWarning(ex, "Failed to delete corruption backup file: {FileName}", fileName);
                        }
                    }
                }
            }

            return (filesRemoved, spaceFreed);
        }

        // Maximum directory nesting depth explored by CleanupJunkFilesRecursiveAsync.
        // Prevents stack overflow on pathological directory trees (e.g. symlink cycles or
        // extremely deep sharding hierarchies).  Normal storage depth is 3-5 levels.
        private const int MaxCleanupRecursionDepth = 20;

        private static readonly TimeSpan VolumeScanWaitTimeout = TimeSpan.FromSeconds(30);
        private const int OrphanDirectoryScanBatchSize = 500;

        /// <summary>
        /// Recursively removes junk files and empty directories, bottom-up.
        /// A directory is considered empty when it contains no files (other than junk files that are
        /// deleted) and no subdirectories survive after recursive processing.
        /// The <paramref name="isProtectedRoot"/> flag prevents the top-level tenant or volume directory
        /// from being deleted even when it is empty -- only its children are cleaned up.
        /// </summary>
        /// <returns>Number of directories deleted.</returns>
        private async Task<int> CleanupJunkFilesRecursiveAsync(
            string directoryPath,
            CancellationToken ct,
            bool isProtectedRoot = false,
            int shardingDepth = 0,
            int depth = 0)
        {
            ct.ThrowIfCancellationRequested();

            if (!_fileSystem.Directory.Exists(directoryPath))
                return 0;

            if (depth > MaxCleanupRecursionDepth)
            {
                _logger.LogWarning(
                    "Cleanup recursion depth limit ({Limit}) reached at {DirectoryPath}; skipping deeper subdirectories",
                    MaxCleanupRecursionDepth, directoryPath);
                return 0;
            }

            var removedCount = 0;

            // 1. Process subdirectories first (bottom-up so parents can be emptied). A single
            // unreadable subtree must not abort the sweep for the rest of the volume.
            // Collect the immediate child names so the parent enumeration handle is closed before
            // recursive processing deletes those children.
            var subdirectories = new List<string>();
            foreach (var subdirectory in EnumerateDirectoriesSafe(directoryPath, ct))
            {
                ct.ThrowIfCancellationRequested();
                subdirectories.Add(subdirectory);
            }

            foreach (var subdirectory in subdirectories)
            {
                ct.ThrowIfCancellationRequested();
                try
                {
                    removedCount += await CleanupJunkFilesRecursiveAsync(subdirectory, ct, isProtectedRoot: false, shardingDepth: shardingDepth, depth: depth + 1);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
                {
                    _logger.LogWarning(ex, "Skipping junk-file cleanup for unreadable directory {DirectoryPath}", subdirectory);
                }
            }

            // 2. Delete junk files in the current directory.
            // Only junk file names are retained, and enumeration is closed before deletion.
            var junkFiles = new List<string>();
            foreach (var file in EnumerateFilesSafe(directoryPath, ct))
            {
                ct.ThrowIfCancellationRequested();
                var fileName = _fileSystem.Path.GetFileName(file);
                if (_ignoredFilenames.Contains(fileName))
                    junkFiles.Add(file);
            }

            foreach (var file in junkFiles)
            {
                ct.ThrowIfCancellationRequested();
                try
                {
                    _fileSystem.File.Delete(file);
                    _logger.LogDebug("Deleted junk file: {FilePath}", file);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Failed to delete junk file {FilePath}", file);
                }
            }

            // 3. Delete the directory itself if it is now empty -- but never delete:
            //    - protected roots (volume mount paths, tenant root directories)
            //    - shard directories (depth <= shardingDepth, where depth 0 = tenant root)
            //    Directory structure: {MountPath}/{TenantId(depth=0)}/{Shard0(depth=1)}/{Shard1(depth=2)}/...
            var isShardDirectory = depth <= shardingDepth;
            if (!isProtectedRoot && !isShardDirectory && IsDirectoryEmpty(directoryPath, ct))
            {
                ct.ThrowIfCancellationRequested();
                try
                {
                    _fileSystem.Directory.Delete(directoryPath);
                    removedCount++;
                    _logger.LogDebug("Deleted empty directory: {DirectoryPath}", directoryPath);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Failed to delete empty directory {DirectoryPath}", directoryPath);
                }
            }

            return removedCount;
        }

        private IEnumerable<string> EnumerateDirectoriesSafe(string directoryPath, CancellationToken ct)
        {
            IEnumerator<string>? enumerator = null;
            var enumerationFailed = false;
            try
            {
                enumerator = _fileSystem.Directory.EnumerateDirectories(directoryPath).GetEnumerator();
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
            {
                _logger.LogWarning(ex, "Failed to enumerate directories under {DirectoryPath}; skipping the subtree", directoryPath);
                enumerationFailed = true;
            }

            if (enumerationFailed || enumerator == null)
                yield break;

            try
            {
                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    var moveNextFailed = false;
                    var hasNext = false;
                    try
                    {
                        hasNext = enumerator.MoveNext();
                    }
                    catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
                    {
                        _logger.LogWarning(ex, "Failed to enumerate directories under {DirectoryPath}; skipping the subtree", directoryPath);
                        moveNextFailed = true;
                    }

                    if (moveNextFailed || !hasNext)
                        yield break;

                    yield return enumerator.Current;
                }
            }
            finally
            {
                enumerator.Dispose();
            }
        }

        private IEnumerable<string> EnumerateFilesSafe(string directoryPath, CancellationToken ct)
        {
            IEnumerator<string>? enumerator = null;
            var enumerationFailed = false;
            try
            {
                enumerator = _fileSystem.Directory.EnumerateFiles(directoryPath).GetEnumerator();
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
            {
                _logger.LogWarning(ex, "Failed to enumerate files under {DirectoryPath}; skipping the directory", directoryPath);
                enumerationFailed = true;
            }

            if (enumerationFailed || enumerator == null)
                yield break;

            try
            {
                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    var moveNextFailed = false;
                    var hasNext = false;
                    try
                    {
                        hasNext = enumerator.MoveNext();
                    }
                    catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
                    {
                        _logger.LogWarning(ex, "Failed to enumerate files under {DirectoryPath}; skipping the directory", directoryPath);
                        moveNextFailed = true;
                    }

                    if (moveNextFailed || !hasNext)
                        yield break;

                    yield return enumerator.Current;
                }
            }
            finally
            {
                enumerator.Dispose();
            }
        }

        /// <summary>
        /// Returns true when a directory contains no files and no subdirectories.
        /// </summary>
        private bool IsDirectoryEmpty(string directoryPath, CancellationToken ct)
        {
            IEnumerator<string>? enumerator = null;
            try
            {
                ct.ThrowIfCancellationRequested();
                enumerator = _fileSystem.Directory.EnumerateFileSystemEntries(directoryPath).GetEnumerator();
                ct.ThrowIfCancellationRequested();
                return !enumerator.MoveNext();
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch
            {
                return false;
            }
            finally
            {
                enumerator?.Dispose();
            }
        }

        private async Task<string[]> GetMetadataTenantIdsSnapshotAsync(CancellationToken ct)
        {
            var tenantIds = await _projectionStore.GetProjectedTenantIdsAsync(ct).ConfigureAwait(false);
            return tenantIds
                .Where(tenantId => !string.IsNullOrWhiteSpace(tenantId))
                .Distinct(StringComparer.Ordinal)
                .ToArray();
        }

        private async Task<string[]> GetQuotaTenantIdsSnapshotAsync(CancellationToken ct)
        {
            var tenantIds = await _quotaMaintenanceStore.GetTenantIdsAsync(ct);
            return tenantIds
                .Where(tenantId => !string.IsNullOrWhiteSpace(tenantId))
                .Distinct(StringComparer.Ordinal)
                .ToArray();
        }

        private async Task<Dictionary<string, bool>> ResolveBatchPhysicalPathExistenceAsync(
            string tenantId,
            IReadOnlyList<OrphanFileScanEntry> entries,
            HashSet<string>? knownPhysicalPaths,
            Dictionary<string, bool>? existenceCache,
            CancellationToken ct)
        {
            var resolved = new Dictionary<string, bool>(_pathComparer);
            if (entries.Count == 0)
                return resolved;

            var missingNormalizedPaths = new List<string>();
            foreach (var entry in entries)
            {
                var normalizedPath = entry.NormalizedPath;
                if (string.IsNullOrWhiteSpace(normalizedPath) || resolved.ContainsKey(normalizedPath))
                    continue;

                if (existenceCache != null && existenceCache.TryGetValue(normalizedPath, out var cachedExists))
                {
                    resolved[normalizedPath] = cachedExists;
                    continue;
                }

                if (knownPhysicalPaths != null)
                {
                    var knownExists = knownPhysicalPaths.Contains(normalizedPath);
                    resolved[normalizedPath] = knownExists;
                    CachePhysicalPathExistence(normalizedPath, knownExists, existenceCache);
                    continue;
                }

                missingNormalizedPaths.Add(normalizedPath);
            }

            if (missingNormalizedPaths.Count == 0)
                return resolved;

            if (_orphanPhysicalPathLookup == null)
            {
                foreach (var normalizedPath in missingNormalizedPaths)
                {
                    resolved[normalizedPath] = false;
                    CachePhysicalPathExistence(normalizedPath, exists: false, existenceCache);
                }

                return resolved;
            }

            ct.ThrowIfCancellationRequested();
            var knownPaths = await _orphanPhysicalPathLookup
                .FindKnownPhysicalPathsAsync(tenantId, missingNormalizedPaths, ct)
                .ConfigureAwait(false);
            var knownPathSet = new HashSet<string>(knownPaths, _pathComparer);
            foreach (var normalizedPath in missingNormalizedPaths)
            {
                var knownExists = knownPathSet.Contains(normalizedPath);
                resolved[normalizedPath] = knownExists;
                CachePhysicalPathExistence(normalizedPath, knownExists, existenceCache);
            }

            return resolved;
        }

        private void MarkPhysicalPathKnown(
            string normalizedPhysicalPath,
            IDictionary<string, bool> batchExistence,
            Dictionary<string, bool>? existenceCache,
            HashSet<string>? knownPhysicalPaths)
        {
            if (string.IsNullOrWhiteSpace(normalizedPhysicalPath))
                return;

            batchExistence[normalizedPhysicalPath] = true;
            CachePhysicalPathExistence(normalizedPhysicalPath, exists: true, existenceCache);
            knownPhysicalPaths?.Add(normalizedPhysicalPath);
        }

        private void CachePhysicalPathExistence(
            string normalizedPhysicalPath,
            bool exists,
            Dictionary<string, bool>? existenceCache)
        {
            if (existenceCache == null)
                return;

            if (existenceCache.Count < _orphanRebuildLookupCacheSize
                || existenceCache.ContainsKey(normalizedPhysicalPath))
            {
                existenceCache[normalizedPhysicalPath] = exists;
            }
        }

        private void EnqueueOrphanSubdirectories(
            ConcurrentQueue<string> scanQueue,
            string directory,
            CancellationToken ct)
        {
            try
            {
                foreach (var subdirectory in EnumerateDirectoriesSafe(directory, ct))
                {
                    ct.ThrowIfCancellationRequested();
                    scanQueue.Enqueue(subdirectory);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to enumerate subdirectories in directory {DirectoryPath}", directory);
            }
        }

        private OrphanScanBatch EnumerateOrphanScanBatch(
            string directory,
            string? resumeAfterPath,
            int maxEntries,
            CancellationToken ct)
        {
            if (maxEntries <= 0)
                return new OrphanScanBatch(Array.Empty<OrphanFileScanEntry>(), hasMore: true);

            var limit = Math.Min(maxEntries, OrphanDirectoryScanBatchSize);
            var capacity = limit + 1;
            var heap = new OrphanFileScanEntry[capacity];
            var heapCount = 0;

            foreach (var physicalPath in _fileSystem.Directory.EnumerateFiles(directory))
            {
                ct.ThrowIfCancellationRequested();
                var normalizedPath = NormalizePath(physicalPath) ?? physicalPath;
                if (!string.IsNullOrWhiteSpace(resumeAfterPath)
                    && _pathComparer.Compare(normalizedPath, resumeAfterPath) <= 0)
                {
                    continue;
                }

                var candidate = new OrphanFileScanEntry(physicalPath, normalizedPath);
                if (heapCount < capacity)
                {
                    heap[heapCount] = candidate;
                    SiftOrphanEntryUp(heap, heapCount);
                    heapCount++;
                    continue;
                }

                // The heap root is the largest of the smallest `capacity` entries seen so far.
                if (_pathComparer.Compare(candidate.NormalizedPath, heap[0].NormalizedPath) >= 0)
                    continue;

                heap[0] = candidate;
                SiftOrphanEntryDown(heap, heapCount, 0);
            }

            var hasMore = heapCount > limit;
            var resultCount = hasMore ? limit : heapCount;
            Array.Sort(heap, 0, heapCount, new OrphanEntryPathComparer(_pathComparer));
            var entries = new OrphanFileScanEntry[resultCount];
            Array.Copy(heap, entries, resultCount);

            return new OrphanScanBatch(entries, hasMore);
        }

        private void SiftOrphanEntryUp(OrphanFileScanEntry[] heap, int index)
        {
            while (index > 0)
            {
                var parent = (index - 1) / 2;
                if (_pathComparer.Compare(heap[index].NormalizedPath, heap[parent].NormalizedPath) <= 0)
                    break;

                var swap = heap[index];
                heap[index] = heap[parent];
                heap[parent] = swap;
                index = parent;
            }
        }

        private void SiftOrphanEntryDown(OrphanFileScanEntry[] heap, int count, int index)
        {
            while (true)
            {
                var left = (index * 2) + 1;
                if (left >= count)
                    break;

                var right = left + 1;
                var largest = left;
                if (right < count
                    && _pathComparer.Compare(heap[right].NormalizedPath, heap[left].NormalizedPath) > 0)
                {
                    largest = right;
                }

                if (_pathComparer.Compare(heap[largest].NormalizedPath, heap[index].NormalizedPath) <= 0)
                    break;

                var swap = heap[index];
                heap[index] = heap[largest];
                heap[largest] = swap;
                index = largest;
            }
        }

        private async Task<HashSet<string>> BuildKnownPhysicalPathSetAsync(string tenantId, CancellationToken ct)
        {
            // Streamed rather than loaded whole: a large tenant can hold millions of rows, and this
            // set is rebuilt on every orphan-recovery pass. Paging keeps the peak at one page.
            var knownPaths = new HashSet<string>(_pathComparer);

            await foreach (var page in ProjectionPageScan
                .EnumerateAsync(_projectionStore, tenantId, ProjectionPageScan.DefaultPageSize, ct)
                .ConfigureAwait(false))
            {
                foreach (var metadata in page)
                {
                    var normalizedPath = NormalizePath(metadata.PhysicalPath);
                    if (normalizedPath != null)
                        knownPaths.Add(normalizedPath);
                }
            }

            return knownPaths;
        }

        private sealed class CleanupTenantContext : ITenantContext
        {
            public CleanupTenantContext(string tenantId)
            {
                TenantId = tenantId ?? throw new ArgumentNullException(nameof(tenantId));
            }

            public string TenantId { get; }

            public TenantStatus Status => TenantStatus.Enabled;
        }

        private readonly struct OrphanFileScanEntry
        {
            public OrphanFileScanEntry(string physicalPath, string normalizedPath)
            {
                PhysicalPath = physicalPath;
                NormalizedPath = normalizedPath;
            }

            public string PhysicalPath { get; }

            public string NormalizedPath { get; }
        }

        private readonly struct OrphanScanBatch
        {
            public OrphanScanBatch(IReadOnlyList<OrphanFileScanEntry> entries, bool hasMore)
            {
                Entries = entries;
                HasMore = hasMore;
            }

            public IReadOnlyList<OrphanFileScanEntry> Entries { get; }

            public bool HasMore { get; }
        }

        private sealed class OrphanEntryPathComparer : IComparer<OrphanFileScanEntry>
        {
            private readonly StringComparer _comparer;

            public OrphanEntryPathComparer(StringComparer comparer)
            {
                _comparer = comparer;
            }

            public int Compare(OrphanFileScanEntry left, OrphanFileScanEntry right)
            {
                return _comparer.Compare(left.NormalizedPath, right.NormalizedPath);
            }
        }

        private enum PhysicalFilePresence
        {
            Missing = 0,
            Exists = 1,
            Unknown = 2
        }
    }
}
