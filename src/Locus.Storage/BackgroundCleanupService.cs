using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// Background service that periodically runs cleanup tasks.
    /// </summary>
    public class BackgroundCleanupService : BackgroundService
    {
        private readonly IStorageCleanupService _cleanupService;
        private readonly ILogger<BackgroundCleanupService> _logger;
        private readonly CleanupOptions _options;
        private readonly LocusStartupCoordinator _startupCoordinator;
        private DateTime _lastJunkFileCleanup;
        // Baseline for per-run cleanup deltas: the cumulative counters read at the previous cycle.
        private CleanupStatistics? _previousCleanupTotals;
        // Initialized to UtcNow so the first optimization is deferred by a full
        // DatabaseOptimizationInterval rather than running immediately on startup.
        private DateTime _lastDatabaseOptimization;

        /// <summary>
        /// Initializes a new instance of the <see cref="BackgroundCleanupService"/> class.
        /// </summary>
        /// <param name="cleanupService">Cleanup operations this loop drives.</param>
        /// <param name="fileScheduler">
        /// Ignored. Orphaned-metadata cleanup moved to <see cref="OrphanedMetadataCleanupService"/>;
        /// this parameter is kept so existing callers keep compiling.
        /// </param>
        /// <param name="options">Cleanup options.</param>
        /// <param name="logger">Logger.</param>
        /// <param name="startupCoordinator">Startup gate.</param>
        [Obsolete("Use the constructor without IFileScheduler; orphaned-metadata cleanup is handled by OrphanedMetadataCleanupService.")]
        public BackgroundCleanupService(
            IStorageCleanupService cleanupService,
            IFileScheduler fileScheduler,
            CleanupOptions options,
            ILogger<BackgroundCleanupService> logger,
            LocusStartupCoordinator? startupCoordinator = null)
            : this(cleanupService, options, logger, startupCoordinator)
        {
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="BackgroundCleanupService"/> class.
        /// </summary>
        public BackgroundCleanupService(
            IStorageCleanupService cleanupService,
            CleanupOptions options,
            ILogger<BackgroundCleanupService> logger,
            LocusStartupCoordinator? startupCoordinator = null)
        {
            _cleanupService = cleanupService ?? throw new ArgumentNullException(nameof(cleanupService));
            _options = options ?? throw new ArgumentNullException(nameof(options));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _startupCoordinator = startupCoordinator ?? LocusStartupCoordinator.Ready;
            _lastJunkFileCleanup = DateTime.MinValue;
            _lastDatabaseOptimization = DateTime.UtcNow;
        }

        /// <inheritdoc/>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken = default)
        {
            if (!_options.Enabled)
            {
                _logger.LogInformation("BackgroundCleanupService is disabled by CleanupOptions.Enabled");
                return;
            }

            _logger.LogInformation("BackgroundCleanupService started");

            try
            {
                await _startupCoordinator.WaitForRuntimeReadyAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }

            // Wait for initial delay before first cleanup
            try
            {
                await Task.Delay(_options.InitialDelay, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    _logger.LogInformation("Starting scheduled cleanup tasks");

                    // 1. Cleanup junk files (Thumbs.db, .DS_Store, etc.) on its own cadence.
                    // This is a recursive volume scan, so keep it independent from the lighter
                    // status cleanup cadence.
                    if (_options.CleanupJunkFiles && ShouldCleanupJunkFiles())
                    {
                        await _cleanupService.CleanupAllJunkFilesAsync(stoppingToken);
                        _lastJunkFileCleanup = DateTime.UtcNow;
                    }

                    // 2. Low-rate cleanup for completed files that are ready for physical deletion.
                    if (_options.CleanupCompletedFiles && _options.CompletedFileRetentionPeriod.HasValue)
                    {
                        await _cleanupService.CleanupCompletedFilesAsync(
                            _options.CompletedFileRetentionPeriod.Value,
                            stoppingToken);
                    }

                    // 3. Orphaned-metadata reconciliation and orphaned-file recovery are NOT here:
                    // they run in their own BackgroundService (OrphanedMetadataCleanupService and
                    // OrphanFileRecoveryService). They walk every record/volume and can take a long
                    // time, so keeping them out of this loop prevents them from starving the
                    // deletion step above.

                    // 4. Combined single-pass cleanup: timed-out and permanently-failed files.
                    // Uses a single GetAllAsync call instead of one per status category.
                    await _cleanupService.CleanupFilesByStatusAsync(
                        _options.CleanupTimedOutFiles ? _options.ProcessingTimeout : null,
                        _options.PermanentlyFailedDisposition == PermanentlyFailedDisposition.Keep
                            ? null
                            : _options.FailedFileRetentionPeriod,
                        stoppingToken);

                    // 5. Remove stale corruption backup files left over from rebuild operations.
                    if (_options.CleanupInvalidDatabaseBackups)
                    {
                        var (filesRemoved, spaceFreed) = await _cleanupService.CleanupInvalidDatabaseFilesAsync(stoppingToken);
                        if (filesRemoved > 0)
                        {
                            _logger.LogInformation(
                                "Removed {FilesRemoved} stale SQLite corruption backup file(s), freed {SpaceFreedMB:F2} MB",
                                filesRemoved,
                                spaceFreed / 1024.0 / 1024.0);
                        }
                    }

                    // 6. Optimize databases (if enabled and due)
                    if (_options.OptimizeDatabases && ShouldOptimizeDatabases())
                    {
                        _logger.LogInformation("Starting scheduled database optimization...");

                        try
                        {
                            var optimizationResult = await _cleanupService.OptimizeDatabasesAsync(stoppingToken);
                            _lastDatabaseOptimization = DateTime.UtcNow;

                            _logger.LogInformation(
                                "Database optimization completed: " +
                                "Databases={TotalDatabases} (Metadata={Metadata}, Quota={Quota}), " +
                                "SpaceReclaimed={SpaceReclaimedMB:F2} MB ({PercentageReclaimed:F1}%), " +
                                "Before={BeforeMB:F2} MB, After={AfterMB:F2} MB",
                                optimizationResult.MetadataDatabasesOptimized + optimizationResult.QuotaDatabasesOptimized,
                                optimizationResult.MetadataDatabasesOptimized,
                                optimizationResult.QuotaDatabasesOptimized,
                                optimizationResult.SpaceReclaimedMB,
                                optimizationResult.PercentageReclaimed,
                                optimizationResult.SizeBefore / 1024.0 / 1024.0,
                                optimizationResult.SizeAfter / 1024.0 / 1024.0);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogError(ex, "Error during database optimization");
                        }
                    }

                    // Get and log statistics. StorageCleanupService counters are cumulative since
                    // startup, so the previous cycle's snapshot is the baseline: the leading values
                    // describe this run and the totals since startup are logged alongside them.
                    var stats = await _cleanupService.GetCleanupStatisticsAsync(stoppingToken);
                    var previous = _previousCleanupTotals ?? new CleanupStatistics();
                    _previousCleanupTotals = stats;

                    _logger.LogInformation(
                        "Cleanup completed (this run; totals since startup follow): " +
                        "EmptyDirs={EmptyDirs}, " +
                        "FailedFiles={FailedFiles}, " +
                        "TimedOut={TimedOut}, " +
                        "CompletedRecords={CompletedRecords}, " +
                        "OrphanedFilesRemoved={OrphanedFilesRemoved}, " +
                        "OrphanedFilesRecovered={OrphanedFilesRecovered}, " +
                        "SpaceFreed={SpaceFreedMB} MB, " +
                        "TotalEmptyDirs={TotalEmptyDirs}, " +
                        "TotalFailedFiles={TotalFailedFiles}, " +
                        "TotalTimedOut={TotalTimedOut}, " +
                        "TotalCompletedRecords={TotalCompletedRecords}, " +
                        "TotalOrphanedFilesRemoved={TotalOrphanedFilesRemoved}, " +
                        "TotalOrphanedFilesRecovered={TotalOrphanedFilesRecovered}, " +
                        "TotalSpaceFreed={TotalSpaceFreedMB} MB",
                        stats.EmptyDirectoriesRemoved - previous.EmptyDirectoriesRemoved,
                        stats.PermanentlyFailedFilesRemoved - previous.PermanentlyFailedFilesRemoved,
                        stats.TimedOutFilesReset - previous.TimedOutFilesReset,
                        stats.CompletedRecordsRemoved - previous.CompletedRecordsRemoved,
                        stats.OrphanedFilesRemoved - previous.OrphanedFilesRemoved,
                        stats.OrphanedFilesRecovered - previous.OrphanedFilesRecovered,
                        (stats.SpaceFreed - previous.SpaceFreed) / 1024 / 1024,
                        stats.EmptyDirectoriesRemoved,
                        stats.PermanentlyFailedFilesRemoved,
                        stats.TimedOutFilesReset,
                        stats.CompletedRecordsRemoved,
                        stats.OrphanedFilesRemoved,
                        stats.OrphanedFilesRecovered,
                        stats.SpaceFreed / 1024 / 1024);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error during scheduled cleanup");
                }

                // Wait for next cleanup interval
                try
                {
                    await Task.Delay(_options.CleanupInterval, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
            }

            _logger.LogInformation("BackgroundCleanupService stopped");
        }

        /// <summary>
        /// Determines whether database optimization should run based on the configured interval.
        /// </summary>
        private bool ShouldOptimizeDatabases()
        {
            if (!_options.DatabaseOptimizationInterval.HasValue)
                return false;

            var timeSinceLastOptimization = DateTime.UtcNow - _lastDatabaseOptimization;
            return timeSinceLastOptimization >= _options.DatabaseOptimizationInterval.Value;
        }

        private bool ShouldCleanupJunkFiles()
        {
            if (!_options.JunkFileCleanupInterval.HasValue)
                return true;

            var interval = _options.JunkFileCleanupInterval.Value;
            if (interval <= TimeSpan.Zero)
                return true;

            return DateTime.UtcNow - _lastJunkFileCleanup >= interval;
        }
    }

    /// <summary>
    /// Configuration options for the background cleanup service.
    /// </summary>
    public class CleanupOptions
    {
        /// <summary>
        /// Gets or sets whether the background cleanup hosted service is enabled.
        /// Default: true.
        /// </summary>
        public bool Enabled { get; set; } = true;

        /// <summary>
        /// Gets or sets the interval between cleanup runs.
        /// Default: 1 hour.
        /// </summary>
        public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromHours(1);

        /// <summary>
        /// Gets or sets the initial delay before the first cleanup run.
        /// Default: 1 minute.
        /// </summary>
        public TimeSpan InitialDelay { get; set; } = TimeSpan.FromMinutes(1);

        /// <summary>
        /// Gets or sets whether to cleanup timed-out processing files.
        /// Default: true.
        /// </summary>
        public bool CleanupTimedOutFiles { get; set; } = true;

        /// <summary>
        /// Gets or sets whether to cleanup completed files in the background.
        /// Default: true.
        /// </summary>
        public bool CleanupCompletedFiles { get; set; } = true;

        /// <summary>
        /// Gets or sets whether background cleanup should recursively remove junk files
        /// such as Thumbs.db, .DS_Store and desktop.ini.
        /// Default: true.
        /// </summary>
        public bool CleanupJunkFiles { get; set; } = true;

        /// <summary>
        /// Gets or sets the minimum interval between recursive junk-file sweeps.
        /// Set to null or zero to run on every cleanup cycle.
        /// Default: 20 minutes.
        /// </summary>
        public TimeSpan? JunkFileCleanupInterval { get; set; } = TimeSpan.FromMinutes(20);

        /// <summary>
        /// Gets or sets the processing timeout threshold.
        /// Files in Processing status longer than this will be reset to Pending.
        /// Default: 30 minutes.
        /// </summary>
        public TimeSpan? ProcessingTimeout { get; set; } = TimeSpan.FromMinutes(30);

        /// <summary>
        /// Gets or sets how permanently failed files are handled after the retention period elapses.
        /// Default: MoveToDeadLetter.
        /// </summary>
        public PermanentlyFailedDisposition PermanentlyFailedDisposition { get; set; } = PermanentlyFailedDisposition.MoveToDeadLetter;

        /// <summary>
        /// Gets or sets the retention period before a completed file is reaped physically.
        /// Default: zero, meaning the next cleanup cycle may delete it.
        /// </summary>
        public TimeSpan? CompletedFileRetentionPeriod { get; set; } = TimeSpan.Zero;

        /// <summary>
        /// Gets or sets whether to remove stale SQLite corruption backup files (*.corrupted.*).
        /// Default: true.
        /// </summary>
        public bool CleanupInvalidDatabaseBackups { get; set; } = true;

        /// <summary>
        /// Gets or sets the retention period for permanently failed files.
        /// Default: 3 days.
        /// </summary>
        public TimeSpan? FailedFileRetentionPeriod { get; set; } = TimeSpan.FromDays(3);

        /// <summary>
        /// Gets or sets dead-letter storage options used when permanently failed files are moved
        /// out of the active queue instead of being deleted.
        /// </summary>
        public DeadLetterOptions DeadLetter { get; set; } = new DeadLetterOptions();

        /// <summary>
        /// Gets the storage volumes that were explicitly retired by configuration.
        /// Unknown volumes are protected by default unless they are listed here.
        /// </summary>
        public List<RetiredVolumeOptions> RetiredVolumes { get; } = new List<RetiredVolumeOptions>();

        /// <summary>
        /// Gets or sets whether to optimize (shrink) SQLite databases periodically.
        /// Database optimization reclaims space from deleted records by running VACUUM on the database files.
        /// This is a heavy operation and should be run during low-activity periods.
        /// Default: true.
        /// </summary>
        public bool OptimizeDatabases { get; set; } = true;

        /// <summary>
        /// Gets or sets the interval between database optimization runs.
        /// Database optimization is independent of the regular cleanup interval.
        /// Recommended: Daily (1 day) for high-frequency delete operations, weekly (7 days) for normal usage.
        /// Default: 1 day.
        /// </summary>
        public TimeSpan? DatabaseOptimizationInterval { get; set; } = TimeSpan.FromDays(1);

        /// <summary>
        /// Gets or sets the per-tenant batch size for status-based cleanup.
        /// Default: 500.
        /// </summary>
        public int CleanupBatchSizePerTenant { get; set; } = 500;

        /// <summary>
        /// Gets or sets the maximum number of physical files to scan per orphan-rebuild run
        /// (per tenant per volume). Set to a non-positive value for unlimited scanning.
        /// Default: 5000.
        /// </summary>
        public int MaxOrphanFilesPerRun { get; set; } = 5000;

        /// <summary>
        /// Gets or sets the maximum number of metadata records the orphaned-metadata scan inspects
        /// per cleanup run, across all tenants.
        /// <para>
        /// Each record costs one page slot plus a physical existence check, so this bounds how long a
        /// single pass runs. The remainder is resumed from a saved cursor on the next cycle, so a pass
        /// never restarts from the beginning of the table.
        /// </para>
        /// <para>
        /// With the covering index on (tenant_id, created_at, file_key) a page is a pure index seek,
        /// so 200000 records costs a few seconds and covers a multi-million row tenant in a handful of
        /// cycles at the default interval.
        /// </para>
        /// <para>
        /// A non-zero value is rounded up to a whole number of 500-record pages, because the scan saves
        /// its resume position once per page. A budget below one page therefore behaves like one page.
        /// </para>
        /// Set to zero to remove the limit and scan every record in one run.
        /// Negative values are rejected.
        /// Default: 200000.
        /// </summary>
        public int MaxOrphanMetadataScanPerRun { get; set; } = 200_000;

        /// <summary>
        /// Gets or sets the interval between orphaned-metadata cleanup passes.
        /// <para>
        /// This pass walks each tenant's metadata table to drop rows whose physical file is already
        /// missing. It runs in <see cref="OrphanedMetadataCleanupService"/> rather than in the main
        /// cleanup loop so it can never starve physical deletion of completed files.
        /// </para>
        /// <para>
        /// This option controls the pass on its own: it is not affected by <see cref="Enabled"/>, so
        /// disabling physical cleanup does not silently disable metadata reconciliation.
        /// </para>
        /// Set to <see cref="TimeSpan.Zero"/> to disable the pass without disabling the rest of cleanup.
        /// Negative values are rejected.
        /// Default: 15 minutes.
        /// </summary>
        public TimeSpan OrphanMetadataCleanupInterval { get; set; } = TimeSpan.FromMinutes(15);

        /// <summary>
        /// Gets or sets the maximum number of physical-path lookup results cached in memory
        /// during a single orphan-rebuild run (per tenant per volume).
        /// Set to 0 to disable the cache.
        /// Default: 8192.
        /// </summary>
        public int OrphanRebuildLookupCacheSize { get; set; } = 8192;

        /// <summary>
        /// Gets or sets the number of tenant databases to optimize before pausing briefly.
        /// Default: 10.
        /// </summary>
        public int DatabaseOptimizationTenantBatchSize { get; set; } = 10;

        /// <summary>
        /// Gets or sets the pause duration between optimization batches.
        /// Default: 200 milliseconds.
        /// </summary>
        public TimeSpan DatabaseOptimizationPauseBetweenBatches { get; set; } = TimeSpan.FromMilliseconds(200);

        /// <summary>
        /// Validates the cleanup option values.
        /// Negative intervals are rejected because the hosted cleanup service cannot schedule them
        /// and would stop the host on its first tick.
        /// </summary>
        /// <exception cref="InvalidOperationException">Thrown when an interval is negative.</exception>
        public void Validate()
        {
            ThrowIfNegative(CleanupInterval, nameof(CleanupInterval), "Use a positive interval.");
            if (CleanupInterval <= TimeSpan.Zero)
            {
                throw new InvalidOperationException(
                    "CleanupOptions.CleanupInterval must be greater than zero. Disable cleanup with CleanupOptions.Enabled=false instead of a zero interval, which would spin the cleanup loop.");
            }

            ThrowIfNegative(InitialDelay, nameof(InitialDelay), "Use TimeSpan.Zero to start immediately.");
            ThrowIfNegative(JunkFileCleanupInterval, nameof(JunkFileCleanupInterval), "Use null or TimeSpan.Zero to sweep on every cleanup cycle.");
            ThrowIfNegative(ProcessingTimeout, nameof(ProcessingTimeout), "Use TimeSpan.Zero to disable timed-out file recovery.");
            ThrowIfNegative(FailedFileRetentionPeriod, nameof(FailedFileRetentionPeriod), "Use TimeSpan.Zero to retire failed files on the next cleanup cycle.");
            ThrowIfNegative(CompletedFileRetentionPeriod, nameof(CompletedFileRetentionPeriod), "Use TimeSpan.Zero to reap completed files on the next cleanup cycle.");
            ThrowIfNegative(DatabaseOptimizationInterval, nameof(DatabaseOptimizationInterval), "Use null or TimeSpan.Zero to skip automatic optimization.");
            ThrowIfNegative(DatabaseOptimizationPauseBetweenBatches, nameof(DatabaseOptimizationPauseBetweenBatches), "Use TimeSpan.Zero to run optimization batches back to back.");
            ThrowIfNegative(OrphanMetadataCleanupInterval, nameof(OrphanMetadataCleanupInterval), "Use TimeSpan.Zero to disable the pass.");
        }

        private static void ThrowIfNegative(TimeSpan? value, string propertyName, string remedy)
        {
            if (value.HasValue && value.Value < TimeSpan.Zero)
            {
                throw new InvalidOperationException(
                    $"CleanupOptions.{propertyName} cannot be negative. {remedy}");
            }
        }
    }

    /// <summary>
    /// Defines how permanently failed files are handled once the retention period elapses.
    /// </summary>
    public enum PermanentlyFailedDisposition
    {
        /// <summary>
        /// Keep permanently failed files in place for manual intervention.
        /// </summary>
        Keep = 0,

        /// <summary>
        /// Move permanently failed files to a dead-letter area and remove them from active quotas.
        /// </summary>
        MoveToDeadLetter = 1,

        /// <summary>
        /// Delete permanently failed files physically and remove their metadata.
        /// </summary>
        Delete = 2,
    }

    /// <summary>
    /// Defines how metadata on an explicitly retired volume is handled.
    /// </summary>
    public enum RetiredVolumeDisposition
    {
        /// <summary>
        /// Keep metadata and continue logging unknown-volume cleanup skips.
        /// </summary>
        Keep = 0,

        /// <summary>
        /// Remove metadata and quota projection rows without touching physical storage.
        /// </summary>
        PurgeMetadataOnly = 1,
    }

    /// <summary>
    /// Configures cleanup behavior for a storage volume that has been intentionally retired.
    /// </summary>
    public sealed class RetiredVolumeOptions
    {
        /// <summary>
        /// Gets or sets the retired volume identifier.
        /// </summary>
        public string VolumeId { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets how metadata that still points to this retired volume should be handled.
        /// Default: Keep.
        /// </summary>
        public RetiredVolumeDisposition Disposition { get; set; } = RetiredVolumeDisposition.Keep;
    }

    /// <summary>
    /// Configures how permanently failed files are stored when they are moved to dead letter.
    /// </summary>
    public sealed class DeadLetterOptions
    {
        /// <summary>
        /// Gets or sets the dead-letter root path.
        /// Relative paths are resolved under the owning volume mount path.
        /// Default: ".deadletter".
        /// </summary>
        public string RootPath { get; set; } = ".deadletter";

        /// <summary>
        /// Gets or sets whether tenant identifiers are included under the dead-letter root.
        /// Default: true.
        /// </summary>
        public bool IncludeTenantInPath { get; set; } = true;

        /// <summary>
        /// Gets or sets whether a yyyyMMdd partition directory is inserted before shard segments.
        /// Default: true.
        /// </summary>
        public bool IncludeDatePartition { get; set; } = true;

        /// <summary>
        /// Gets or sets the shard depth under the dead-letter root.
        /// Default: 2.
        /// </summary>
        public int ShardingDepth { get; set; } = 2;
    }
}
