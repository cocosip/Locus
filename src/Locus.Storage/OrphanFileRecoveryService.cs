using System;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// Background service that periodically recovers orphaned files (physical files on disk
    /// whose metadata was lost, e.g. due to process crash during write-behind persistence).
    /// Unlike cleanup, recovery rebuilds metadata and re-queues files as Pending.
    /// </summary>
    public class OrphanFileRecoveryService : BackgroundService
    {
        private readonly IStorageCleanupService _cleanupService;
        private readonly ILogger<OrphanFileRecoveryService> _logger;
        private readonly OrphanRecoveryOptions _options;
        private readonly LocusStartupCoordinator _startupCoordinator;

        /// <summary>
        /// Initializes a new instance of the <see cref="OrphanFileRecoveryService"/> class.
        /// </summary>
        public OrphanFileRecoveryService(
            IStorageCleanupService cleanupService,
            OrphanRecoveryOptions options,
            ILogger<OrphanFileRecoveryService> logger,
            LocusStartupCoordinator? startupCoordinator = null)
        {
            _cleanupService = cleanupService ?? throw new ArgumentNullException(nameof(cleanupService));
            _options = options ?? throw new ArgumentNullException(nameof(options));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _startupCoordinator = startupCoordinator ?? LocusStartupCoordinator.Ready;
        }

        /// <inheritdoc/>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken = default)
        {
            if (!_options.Enabled)
            {
                _logger.LogInformation("OrphanFileRecoveryService is disabled by OrphanRecoveryOptions.Enabled");
                return;
            }

            _logger.LogInformation(
                "OrphanFileRecoveryService started (RunOnStartup={RunOnStartup}, InitialDelay={InitialDelay}, RecoveryInterval={RecoveryInterval})",
                _options.RunOnStartup,
                _options.InitialDelay,
                _options.RecoveryInterval);

            try
            {
                await _startupCoordinator.WaitForRuntimeReadyAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }

            var delayBeforeFirstRun = _options.RunOnStartup
                ? _options.InitialDelay
                : _options.RecoveryInterval;

            if (delayBeforeFirstRun > TimeSpan.Zero)
            {
                await Task.Delay(delayBeforeFirstRun, stoppingToken);
            }

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var statsBefore = await _cleanupService.GetCleanupStatisticsAsync(stoppingToken);
                    var countBefore = statsBefore.OrphanedFilesRecovered;

                    _logger.LogInformation("Starting orphaned file recovery scan");

                    await _cleanupService.RecoverAllOrphanedFilesAsync(stoppingToken);

                    var statsAfter = await _cleanupService.GetCleanupStatisticsAsync(stoppingToken);
                    var recovered = statsAfter.OrphanedFilesRecovered - countBefore;
                    _logger.LogInformation(
                        "Orphaned file recovery completed: {OrphanedFilesRecovered} file(s) recovered this run, {TotalRecovered} total since startup",
                        recovered, statsAfter.OrphanedFilesRecovered);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error during orphaned file recovery");
                }

                await Task.Delay(_options.RecoveryInterval, stoppingToken);
            }

            _logger.LogInformation("OrphanFileRecoveryService stopped");
        }
    }

    /// <summary>
    /// Configuration options for the orphan file recovery service.
    /// </summary>
    public class OrphanRecoveryOptions
    {
        /// <summary>
        /// Gets or sets a value indicating whether orphan file recovery is enabled.
        /// Default: false.
        /// </summary>
        public bool Enabled { get; set; }

        /// <summary>
        /// Gets or sets the interval between recovery scans.
        /// Default: 6 hours.
        /// </summary>
        public TimeSpan RecoveryInterval { get; set; } = TimeSpan.FromHours(6);

        /// <summary>
        /// Gets or sets a value indicating whether the first recovery scan should run shortly after startup.
        /// Default: false.
        /// </summary>
        public bool RunOnStartup { get; set; }

        /// <summary>
        /// Gets or sets the initial delay before the first recovery scan.
        /// Applies only when <see cref="RunOnStartup"/> is enabled and allows time for storage volumes to mount.
        /// Default: 10 seconds.
        /// </summary>
        public TimeSpan InitialDelay { get; set; } = TimeSpan.FromSeconds(10);

        /// <summary>
        /// Validates the orphan recovery option values.
        /// Negative intervals are rejected because the hosted recovery service cannot schedule them
        /// and would stop the host on its first tick.
        /// </summary>
        /// <exception cref="InvalidOperationException">Thrown when an interval is negative.</exception>
        public void Validate()
        {
            if (RecoveryInterval <= TimeSpan.Zero)
            {
                throw new InvalidOperationException(
                    "OrphanRecoveryOptions.RecoveryInterval must be greater than zero. Use a positive interval such as 00:15:00.");
            }

            if (InitialDelay < TimeSpan.Zero)
            {
                throw new InvalidOperationException(
                    "OrphanRecoveryOptions.InitialDelay cannot be negative. Use TimeSpan.Zero to start immediately.");
            }
        }
    }
}
