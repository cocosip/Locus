using System;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// Background service that periodically removes metadata whose physical file is already gone.
    /// </summary>
    /// <remarks>
    /// This work used to run inside <see cref="BackgroundCleanupService"/> between the completed-file
    /// deletion step and the status cleanup step. Because the scan walks a tenant's whole metadata
    /// table, a large tenant blocked the deletion step for the entire run, so completed files were
    /// never physically removed and the volume kept growing. Running it on its own schedule keeps it
    /// from starving deletion.
    /// </remarks>
    public class OrphanedMetadataCleanupService : BackgroundService
    {
        private readonly IFileScheduler _fileScheduler;
        private readonly ILogger<OrphanedMetadataCleanupService> _logger;
        private readonly CleanupOptions _options;
        private readonly LocusStartupCoordinator _startupCoordinator;

        /// <summary>
        /// Initializes a new instance of the <see cref="OrphanedMetadataCleanupService"/> class.
        /// </summary>
        public OrphanedMetadataCleanupService(
            IFileScheduler fileScheduler,
            CleanupOptions options,
            ILogger<OrphanedMetadataCleanupService> logger,
            LocusStartupCoordinator? startupCoordinator = null)
        {
            _fileScheduler = fileScheduler ?? throw new ArgumentNullException(nameof(fileScheduler));
            _options = options ?? throw new ArgumentNullException(nameof(options));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _startupCoordinator = startupCoordinator ?? LocusStartupCoordinator.Ready;

            if (_options.OrphanMetadataCleanupInterval < TimeSpan.Zero)
            {
                // Task.Delay rejects a negative interval outside the loop's try/catch, which would
                // fault this hosted service and (under the framework default) stop the whole host.
                // Reject the value at construction instead, where the failure names the option.
                throw new ArgumentOutOfRangeException(
                    nameof(options),
                    _options.OrphanMetadataCleanupInterval,
                    "OrphanMetadataCleanupInterval cannot be negative. Use 00:00:00 to disable the pass.");
            }
        }

        /// <inheritdoc/>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken = default)
        {
            try
            {
                await _startupCoordinator.WaitForRuntimeReadyAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }

            _logger.LogInformation(
                "OrphanedMetadataCleanupService started (Interval={Interval}, MaxScanPerRun={MaxScan})",
                _options.OrphanMetadataCleanupInterval,
                _options.MaxOrphanMetadataScanPerRun);

            if (_options.OrphanMetadataCleanupInterval == TimeSpan.Zero)
            {
                // Zero disables the pass without disabling the rest of cleanup. This lets an
                // operator keep physical deletion running while turning reconciliation off.
                _logger.LogInformation(
                    "OrphanedMetadataCleanupService is disabled because OrphanMetadataCleanupInterval is 00:00:00");
                return;
            }

            // Wait out the initial delay before the first pass, matching the other cleanup workers.
            if (_options.InitialDelay > TimeSpan.Zero)
            {
                try
                {
                    await Task.Delay(_options.InitialDelay, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    return;
                }
            }

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var removed = await _fileScheduler
                        .CleanupOrphanedMetadataAsync(stoppingToken)
                        .ConfigureAwait(false);

                    if (removed > 0)
                    {
                        _logger.LogInformation(
                            "Removed {Count} orphaned metadata record(s) whose physical files were missing",
                            removed);
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error during orphaned metadata cleanup");
                }

                try
                {
                    await Task.Delay(_options.OrphanMetadataCleanupInterval, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
            }

            _logger.LogInformation("OrphanedMetadataCleanupService stopped");
        }
    }
}
