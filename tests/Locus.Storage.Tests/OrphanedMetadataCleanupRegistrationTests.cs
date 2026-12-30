using System;
using System.IO;
using System.Linq;
using Locus.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Locus.Storage.Tests
{
    /// <summary>
    /// Pins how the orphaned-metadata cleanup is registered.
    /// </summary>
    /// <remarks>
    /// Reconciliation used to be nested inside the <see cref="CleanupOptions.Enabled"/> guard, so
    /// turning off physical deletion also turned off metadata reconciliation. That coupling was
    /// invisible in configuration and left "file deleted, metadata retained" rows accumulating. It is
    /// now controlled by <see cref="CleanupOptions.OrphanMetadataCleanupInterval"/> alone.
    /// </remarks>
    public class OrphanedMetadataCleanupRegistrationTests
    {
        private static int CountOrphanServices(Action<LocusOptions> configure)
        {
            var tempRoot = Directory.CreateTempSubdirectory("locus-orphan-registration");
            try
            {
                var services = new ServiceCollection();
                services.AddLogging();
                services.AddLocus(options =>
                {
                    options.MetadataDirectory = Path.Combine(tempRoot.FullName, "metadata");
                    options.QuotaDirectory = Path.Combine(tempRoot.FullName, "quota");
                    options.QueueEventJournal.QueueDirectory = Path.Combine(tempRoot.FullName, "queue");
                    options.FileWatcherConfigurationDirectory = Path.Combine(tempRoot.FullName, "watchers");
                    options.SourceCleanup.DatabasePath = Path.Combine(options.FileWatcherConfigurationDirectory, "source-cleanup.db");
                    options.Volumes.Add(new VolumeConfiguration
                    {
                        VolumeId = "vol-001",
                        MountPath = Path.Combine(tempRoot.FullName, "volume"),
                        VolumeType = "LocalFileSystem",
                        InitialDelayMs = 0,
                        HealthCheckDelayMs = 0
                    });
                    configure(options);
                });

                using var provider = services.BuildServiceProvider();

                // Construct the hosted-service factories directly instead of resolving every
                // IHostedService: the other workers need dependencies this test does not set up.
                return services
                    .Where(d => d.ServiceType == typeof(IHostedService) && d.ImplementationFactory != null)
                    .Select(d => d.ImplementationFactory!(provider))
                    .Count(s => s is OrphanedMetadataCleanupService);
            }
            finally
            {
                tempRoot.Delete(true);
            }
        }

        [Theory]
        [InlineData(true, 1)]
        [InlineData(false, 1)]
        public void AddLocus_RegistersOrphanedMetadataCleanup_IndependentlyOfCleanupEnabled(
            bool cleanupEnabled,
            int expected)
        {
            var count = CountOrphanServices(options => options.CleanupOptions.Enabled = cleanupEnabled);

            Assert.Equal(expected, count);
        }

        [Fact]
        public void AddLocus_WhenOrphanMetadataIntervalIsZero_DoesNotRegisterTheService()
        {
            var count = CountOrphanServices(options =>
                options.CleanupOptions.OrphanMetadataCleanupInterval = TimeSpan.Zero);

            Assert.Equal(0, count);
        }
    }
}
