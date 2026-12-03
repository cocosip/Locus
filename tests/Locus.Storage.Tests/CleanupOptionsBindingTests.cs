using System;
using System.Collections.Generic;
using System.IO;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Locus.Storage.Tests
{
    /// <summary>
    /// Guards the configuration surface of the orphaned-metadata cleanup.
    /// </summary>
    /// <remarks>
    /// The options binder silently ignores keys it cannot map, so a misspelled key in
    /// appsettings.json leaves the C# default in place and fails at runtime rather than at startup.
    /// These tests pin the binding path and the documented defaults.
    /// </remarks>
    public class CleanupOptionsBindingTests
    {
        [Fact]
        public void AddLocus_FromConfiguration_BindsOrphanMetadataCleanupOptions()
        {
            var services = new ServiceCollection();
            services.AddLogging();
            var root = Path.Combine(Path.GetTempPath(), $"locus-cleanup-binding-{Guid.NewGuid():N}");

            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["Locus:Volumes:0:VolumeId"] = "vol-001",
                    ["Locus:Volumes:0:MountPath"] = Path.Combine(root, "volume"),
                    ["Locus:Volumes:0:VolumeType"] = "LocalFileSystem",
                    ["Locus:Volumes:0:InitialDelayMs"] = "0",
                    ["Locus:Volumes:0:HealthCheckDelayMs"] = "0",
                    ["Locus:FileWatcherConfigurationDirectory"] = Path.Combine(root, "watchers"),
                    ["Locus:CleanupOptions:MaxOrphanMetadataScanPerRun"] = "12345",
                    ["Locus:CleanupOptions:OrphanMetadataCleanupInterval"] = "00:07:30"
                })
                .Build();

            services.AddLocus(configuration);

            try
            {
                using var provider = services.BuildServiceProvider();
                var options = provider.GetRequiredService<LocusOptions>();

                Assert.Equal(12345, options.CleanupOptions.MaxOrphanMetadataScanPerRun);
                Assert.Equal(TimeSpan.FromMinutes(7.5), options.CleanupOptions.OrphanMetadataCleanupInterval);
            }
            finally
            {
                if (Directory.Exists(root))
                    Directory.Delete(root, recursive: true);
            }
        }

        [Fact]
        public void CleanupOptions_DefaultsMatchDocumentedValues()
        {
            var options = new CleanupOptions();

            Assert.Equal(200_000, options.MaxOrphanMetadataScanPerRun);
            Assert.Equal(TimeSpan.FromMinutes(15), options.OrphanMetadataCleanupInterval);
        }
    }
}
