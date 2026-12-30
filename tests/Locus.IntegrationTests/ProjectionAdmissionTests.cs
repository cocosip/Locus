using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Locus.IntegrationTests
{
    public sealed class ProjectionAdmissionTests
    {
        [Fact]
        public async Task Admission_WhenStalePendingCompletionIsBlocked_PropagatesPerTenantAndRecoversAfterRepair()
        {
            var root = Path.Combine(Path.GetTempPath(), "locus-admission-tests", Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            const string blockedTenant = "tenant-blocked";
            const string otherTenant = "tenant-ok";
            var cursorPath = Path.Combine(root, "queue", blockedTenant, "projector.cursor.json");
            var cursorTempPath = cursorPath + ".tmp";

            try
            {
                using (var first = BuildProvider(root))
                {
                    var volumeInitialization = first.GetServices<IHostedService>()
                        .Single(service => string.Equals(
                            service.GetType().Name,
                            "StorageVolumeInitializationService",
                            StringComparison.Ordinal));
                    await volumeInitialization.StartAsync(CancellationToken.None);

                    var tenantManager = first.GetRequiredService<ITenantManager>();
                    await tenantManager.CreateTenantAsync(blockedTenant, CancellationToken.None);
                    await tenantManager.CreateTenantAsync(otherTenant, CancellationToken.None);
                    var tenant = await tenantManager.GetTenantAsync(blockedTenant, CancellationToken.None);
                    Assert.NotNull(tenant);

                    var storagePool = first.GetRequiredService<IStoragePool>();
                    using (var content = new MemoryStream(new byte[] { 1, 2, 3 }))
                    {
                        await storagePool.WriteFileAsync(tenant!, content, null, CancellationToken.None);
                    }

                    Directory.CreateDirectory(cursorTempPath);
                    var maintenance = first.GetRequiredService<IQueueProjectionMaintenanceService>();
                    var rebuildError = await Assert.ThrowsAnyAsync<Exception>(() =>
                        maintenance.RebuildTenantAsync(blockedTenant, CancellationToken.None));
                    Assert.True(
                        rebuildError is IOException or UnauthorizedAccessException,
                        $"Unexpected cursor persistence error: {rebuildError.GetType()}");
                    Assert.False(File.Exists(cursorPath));
                }

                using (var reopened = BuildProvider(root))
                {
                    var tenantQuotaManager = reopened.GetRequiredService<ITenantQuotaManager>();
                    var countBefore = await tenantQuotaManager.GetFileCountAsync(blockedTenant, CancellationToken.None);

                    var admissionError = await Assert.ThrowsAnyAsync<Exception>(() =>
                        tenantQuotaManager.IncrementFileCountAsync(blockedTenant, CancellationToken.None));
                    Assert.True(
                        admissionError is IOException or UnauthorizedAccessException,
                        $"Unexpected admission guard error: {admissionError.GetType()}");
                    Assert.Equal(countBefore, await tenantQuotaManager.GetFileCountAsync(blockedTenant, CancellationToken.None));

                    await tenantQuotaManager.IncrementFileCountAsync(otherTenant, CancellationToken.None);
                    Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(otherTenant, CancellationToken.None));

                    Directory.Delete(cursorTempPath);
                    await tenantQuotaManager.IncrementFileCountAsync(blockedTenant, CancellationToken.None);
                    Assert.Equal(countBefore + 1, await tenantQuotaManager.GetFileCountAsync(blockedTenant, CancellationToken.None));
                    Assert.True(File.Exists(cursorPath));
                }
            }
            finally
            {
                try
                {
                    if (Directory.Exists(root))
                        Directory.Delete(root, recursive: true);
                }
                catch
                {
                }
            }
        }

        private static ServiceProvider BuildProvider(string root)
        {
            return CreateServices(root, journalEnabled: true).BuildServiceProvider();
        }

        [Fact]
        public void QuotaManager_WhenCustomProjectionStoreDependsOnTenantQuotaManager_ResolvesQuotaManagerFirst()
        {
            var root = Path.Combine(Path.GetTempPath(), "locus-admission-tests", Guid.NewGuid().ToString("N"));
            try
            {
                var services = CreateServices(root, journalEnabled: true);
                services.AddSingleton<IQueueProjectionStore>(sp =>
                    new CustomQueueProjectionStore(sp.GetRequiredService<ITenantQuotaManager>()));
                using var provider = services.BuildServiceProvider();

                var tenantQuotaManager = provider.GetRequiredService<ITenantQuotaManager>();
                var projectionStore = provider.GetRequiredService<IQueueProjectionStore>();

                var customStore = Assert.IsType<CustomQueueProjectionStore>(projectionStore);
                Assert.Same(tenantQuotaManager, customStore.TenantQuotaManager);
                Assert.NotNull(provider.GetRequiredService<IDirectoryQuotaManager>());
            }
            finally
            {
                TryDeleteDirectory(root);
            }
        }

        [Fact]
        public void QuotaManagers_WhenJournalDisabled_DoNotResolveProjectionStores()
        {
            var root = Path.Combine(Path.GetTempPath(), "locus-admission-tests", Guid.NewGuid().ToString("N"));
            try
            {
                var services = CreateServices(root, journalEnabled: false);
                services.AddSingleton<IQueueProjectionStore>(_ =>
                    throw new InvalidOperationException("Queue projection store should not be resolved."));
                services.AddSingleton<IQuotaProjectionMaintenanceStore>(_ =>
                    throw new InvalidOperationException("Quota maintenance store should not be resolved."));
                using var provider = services.BuildServiceProvider();

                Assert.NotNull(provider.GetRequiredService<ITenantQuotaManager>());
                Assert.NotNull(provider.GetRequiredService<IDirectoryQuotaManager>());
            }
            finally
            {
                TryDeleteDirectory(root);
            }
        }

        private static ServiceCollection CreateServices(string root, bool journalEnabled)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddLocus(builder => builder
                .AddLocalVolume("vol-001", Path.Combine(root, "volume"), initialDelayMs: 0)
                .WithMetadataDirectory(Path.Combine(root, "metadata"))
                .WithQuotaDirectory(Path.Combine(root, "quota"))
                .WithQueueEventJournalOptions(options =>
                {
                    options.QueueDirectory = Path.Combine(root, "queue");
                    options.Enabled = journalEnabled;
                    options.AllowLegacyNonJournalMode = !journalEnabled;
                    options.EnableProjection = false;
                })
                .WithFileWatcherConfigurationDirectory(Path.Combine(root, "watchers"))
                .WithSourceCleanupOptions(options => options.DatabasePath = Path.Combine(root, "watchers", "source-cleanup.db"))
                .DisableBackgroundCleanup());
            return services;
        }

        private static void TryDeleteDirectory(string root)
        {
            try
            {
                if (Directory.Exists(root))
                    Directory.Delete(root, recursive: true);
            }
            catch
            {
            }
        }

        private sealed class CustomQueueProjectionStore : IQueueProjectionStore
        {
            public CustomQueueProjectionStore(ITenantQuotaManager tenantQuotaManager)
            {
                TenantQuotaManager = tenantQuotaManager;
            }

            public ITenantQuotaManager TenantQuotaManager { get; }

            public Task<IReadOnlyList<string>> GetProjectedTenantIdsAsync(CancellationToken ct = default) => throw new NotSupportedException();

            public Task<FileMetadata?> LeaseNextPendingFileAsync(string tenantId, CancellationToken ct = default) => throw new NotSupportedException();

            public Task<IReadOnlyList<FileMetadata>> LeaseNextPendingBatchAsync(string tenantId, int batchSize, CancellationToken ct = default) => throw new NotSupportedException();

            public Task<FileMetadata?> GetProjectedFileAsync(string tenantId, string fileKey, CancellationToken ct = default) => throw new NotSupportedException();

            public Task<FileMetadata?> TryUpdateProjectedProcessingFileAsync(string tenantId, string fileKey, DateTime expectedProcessingStartTimeUtc, Func<FileMetadata, FileMetadata> updateFactory, CancellationToken ct = default) => throw new NotSupportedException();

            public Task<FileMetadata?> TryMarkProjectedPendingFileAsProcessingAsync(string tenantId, string fileKey, DateTime processingStartTimeUtc, CancellationToken ct = default) => throw new NotSupportedException();

            public Task<FileMetadata?> TryResetProjectedFileToPendingAsync(string tenantId, string fileKey, CancellationToken ct = default) => throw new NotSupportedException();

            public Task UpsertProjectedFileAsync(FileMetadata metadata, CancellationToken ct = default) => throw new NotSupportedException();

            public Task<bool> RemoveProjectedFileAsync(string tenantId, string fileKey, CancellationToken ct = default) => throw new NotSupportedException();

            public Task<IReadOnlyList<FileMetadata>> GetProjectedFilesAsync(string tenantId, CancellationToken ct = default) => throw new NotSupportedException();

            public Task<IReadOnlyList<FileMetadata>> GetProjectedFilesAsync(string tenantId, int skip, int take, CancellationToken ct = default) => throw new NotSupportedException();
        }
    }
}
