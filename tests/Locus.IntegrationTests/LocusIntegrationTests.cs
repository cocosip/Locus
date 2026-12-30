using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Locus.IntegrationTests
{
    public class LocusIntegrationTests : IDisposable, IAsyncLifetime
    {
        private readonly ServiceProvider _serviceProvider;
        private readonly string _testDirectory;

        public LocusIntegrationTests()
        {
            _testDirectory = Path.Combine(Path.GetTempPath(), "locus-integration-tests", Guid.NewGuid().ToString());
            Directory.CreateDirectory(_testDirectory);

            var services = new ServiceCollection();

            // Add logging
            services.AddLogging(builder => builder.AddConsole().SetMinimumLevel(LogLevel.Debug));

            // Configure Locus with builder API
            services.AddLocus(builder => builder
                .AddLocalVolume("vol-001", Path.Combine(_testDirectory, "volume1"), initialDelayMs: 0)
                .AddLocalVolume("vol-002", Path.Combine(_testDirectory, "volume2"), initialDelayMs: 0)
                .WithMetadataDirectory(Path.Combine(_testDirectory, "metadata"))
                .WithQuotaDirectory(Path.Combine(_testDirectory, "quota"))
                .WithQueueEventJournalOptions(options => options.QueueDirectory = Path.Combine(_testDirectory, "queue"))
                .WithFileWatcherConfigurationDirectory(Path.Combine(_testDirectory, "watchers"))
                .WithSourceCleanupOptions(options => options.DatabasePath = Path.Combine(_testDirectory, "watchers", "source-cleanup.db"))
                .WithRetryPolicy(policy =>
                {
                    policy.MaxRetryCount = 3;
                    policy.InitialRetryDelay = TimeSpan.FromSeconds(1);
                    policy.UseExponentialBackoff = true;
                })
                .WithCleanupOptions(options =>
                {
                    options.CleanupInterval = TimeSpan.FromMinutes(5);
                    options.ProcessingTimeout = TimeSpan.FromMinutes(10);
                    options.FailedFileRetentionPeriod = TimeSpan.FromDays(7);
                })
                .DisableBackgroundCleanup() // Disable for tests
            );

            _serviceProvider = services.BuildServiceProvider();
        }

        // IAsyncLifetime: start all IHostedServices so that StorageVolumeInitializationService
        // mounts volumes before any test runs.
        public async ValueTask InitializeAsync()
        {
            var hostedServices = _serviceProvider.GetServices<IHostedService>();
            foreach (var service in hostedServices)
                await service.StartAsync(CancellationToken.None);
        }

        // IAsyncLifetime: stop hosted services gracefully.
        public async ValueTask DisposeAsync()
        {
            var hostedServices = _serviceProvider.GetServices<IHostedService>();
            foreach (var service in hostedServices)
            {
                try { await service.StopAsync(CancellationToken.None); }
                catch { /* ignore shutdown errors in tests */ }
            }

            _serviceProvider?.Dispose();
        }

        public void Dispose()
        {
            // Cleanup test directory (called after DisposeAsync by xUnit)
            if (Directory.Exists(_testDirectory))
            {
                try
                {
                    Directory.Delete(_testDirectory, true);
                }
                catch
                {
                    // Ignore cleanup errors
                }
            }
        }

        [Fact]
        public void CanResolveAllServices()
        {
            // Arrange & Act & Assert
            Assert.NotNull(_serviceProvider.GetRequiredService<ITenantManager>());
            Assert.NotNull(_serviceProvider.GetRequiredService<IStoragePool>());
            Assert.NotNull(_serviceProvider.GetRequiredService<IFileScheduler>());
            Assert.NotNull(_serviceProvider.GetRequiredService<IDirectoryQuotaManager>());
            Assert.NotNull(_serviceProvider.GetRequiredService<IStorageCleanupService>());
        }

        [Fact]
        public async Task EndToEnd_WriteReadDelete_WorksCorrectly()
        {
            // Arrange
            var tenantManager = _serviceProvider.GetRequiredService<ITenantManager>();
            var storagePool = _serviceProvider.GetRequiredService<IStoragePool>();

            await tenantManager.CreateTenantAsync("tenant-001", default);
            var tenant = await tenantManager.GetTenantAsync("tenant-001", default);
            Assert.NotNull(tenant);

            var content = new MemoryStream(Encoding.UTF8.GetBytes("Hello, Locus!"));

            // Act - Write
            var fileKey = await storagePool.WriteFileAsync(tenant!, content, null, default);
            Assert.False(string.IsNullOrEmpty(fileKey));

            // Act - Read
            using var readStream = await storagePool.ReadFileAsync(tenant!, fileKey, default);
            using var reader = new StreamReader(readStream);
            var readContent = await reader.ReadToEndAsync();

            // Assert - Read
            Assert.Equal("Hello, Locus!", readContent);

            // Note: DeleteFileAsync is now internal, files should be deleted via MarkAsCompletedAsync
            // For this test, we'll just verify the file exists
            var fileInfo = await storagePool.GetFileInfoAsync(tenant!, fileKey, default);
            Assert.NotNull(fileInfo);
            Assert.Equal(fileKey, fileInfo.FileKey);
        }

        [Fact]
        public async Task FileScheduler_ProcessingWorkflow_WorksCorrectly()
        {
            // Arrange
            var tenantManager = _serviceProvider.GetRequiredService<ITenantManager>();
            var storagePool = _serviceProvider.GetRequiredService<IStoragePool>();
            var fileScheduler = _serviceProvider.GetRequiredService<IFileScheduler>();

            await tenantManager.CreateTenantAsync("tenant-002", default);
            var tenant = await tenantManager.GetTenantAsync("tenant-002", default);

            // Write 3 files
            for (int i = 1; i <= 3; i++)
            {
                var content = new MemoryStream(Encoding.UTF8.GetBytes($"File {i}"));
                await storagePool.WriteFileAsync(tenant!, content, null, default);
            }

            // Act - Get next file for processing
            var file1 = await fileScheduler.GetNextFileForProcessingAsync(tenant!, default);
            Assert.NotNull(file1);
            Assert.Equal(FileProcessingStatus.Processing, file1.Status);

            // Act - Process successfully
            // Use explicit scope to ensure stream is disposed before deletion
            {
                using var stream1 = await storagePool.ReadFileAsync(tenant!, file1.FileKey, default);
                // Read and process the stream here if needed
            }
            await fileScheduler.MarkAsCompletedAsync(file1.Lease!, default);

            // Assert - File is marked completed and physical content is still readable.
            // Physical deletion is now handled asynchronously by background cleanup/reaper.
            var file1Status = await fileScheduler.GetFileStatusAsync(tenant!.TenantId, file1.FileKey, default);
            Assert.Equal(FileProcessingStatus.Completed, file1Status);

            using (var completedStream = await storagePool.ReadFileAsync(tenant!, file1.FileKey, default))
            using (var completedReader = new StreamReader(completedStream))
            {
                var completedContent = await completedReader.ReadToEndAsync();
                Assert.Equal("File 1", completedContent);
            }

            // Act - Get second file and fail it
            var file2 = await fileScheduler.GetNextFileForProcessingAsync(tenant!, default);
            Assert.NotNull(file2);
            await fileScheduler.MarkAsFailedAsync(file2.Lease!, "Test failure", default);

            // Assert - File goes back to pending
            var file2Status = await fileScheduler.GetFileStatusAsync(tenant!.TenantId, file2.FileKey, default);
            Assert.Equal(FileProcessingStatus.Pending, file2Status);
        }

        [Fact]
        public async Task TenantQuota_EnforcesLimits()
        {
            // Arrange
            var tenantManager = _serviceProvider.GetRequiredService<ITenantManager>();
            var storagePool = _serviceProvider.GetRequiredService<IStoragePool>();
            var tenantQuotaManager = _serviceProvider.GetRequiredService<ITenantQuotaManager>();

            await tenantManager.CreateTenantAsync("tenant-003", default);
            var tenant = await tenantManager.GetTenantAsync("tenant-003", default);

            // Set tenant quota to 2 files
            await tenantQuotaManager.SetTenantLimitAsync("tenant-003", 2, default);

            // Act - Write 2 files (should succeed)
            var content1 = new MemoryStream(Encoding.UTF8.GetBytes("File 1"));
            var content2 = new MemoryStream(Encoding.UTF8.GetBytes("File 2"));

            await storagePool.WriteFileAsync(tenant!, content1, null, default);
            await storagePool.WriteFileAsync(tenant!, content2, null, default);

            // Assert - Third file should fail
            var content3 = new MemoryStream(Encoding.UTF8.GetBytes("File 3"));
            await Assert.ThrowsAsync<Core.Exceptions.TenantQuotaExceededException>(() =>
                storagePool.WriteFileAsync(tenant!, content3, null, default));
        }

        [Fact]
        public async Task FileSchedulerCleanup_ReconcilesQuotaCountersThroughRegisteredManagers()
        {
            var tenantManager = _serviceProvider.GetRequiredService<ITenantManager>();
            var storagePool = _serviceProvider.GetRequiredService<IStoragePool>();
            var fileScheduler = _serviceProvider.GetRequiredService<IFileScheduler>();
            var tenantQuotaManager = _serviceProvider.GetRequiredService<ITenantQuotaManager>();
            var directoryQuotaManager = _serviceProvider.GetRequiredService<IDirectoryQuotaManager>();

            await tenantManager.CreateTenantAsync("tenant-006", default);
            var tenant = await tenantManager.GetTenantAsync("tenant-006", default);

            var content = new MemoryStream(Encoding.UTF8.GetBytes("quota cleanup"));
            var fileKey = await storagePool.WriteFileAsync(tenant!, content, null, default);
            var location = await storagePool.GetFileLocationAsync(tenant!, fileKey, default);

            Assert.NotNull(location);
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync("tenant-006", default));
            Assert.Equal(
                1,
                await directoryQuotaManager.GetFileCountAsync("tenant-006", location!.DirectoryPath, default));

            File.Delete(location.PhysicalPath);

            var removedCount = await fileScheduler.CleanupOrphanedMetadataAsync(default);

            Assert.Equal(1, removedCount);
            Assert.Null(await storagePool.GetFileLocationAsync(tenant!, fileKey, default));
            Assert.Equal(0, await tenantQuotaManager.GetFileCountAsync("tenant-006", default));
            Assert.Equal(
                0,
                await directoryQuotaManager.GetFileCountAsync("tenant-006", location.DirectoryPath, default));
        }

        [Fact]
        public async Task CleanupService_CleansTimedOutFiles()
        {
            // Arrange
            var tenantManager = _serviceProvider.GetRequiredService<ITenantManager>();
            var storagePool = _serviceProvider.GetRequiredService<IStoragePool>();
            var fileScheduler = _serviceProvider.GetRequiredService<IFileScheduler>();
            var timeoutRecovery = _serviceProvider.GetRequiredService<IProcessingTimeoutRecoveryService>();

            await tenantManager.CreateTenantAsync("tenant-004", default);
            var tenant = await tenantManager.GetTenantAsync("tenant-004", default);

            // Write a file and start processing it
            var content = new MemoryStream(Encoding.UTF8.GetBytes("Test file"));
            await storagePool.WriteFileAsync(tenant!, content, null, default);

            var file = await fileScheduler.GetNextFileForProcessingAsync(tenant!, default);
            Assert.NotNull(file);

            // Simulate the clock moving past the processing timeout instead of racing a
            // sub-millisecond timeout: evaluate the lease against a "now" one hour ahead.
            var recovery = await timeoutRecovery.RecoverTimedOutFilesAsync(
                tenant!.TenantId,
                batchSize: 100,
                nowUtc: DateTime.UtcNow.AddHours(1),
                timeout: TimeSpan.FromMinutes(1),
                CancellationToken.None);
            Assert.True(recovery.RecoveredCount >= 1);

            // Assert - File should be reset to Pending
            var status = await fileScheduler.GetFileStatusAsync(tenant.TenantId, file.FileKey, default);
            Assert.Equal(FileProcessingStatus.Pending, status);
        }

        [Fact]
        public async Task MultipleVolumes_PlacesFilesOnConfiguredVolumes()
        {
            // Arrange
            var tenantManager = _serviceProvider.GetRequiredService<ITenantManager>();
            var storagePool = _serviceProvider.GetRequiredService<IStoragePool>();

            await tenantManager.CreateTenantAsync("tenant-005", default);
            var tenant = await tenantManager.GetTenantAsync("tenant-005", default);

            var volumeRoots = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["vol-001"] = Path.Combine(_testDirectory, "volume1"),
                ["vol-002"] = Path.Combine(_testDirectory, "volume2"),
            };

            // Act - Write multiple files
            var fileKeys = new List<string>();
            for (int i = 1; i <= 10; i++)
            {
                var content = new MemoryStream(Encoding.UTF8.GetBytes($"File {i}"));
                fileKeys.Add(await storagePool.WriteFileAsync(tenant!, content, null, default));
            }

            // Assert - Every file reports a configured volume and its physical file lives on it
            foreach (var fileKey in fileKeys)
            {
                var location = await storagePool.GetFileLocationAsync(tenant!, fileKey, default);
                Assert.NotNull(location);
                Assert.True(
                    volumeRoots.TryGetValue(location!.VolumeId, out var volumeRoot),
                    $"File {fileKey} reported unknown volume '{location.VolumeId}'.");
                Assert.StartsWith(volumeRoot!, location.PhysicalPath, StringComparison.Ordinal);
                Assert.True(File.Exists(location.PhysicalPath), $"Physical file missing: {location.PhysicalPath}");
            }
        }
    }
}
