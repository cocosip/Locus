using System;
using System.IO;
using System.IO.Abstractions;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    [Collection("sqlite-pool")]
    public class StorageCleanupPhysicalPathLookupTests
    {
        [Fact]
        public async Task FindKnownPhysicalPathsAsync_ReturnsKnownHotAndColdPaths_AndIgnoresOrphans()
        {
            using var environment = new CleanupTestEnvironment();
            var tenantId = "tenant-lookup";
            var tenantPath = environment.CreateTenantDirectory(tenantId);
            var hotPath = Path.Combine(tenantPath, "hot.dat");
            var coldPath = Path.Combine(tenantPath, "cold.dat");
            var orphanPath = Path.Combine(tenantPath, "orphan.dat");

            await environment.MetadataRepository.AddOrUpdateAsync(
                CreateMetadata("hot", tenantId, hotPath, FileProcessingStatus.Pending),
                CancellationToken.None);
            var cold = CreateMetadata("cold", tenantId, coldPath, FileProcessingStatus.Completed);
            cold.CompletedAt = DateTime.UtcNow;
            await environment.MetadataRepository.AddOrUpdateAsync(cold, CancellationToken.None);

            var lookup = Assert.IsAssignableFrom<IOrphanPhysicalPathLookupStore>(environment.MetadataRepository);
            var dottedHotPath = Path.Combine(tenantPath, "nested", "..", "hot.dat");
            var known = await lookup.FindKnownPhysicalPathsAsync(
                tenantId,
                new[] { dottedHotPath, coldPath, orphanPath },
                CancellationToken.None);

            Assert.Contains(dottedHotPath, known);
            Assert.Contains(coldPath, known);
            Assert.DoesNotContain(orphanPath, known);

            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                var mismatchedCasePath = Path.Combine(tenantPath, "HOT.DAT");
                var knownWithMismatchedCase = await lookup.FindKnownPhysicalPathsAsync(
                    tenantId,
                    new[] { mismatchedCasePath },
                    CancellationToken.None);
                Assert.Contains(mismatchedCasePath, knownWithMismatchedCase);
            }
        }

        [Fact]
        public async Task RecoverOrphanedFilesAsync_DoesNotRebuildFilesKnownByHotOrColdMetadata()
        {
            using var environment = new CleanupTestEnvironment();
            var tenantId = "tenant-recover";
            var tenantPath = environment.CreateTenantDirectory(tenantId);
            var hotPath = Path.Combine(tenantPath, "hot.dat");
            var coldPath = Path.Combine(tenantPath, "cold.dat");
            var orphanPath = Path.Combine(tenantPath, "orphan.dat");
            environment.FileSystem.File.WriteAllText(hotPath, "hot");
            environment.FileSystem.File.WriteAllText(coldPath, "cold");
            environment.FileSystem.File.WriteAllText(orphanPath, "orphan");

            await environment.MetadataRepository.AddOrUpdateAsync(
                CreateMetadata("hot", tenantId, hotPath, FileProcessingStatus.Pending),
                CancellationToken.None);
            var cold = CreateMetadata("cold", tenantId, coldPath, FileProcessingStatus.Completed);
            cold.CompletedAt = DateTime.UtcNow;
            await environment.MetadataRepository.AddOrUpdateAsync(cold, CancellationToken.None);

            await environment.CleanupService.RecoverOrphanedFilesAsync(
                new TestTenantContext(tenantId),
                CancellationToken.None);

            var hotAfter = await environment.MetadataRepository.GetAsync(tenantId, "hot", CancellationToken.None);
            var coldAfter = await environment.MetadataRepository.GetAsync(tenantId, "cold", CancellationToken.None);
            var rebuilt = await environment.MetadataRepository.GetAsync(tenantId, "orphan", CancellationToken.None);
            Assert.NotNull(hotAfter);
            Assert.Equal(FileProcessingStatus.Pending, hotAfter!.Status);
            Assert.NotNull(coldAfter);
            Assert.Equal(FileProcessingStatus.Completed, coldAfter!.Status);
            Assert.NotNull(rebuilt);
            Assert.Equal(orphanPath, rebuilt!.PhysicalPath);

            var stats = await environment.CleanupService.GetCleanupStatisticsAsync(CancellationToken.None);
            Assert.Equal(1, stats.OrphanedFilesRecovered);
        }

        [Fact]
        public async Task RecoverOrphanedFilesAsync_WithBudgetAndOutOfOrderFiles_ResumesDeterministicallyAcrossFileChanges()
        {
            using var environment = new CleanupTestEnvironment(new CleanupOptions
            {
                MaxOrphanFilesPerRun = 2
            });
            var tenantId = "tenant-budget";
            var tenantPath = environment.CreateTenantDirectory(tenantId);
            foreach (var fileKey in new[] { "file-004", "file-002", "file-000", "file-003", "file-001" })
                environment.FileSystem.File.WriteAllText(Path.Combine(tenantPath, fileKey + ".dat"), fileKey);

            var tenant = new TestTenantContext(tenantId);

            await environment.CleanupService.RecoverOrphanedFilesAsync(tenant, CancellationToken.None);
            Assert.NotNull(await environment.MetadataRepository.GetAsync(tenantId, "file-000", CancellationToken.None));
            Assert.NotNull(await environment.MetadataRepository.GetAsync(tenantId, "file-001", CancellationToken.None));
            Assert.Null(await environment.MetadataRepository.GetAsync(tenantId, "file-002", CancellationToken.None));

            environment.FileSystem.File.Delete(Path.Combine(tenantPath, "file-002.dat"));
            environment.FileSystem.File.WriteAllText(Path.Combine(tenantPath, "file-0015.dat"), "inserted");

            await environment.CleanupService.RecoverOrphanedFilesAsync(tenant, CancellationToken.None);
            Assert.NotNull(await environment.MetadataRepository.GetAsync(tenantId, "file-0015", CancellationToken.None));
            Assert.NotNull(await environment.MetadataRepository.GetAsync(tenantId, "file-003", CancellationToken.None));
            Assert.Null(await environment.MetadataRepository.GetAsync(tenantId, "file-004", CancellationToken.None));

            await environment.CleanupService.RecoverOrphanedFilesAsync(tenant, CancellationToken.None);
            Assert.NotNull(await environment.MetadataRepository.GetAsync(tenantId, "file-004", CancellationToken.None));

            var stats = await environment.CleanupService.GetCleanupStatisticsAsync(CancellationToken.None);
            Assert.Equal(5, stats.OrphanedFilesRecovered);
        }

        [Fact]
        public async Task RecoverOrphanedFilesAsync_WithCanceledToken_ThrowsWithoutRebuilding()
        {
            using var environment = new CleanupTestEnvironment();
            var tenantId = "tenant-recover-canceled";
            var tenantPath = environment.CreateTenantDirectory(tenantId);
            var orphanPath = Path.Combine(tenantPath, "canceled.dat");
            environment.FileSystem.File.WriteAllText(orphanPath, "orphan");

            using var cts = new CancellationTokenSource();
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                environment.CleanupService.RecoverOrphanedFilesAsync(
                    new TestTenantContext(tenantId),
                    cts.Token));

            Assert.Null(await environment.MetadataRepository.GetAsync(tenantId, "canceled", CancellationToken.None));
            Assert.True(environment.FileSystem.File.Exists(orphanPath));
        }

        [Fact]
        public async Task CleanupEmptyDirectoriesAsync_WithCanceledToken_ThrowsWithoutDeletingJunkFiles()
        {
            using var environment = new CleanupTestEnvironment();
            var tenantId = "tenant-junk-canceled";
            var tenantPath = environment.CreateTenantDirectory(tenantId);
            var junkPath = Path.Combine(tenantPath, "Thumbs.db");
            environment.FileSystem.File.WriteAllText(junkPath, "junk");

            using var cts = new CancellationTokenSource();
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                environment.CleanupService.CleanupEmptyDirectoriesAsync(tenantId, cts.Token));

            Assert.True(environment.FileSystem.File.Exists(junkPath));
        }

        private static FileMetadata CreateMetadata(
            string fileKey,
            string tenantId,
            string physicalPath,
            FileProcessingStatus status)
        {
            return new FileMetadata
            {
                FileKey = fileKey,
                TenantId = tenantId,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = "/",
                Status = status,
                CreatedAt = DateTime.UtcNow
            };
        }

        private sealed class TestTenantContext : ITenantContext
        {
            public TestTenantContext(string tenantId)
            {
                TenantId = tenantId;
            }

            public string TenantId { get; }

            public TenantStatus Status => TenantStatus.Enabled;
        }

        private sealed class CleanupTestEnvironment : IDisposable
        {
            public CleanupTestEnvironment(CleanupOptions? cleanupOptions = null)
            {
                FileSystem = new System.IO.Abstractions.FileSystem();
                RootPath = Path.Combine(
                    Path.GetTempPath(),
                    $"locus-test-orphan-lookup-{Guid.NewGuid():N}");
                MetadataPath = Path.Combine(RootPath, "metadata");
                QuotaPath = Path.Combine(RootPath, "quota");
                VolumePath = Path.Combine(RootPath, "volume");
                FileSystem.Directory.CreateDirectory(MetadataPath);
                FileSystem.Directory.CreateDirectory(QuotaPath);
                FileSystem.Directory.CreateDirectory(VolumePath);

                MetadataRepository = new MetadataRepository(
                    FileSystem,
                    new Mock<ILogger<MetadataRepository>>().Object,
                    MetadataPath,
                    enableBackgroundPersistence: false);
                QuotaRepository = new DirectoryQuotaRepository(
                    FileSystem,
                    new Mock<ILogger<DirectoryQuotaRepository>>().Object,
                    QuotaPath,
                    enableBackgroundFlush: false);
                TenantQuotaManager = new TenantQuotaManager(
                    QuotaRepository,
                    new Mock<ILogger<TenantQuotaManager>>().Object);
                DirectoryQuotaManager = new DirectoryQuotaManager(
                    QuotaRepository,
                    new Mock<ILogger<DirectoryQuotaManager>>().Object);

                CleanupService = new StorageCleanupService(
                    MetadataRepository,
                    QuotaRepository,
                    TenantQuotaManager,
                    FileSystem,
                    new Mock<ILogger<StorageCleanupService>>().Object,
                    MetadataPath,
                    QuotaPath,
                    cleanupOptions,
                    tenantManager: new Mock<ITenantManager>().Object,
                    directoryQuotaManager: DirectoryQuotaManager,
                    allowLegacyNonJournalMode: true);

                var volume = new Mock<IStorageVolume>();
                volume.Setup(v => v.VolumeId).Returns("vol-001");
                volume.Setup(v => v.MountPath).Returns(VolumePath);
                volume.Setup(v => v.IsHealthy).Returns(true);
                CleanupService.RegisterVolume(volume.Object);
            }

            public IFileSystem FileSystem { get; }

            public string RootPath { get; }

            public string MetadataPath { get; }

            public string QuotaPath { get; }

            public string VolumePath { get; }

            public MetadataRepository MetadataRepository { get; }

            public DirectoryQuotaRepository QuotaRepository { get; }

            public TenantQuotaManager TenantQuotaManager { get; }

            public DirectoryQuotaManager DirectoryQuotaManager { get; }

            public StorageCleanupService CleanupService { get; }

            public string CreateTenantDirectory(string tenantId)
            {
                var tenantPath = Path.Combine(VolumePath, tenantId);
                FileSystem.Directory.CreateDirectory(tenantPath);
                return tenantPath;
            }

            public void Dispose()
            {
                MetadataRepository.Dispose();
                QuotaRepository.Dispose();
                SqliteConnection.ClearAllPools();

                try
                {
                    if (FileSystem.Directory.Exists(RootPath))
                        FileSystem.Directory.Delete(RootPath, recursive: true);
                }
                catch
                {
                    // Ignore cleanup failures in tests.
                }
            }
        }
    }
}
