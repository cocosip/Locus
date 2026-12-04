using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions.TestingHelpers;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage.Statistics;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    public class FileWatcherTests
    {
        private readonly MockFileSystem _fileSystem;
        private readonly Mock<IStoragePool> _storagePool;
        private readonly Mock<ITenantManager> _tenantManager;
        private readonly Mock<ILogger<FileWatcher>> _logger;
        private readonly FileWatcher _fileWatcher;
        private readonly string _configRoot;

        public FileWatcherTests()
        {
            _fileSystem = new MockFileSystem();
            _storagePool = new Mock<IStoragePool>();
            _tenantManager = new Mock<ITenantManager>();
            _logger = new Mock<ILogger<FileWatcher>>();
            _configRoot = Path.Combine("test-config", "watchers");

            _fileWatcher = new FileWatcher(
                _fileSystem,
                _storagePool.Object,
                _tenantManager.Object,
                _logger.Object,
                _configRoot);
        }

        [Fact]
        public async Task RegisterWatcherAsync_CreatesConfiguration()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false
            };

            // Act
            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Assert
            Assert.NotEmpty(config.WatcherId);
            var configPath = Path.Combine(_configRoot, $"{config.WatcherId}.json");
            Assert.True(_fileSystem.File.Exists(configPath));
        }

        [Fact]
        public async Task ConcurrentUpdates_OnSameWatcher_LeaveReadableConfiguration()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            var config = new FileWatcherConfiguration
            {
                WatcherId = "watcher-concurrent",
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
            };
            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            await Task.WhenAll(Enumerable.Range(0, 8).Select(index =>
                _fileWatcher.UpdateWatcherAsync(new FileWatcherConfiguration
                {
                    WatcherId = config.WatcherId,
                    TenantId = tenantId,
                    WatchPath = watchPath,
                    Enabled = index % 2 == 0,
                    MultiTenantMode = false,
                }, CancellationToken.None)));

            // Serialized mutations must leave a complete, parseable configuration behind.
            var stored = await _fileWatcher.GetWatcherAsync(config.WatcherId, CancellationToken.None);
            Assert.NotNull(stored);
            Assert.Equal(config.WatcherId, stored!.WatcherId);
        }

        [Fact]
        public async Task RemoveThenRegisterWatcherAsync_SameWatcherId_RecreatesConfiguration()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            var create = new FileWatcherConfiguration
            {
                WatcherId = "watcher-reused-id",
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
            };

            await _fileWatcher.RegisterWatcherAsync(create, CancellationToken.None);
            await _fileWatcher.RemoveWatcherAsync(create.WatcherId, CancellationToken.None);
            await _fileWatcher.RegisterWatcherAsync(create, CancellationToken.None);

            var stored = await _fileWatcher.GetWatcherAsync(create.WatcherId, CancellationToken.None);
            Assert.NotNull(stored);
        }

        [Fact]
        public async Task RegisterWatcherAsync_ThrowsWhenTenantNotFound()
        {
            // Arrange
            var tenantId = "nonexistent-tenant";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(() => null!);

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                MultiTenantMode = false
            };

            // Act & Assert
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None));
        }

        [Fact]
        public async Task RegisterWatcherAsync_AutoCreatesWatchPathIfNotExists()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\nonexistent";

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                MultiTenantMode = false
            };

            // Ensure directory doesn't exist before test
            Assert.False(_fileSystem.Directory.Exists(watchPath));

            // Act
            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Assert - directory should be auto-created
            Assert.True(_fileSystem.Directory.Exists(watchPath));
        }

        [Fact]
        public async Task RegisterWatcherAsync_WhenWatchPathOverlapsExistingWatcher_Throws()
        {
            var watchPath = @"C:\shared-watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var firstTenant = new Mock<ITenantContext>();
            firstTenant.Setup(t => t.TenantId).Returns("tenant-001");
            var secondTenant = new Mock<ITenantContext>();
            secondTenant.Setup(t => t.TenantId).Returns("tenant-002");
            _tenantManager.Setup(m => m.GetTenantAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(firstTenant.Object);
            _tenantManager.Setup(m => m.GetTenantAsync("tenant-002", It.IsAny<CancellationToken>()))
                .ReturnsAsync(secondTenant.Object);

            await _fileWatcher.RegisterWatcherAsync(new FileWatcherConfiguration
            {
                WatcherId = "watcher-001",
                TenantId = "tenant-001",
                WatchPath = watchPath,
                IncludeSubdirectories = true
            });

            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                _fileWatcher.RegisterWatcherAsync(new FileWatcherConfiguration
                {
                    WatcherId = "watcher-002",
                    TenantId = "tenant-002",
                    WatchPath = watchPath,
                    IncludeSubdirectories = true
                }));

            Assert.Contains("overlaps", exception.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task ScanNowAsync_SingleTenantMode_ImportsFiles()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            // Create test files
            var file1 = Path.Combine(watchPath, "file1.txt");
            var file2 = Path.Combine(watchPath, "file2.txt");
            _fileSystem.File.WriteAllText(file1, "content1");
            _fileSystem.File.WriteAllText(file2, "content2");

            // Set file write time to past to meet MinFileAge requirement
            _fileSystem.File.SetLastWriteTimeUtc(file1, DateTime.UtcNow.AddMinutes(-1));
            _fileSystem.File.SetLastWriteTimeUtc(file2, DateTime.UtcNow.AddMinutes(-1));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            // Assert
            Assert.Equal(2, result.FilesDiscovered);
            Assert.Equal(2, result.FilesImported);
            Assert.Equal(0, result.FilesFailed);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Exactly(2));
        }

        [Fact]
        public async Task ScanNowAsync_WithSourceCleanupStore_EnqueuesCleanupAndDoesNotReimportPendingSource()
        {
            var tenantId = "tenant-cleanup";
            var watchPath = Path.Combine(Path.GetTempPath(), "locus-watch-cleanup", Guid.NewGuid().ToString("N"));
            var filePath = Path.Combine(watchPath, "file1.txt");
            var databasePath = Path.Combine(Path.GetTempPath(), "locus-source-cleanup-tests", Guid.NewGuid().ToString("N"), "source-cleanup.db");
            _fileSystem.Directory.CreateDirectory(watchPath);
            _fileSystem.File.WriteAllText(filePath, "content");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-1));

            var tenant = new Mock<ITenantContext>();
            tenant.Setup(t => t.TenantId).Returns(tenantId);
            tenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>())).ReturnsAsync(tenant.Object);
            _storagePool.Setup(s => s.WriteFileAsync(
                    It.IsAny<ITenantContext>(), It.IsAny<Stream>(), It.IsAny<string?>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync("file-key");

            using (var store = new SourceCleanupStore(databasePath))
            {
                var watcher = new FileWatcher(_fileSystem, _storagePool.Object, _tenantManager.Object, _logger.Object, _configRoot, sourceCleanupStore: store);
                var configuration = new FileWatcherConfiguration
                {
                    WatcherId = "cleanup-watcher",
                    TenantId = tenantId,
                    WatchPath = watchPath,
                    MinFileAge = TimeSpan.Zero,
                    MaxConcurrentImports = 1,
                    PostImportAction = PostImportAction.Delete
                };

                await watcher.RegisterWatcherAsync(configuration);
                var first = await watcher.ScanNowAsync(configuration.WatcherId);
                var second = await watcher.ScanNowAsync(configuration.WatcherId);

                Assert.Equal(1, first.FilesImported);
                Assert.Equal(1, second.FilesSkipped);
                _storagePool.Verify(s => s.WriteFileAsync(
                    It.IsAny<ITenantContext>(), It.IsAny<Stream>(), It.IsAny<string?>(), It.IsAny<CancellationToken>()), Times.Once);
                var active = await store.GetActiveAsync("cleanup-watcher", filePath);
                Assert.NotNull(active);
                Assert.Equal("file-key", active!.FileKey);
            }
        }

        [Fact]
        public async Task ScanNowAsync_WithCompletedSourceCleanup_AllowsReusingSourcePath()
        {
            var tenantId = "tenant-cleanup-reuse";
            var watchPath = Path.Combine(Path.GetTempPath(), "locus-watch-cleanup", Guid.NewGuid().ToString("N"));
            var filePath = Path.Combine(watchPath, "file1.txt");
            var databasePath = Path.Combine(Path.GetTempPath(), "locus-source-cleanup-tests", Guid.NewGuid().ToString("N"), "source-cleanup.db");
            _fileSystem.Directory.CreateDirectory(watchPath);
            _fileSystem.File.WriteAllText(filePath, "content-v1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-1));

            var tenant = new Mock<ITenantContext>();
            tenant.Setup(t => t.TenantId).Returns(tenantId);
            tenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>())).ReturnsAsync(tenant.Object);
            _storagePool.SetupSequence(s => s.WriteFileAsync(
                    It.IsAny<ITenantContext>(), It.IsAny<Stream>(), It.IsAny<string?>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync("file-key-1")
                .ReturnsAsync("file-key-2");

            using (var store = new SourceCleanupStore(databasePath))
            {
                var watcher = new FileWatcher(_fileSystem, _storagePool.Object, _tenantManager.Object, _logger.Object, _configRoot, sourceCleanupStore: store);
                var configuration = new FileWatcherConfiguration
                {
                    WatcherId = "cleanup-reuse-watcher",
                    TenantId = tenantId,
                    WatchPath = watchPath,
                    MinFileAge = TimeSpan.Zero,
                    MaxConcurrentImports = 1,
                    PostImportAction = PostImportAction.Delete
                };

                await watcher.RegisterWatcherAsync(configuration);
                var first = await watcher.ScanNowAsync(configuration.WatcherId);
                var active = await store.GetActiveAsync("cleanup-reuse-watcher", filePath);
                Assert.Equal(1, first.FilesImported);
                Assert.NotNull(active);
                await store.RemoveAsync(active!.Id);

                _fileSystem.File.WriteAllText(filePath, "content-v2");
                _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-1));

                var second = await watcher.ScanNowAsync(configuration.WatcherId);

                Assert.Equal(1, second.FilesImported);
                _storagePool.Verify(s => s.WriteFileAsync(
                    It.IsAny<ITenantContext>(), It.IsAny<Stream>(), It.IsAny<string?>(), It.IsAny<CancellationToken>()), Times.Exactly(2));
            }
        }

        [Fact]
        public async Task ScanNowAsync_WhenSourceCleanupCapacityIsFull_DefersImport()
        {
            var tenantId = "tenant-cleanup-capacity";
            var watchPath = Path.Combine(Path.GetTempPath(), "locus-watch-cleanup", Guid.NewGuid().ToString("N"));
            var filePath = Path.Combine(watchPath, "file1.txt");
            var databasePath = Path.Combine(Path.GetTempPath(), "locus-source-cleanup-tests", Guid.NewGuid().ToString("N"), "source-cleanup.db");
            _fileSystem.Directory.CreateDirectory(watchPath);
            _fileSystem.File.WriteAllText(filePath, "content");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-1));

            var tenant = new Mock<ITenantContext>();
            tenant.Setup(t => t.TenantId).Returns(tenantId);
            tenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>())).ReturnsAsync(tenant.Object);
            _storagePool.Setup(s => s.WriteFileAsync(
                    It.IsAny<ITenantContext>(), It.IsAny<Stream>(), It.IsAny<string?>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync("file-key");

            using (var store = new SourceCleanupStore(databasePath))
            {
                await store.UpsertAsync(new SourceCleanupJob
                {
                    WatcherId = "other-watcher",
                    TenantId = tenantId,
                    SourcePath = Path.Combine(watchPath, "already-queued.txt"),
                    Fingerprint = "fp:v3:1:2:3:queued",
                    Action = SourceCleanupJobAction.Delete,
                    State = SourceCleanupJobState.Pending,
                    NextAttemptUtc = DateTime.UtcNow
                });

                var watcher = new FileWatcher(
                    _fileSystem,
                    _storagePool.Object,
                    _tenantManager.Object,
                    _logger.Object,
                    _configRoot,
                    sourceCleanupStore: store,
                    sourceCleanupOptions: new SourceCleanupOptions { MaxActiveJobs = 1 });
                var configuration = new FileWatcherConfiguration
                {
                    WatcherId = "capacity-watcher",
                    TenantId = tenantId,
                    WatchPath = watchPath,
                    MinFileAge = TimeSpan.Zero,
                    MaxConcurrentImports = 1,
                    PostImportAction = PostImportAction.Delete
                };

                await watcher.RegisterWatcherAsync(configuration);
                var result = await watcher.ScanNowAsync(configuration.WatcherId);

                Assert.Equal(1, result.FilesSkipped);
                Assert.Equal(0, result.FilesImported);
                _storagePool.Verify(s => s.WriteFileAsync(
                    It.IsAny<ITenantContext>(), It.IsAny<Stream>(), It.IsAny<string?>(), It.IsAny<CancellationToken>()), Times.Never);
            }
        }

        [Fact]
        public async Task ScanNowAsync_ConfigurationOverload_DoesNotRequireReloadFromDisk()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-config-overload";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var filePath = Path.Combine(watchPath, "file1.txt");
            _fileSystem.File.WriteAllText(filePath, "content1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-1));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                WatcherId = "watcher-config-overload",
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.Zero,
                MaxConcurrentImports = 1,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            var configPath = Path.Combine(_configRoot, $"{config.WatcherId}.json");
            _fileSystem.File.Delete(configPath);

            var byConfig = await _fileWatcher.ScanNowAsync(config, CancellationToken.None);
            Assert.Equal(1, byConfig.FilesDiscovered);
            Assert.Equal(1, byConfig.FilesImported);

            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None));
        }

        [Fact]
        public async Task ScanNowAsync_ConfigurationOverload_WithoutWatcherId_ImportsWithPatternMatching()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-no-id";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var matchingPath = Path.Combine(watchPath, "file1.txt");
            var skippedPath = Path.Combine(watchPath, "file2.csv");
            _fileSystem.File.WriteAllText(matchingPath, "content1");
            _fileSystem.File.WriteAllText(skippedPath, "content2");
            _fileSystem.File.SetLastWriteTimeUtc(matchingPath, DateTime.UtcNow.AddMinutes(-1));
            _fileSystem.File.SetLastWriteTimeUtc(skippedPath, DateTime.UtcNow.AddMinutes(-1));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                WatcherId = string.Empty,
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.Zero,
                SkipStabilityCheckAfterAge = TimeSpan.Zero,
                MaxConcurrentImports = 1,
                PostImportAction = PostImportAction.Keep,
                FilePatterns = new List<string> { "*.txt" }
            };

            var result = await _fileWatcher.ScanNowAsync(config, CancellationToken.None);

            Assert.True(
                result.FilesImported == 1,
                $"Imported={result.FilesImported}, Discovered={result.FilesDiscovered}, Skipped={result.FilesSkipped}, Failed={result.FilesFailed}, Errors={string.Join(" | ", result.Errors)}");
            Assert.Equal(1, result.FilesDiscovered);
            Assert.Equal(0, result.FilesSkipped);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_ConcurrentScans_DoNotImportDuplicateFile()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var filePath = Path.Combine(watchPath, "duplicate.txt");
            _fileSystem.File.WriteAllText(filePath, "content");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-5));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                    It.IsAny<ITenantContext>(),
                    It.IsAny<Stream>(),
                    It.IsAny<string?>(),
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    await Task.Delay(50);
                    return "generated-key";
                });

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            await Task.WhenAll(
                _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None),
                _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None));

            // Assert
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_MultiTenantMode_ImportsFilesPerTenant()
        {
            // Arrange
            var watchPath = @"C:\watch";
            var tenant1Path = Path.Combine(watchPath, "tenant-001");
            var tenant2Path = Path.Combine(watchPath, "tenant-002");

            _fileSystem.Directory.CreateDirectory(tenant1Path);
            _fileSystem.Directory.CreateDirectory(tenant2Path);

            // Create files for tenant-001
            var file1 = Path.Combine(tenant1Path, "file1.txt");
            _fileSystem.File.WriteAllText(file1, "content1");
            _fileSystem.File.SetLastWriteTimeUtc(file1, DateTime.UtcNow.AddMinutes(-1));

            // Create files for tenant-002
            var file2 = Path.Combine(tenant2Path, "file2.txt");
            _fileSystem.File.WriteAllText(file2, "content2");
            _fileSystem.File.SetLastWriteTimeUtc(file2, DateTime.UtcNow.AddMinutes(-1));

            // Setup tenant mocks
            var mockTenant1 = new Mock<ITenantContext>();
            mockTenant1.Setup(t => t.TenantId).Returns("tenant-001");
            mockTenant1.Setup(t => t.Status).Returns(TenantStatus.Enabled);

            var mockTenant2 = new Mock<ITenantContext>();
            mockTenant2.Setup(t => t.TenantId).Returns("tenant-002");
            mockTenant2.Setup(t => t.Status).Returns(TenantStatus.Enabled);

            _tenantManager.Setup(m => m.GetTenantAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant1.Object);
            _tenantManager.Setup(m => m.GetTenantAsync("tenant-002", It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant2.Object);
            _tenantManager.Setup(m => m.IsTenantEnabledAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);
            _tenantManager.Setup(m => m.IsTenantEnabledAsync("tenant-002", It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = true,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            // Assert
            Assert.Equal(2, result.FilesDiscovered);
            Assert.Equal(2, result.FilesImported);
            Assert.Equal(0, result.FilesFailed);

            // Verify each tenant's files were imported
            _storagePool.Verify(s => s.WriteFileAsync(
                It.Is<ITenantContext>(t => t.TenantId == "tenant-001"),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.Is<ITenantContext>(t => t.TenantId == "tenant-002"),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_MultiTenantAutoCreate_UsesTenantSnapshotCacheWithinTtl()
        {
            var watchPath = @"C:\watch-auto-create";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var tenantA = new Mock<ITenantContext>();
            tenantA.Setup(t => t.TenantId).Returns("tenant-001");
            tenantA.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            var tenantB = new Mock<ITenantContext>();
            tenantB.Setup(t => t.TenantId).Returns("tenant-002");
            tenantB.Setup(t => t.Status).Returns(TenantStatus.Enabled);

            _tenantManager.Setup(m => m.GetAllTenantsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { tenantA.Object, tenantB.Object });

            _tenantManager.Setup(m => m.GetTenantAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(tenantA.Object);
            _tenantManager.Setup(m => m.GetTenantAsync("tenant-002", It.IsAny<CancellationToken>()))
                .ReturnsAsync(tenantB.Object);
            _tenantManager.Setup(m => m.IsTenantEnabledAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);

            var config = new FileWatcherConfiguration
            {
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = true,
                AutoCreateTenantDirectories = true,
                AutoCreateTenantDirectoriesCacheTtl = TimeSpan.FromMinutes(5),
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);
            await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            Assert.True(_fileSystem.Directory.Exists(Path.Combine(watchPath, "tenant-001")));
            Assert.True(_fileSystem.Directory.Exists(Path.Combine(watchPath, "tenant-002")));
            _tenantManager.Verify(m => m.GetAllTenantsAsync(It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_MultiTenantAutoCreate_DeduplicatesTenantIds_UsingPlatformComparer()
        {
            var watchPath = @"C:\watch-auto-create-case";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var tenantA = new Mock<ITenantContext>();
            tenantA.Setup(t => t.TenantId).Returns("Tenant-Case");
            tenantA.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            var tenantB = new Mock<ITenantContext>();
            tenantB.Setup(t => t.TenantId).Returns("tenant-case");
            tenantB.Setup(t => t.Status).Returns(TenantStatus.Enabled);

            _tenantManager.Setup(m => m.GetAllTenantsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { tenantA.Object, tenantB.Object });
            _tenantManager.Setup(m => m.IsTenantEnabledAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);

            var config = new FileWatcherConfiguration
            {
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = true,
                AutoCreateTenantDirectories = true,
                AutoCreateTenantDirectoriesCacheTtl = TimeSpan.Zero,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);
            await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            var createdTenantDirectories = _fileSystem.Directory.GetDirectories(watchPath)
                .Select(Path.GetFileName)
                .Where(name => !string.IsNullOrWhiteSpace(name))
                .ToArray();

            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                Assert.Single(createdTenantDirectories);
            else
                Assert.Equal(2, createdTenantDirectories.Length);
        }

        [Fact]
        public async Task ScanNowAsync_MultiTenantAutoCreate_SkipsDisabledAndSuspendedTenants()
        {
            var watchPath = @"C:\watch-auto-create-filtered";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var enabledTenant = new Mock<ITenantContext>();
            enabledTenant.Setup(t => t.TenantId).Returns("tenant-enabled");
            enabledTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);

            var disabledTenant = new Mock<ITenantContext>();
            disabledTenant.Setup(t => t.TenantId).Returns("tenant-disabled");
            disabledTenant.Setup(t => t.Status).Returns(TenantStatus.Disabled);

            var suspendedTenant = new Mock<ITenantContext>();
            suspendedTenant.Setup(t => t.TenantId).Returns("tenant-suspended");
            suspendedTenant.Setup(t => t.Status).Returns(TenantStatus.Suspended);

            _tenantManager.Setup(m => m.GetAllTenantsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[]
                {
                    enabledTenant.Object,
                    disabledTenant.Object,
                    suspendedTenant.Object
                });

            _tenantManager.Setup(m => m.GetTenantAsync("tenant-enabled", It.IsAny<CancellationToken>()))
                .ReturnsAsync(enabledTenant.Object);

            var config = new FileWatcherConfiguration
            {
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = true,
                AutoCreateTenantDirectories = true,
                AutoCreateTenantDirectoriesCacheTtl = TimeSpan.Zero,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);
            await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            Assert.True(_fileSystem.Directory.Exists(Path.Combine(watchPath, "tenant-enabled")));
            Assert.False(_fileSystem.Directory.Exists(Path.Combine(watchPath, "tenant-disabled")));
            Assert.False(_fileSystem.Directory.Exists(Path.Combine(watchPath, "tenant-suspended")));
        }

        [Fact]
        public async Task ScanNowAsync_SkipsDisabledTenants()
        {
            // Arrange
            var watchPath = @"C:\watch";
            var tenant1Path = Path.Combine(watchPath, "tenant-001");
            var tenant2Path = Path.Combine(watchPath, "tenant-002");

            _fileSystem.Directory.CreateDirectory(tenant1Path);
            _fileSystem.Directory.CreateDirectory(tenant2Path);

            var file1 = Path.Combine(tenant1Path, "file1.txt");
            var file2 = Path.Combine(tenant2Path, "file2.txt");
            _fileSystem.File.WriteAllText(file1, "content1");
            _fileSystem.File.WriteAllText(file2, "content2");
            _fileSystem.File.SetLastWriteTimeUtc(file1, DateTime.UtcNow.AddMinutes(-1));
            _fileSystem.File.SetLastWriteTimeUtc(file2, DateTime.UtcNow.AddMinutes(-1));

            var mockTenant1 = new Mock<ITenantContext>();
            mockTenant1.Setup(t => t.TenantId).Returns("tenant-001");

            var mockTenant2 = new Mock<ITenantContext>();
            mockTenant2.Setup(t => t.TenantId).Returns("tenant-002");

            _tenantManager.Setup(m => m.GetTenantAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant1.Object);
            _tenantManager.Setup(m => m.GetTenantAsync("tenant-002", It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant2.Object);
            _tenantManager.Setup(m => m.IsTenantEnabledAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);
            _tenantManager.Setup(m => m.IsTenantEnabledAsync("tenant-002", It.IsAny<CancellationToken>()))
                .ReturnsAsync(false); // Disabled

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = true,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            // Assert
            Assert.Equal(1, result.FilesDiscovered); // Only tenant-001's file
            Assert.Equal(1, result.FilesImported);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.Is<ITenantContext>(t => t.TenantId == "tenant-001"),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.Is<ITenantContext>(t => t.TenantId == "tenant-002"),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Never);
        }

        [Fact]
        public async Task ScanNowAsync_SkipsDisabledSingleTenant()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var filePath = Path.Combine(watchPath, "file1.txt");
            _fileSystem.File.WriteAllText(filePath, "content1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-1));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Disabled);

            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            Assert.Equal(0, result.FilesDiscovered);
            Assert.Equal(0, result.FilesImported);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Never);
        }

        [Fact]
        public async Task ScanNowAsync_SkipsYoungFiles()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var oldFile = Path.Combine(watchPath, "old.txt");
            var newFile = Path.Combine(watchPath, "new.txt");
            _fileSystem.File.WriteAllText(oldFile, "old content");
            _fileSystem.File.WriteAllText(newFile, "new content");

            // Old file meets MinFileAge requirement
            _fileSystem.File.SetLastWriteTimeUtc(oldFile, DateTime.UtcNow.AddMinutes(-1));
            // New file is too recent
            _fileSystem.File.SetLastWriteTimeUtc(newFile, DateTime.UtcNow.AddSeconds(-1));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.FromSeconds(5),
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            // Assert
            Assert.Equal(2, result.FilesDiscovered);
            Assert.Equal(1, result.FilesImported); // Only old file
            Assert.Equal(1, result.FilesSkipped); // New file skipped
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_PostImportAction_Delete()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var filePath = Path.Combine(watchPath, "file.txt");
            _fileSystem.File.WriteAllText(filePath, "content");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-1));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Delete
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            // Assert
            Assert.Equal(1, result.FilesImported);
            Assert.False(_fileSystem.File.Exists(filePath), "File should be deleted after import");
        }

        [Fact]
        public async Task ScanNowAsync_PostImportAction_Move()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            var moveToPath = @"C:\processed";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var originalPath = Path.Combine(watchPath, "file.txt");
            _fileSystem.File.WriteAllText(originalPath, "content");
            _fileSystem.File.SetLastWriteTimeUtc(originalPath, DateTime.UtcNow.AddMinutes(-1));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Move,
                MoveToDirectory = moveToPath
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            // Assert
            Assert.Equal(1, result.FilesImported);
            Assert.False(_fileSystem.File.Exists(originalPath), "File should be moved from original location");
            var movedPath = Path.Combine(moveToPath, "file.txt");
            Assert.True(_fileSystem.File.Exists(movedPath), "File should exist in move-to location");
        }

        [Fact]
        public async Task GetAllWatchersAsync_ReturnsAllConfigurations()
        {
            // Arrange
            var tenant1 = "tenant-001";
            var tenant2 = "tenant-002";
            var watchPath1 = @"C:\watch1";
            var watchPath2 = @"C:\watch2";

            _fileSystem.Directory.CreateDirectory(watchPath1);
            _fileSystem.Directory.CreateDirectory(watchPath2);

            var mockTenant1 = new Mock<ITenantContext>();
            mockTenant1.Setup(t => t.TenantId).Returns(tenant1);
            var mockTenant2 = new Mock<ITenantContext>();
            mockTenant2.Setup(t => t.TenantId).Returns(tenant2);

            _tenantManager.Setup(m => m.GetTenantAsync(tenant1, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant1.Object);
            _tenantManager.Setup(m => m.GetTenantAsync(tenant2, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant2.Object);

            var config1 = new FileWatcherConfiguration
            {
                TenantId = tenant1,
                WatchPath = watchPath1,
                MultiTenantMode = false
            };
            var config2 = new FileWatcherConfiguration
            {
                TenantId = tenant2,
                WatchPath = watchPath2,
                MultiTenantMode = false
            };

            await _fileWatcher.RegisterWatcherAsync(config1, CancellationToken.None);
            await _fileWatcher.RegisterWatcherAsync(config2, CancellationToken.None);

            // Act
            var watchers = await _fileWatcher.GetAllWatchersAsync(CancellationToken.None);

            // Assert
            Assert.Equal(2, watchers.Count());
            Assert.Contains(watchers, w => w.TenantId == tenant1);
            Assert.Contains(watchers, w => w.TenantId == tenant2);
        }

        [Fact]
        public async Task ScanNowAsync_ErrorList_IsCappedToPreventUnboundedGrowth()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-errors";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            for (var i = 0; i < 150; i++)
            {
                var filePath = Path.Combine(watchPath, $"file-{i:D3}.txt");
                _fileSystem.File.WriteAllText(filePath, "content");
                _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-1));
            }

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ThrowsAsync(new IOException("boom"));

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MaxConcurrentImports = 8,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            Assert.Equal(150, result.FilesDiscovered);
            Assert.Equal(150, result.FilesFailed);
            Assert.Equal(100, result.Errors.Count);
        }

        [Fact]
        public async Task EnableWatcherAsync_UpdatesWatcherStatus()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = false,
                MultiTenantMode = false
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            await _fileWatcher.EnableWatcherAsync(config.WatcherId, CancellationToken.None);

            // Assert
            var watcher = await _fileWatcher.GetWatcherAsync(config.WatcherId, CancellationToken.None);
            Assert.NotNull(watcher);
            Assert.True(watcher.Enabled);
        }

        [Fact]
        public async Task DisableWatcherAsync_UpdatesWatcherStatus()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            await _fileWatcher.DisableWatcherAsync(config.WatcherId, CancellationToken.None);

            // Assert
            var watcher = await _fileWatcher.GetWatcherAsync(config.WatcherId, CancellationToken.None);
            Assert.NotNull(watcher);
            Assert.False(watcher.Enabled);
        }

        [Fact]
        public async Task ScanNowAsync_SkipsEmptyFiles()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            // Create an empty file (0 bytes)
            var emptyFile = Path.Combine(watchPath, "empty.txt");
            _fileSystem.File.WriteAllText(emptyFile, "");
            _fileSystem.File.SetLastWriteTimeUtc(emptyFile, DateTime.UtcNow.AddMinutes(-1));

            // Create a normal file
            var normalFile = Path.Combine(watchPath, "normal.txt");
            _fileSystem.File.WriteAllText(normalFile, "content");
            _fileSystem.File.SetLastWriteTimeUtc(normalFile, DateTime.UtcNow.AddMinutes(-1));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            // Assert
            Assert.Equal(2, result.FilesDiscovered);
            Assert.Equal(1, result.FilesImported); // Only normal file
            Assert.Equal(1, result.FilesSkipped);   // Empty file skipped

            // Verify only normal file was imported
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_SkipsFilesExceedingSizeLimit()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            // Create a large file
            var largeFile = Path.Combine(watchPath, "large.txt");
            _fileSystem.File.WriteAllText(largeFile, new string('x', 1000)); // 1000 bytes
            _fileSystem.File.SetLastWriteTimeUtc(largeFile, DateTime.UtcNow.AddMinutes(-1));

            // Create a small file
            var smallFile = Path.Combine(watchPath, "small.txt");
            _fileSystem.File.WriteAllText(smallFile, "small");
            _fileSystem.File.SetLastWriteTimeUtc(smallFile, DateTime.UtcNow.AddMinutes(-1));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MaxFileSizeBytes = 500,  // Only allow files up to 500 bytes
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            // Assert
            Assert.Equal(2, result.FilesDiscovered);
            Assert.Equal(1, result.FilesImported); // Only small file
            Assert.Equal(1, result.FilesSkipped);   // Large file skipped

            // Verify only small file was imported
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task UpdateWatcherAsync_InvalidatesPatternMatcherCache()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-cache";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var txtPath = Path.Combine(watchPath, "file-a.txt");
            var csvPath = Path.Combine(watchPath, "file-b.csv");
            _fileSystem.File.WriteAllText(txtPath, "txt");
            _fileSystem.File.WriteAllText(csvPath, "csv");
            _fileSystem.File.SetLastWriteTimeUtc(txtPath, DateTime.UtcNow.AddMinutes(-5));
            _fileSystem.File.SetLastWriteTimeUtc(csvPath, DateTime.UtcNow.AddMinutes(-5));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var configuration = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Keep,
                FilePatterns = new List<string> { "*.txt" }
            };

            await _fileWatcher.RegisterWatcherAsync(configuration, CancellationToken.None);

            // Prime matcher cache with txt-only scan.
            var firstResult = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);
            Assert.Equal(1, firstResult.FilesImported);

            // Act: switch to csv pattern and scan again.
            configuration.FilePatterns = new List<string> { "*.csv" };
            await _fileWatcher.UpdateWatcherAsync(configuration, CancellationToken.None);
            var secondResult = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            // Assert
            Assert.Equal(1, secondResult.FilesImported);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Exactly(2));
        }

        [Fact]
        public async Task UpdateWatcherAsync_ThrowsWhenTenantNotFound()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-update-validation";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            var configuration = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(configuration, CancellationToken.None);

            configuration.TenantId = "missing-tenant";
            _tenantManager.Setup(m => m.GetTenantAsync("missing-tenant", It.IsAny<CancellationToken>()))
                .ReturnsAsync(() => null!);

            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                _fileWatcher.UpdateWatcherAsync(configuration, CancellationToken.None));
        }

        [Fact]
        public async Task ScanNowAsync_PostImportMoveFailure_RetriesActionWithoutReimportingFile()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-post-action-retry";
            var blockedMoveTarget = @"C:\blocked-target";
            _fileSystem.Directory.CreateDirectory(watchPath);
            _fileSystem.File.WriteAllText(blockedMoveTarget, "not-a-directory");

            var filePath = Path.Combine(watchPath, "file1.txt");
            _fileSystem.File.WriteAllText(filePath, "content1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-5));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var configuration = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.Zero,
                MaxConcurrentImports = 1,
                PostImportAction = PostImportAction.Move,
                MoveToDirectory = blockedMoveTarget,
                MaxPostImportActionRetryCount = 2,
                PostImportActionRetryInitialDelay = TimeSpan.Zero
            };

            await _fileWatcher.RegisterWatcherAsync(configuration, CancellationToken.None);

            var firstResult = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);
            var secondResult = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            Assert.Equal(1, firstResult.FilesImported);
            Assert.Equal(1, firstResult.FilesFailed);
            Assert.Equal(0, secondResult.FilesImported);
            Assert.Equal(1, secondResult.FilesFailed);
            Assert.Equal(1, secondResult.PostImportActionsRetried);
            Assert.Equal(1, secondResult.FilesQuarantined);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_WhenContentChangesButSizeAndTimestampsMatch_ReimportsFile()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-content-fingerprint";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var filePath = Path.Combine(watchPath, "same-metadata.txt");
            _fileSystem.File.WriteAllText(filePath, "content-a");
            var originalCreationTime = DateTime.UtcNow.AddMinutes(-10);
            var originalWriteTime = DateTime.UtcNow.AddMinutes(-5);
            _fileSystem.File.SetCreationTimeUtc(filePath, originalCreationTime);
            _fileSystem.File.SetLastWriteTimeUtc(filePath, originalWriteTime);

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);
            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var configuration = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.Zero,
                SkipStabilityCheckAfterAge = TimeSpan.Zero,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(configuration, CancellationToken.None);
            await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            _fileSystem.File.WriteAllText(filePath, "content-b");
            _fileSystem.File.SetCreationTimeUtc(filePath, originalCreationTime);
            _fileSystem.File.SetLastWriteTimeUtc(filePath, originalWriteTime);

            var secondResult = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            Assert.Equal(1, secondResult.FilesImported);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Exactly(2));
        }

        [Fact]
        public async Task ScanNowAsync_WhenStorageSupportsIdempotency_UsesStableImportOperationId()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-idempotent-import";
            _fileSystem.Directory.CreateDirectory(watchPath);
            var filePath = Path.Combine(watchPath, "file1.txt");
            _fileSystem.File.WriteAllText(filePath, "content1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-5));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            var operationIds = new List<string>();
            var storagePool = new Mock<IStoragePool>();
            var idempotentStorage = storagePool.As<IIdempotentStoragePool>();
            idempotentStorage.Setup(s => s.WriteFileIdempotentlyAsync(
                    It.IsAny<ITenantContext>(),
                    It.IsAny<Stream>(),
                    It.IsAny<string?>(),
                    It.IsAny<string>(),
                    It.IsAny<CancellationToken>()))
                .Callback<ITenantContext, Stream, string?, string, CancellationToken>(
                    (_, _, _, operationId, _) => operationIds.Add(operationId))
                .ReturnsAsync("generated-key");

            var configuration = new FileWatcherConfiguration
            {
                WatcherId = "stable-id-watcher",
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.Zero,
                SkipStabilityCheckAfterAge = TimeSpan.Zero,
                PostImportAction = PostImportAction.Keep
            };
            var firstWatcher = new FileWatcher(
                _fileSystem,
                storagePool.Object,
                _tenantManager.Object,
                _logger.Object,
                Path.Combine(_configRoot, "idempotent-first"));
            var secondWatcher = new FileWatcher(
                _fileSystem,
                storagePool.Object,
                _tenantManager.Object,
                _logger.Object,
                Path.Combine(_configRoot, "idempotent-second"));

            await firstWatcher.ScanNowAsync(configuration, CancellationToken.None);
            await secondWatcher.ScanNowAsync(configuration, CancellationToken.None);

            Assert.Equal(2, operationIds.Count);
            Assert.False(string.IsNullOrWhiteSpace(operationIds[0]));
            Assert.Equal(operationIds[0], operationIds[1]);
            storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Never);
        }

        [Fact]
        public async Task ScanNowAsync_AfterKeepMarkerIsPruned_UsesNewImportOperationId()
        {
            var tenantId = "tenant-pruned-operation";
            var watchPath = Path.Combine(
                Path.GetTempPath(),
                "locus-watch-pruned-operation",
                Guid.NewGuid().ToString("N"));
            var filePath = _fileSystem.Path.Combine(watchPath, "file1.txt");
            _fileSystem.Directory.CreateDirectory(watchPath);
            _fileSystem.File.WriteAllText(filePath, "content1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-5));

            var tenant = new Mock<ITenantContext>();
            tenant.Setup(t => t.TenantId).Returns(tenantId);
            tenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(tenant.Object);

            var operationIds = new List<string>();
            var storagePool = new Mock<IStoragePool>();
            storagePool.As<IIdempotentStoragePool>()
                .Setup(s => s.WriteFileIdempotentlyAsync(
                    It.IsAny<ITenantContext>(), It.IsAny<Stream>(), It.IsAny<string?>(),
                    It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Callback<ITenantContext, Stream, string?, string, CancellationToken>(
                    (_, _, _, operationId, _) => operationIds.Add(operationId))
                .ReturnsAsync(() => $"file-{operationIds.Count}");

            var databasePath = Path.Combine(Path.GetTempPath(), "locus-source-cleanup-tests", Guid.NewGuid().ToString("N"), "state.db");
            using (var store = new SourceCleanupStore(databasePath))
            {
                var watcher = new FileWatcher(
                    _fileSystem, storagePool.Object, _tenantManager.Object, _logger.Object,
                    Path.Combine(_configRoot, "pruned-operation"), sourceCleanupStore: store);
                var configuration = new FileWatcherConfiguration
                {
                    WatcherId = "pruned-operation-watcher",
                    TenantId = tenantId,
                    WatchPath = watchPath,
                    MinFileAge = TimeSpan.Zero,
                    SkipStabilityCheckAfterAge = TimeSpan.Zero,
                    PostImportAction = PostImportAction.Keep
                };

                await watcher.RegisterWatcherAsync(configuration);
                var first = await watcher.ScanNowAsync(configuration.WatcherId);

                Assert.Equal(1, first.FilesImported);
                Assert.Equal(0, first.FilesFailed);
                Assert.Empty(first.Errors);

                var active = await store.GetActiveAsync("pruned-operation-watcher", filePath);
                Assert.NotNull(active);
                active!.UpdatedAtUtc = DateTime.UtcNow.AddDays(-2);
                await store.UpdateAsync(active);
                Assert.Equal(1, await store.PruneTerminalAsync(DateTime.UtcNow.AddDays(-1), 10));

                Assert.Equal(1, (await watcher.ScanNowAsync(configuration.WatcherId)).FilesImported);
            }

            Assert.Equal(2, operationIds.Count);
            Assert.NotEqual(operationIds[0], operationIds[1]);
        }

        [Fact]
        public async Task ScanNowAsync_WhenImportReservationExpires_ReusesPersistedImportOperationId()
        {
            var tenantId = "tenant-resumed-operation";
            var watchPath = Path.Combine(
                Path.GetTempPath(),
                "locus-watch-resumed-operation",
                Guid.NewGuid().ToString("N"));
            var filePath = _fileSystem.Path.Combine(watchPath, "file1.txt");
            _fileSystem.Directory.CreateDirectory(watchPath);
            _fileSystem.File.WriteAllText(filePath, "content1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-5));

            var tenant = new Mock<ITenantContext>();
            tenant.Setup(t => t.TenantId).Returns(tenantId);
            tenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(tenant.Object);

            var operationIds = new List<string>();
            var attempts = 0;
            var storagePool = new Mock<IStoragePool>();
            storagePool.As<IIdempotentStoragePool>()
                .Setup(s => s.WriteFileIdempotentlyAsync(
                    It.IsAny<ITenantContext>(), It.IsAny<Stream>(), It.IsAny<string?>(),
                    It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Callback<ITenantContext, Stream, string?, string, CancellationToken>(
                    (_, _, _, operationId, _) => operationIds.Add(operationId))
                .Returns(() => ++attempts == 1
                    ? Task.FromException<string>(new IOException("interrupted import"))
                    : Task.FromResult("file-key"));

            var databasePath = Path.Combine(Path.GetTempPath(), "locus-source-cleanup-tests", Guid.NewGuid().ToString("N"), "state.db");
            using (var store = new SourceCleanupStore(databasePath))
            {
                var watcher = new FileWatcher(
                    _fileSystem, storagePool.Object, _tenantManager.Object, _logger.Object,
                    Path.Combine(_configRoot, "resumed-operation"), sourceCleanupStore: store,
                    sourceCleanupOptions: new SourceCleanupOptions { ImportReservationTimeout = TimeSpan.FromMilliseconds(1) });
                var configuration = new FileWatcherConfiguration
                {
                    WatcherId = "resumed-operation-watcher",
                    TenantId = tenantId,
                    WatchPath = watchPath,
                    MinFileAge = TimeSpan.Zero,
                    SkipStabilityCheckAfterAge = TimeSpan.Zero,
                    PostImportAction = PostImportAction.Delete
                };

                await watcher.RegisterWatcherAsync(configuration);
                var first = await watcher.ScanNowAsync(configuration.WatcherId);

                Assert.Equal(0, first.FilesImported);
                Assert.Equal(1, first.FilesFailed);
                Assert.Contains(first.Errors, error => error.Contains("interrupted import", StringComparison.Ordinal));

                var reservation = await store.GetActiveAsync("resumed-operation-watcher", filePath);
                Assert.NotNull(reservation);
                Assert.False(string.IsNullOrWhiteSpace(reservation!.ImportOperationId));
                reservation.UpdatedAtUtc = DateTime.UtcNow.AddMinutes(-1);
                await store.UpdateAsync(reservation);

                Assert.Equal(1, (await watcher.ScanNowAsync(configuration.WatcherId)).FilesImported);
            }

            Assert.Equal(2, operationIds.Count);
            Assert.Equal(operationIds[0], operationIds[1]);
        }

        [Fact]
        public async Task ScanNowAsync_PostImportMoveFailure_RespectsActionRetryBackoff()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-post-action-backoff";
            var blockedMoveTarget = @"C:\blocked-backoff-target";
            _fileSystem.Directory.CreateDirectory(watchPath);
            _fileSystem.File.WriteAllText(blockedMoveTarget, "not-a-directory");

            var filePath = Path.Combine(watchPath, "file1.txt");
            _fileSystem.File.WriteAllText(filePath, "content1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-5));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var configuration = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.Zero,
                MaxConcurrentImports = 1,
                PostImportAction = PostImportAction.Move,
                MoveToDirectory = blockedMoveTarget,
                PostImportActionRetryInitialDelay = TimeSpan.FromHours(1)
            };

            await _fileWatcher.RegisterWatcherAsync(configuration, CancellationToken.None);

            var firstResult = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);
            var secondResult = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            Assert.Equal(1, firstResult.FilesImported);
            Assert.Equal(1, firstResult.FilesFailed);
            Assert.Equal(0, secondResult.FilesImported);
            Assert.Equal(0, secondResult.FilesFailed);
            Assert.Equal(1, secondResult.FilesSkipped);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_PostImportMoveRetry_WhenTargetAlreadyHasSameContent_DeletesSourceOnly()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-partial-move";
            var moveTarget = @"C:\partial-move-target";
            _fileSystem.Directory.CreateDirectory(watchPath);
            _fileSystem.File.WriteAllText(moveTarget, "not-a-directory");

            var filePath = Path.Combine(watchPath, "file1.txt");
            _fileSystem.File.WriteAllText(filePath, "content1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-5));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);
            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var configuration = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.Zero,
                MaxConcurrentImports = 1,
                PostImportAction = PostImportAction.Move,
                MoveToDirectory = moveTarget,
                PostImportActionRetryInitialDelay = TimeSpan.Zero
            };

            await _fileWatcher.RegisterWatcherAsync(configuration, CancellationToken.None);
            var firstResult = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            _fileSystem.File.Delete(moveTarget);
            _fileSystem.Directory.CreateDirectory(moveTarget);
            var resolvedTarget = Path.Combine(moveTarget, "file1.txt");
            _fileSystem.File.WriteAllText(resolvedTarget, "content1");

            var secondResult = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            Assert.Equal(1, firstResult.FilesImported);
            Assert.Equal(1, firstResult.FilesFailed);
            Assert.Equal(0, secondResult.FilesImported);
            Assert.Equal(0, secondResult.FilesFailed);
            Assert.False(_fileSystem.File.Exists(filePath));
            Assert.True(_fileSystem.File.Exists(resolvedTarget));
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_PostImportMoveFailure_AfterRestartDoesNotReimportFile()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-post-action-restart";
            var blockedMoveTarget = @"C:\blocked-restart-target";
            _fileSystem.Directory.CreateDirectory(watchPath);
            _fileSystem.File.WriteAllText(blockedMoveTarget, "not-a-directory");

            var filePath = Path.Combine(watchPath, "file1.txt");
            _fileSystem.File.WriteAllText(filePath, "content1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-5));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);
            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var configuration = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.Zero,
                MaxConcurrentImports = 1,
                PostImportAction = PostImportAction.Move,
                MoveToDirectory = blockedMoveTarget,
                PostImportActionRetryInitialDelay = TimeSpan.Zero
            };

            await _fileWatcher.RegisterWatcherAsync(configuration, CancellationToken.None);
            await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            var restartedWatcher = new FileWatcher(
                _fileSystem,
                _storagePool.Object,
                _tenantManager.Object,
                _logger.Object,
                _configRoot);
            var secondResult = await restartedWatcher.ScanNowAsync(
                configuration.WatcherId,
                CancellationToken.None);

            Assert.Equal(0, secondResult.FilesImported);
            Assert.Equal(1, secondResult.PostImportActionsRetried);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_WhenStatisticsRecorderProvided_RecordsScanResult()
        {
            var statistics = new InMemoryLocusStatisticsRecorder(new LocusStatisticsOptions
            {
                Enabled = true,
                WindowSize = TimeSpan.FromMinutes(1),
                Retention = TimeSpan.FromMinutes(5),
                Dimensions = new LocusStatisticsDimensionOptions
                {
                    TenantId = true,
                    WatcherId = true
                }
            });
            var fileWatcher = new FileWatcher(
                _fileSystem,
                _storagePool.Object,
                _tenantManager.Object,
                _logger.Object,
                Path.Combine(_configRoot, "statistics"),
                statistics);
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-statistics";
            _fileSystem.Directory.CreateDirectory(watchPath);
            _fileSystem.File.WriteAllText(Path.Combine(watchPath, "file1.txt"), "content1");
            _fileSystem.File.WriteAllText(Path.Combine(watchPath, "file2.txt"), "content2");
            _fileSystem.File.SetLastWriteTimeUtc(Path.Combine(watchPath, "file1.txt"), DateTime.UtcNow.AddMinutes(-1));
            _fileSystem.File.SetLastWriteTimeUtc(Path.Combine(watchPath, "file2.txt"), DateTime.UtcNow.AddMinutes(-1));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);
            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                WatcherId = "watcher-statistics",
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.Zero,
                MaxConcurrentImports = 1,
                PostImportAction = PostImportAction.Keep
            };

            await fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);
            await fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            var snapshot = statistics.GetSnapshot(new LocusStatisticsQuery
            {
                From = DateTimeOffset.UtcNow.AddMinutes(-1),
                To = DateTimeOffset.UtcNow.AddMinutes(1),
                TenantId = tenantId,
                WatcherId = "watcher-statistics"
            });

            Assert.Equal(2, snapshot.WatcherImportedFileCount);
            Assert.Equal(16, snapshot.WatcherImportedBytes);
            Assert.Contains(snapshot.Measurements, m => m.Name == "watcher.scan.count" && m.Value == 1);
            Assert.Contains(snapshot.Measurements, m => m.Name == "watcher.files.discovered" && m.Value == 2);
        }

        [Fact]
        public async Task ScanNowAsync_PatternMatching_RespectsPlatformCaseSensitivity()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-pattern-case";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var upperCaseFile = Path.Combine(watchPath, "file-a.TXT");
            _fileSystem.File.WriteAllText(upperCaseFile, "txt");
            _fileSystem.File.SetLastWriteTimeUtc(upperCaseFile, DateTime.UtcNow.AddMinutes(-5));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                MinFileAge = TimeSpan.Zero,
                SkipStabilityCheckAfterAge = TimeSpan.Zero,
                MaxConcurrentImports = 1,
                PostImportAction = PostImportAction.Keep,
                FilePatterns = new List<string> { "*.txt" }
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);
            var result = await _fileWatcher.ScanNowAsync(config.WatcherId, CancellationToken.None);

            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                Assert.Equal(1, result.FilesImported);
                _storagePool.Verify(s => s.WriteFileAsync(
                    It.IsAny<ITenantContext>(),
                    It.IsAny<Stream>(),
                    It.IsAny<string?>(),
                    It.IsAny<CancellationToken>()), Times.Once);
            }
            else
            {
                Assert.Equal(0, result.FilesImported);
                _storagePool.Verify(s => s.WriteFileAsync(
                    It.IsAny<ITenantContext>(),
                    It.IsAny<Stream>(),
                    It.IsAny<string?>(),
                    It.IsAny<CancellationToken>()), Times.Never);
            }
        }

        [Fact]
        public async Task ScanNowAsync_KeepMode_ReplaysJournalAfterRestart()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-journal";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var filePath = Path.Combine(watchPath, "keep.txt");
            _fileSystem.File.WriteAllText(filePath, "payload");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-2));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var configuration = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(configuration, CancellationToken.None);
            var firstScan = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);
            Assert.Equal(1, firstScan.FilesImported);

            var journalPath = Path.Combine(_configRoot, "imported-files.journal.jsonl");
            Assert.True(_fileSystem.File.Exists(journalPath));
            Assert.Contains("\"operation\":1", _fileSystem.File.ReadAllText(journalPath));

            var restartedWatcher = new FileWatcher(
                _fileSystem,
                _storagePool.Object,
                _tenantManager.Object,
                _logger.Object,
                _configRoot);

            // Act
            var secondScan = await restartedWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            // Assert
            Assert.Equal(0, secondScan.FilesImported);
            Assert.True(secondScan.FilesSkipped >= 1);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ScanNowAsync_KeepMode_ReimportsFileWhenPathIsReusedWithNewFingerprint()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-reuse";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var filePath = Path.Combine(watchPath, "keep.txt");
            _fileSystem.File.WriteAllText(filePath, "payload-v1");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-5));

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.SetupSequence(s => s.WriteFileAsync(
                    It.IsAny<ITenantContext>(),
                    It.IsAny<Stream>(),
                    It.IsAny<string?>(),
                    It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key-1")
                .ReturnsAsync("generated-key-2");

            var configuration = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(configuration, CancellationToken.None);

            var firstScan = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);
            Assert.Equal(1, firstScan.FilesImported);

            _fileSystem.File.WriteAllText(filePath, "payload-v2-longer");
            _fileSystem.File.SetLastWriteTimeUtc(filePath, DateTime.UtcNow.AddMinutes(-2));

            var secondScan = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            Assert.Equal(1, secondScan.FilesImported);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Exactly(2));
        }

        [Fact]
        public async Task ScanNowAsync_KeepMode_ReplaysLegacyV1FingerprintAfterRestart()
        {
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch-legacy-fingerprint";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var filePath = Path.Combine(watchPath, "keep.txt");
            _fileSystem.File.WriteAllText(filePath, "payload");
            var lastWriteTime = DateTime.UtcNow.AddMinutes(-5);
            _fileSystem.File.SetLastWriteTimeUtc(filePath, lastWriteTime);

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            mockTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            _storagePool.Setup(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()))
                .ReturnsAsync("generated-key");

            var configuration = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                PostImportAction = PostImportAction.Keep
            };

            await _fileWatcher.RegisterWatcherAsync(configuration, CancellationToken.None);
            var firstScan = await _fileWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);
            Assert.Equal(1, firstScan.FilesImported);

            var storedFileInfo = _fileSystem.FileInfo.New(filePath);
            var legacyFingerprint = $"fp:v1:{storedFileInfo.Length}:{storedFileInfo.LastWriteTimeUtc.Ticks}";
            var checkpointPath = Path.Combine(_configRoot, "imported-files.json");
            var journalPath = Path.Combine(_configRoot, "imported-files.journal.jsonl");
            // Write the checkpoint with the raw filePath as key. The production code in
            // LoadImportedFilesHistory normalizes all checkpoint keys via GetFullPath, so this
            // works correctly on both Windows and Linux regardless of path style.
            _fileSystem.File.WriteAllText(checkpointPath, $"{{\"{filePath.Replace("\\", "\\\\")}\":\"{legacyFingerprint}\"}}");
            if (_fileSystem.File.Exists(journalPath))
                _fileSystem.File.Delete(journalPath);

            var restartedWatcher = new FileWatcher(
                _fileSystem,
                _storagePool.Object,
                _tenantManager.Object,
                _logger.Object,
                _configRoot);

            var secondScan = await restartedWatcher.ScanNowAsync(configuration.WatcherId, CancellationToken.None);

            Assert.Equal(0, secondScan.FilesImported);
            Assert.True(secondScan.FilesSkipped >= 1);
            _storagePool.Verify(s => s.WriteFileAsync(
                It.IsAny<ITenantContext>(),
                It.IsAny<Stream>(),
                It.IsAny<string?>(),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task RemoveWatcherAsync_DeletesConfiguration()
        {
            // Arrange
            var tenantId = "tenant-001";
            var watchPath = @"C:\watch";
            _fileSystem.Directory.CreateDirectory(watchPath);

            var mockTenant = new Mock<ITenantContext>();
            mockTenant.Setup(t => t.TenantId).Returns(tenantId);
            _tenantManager.Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(mockTenant.Object);

            var config = new FileWatcherConfiguration
            {
                TenantId = tenantId,
                WatchPath = watchPath,
                MultiTenantMode = false
            };

            await _fileWatcher.RegisterWatcherAsync(config, CancellationToken.None);

            // Act
            await _fileWatcher.RemoveWatcherAsync(config.WatcherId, CancellationToken.None);

            // Assert
            var watcher = await _fileWatcher.GetWatcherAsync(config.WatcherId, CancellationToken.None);
            Assert.Null(watcher);
        }

        [Theory]
        [InlineData("../escape")]
        [InlineData("..\\escape")]
        [InlineData("nested/watcher")]
        [InlineData("nested\\watcher")]
        public async Task WatcherOperations_InvalidWatcherId_ThrowsArgumentException(string watcherId)
        {
            await Assert.ThrowsAsync<ArgumentException>(() =>
                _fileWatcher.GetWatcherAsync(watcherId, CancellationToken.None));

            await Assert.ThrowsAsync<ArgumentException>(() =>
                _fileWatcher.EnableWatcherAsync(watcherId, CancellationToken.None));

            await Assert.ThrowsAsync<ArgumentException>(() =>
                _fileWatcher.DisableWatcherAsync(watcherId, CancellationToken.None));

            await Assert.ThrowsAsync<ArgumentException>(() =>
                _fileWatcher.RemoveWatcherAsync(watcherId, CancellationToken.None));

            await Assert.ThrowsAsync<ArgumentException>(() =>
                _fileWatcher.ScanNowAsync(watcherId, CancellationToken.None));
        }
    }
}
