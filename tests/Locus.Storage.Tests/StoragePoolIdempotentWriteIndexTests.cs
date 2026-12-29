using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    [Collection("sqlite-pool")]
    public sealed class StoragePoolIdempotentWriteIndexTests : IDisposable
    {
        private readonly IFileSystem _fileSystem;
        private readonly MetadataRepository _metadataRepository;
        private readonly Mock<ITenantQuotaManager> _tenantQuotaManager;
        private readonly Mock<IDirectoryQuotaManager> _directoryQuotaManager;
        private readonly Mock<ITenantManager> _tenantManager;
        private readonly Mock<IFileScheduler> _fileScheduler;
        private readonly Mock<ILogger<StoragePool>> _logger;
        private readonly Mock<IStorageVolume> _volume;
        private readonly Mock<ITenantContext> _tenant;
        private readonly StoragePool _storagePool;
        private readonly string _metadataPath;
        private readonly string _volumePath;

        public StoragePoolIdempotentWriteIndexTests()
        {
            _fileSystem = new System.IO.Abstractions.FileSystem();
            var testId = Guid.NewGuid().ToString("N");
            _metadataPath = Path.Combine(Path.GetTempPath(), $"locus-test-idempotent-meta-{testId}");
            _volumePath = Path.Combine(Path.GetTempPath(), $"locus-test-idempotent-vol-{testId}");
            _fileSystem.Directory.CreateDirectory(_metadataPath);
            _fileSystem.Directory.CreateDirectory(_volumePath);

            _metadataRepository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataPath,
                enableBackgroundPersistence: false);

            _tenantQuotaManager = new Mock<ITenantQuotaManager>();
            _tenantQuotaManager
                .Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            _tenantQuotaManager
                .Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            _directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            _directoryQuotaManager
                .Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            _directoryQuotaManager
                .Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            _tenantManager = new Mock<ITenantManager>();
            _tenant = new Mock<ITenantContext>();
            _tenant.Setup(t => t.TenantId).Returns("tenant-001");
            _tenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            _tenantManager
                .Setup(m => m.GetTenantAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(_tenant.Object);

            _fileScheduler = new Mock<IFileScheduler>();
            _logger = new Mock<ILogger<StoragePool>>();

            _volume = new Mock<IStorageVolume>();
            _volume.Setup(v => v.VolumeId).Returns("vol-001");
            _volume.Setup(v => v.MountPath).Returns(_volumePath);
            _volume.Setup(v => v.TotalCapacity).Returns(1_000_000_000L);
            _volume.Setup(v => v.AvailableSpace).Returns(500_000_000L);
            _volume.Setup(v => v.IsHealthy).Returns(true);
            _volume
                .Setup(v => v.BuildPhysicalPath(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string?>()))
                .Returns((string tenantId, string fileKey, string? extension) =>
                    Path.Combine(_volumePath, tenantId, string.IsNullOrEmpty(extension) ? fileKey : fileKey + extension));
            _volume
                .Setup(v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()))
                .Returns((string path, Stream content, CancellationToken _) =>
                {
                    var directory = Path.GetDirectoryName(path);
                    if (!string.IsNullOrEmpty(directory) && !_fileSystem.Directory.Exists(directory))
                        _fileSystem.Directory.CreateDirectory(directory);

                    using (var file = _fileSystem.File.Create(path))
                    {
                        content.CopyTo(file);
                    }

                    return Task.CompletedTask;
                });
            _volume
                .Setup(v => v.DeleteAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            _storagePool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                allowLegacyNonJournalMode: true);
        }

        [Fact]
        public async Task WriteFileIdempotentlyAsync_WhenDurableIndexHasDuplicates_ReturnsOldestFileKey()
        {
            var createdAt = DateTime.UtcNow.AddMinutes(-10);
            await _metadataRepository.AddOrUpdateAsync(
                CreateImportMetadata("file-newer", "watcher-oldest", createdAt.AddMinutes(5)),
                CancellationToken.None);
            await _metadataRepository.AddOrUpdateAsync(
                CreateImportMetadata("file-older", "watcher-oldest", createdAt),
                CancellationToken.None);
            await _storagePool.AddVolumeAsync(_volume.Object, initialDelayMs: 0, healthCheckDelayMs: 0, ct: TestContext.Current.CancellationToken);

            using var content = new MemoryStream(Encoding.UTF8.GetBytes("payload"));
            var fileKey = await _storagePool.WriteFileIdempotentlyAsync(
                _tenant.Object,
                content,
                "payload.bin",
                "watcher-oldest",
                CancellationToken.None);

            Assert.Equal("file-older", fileKey);
            _tenantQuotaManager.Verify(
                manager => manager.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
            _volume.Verify(
                volume => volume.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task WriteFileIdempotentlyAsync_AfterRepositoryRestart_ReturnsPersistedFileKey()
        {
            await _storagePool.AddVolumeAsync(_volume.Object, initialDelayMs: 0, healthCheckDelayMs: 0, ct: TestContext.Current.CancellationToken);
            using var firstContent = new MemoryStream(Encoding.UTF8.GetBytes("restart payload"));
            var firstFileKey = await _storagePool.WriteFileIdempotentlyAsync(
                _tenant.Object,
                firstContent,
                "restart.bin",
                "watcher-restart",
                CancellationToken.None);

            _metadataRepository.Dispose();
            SqliteConnection.ClearAllPools();

            var reopenedRepository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataPath,
                enableBackgroundPersistence: false);
            try
            {
                var reopenedQuota = new Mock<ITenantQuotaManager>();
                var reopenedDirectoryQuota = new Mock<IDirectoryQuotaManager>();
                var reopenedPool = new StoragePool(
                    reopenedRepository,
                    reopenedQuota.Object,
                    reopenedDirectoryQuota.Object,
                    _tenantManager.Object,
                    _fileScheduler.Object,
                    _logger.Object,
                    allowLegacyNonJournalMode: true);
                using var secondContent = new MemoryStream(Encoding.UTF8.GetBytes("restart payload"));

                var secondFileKey = await reopenedPool.WriteFileIdempotentlyAsync(
                    _tenant.Object,
                    secondContent,
                    "restart.bin",
                    "watcher-restart",
                    CancellationToken.None);

                Assert.Equal(firstFileKey, secondFileKey);
                reopenedQuota.Verify(
                    manager => manager.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                    Times.Never);
            }
            finally
            {
                reopenedRepository.Dispose();
            }
        }

        [Fact]
        public async Task WriteFileIdempotentlyAsync_AfterMetadataRemoved_WritesNewFile()
        {
            await _storagePool.AddVolumeAsync(_volume.Object, initialDelayMs: 0, healthCheckDelayMs: 0, ct: TestContext.Current.CancellationToken);
            using var firstContent = new MemoryStream(Encoding.UTF8.GetBytes("cleanup payload"));
            var firstFileKey = await _storagePool.WriteFileIdempotentlyAsync(
                _tenant.Object,
                firstContent,
                "cleanup.bin",
                "watcher-cleanup",
                CancellationToken.None);

            Assert.True(await _metadataRepository.RemoveAsync("tenant-001", firstFileKey, CancellationToken.None));

            using var secondContent = new MemoryStream(Encoding.UTF8.GetBytes("cleanup payload"));
            var secondFileKey = await _storagePool.WriteFileIdempotentlyAsync(
                _tenant.Object,
                secondContent,
                "cleanup.bin",
                "watcher-cleanup",
                CancellationToken.None);

            Assert.NotEqual(firstFileKey, secondFileKey);
            _tenantQuotaManager.Verify(
                manager => manager.IncrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Exactly(2));
            _tenantQuotaManager.Verify(
                manager => manager.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task WriteFileIdempotentlyAsync_WithCustomProjectionStore_FallsBackToProjectedScan()
        {
            const string existingFileKey = "custom-projected-key";
            var projected = new FileMetadata
            {
                FileKey = existingFileKey,
                TenantId = "tenant-001",
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(_volumePath, "tenant-001", "custom.bin"),
                DirectoryPath = "/",
                FileSize = 7,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                Status = FileProcessingStatus.Pending,
                Metadata = new Dictionary<string, string>
                {
                    [ImportOperationMetadata.Key] = "watcher-custom"
                }
            };

            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);
            projectionStore
                .Setup(store => store.GetProjectedFilesAsync(
                    "tenant-001",
                    0,
                    500,
                    It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { projected });

            var customPool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                allowLegacyNonJournalMode: true,
                projectionStore: projectionStore.Object);

            using var content = new MemoryStream(Encoding.UTF8.GetBytes("payload"));
            var fileKey = await customPool.WriteFileIdempotentlyAsync(
                _tenant.Object,
                content,
                "custom.bin",
                "watcher-custom",
                CancellationToken.None);

            Assert.Equal(existingFileKey, fileKey);
            _tenantQuotaManager.Verify(
                manager => manager.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
            projectionStore.VerifyAll();
        }

        [Fact]
        public async Task GetImportOperationFileKeyAsync_WhenMissing_ReturnsNull()
        {
            var fileKey = await _metadataRepository.GetImportOperationFileKeyAsync(
                "tenant-001",
                "missing-operation",
                CancellationToken.None);

            Assert.Null(fileKey);
        }

        [Fact]
        public async Task WriteFileIdempotentlyAsync_AfterStreamProbeFailure_AllowsRetryWithSameOperation()
        {
            await _storagePool.AddVolumeAsync(_volume.Object, initialDelayMs: 0, healthCheckDelayMs: 0, ct: TestContext.Current.CancellationToken);
            using var broken = new ThrowingSeekableStream();
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                _storagePool.WriteFileIdempotentlyAsync(
                    _tenant.Object,
                    broken,
                    "retry.bin",
                    "watcher-retry-after-failure",
                    CancellationToken.None));

            using var valid = new MemoryStream(Encoding.UTF8.GetBytes("retry payload"));
            var fileKey = await _storagePool.WriteFileIdempotentlyAsync(
                _tenant.Object,
                valid,
                "retry.bin",
                "watcher-retry-after-failure",
                CancellationToken.None);
            using var duplicate = new MemoryStream(Encoding.UTF8.GetBytes("retry payload"));
            var duplicateKey = await _storagePool.WriteFileIdempotentlyAsync(
                _tenant.Object,
                duplicate,
                "retry.bin",
                "watcher-retry-after-failure",
                CancellationToken.None);

            Assert.Equal(fileKey, duplicateKey);
            _tenantQuotaManager.Verify(
                manager => manager.IncrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Exactly(2));
            _tenantQuotaManager.Verify(
                manager => manager.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            var writeCalls = _volume.Invocations.Count(invocation => invocation.Method.Name == nameof(IStorageVolume.WriteAsync));
            Assert.Equal(1, writeCalls);
        }

        public void Dispose()
        {
            _metadataRepository.Dispose();
            SqliteConnection.ClearAllPools();

            CleanupDirectory(_metadataPath);
            CleanupDirectory(_volumePath);
        }

        private static FileMetadata CreateImportMetadata(string fileKey, string operationId, DateTime createdAt)
        {
            return new FileMetadata
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(Path.GetTempPath(), fileKey + ".bin"),
                DirectoryPath = "/",
                FileSize = 7,
                CreatedAt = createdAt,
                Status = FileProcessingStatus.Pending,
                Metadata = new Dictionary<string, string>
                {
                    [ImportOperationMetadata.Key] = operationId
                }
            };
        }

        private void CleanupDirectory(string path)
        {
            try
            {
                if (_fileSystem.Directory.Exists(path))
                    _fileSystem.Directory.Delete(path, recursive: true);
            }
            catch
            {
                // Best-effort temp cleanup.
            }
        }

        private sealed class ThrowingSeekableStream : Stream
        {
            public override bool CanRead => true;

            public override bool CanSeek => true;

            public override bool CanWrite => false;

            public override long Length => throw new InvalidOperationException("stream probe failed");

            public override long Position
            {
                get => 0;
                set => throw new NotSupportedException();
            }

            public override void Flush()
            {
            }

            public override int Read(byte[] buffer, int offset, int count)
            {
                throw new NotSupportedException();
            }

            public override long Seek(long offset, SeekOrigin origin)
            {
                throw new NotSupportedException();
            }

            public override void SetLength(long value)
            {
                throw new NotSupportedException();
            }

            public override void Write(byte[] buffer, int offset, int count)
            {
                throw new NotSupportedException();
            }
        }
    }
}
