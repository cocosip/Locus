using System;
using System.IO;
using System.IO.Abstractions;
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
    public sealed class StoragePoolQuotaReservationTests : IDisposable
    {
        private readonly IFileSystem _fileSystem;
        private readonly MetadataRepository _metadataRepository;
        private readonly Mock<ITenantQuotaManager> _tenantQuotaManager;
        private readonly Mock<IDirectoryQuotaManager> _directoryQuotaManager;
        private readonly Mock<ITenantManager> _tenantManager;
        private readonly Mock<IFileScheduler> _fileScheduler;
        private readonly StoragePool _storagePool;
        private readonly Mock<ITenantContext> _tenant;
        private readonly string _metadataPath;

        public StoragePoolQuotaReservationTests()
        {
            _fileSystem = new System.IO.Abstractions.FileSystem();
            _metadataPath = Path.Combine(Path.GetTempPath(), $"locus-test-quota-leak-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(_metadataPath);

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
            _storagePool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                new Mock<ILogger<StoragePool>>().Object,
                allowLegacyNonJournalMode: true);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task WriteFileAsync_WhenSeekableStreamSizeProbeThrows_RollsBackTenantQuota(bool throwOnPosition)
        {
            using var content = new ThrowingProbeStream(throwOnPosition);

            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                _storagePool.WriteFileAsync(_tenant.Object, content, "broken.bin", CancellationToken.None));

            Assert.Equal("stream probe failed", exception.Message);
            _tenantQuotaManager.Verify(
                manager => manager.IncrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            _tenantQuotaManager.Verify(
                manager => manager.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            _directoryQuotaManager.Verify(
                manager => manager.IncrementFileCountAsync(
                    It.IsAny<string>(),
                    It.IsAny<string>(),
                    It.IsAny<CancellationToken>()),
                Times.Never);
            _directoryQuotaManager.Verify(
                manager => manager.DecrementFileCountAsync(
                    It.IsAny<string>(),
                    It.IsAny<string>(),
                    It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Theory]
        [InlineData("tenant")]
        [InlineData("directory")]
        public async Task WriteFileAsync_WhenAcceptedProjectionApplyFails_RollsBackOnlyAppliedSteps(string failingStep)
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>();
            tenantQuotaManager
                .Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            tenantQuotaManager
                .Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            var tenantProjection = tenantQuotaManager.As<ITenantQuotaProjectionManager>();
            tenantProjection
                .Setup(m => m.RollbackAcceptedProjectionAsync(It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            directoryQuotaManager
                .Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryQuotaManager
                .Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            var directoryProjection = directoryQuotaManager.As<IDirectoryQuotaProjectionManager>();
            directoryProjection
                .Setup(m => m.RollbackAcceptedProjectionAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            if (string.Equals(failingStep, "tenant", StringComparison.Ordinal))
            {
                tenantProjection
                    .Setup(m => m.ApplyAcceptedProjectionAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                    .ThrowsAsync(new InvalidOperationException("tenant apply failed"));
                directoryProjection
                    .Setup(m => m.ApplyAcceptedProjectionAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                    .ReturnsAsync(false);
            }
            else
            {
                tenantProjection
                    .Setup(m => m.ApplyAcceptedProjectionAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                    .ReturnsAsync(true);
                directoryProjection
                    .Setup(m => m.ApplyAcceptedProjectionAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                    .ThrowsAsync(new InvalidOperationException("directory apply failed"));
            }

            var pool = new StoragePool(
                _metadataRepository,
                tenantQuotaManager.Object,
                directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                new Mock<ILogger<StoragePool>>().Object,
                allowLegacyNonJournalMode: true);
            var volumePath = Path.Combine(_metadataPath, "volume");
            _fileSystem.Directory.CreateDirectory(volumePath);
            var volume = new Mock<IStorageVolume>();
            volume.Setup(v => v.VolumeId).Returns("vol-001");
            volume.Setup(v => v.MountPath).Returns(volumePath);
            volume.Setup(v => v.TotalCapacity).Returns(1000000000L);
            volume.Setup(v => v.AvailableSpace).Returns(500000000L);
            volume.Setup(v => v.IsHealthy).Returns(true);
            volume.Setup(v => v.BuildPhysicalPath(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string?>()))
                .Returns((string tenantId, string fileKey, string? extension) =>
                    Path.Combine(volumePath, tenantId, string.IsNullOrEmpty(extension) ? fileKey : fileKey + extension));
            volume.Setup(v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()))
                .Returns((string path, Stream content, CancellationToken _) =>
                {
                    var directory = Path.GetDirectoryName(path);
                    if (!string.IsNullOrEmpty(directory))
                        _fileSystem.Directory.CreateDirectory(directory);
                    using var stream = _fileSystem.File.Create(path);
                    content.CopyTo(stream);
                    return Task.CompletedTask;
                });
            volume.Setup(v => v.DeleteAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns((string path, CancellationToken _) =>
                {
                    if (_fileSystem.File.Exists(path))
                        _fileSystem.File.Delete(path);
                    return Task.CompletedTask;
                });
            await pool.AddVolumeAsync(volume.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

            using var content = new MemoryStream(new byte[] { 1, 2, 3 });
            var error = await Assert.ThrowsAsync<InvalidOperationException>(
                () => pool.WriteFileAsync(_tenant.Object, content, "file.bin", CancellationToken.None));

            Assert.Equal(failingStep + " apply failed", error.Message);
            tenantProjection.Verify(
                m => m.ApplyAcceptedProjectionAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Once);
            if (string.Equals(failingStep, "tenant", StringComparison.Ordinal))
            {
                directoryProjection.Verify(
                    m => m.ApplyAcceptedProjectionAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
                    Times.Never);
                tenantProjection.Verify(
                    m => m.RollbackAcceptedProjectionAsync(It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()),
                    Times.Never);
                directoryProjection.Verify(
                    m => m.RollbackAcceptedProjectionAsync(
                        It.IsAny<string>(),
                        It.IsAny<string>(),
                        It.IsAny<bool>(),
                        It.IsAny<CancellationToken>()),
                    Times.Never);
            }
            else
            {
                tenantProjection.Verify(
                    m => m.RollbackAcceptedProjectionAsync("tenant-001", true, It.IsAny<CancellationToken>()),
                    Times.Once);
                directoryProjection.Verify(
                    m => m.RollbackAcceptedProjectionAsync(
                        It.IsAny<string>(),
                        It.IsAny<string>(),
                        It.IsAny<bool>(),
                        It.IsAny<CancellationToken>()),
                    Times.Never);
            }
        }

        [Fact]
        public async Task WriteFileAsync_WhenJournalAppendCancelsToken_BuiltInProjectionEnqueueCompletes()
        {
            using var cts = new CancellationTokenSource();
            var journal = new Mock<IQueueEventJournal>();
            journal
                .Setup(j => j.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()))
                .Returns((QueueEventRecord record, CancellationToken token) =>
                {
                    cts.Cancel();
                    return Task.CompletedTask;
                });

            var pool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                new Mock<ILogger<StoragePool>>().Object,
                queueEventJournal: journal.Object);
            var volume = CreateVolume();
            await pool.AddVolumeAsync(volume.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

            using var content = new MemoryStream(new byte[] { 1, 2, 3 });
            var fileKey = await pool.WriteFileAsync(_tenant.Object, content, "builtin.bin", cts.Token);

            var metadata = await _metadataRepository.GetAsync("tenant-001", fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionPending(metadata!));
            Assert.True(cts.IsCancellationRequested);
        }

        [Fact]
        public async Task WriteFileAsync_WhenJournalAppendCancelsToken_CustomProjectionWriteStoreReceivesRequestToken()
        {
            using var cts = new CancellationTokenSource();
            var journal = new Mock<IQueueEventJournal>();
            journal
                .Setup(j => j.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()))
                .Returns((QueueEventRecord record, CancellationToken token) =>
                {
                    cts.Cancel();
                    return Task.CompletedTask;
                });
            var enqueueToken = default(CancellationToken);
            var writeStore = new Mock<IQueueProjectionWriteStore>();
            writeStore
                .Setup(s => s.QueueProjectedFileAsync(It.IsAny<FileMetadata>(), It.IsAny<CancellationToken>()))
                .Returns((FileMetadata _, CancellationToken token) =>
                {
                    enqueueToken = token;
                    return Task.CompletedTask;
                });

            var pool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                new Mock<ILogger<StoragePool>>().Object,
                queueEventJournal: journal.Object,
                projectionWriteStore: writeStore.Object);
            var volume = CreateVolume();
            await pool.AddVolumeAsync(volume.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

            using var content = new MemoryStream(new byte[] { 1, 2, 3 });
            await pool.WriteFileAsync(_tenant.Object, content, "custom.bin", cts.Token);

            Assert.True(enqueueToken.IsCancellationRequested);
        }

        [Fact]
        public async Task WriteFileAsync_WhenLegacyWriteCancelsToken_BuiltInEnqueuePreservesRequestCancellation()
        {
            using var cts = new CancellationTokenSource();
            var volume = CreateVolume(cts.Cancel);
            var pool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                new Mock<ILogger<StoragePool>>().Object,
                allowLegacyNonJournalMode: true);
            await pool.AddVolumeAsync(volume.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

            using var content = new MemoryStream(new byte[] { 1, 2, 3 });
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => pool.WriteFileAsync(_tenant.Object, content, "legacy.bin", cts.Token));
        }

        [Fact]
        public async Task WriteFileAsync_WhenLegacyWriteSucceeds_KeepsGuardInFlightDuringWriteAndReleasesAfterExit()
        {
            var builtInQuotaManager = CreateBuiltInTenantQuotaManager();
            var observedFileKey = string.Empty;
            var inFlightDuringWrite = false;
            var volume = CreateGuardVolume(
                Path.Combine(_metadataPath, "guard-success"),
                fileKey => observedFileKey = fileKey,
                () => inFlightDuringWrite = builtInQuotaManager.IsAcceptedProjectionInFlight("tenant-001", observedFileKey));
            var pool = new StoragePool(
                _metadataRepository,
                builtInQuotaManager,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                new Mock<ILogger<StoragePool>>().Object,
                allowLegacyNonJournalMode: true);
            await pool.AddVolumeAsync(volume.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

            using var content = new MemoryStream(new byte[] { 1, 2, 3 });
            var fileKey = await pool.WriteFileAsync(_tenant.Object, content, "guard-success.bin", CancellationToken.None);

            Assert.Equal(fileKey, observedFileKey);
            Assert.True(inFlightDuringWrite);
            Assert.False(builtInQuotaManager.IsAcceptedProjectionInFlight("tenant-001", fileKey));
        }

        [Fact]
        public async Task WriteFileAsync_WhenJournalAppendFails_KeepsGuardInFlightDuringCleanupAndReleasesAfterExit()
        {
            var builtInQuotaManager = CreateBuiltInTenantQuotaManager();
            var journal = new Mock<IQueueEventJournal>();
            journal
                .Setup(j => j.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("journal failed"));
            var observedFileKey = string.Empty;
            var inFlightDuringWrite = false;
            var inFlightDuringCleanup = false;
            var volume = CreateGuardVolume(
                Path.Combine(_metadataPath, "guard-failure"),
                fileKey => observedFileKey = fileKey,
                () => inFlightDuringWrite = builtInQuotaManager.IsAcceptedProjectionInFlight("tenant-001", observedFileKey),
                () => inFlightDuringCleanup = builtInQuotaManager.IsAcceptedProjectionInFlight("tenant-001", observedFileKey));
            var pool = new StoragePool(
                _metadataRepository,
                builtInQuotaManager,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                new Mock<ILogger<StoragePool>>().Object,
                queueEventJournal: journal.Object);
            await pool.AddVolumeAsync(volume.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

            using var content = new MemoryStream(new byte[] { 1, 2, 3 });
            var error = await Assert.ThrowsAsync<InvalidOperationException>(
                () => pool.WriteFileAsync(_tenant.Object, content, "guard-failure.bin", CancellationToken.None));

            Assert.Equal("journal failed", error.Message);
            Assert.NotEmpty(observedFileKey);
            Assert.True(inFlightDuringWrite);
            Assert.True(inFlightDuringCleanup);
            Assert.False(builtInQuotaManager.IsAcceptedProjectionInFlight("tenant-001", observedFileKey));
        }

        private static TenantQuotaManager CreateBuiltInTenantQuotaManager()
        {
            var quotaStore = new Mock<IQuotaProjectionStore>();
            quotaStore
                .Setup(store => store.GetOrCreateQuotaAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns((string _, string directoryPath, CancellationToken _) => Task.FromResult(new DirectoryQuota
                {
                    DirectoryPath = directoryPath,
                    CurrentCount = 0,
                    MaxCount = 0,
                    Enabled = true,
                    CreatedAt = DateTime.UtcNow,
                    LastUpdated = DateTime.UtcNow
                }));
            quotaStore
                .Setup(store => store.GetQuotaAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync((DirectoryQuota?)null);
            quotaStore
                .Setup(store => store.SetProjectedCountAsync(
                    It.IsAny<string>(),
                    It.IsAny<string>(),
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            return new TenantQuotaManager(quotaStore.Object, new Mock<ILogger<TenantQuotaManager>>().Object);
        }

        private static Mock<IStorageVolume> CreateGuardVolume(
            string volumePath,
            Action<string> captureFileKey,
            Action onWrite,
            Action? onDelete = null)
        {
            var volume = new Mock<IStorageVolume>();
            volume.Setup(v => v.VolumeId).Returns("vol-001");
            volume.Setup(v => v.MountPath).Returns(volumePath);
            volume.Setup(v => v.TotalCapacity).Returns(1000000000L);
            volume.Setup(v => v.AvailableSpace).Returns(500000000L);
            volume.Setup(v => v.IsHealthy).Returns(true);
            volume.Setup(v => v.BuildPhysicalPath(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string?>()))
                .Returns((string tenantId, string fileKey, string? extension) =>
                {
                    captureFileKey(fileKey);
                    return Path.Combine(volumePath, tenantId, string.IsNullOrEmpty(extension) ? fileKey : fileKey + extension);
                });
            volume.Setup(v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()))
                .Returns((string path, Stream content, CancellationToken token) =>
                {
                    onWrite();
                    return Task.CompletedTask;
                });
            volume.Setup(v => v.DeleteAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns((string path, CancellationToken token) =>
                {
                    onDelete?.Invoke();
                    return Task.CompletedTask;
                });
            return volume;
        }

        private Mock<IStorageVolume> CreateVolume(Action? afterWrite = null)
        {
            var volumePath = Path.Combine(_metadataPath, "volume-" + Guid.NewGuid().ToString("N"));
            _fileSystem.Directory.CreateDirectory(volumePath);
            var volume = new Mock<IStorageVolume>();
            volume.Setup(v => v.VolumeId).Returns("vol-001");
            volume.Setup(v => v.MountPath).Returns(volumePath);
            volume.Setup(v => v.TotalCapacity).Returns(1000000000L);
            volume.Setup(v => v.AvailableSpace).Returns(500000000L);
            volume.Setup(v => v.IsHealthy).Returns(true);
            volume.Setup(v => v.BuildPhysicalPath(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string?>()))
                .Returns((string tenantId, string fileKey, string? extension) =>
                    Path.Combine(volumePath, tenantId, string.IsNullOrEmpty(extension) ? fileKey : fileKey + extension));
            volume.Setup(v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()))
                .Returns((string path, Stream content, CancellationToken _) =>
                {
                    var directory = Path.GetDirectoryName(path);
                    if (!string.IsNullOrEmpty(directory))
                        _fileSystem.Directory.CreateDirectory(directory);
                    using var stream = _fileSystem.File.Create(path);
                    content.CopyTo(stream);
                    afterWrite?.Invoke();
                    return Task.CompletedTask;
                });
            volume.Setup(v => v.DeleteAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns((string path, CancellationToken _) =>
                {
                    if (_fileSystem.File.Exists(path))
                        _fileSystem.File.Delete(path);
                    return Task.CompletedTask;
                });
            return volume;
        }

        public void Dispose()
        {
            _metadataRepository.Dispose();
            SqliteConnection.ClearAllPools();

            try
            {
                if (_fileSystem.Directory.Exists(_metadataPath))
                    _fileSystem.Directory.Delete(_metadataPath, recursive: true);
            }
            catch
            {
                // Best-effort temp cleanup.
            }
        }

        private sealed class ThrowingProbeStream : Stream
        {
            private readonly bool _throwOnPosition;

            public ThrowingProbeStream(bool throwOnPosition)
            {
                _throwOnPosition = throwOnPosition;
            }

            public override bool CanRead => true;

            public override bool CanSeek => true;

            public override bool CanWrite => false;

            public override long Length =>
                _throwOnPosition ? 0 : throw new InvalidOperationException("stream probe failed");

            public override long Position
            {
                get => _throwOnPosition ? throw new InvalidOperationException("stream probe failed") : 0;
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
