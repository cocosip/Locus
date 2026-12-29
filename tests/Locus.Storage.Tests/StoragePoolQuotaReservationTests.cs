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
