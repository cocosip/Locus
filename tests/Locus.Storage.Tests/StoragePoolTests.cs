using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.IO.Abstractions.TestingHelpers;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Exceptions;
using Locus.Core.Models;
using Locus.Storage;
using Locus.Storage.Data;
using Locus.Storage.Statistics;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    [Collection("sqlite-pool")]
    public class StoragePoolTests : IAsyncLifetime
    {
        private readonly IFileSystem _fileSystem;
        private readonly MetadataRepository _metadataRepository;
        private readonly DirectoryQuotaRepository _quotaRepository;
        private readonly Mock<ITenantQuotaManager> _tenantQuotaManager;
        private readonly Mock<IDirectoryQuotaManager> _directoryQuotaManager;
        private readonly Mock<ITenantManager> _tenantManager;
        private readonly Mock<IFileScheduler> _fileScheduler;
        private readonly Mock<IQueueEventJournal> _queueEventJournal;
        private readonly Mock<ILogger<StoragePool>> _logger;
        private readonly StoragePool _storagePool;
        private readonly Mock<IStorageVolume> _volume1;
        private readonly Mock<IStorageVolume> _volume2;
        private readonly Mock<ITenantContext> _tenant;
        private readonly string _volume1Path;
        private readonly string _volume2Path;
        private readonly string _metadataPath;
        private readonly string _quotaPath;

        public StoragePoolTests()
        {
            // Use real file system for tests (SQLite requires real file system)
            _fileSystem = new System.IO.Abstractions.FileSystem();

            // Setup repositories with unique temporary directories
            var testId = Guid.NewGuid().ToString("N").Substring(0, 8);
            _metadataPath = Path.Combine(Path.GetTempPath(), $"locus-test-metadata-{testId}");
            _quotaPath = Path.Combine(Path.GetTempPath(), $"locus-test-quota-{testId}");
            _fileSystem.Directory.CreateDirectory(_metadataPath);
            _fileSystem.Directory.CreateDirectory(_quotaPath);

            var metadataRepoLogger = new Mock<ILogger<MetadataRepository>>();
            _metadataRepository = new MetadataRepository(
                _fileSystem,
                metadataRepoLogger.Object,
                _metadataPath,
                enableBackgroundPersistence: false);

            var quotaRepoLogger = new Mock<ILogger<DirectoryQuotaRepository>>();
            _quotaRepository = new DirectoryQuotaRepository(
                _fileSystem,
                quotaRepoLogger.Object,
                _quotaPath,
                enableBackgroundFlush: false);

            // Setup tenant quota manager mock
            _tenantQuotaManager = new Mock<ITenantQuotaManager>();
            _tenantQuotaManager.Setup(m => m.CanAddFileAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);
            _tenantQuotaManager.Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            _tenantQuotaManager.Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            _directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            _directoryQuotaManager.Setup(m => m.CanAddFileAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);
            _directoryQuotaManager.Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            _directoryQuotaManager.Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            // Setup tenant manager
            _tenantManager = new Mock<ITenantManager>();

            // Setup GetTenantAsync to return a valid enabled tenant context for tenant-001
            var tenantContext = new Mock<ITenantContext>();
            tenantContext.Setup(t => t.TenantId).Returns("tenant-001");
            tenantContext.Setup(t => t.Status).Returns(TenantStatus.Enabled);

            _tenantManager.Setup(m => m.GetTenantAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(tenantContext.Object);

            // Setup for other tenant IDs (tenant-002)
            var tenantContext2 = new Mock<ITenantContext>();
            tenantContext2.Setup(t => t.TenantId).Returns("tenant-002");
            tenantContext2.Setup(t => t.Status).Returns(TenantStatus.Enabled);

            _tenantManager.Setup(m => m.GetTenantAsync("tenant-002", It.IsAny<CancellationToken>()))
                .ReturnsAsync(tenantContext2.Object);

            _tenantManager.Setup(m => m.IsTenantEnabledAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);

            _tenantManager.Setup(m => m.CreateTenantAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            // Setup file scheduler
            _fileScheduler = new Mock<IFileScheduler>();
            _queueEventJournal = new Mock<IQueueEventJournal>();
            _queueEventJournal
                .Setup(m => m.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            _queueEventJournal
                .Setup(m => m.AppendBatchAsync(It.IsAny<IReadOnlyList<QueueEventRecord>>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            // Setup storage pool
            _logger = new Mock<ILogger<StoragePool>>();
            _storagePool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                queueEventJournal: _queueEventJournal.Object);

            // Setup mock volumes with unique temporary directories
            _volume1Path = Path.Combine(Path.GetTempPath(), $"locus-test-vol1-{testId}");
            _volume2Path = Path.Combine(Path.GetTempPath(), $"locus-test-vol2-{testId}");
            _fileSystem.Directory.CreateDirectory(_volume1Path);
            _fileSystem.Directory.CreateDirectory(_volume2Path);

            _volume1 = new Mock<IStorageVolume>();
            _volume1.Setup(v => v.VolumeId).Returns("vol-001");
            _volume1.Setup(v => v.MountPath).Returns(_volume1Path);
            _volume1.Setup(v => v.TotalCapacity).Returns(1000000000L); // 1GB
            _volume1.Setup(v => v.AvailableSpace).Returns(500000000L); // 500MB
            _volume1.Setup(v => v.IsHealthy).Returns(true);
            _volume1.Setup(v => v.BuildPhysicalPath(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string?>()))
                .Returns((string tenantId, string fileKey, string? ext) =>
                    Path.Combine(_volume1Path, tenantId, string.IsNullOrEmpty(ext) ? fileKey : fileKey + ext));
            _volume1.Setup(v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()))
                .Returns((string path, Stream content, CancellationToken ct) =>
                {
                    var dir = Path.GetDirectoryName(path);
                    if (!string.IsNullOrEmpty(dir) && !_fileSystem.Directory.Exists(dir))
                        _fileSystem.Directory.CreateDirectory(dir);
                    using (var fs = _fileSystem.File.Create(path))
                    {
                        content.CopyTo(fs);
                    }
                    return Task.CompletedTask;
                });
            _volume1.Setup(v => v.ReadAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns((string path, CancellationToken ct) =>
                {
                    if (!_fileSystem.File.Exists(path))
                        throw new FileNotFoundException($"File not found: {path}");
                    return Task.FromResult<Stream>(_fileSystem.File.OpenRead(path));
                });
            _volume1.Setup(v => v.DeleteAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns((string path, CancellationToken ct) =>
                {
                    if (_fileSystem.File.Exists(path))
                        _fileSystem.File.Delete(path);
                    return Task.CompletedTask;
                });

            _volume2 = new Mock<IStorageVolume>();
            _volume2.Setup(v => v.VolumeId).Returns("vol-002");
            _volume2.Setup(v => v.MountPath).Returns(_volume2Path);
            _volume2.Setup(v => v.TotalCapacity).Returns(1000000000L);
            _volume2.Setup(v => v.AvailableSpace).Returns(600000000L); // 600MB (more than volume1)
            _volume2.Setup(v => v.IsHealthy).Returns(true);
            _volume2.Setup(v => v.BuildPhysicalPath(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string?>()))
                .Returns((string tenantId, string fileKey, string? ext) =>
                    Path.Combine(_volume2Path, tenantId, string.IsNullOrEmpty(ext) ? fileKey : fileKey + ext));
            _volume2.Setup(v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()))
                .Returns((string path, Stream content, CancellationToken ct) =>
                {
                    var dir = Path.GetDirectoryName(path);
                    if (!string.IsNullOrEmpty(dir) && !_fileSystem.Directory.Exists(dir))
                        _fileSystem.Directory.CreateDirectory(dir);
                    using (var fs = _fileSystem.File.Create(path))
                    {
                        content.CopyTo(fs);
                    }
                    return Task.CompletedTask;
                });
            _volume2.Setup(v => v.ReadAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns((string path, CancellationToken ct) =>
                {
                    if (!_fileSystem.File.Exists(path))
                        throw new FileNotFoundException($"File not found: {path}");
                    return Task.FromResult<Stream>(_fileSystem.File.OpenRead(path));
                });
            _volume2.Setup(v => v.DeleteAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns((string path, CancellationToken ct) =>
                {
                    if (_fileSystem.File.Exists(path))
                        _fileSystem.File.Delete(path);
                    return Task.CompletedTask;
                });

            // Volumes are mounted in InitializeAsync to use AddVolumeAsync without blocking.

            // Setup tenant
            _tenant = new Mock<ITenantContext>();
            _tenant.Setup(t => t.TenantId).Returns("tenant-001");
            _tenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
        }

        // IAsyncLifetime — mount volumes once without blocking the constructor.
        // Pass zero delays so mock volumes are mounted instantly (no Thread.Sleep).
        public async ValueTask InitializeAsync()
        {
            await _storagePool.AddVolumeAsync(_volume1.Object, initialDelayMs: 0, healthCheckDelayMs: 0);
            await _storagePool.AddVolumeAsync(_volume2.Object, initialDelayMs: 0, healthCheckDelayMs: 0);
        }

        [Fact]
        public void Constructor_WithoutJournal_RequiresExplicitLegacyAllowance()
        {
            var ex = Assert.Throws<InvalidOperationException>(() =>
                new StoragePool(
                    _metadataRepository,
                    _tenantQuotaManager.Object,
                    _directoryQuotaManager.Object,
                    _tenantManager.Object,
                    _fileScheduler.Object,
                    _logger.Object));

            Assert.Contains("legacy non-journal mode", ex.Message);
        }

        public async ValueTask DisposeAsync()
        {
            // Dispose repositories to release SQLite connections
            _metadataRepository?.Dispose();
            _quotaRepository?.Dispose();

            // Clear SQLite connection pool to release file handles
            SqliteConnection.ClearAllPools();

            // Cleanup temporary test directories
            // Delete volume paths first (actual data), then metadata and quota paths
            CleanupTestDirectory(_volume1Path);
            CleanupTestDirectory(_volume2Path);
            CleanupTestDirectory(_metadataPath);
            CleanupTestDirectory(_quotaPath);
            await Task.CompletedTask;
        }

        private void CleanupTestDirectory(string path)
        {
            try
            {
                if (_fileSystem.Directory.Exists(path))
                {
                    _fileSystem.Directory.Delete(path, recursive: true);
                }
            }
            catch (Exception ex)
            {
                // Log cleanup failures for debugging, but don't fail the test
                // Cleanup failures are typically due to file handles still being open
                // or concurrent test execution accessing the same directory
                System.Diagnostics.Debug.WriteLine($"Failed to cleanup test directory {path}: {ex.Message}");
            }
        }

        private static FileProcessingLease CreateLease(string tenantId, string fileKey, DateTime processingStartTimeUtc)
        {
            return new FileProcessingLease
            {
                TenantId = tenantId,
                FileKey = fileKey,
                ProcessingStartTimeUtc = processingStartTimeUtc
            };
        }

        private static bool IsLowerHexString(string value, int expectedLength)
        {
            if (string.IsNullOrEmpty(value) || value.Length != expectedLength)
                return false;

            foreach (var ch in value)
            {
                var isLowerHex = (ch >= '0' && ch <= '9')
                    || (ch >= 'a' && ch <= 'f');
                if (!isLowerHex)
                    return false;
            }

            return true;
        }

        [Fact]
        public async Task WriteFileAsync_CreatesFileSuccessfully()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));

            // Act
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);

            // Assert
            Assert.False(string.IsNullOrEmpty(fileKey));
            Assert.True(IsLowerHexString(fileKey, 32));

            // Verify file was written
            var location = await _storagePool.GetFileLocationAsync(_tenant.Object, fileKey, default);
            Assert.NotNull(location);
            Assert.Equal(fileKey, location.FileKey);
            Assert.Equal("tenant-001", location.TenantId);
        }

        [Fact]
        public async Task WriteFileIdempotentlyAsync_WhenOperationIdRepeats_ReturnsOriginalFileKey()
        {
            using var firstContent = new MemoryStream(Encoding.UTF8.GetBytes("idempotent content"));
            using var secondContent = new MemoryStream(Encoding.UTF8.GetBytes("idempotent content"));

            var firstFileKey = await _storagePool.WriteFileIdempotentlyAsync(
                _tenant.Object,
                firstContent,
                "capture.dcm",
                "watcher-operation-001",
                CancellationToken.None);
            var secondFileKey = await _storagePool.WriteFileIdempotentlyAsync(
                _tenant.Object,
                secondContent,
                "capture.dcm",
                "watcher-operation-001",
                CancellationToken.None);

            Assert.Equal(firstFileKey, secondFileKey);
            _tenantQuotaManager.Verify(
                manager => manager.IncrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            _queueEventJournal.Verify(
                journal => journal.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()),
                Times.Once);
            var physicalWriteCount = _volume1.Invocations.Count(invocation => invocation.Method.Name == nameof(IStorageVolume.WriteAsync))
                + _volume2.Invocations.Count(invocation => invocation.Method.Name == nameof(IStorageVolume.WriteAsync));
            Assert.Equal(1, physicalWriteCount);
        }

        [Fact]
        public async Task WriteFileIdempotentlyAsync_WhenOperationIdIsConcurrent_WritesOnce()
        {
            using var firstContent = new MemoryStream(Encoding.UTF8.GetBytes("concurrent idempotent content"));
            using var secondContent = new MemoryStream(Encoding.UTF8.GetBytes("concurrent idempotent content"));

            var writes = new[]
            {
                _storagePool.WriteFileIdempotentlyAsync(
                    _tenant.Object,
                    firstContent,
                    "capture.dcm",
                    "watcher-operation-concurrent",
                    CancellationToken.None),
                _storagePool.WriteFileIdempotentlyAsync(
                    _tenant.Object,
                    secondContent,
                    "capture.dcm",
                    "watcher-operation-concurrent",
                    CancellationToken.None)
            };

            var fileKeys = await Task.WhenAll(writes);

            Assert.Equal(fileKeys[0], fileKeys[1]);
            _tenantQuotaManager.Verify(
                manager => manager.IncrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            _queueEventJournal.Verify(
                journal => journal.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()),
                Times.Once);
            var physicalWriteCount = _volume1.Invocations.Count(invocation => invocation.Method.Name == nameof(IStorageVolume.WriteAsync))
                + _volume2.Invocations.Count(invocation => invocation.Method.Name == nameof(IStorageVolume.WriteAsync));
            Assert.Equal(1, physicalWriteCount);
        }

        [Fact]
        public async Task WriteFileIdempotentlyAsync_WhenOperationWasProjected_ReturnsProjectedFileKey()
        {
            const string existingFileKey = "projected-idempotent-file";
            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = existingFileKey,
                TenantId = "tenant-001",
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(_volume1Path, "tenant-001", "projected.dcm"),
                DirectoryPath = "/",
                FileSize = 18,
                CreatedAt = DateTime.UtcNow,
                Status = FileProcessingStatus.Pending,
                OriginalFileName = "projected.dcm",
                FileExtension = ".dcm",
                Metadata = new Dictionary<string, string>
                {
                    ["locus.import_operation_id"] = "watcher-operation-projected"
                }
            }, CancellationToken.None);
            using var content = new MemoryStream(Encoding.UTF8.GetBytes("idempotent content"));

            var fileKey = await _storagePool.WriteFileIdempotentlyAsync(
                _tenant.Object,
                content,
                "projected.dcm",
                "watcher-operation-projected",
                CancellationToken.None);

            Assert.Equal(existingFileKey, fileKey);
            _tenantQuotaManager.Verify(
                manager => manager.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
            _queueEventJournal.Verify(
                journal => journal.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()),
                Times.Never);
            var physicalWriteCount = _volume1.Invocations.Count(invocation => invocation.Method.Name == nameof(IStorageVolume.WriteAsync))
                + _volume2.Invocations.Count(invocation => invocation.Method.Name == nameof(IStorageVolume.WriteAsync));
            Assert.Equal(0, physicalWriteCount);
        }

        [Fact]
        public async Task WriteFileAsync_ReusesShardPrefixWithinSmallSequentialBurst()
        {
            var fileKeys = new List<string>();

            for (var i = 0; i < 8; i++)
            {
                using var content = new MemoryStream(Encoding.UTF8.GetBytes("burst-" + i));
                var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);
                fileKeys.Add(fileKey);
            }

            Assert.Equal(fileKeys.Count, fileKeys.Distinct(StringComparer.Ordinal).Count());
            Assert.All(fileKeys, fileKey => Assert.True(IsLowerHexString(fileKey, 32)));
            Assert.Single(fileKeys.Select(fileKey => fileKey.Substring(0, 4)).Distinct(StringComparer.Ordinal));
        }

        [Fact]
        public async Task WriteFileAsync_AppendsAcceptedQueueEvent()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));

            // Act
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, "image.dcm", default);

            // Assert
            _queueEventJournal.Verify(
                m => m.AppendAsync(
                    It.Is<QueueEventRecord>(record =>
                        record.EventType == QueueEventType.Accepted
                        && record.TenantId == "tenant-001"
                        && record.FileKey == fileKey
                        && record.Status == FileProcessingStatus.Pending
                        && record.OriginalFileName == "image.dcm"
                        && record.FileExtension == ".dcm"),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task WriteFileAsync_WithJournal_RecordsAcceptanceDurationMetric()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("metric-journal"));
            _queueEventJournal
                .Setup(m => m.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()))
                .Returns(async (QueueEventRecord _, CancellationToken ct) => await Task.Delay(2, ct));

            using (var metrics = new StoragePoolMetricCapture())
            {
                await _storagePool.WriteFileAsync(_tenant.Object, content, "metric-journal.dcm", CancellationToken.None);

                Assert.Equal(1, metrics.GetMeasurementCount("locus.storage_pool.write.acceptance.duration"));
                Assert.Equal(1, metrics.GetMeasurementCount("locus.storage_pool.write.duration"));
            }
        }

        [Fact]
        public async Task StoragePool_WhenStatisticsRecorderProvided_RecordsWriteReadDequeueAndCompletion()
        {
            var statistics = new InMemoryLocusStatisticsRecorder(new LocusStatisticsOptions
            {
                Enabled = true,
                WindowSize = TimeSpan.FromMinutes(1),
                Retention = TimeSpan.FromMinutes(5),
                Dimensions = new LocusStatisticsDimensionOptions
                {
                    TenantId = true,
                    VolumeId = true
                }
            });
            var storagePool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                queueEventJournal: _queueEventJournal.Object,
                statisticsRecorder: statistics);
            await storagePool.AddVolumeAsync(_volume1.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

            var content = new MemoryStream(Encoding.UTF8.GetBytes("statistics payload"));
            var fileKey = await storagePool.WriteFileAsync(_tenant.Object, content, "statistics.dcm", CancellationToken.None);

            using (await storagePool.ReadFileAsync(_tenant.Object, fileKey, CancellationToken.None))
            {
            }

            var processingStart = DateTime.UtcNow;
            var processingLocation = new FileLocation
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(_volume1Path, "tenant-001", fileKey + ".dcm"),
                DirectoryPath = "/",
                FileSize = content.Length,
                CreatedAt = DateTime.UtcNow,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = processingStart
            };
            var projectionStore = new MetadataRepositoryQueueProjectionStore(_metadataRepository);
            _fileScheduler
                .Setup(s => s.GetNextFileForProcessingAsync(_tenant.Object, It.IsAny<CancellationToken>()))
                .ReturnsAsync(processingLocation);
            await projectionStore.UpsertProjectedFileAsync(new FileMetadata
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                VolumeId = "vol-001",
                PhysicalPath = processingLocation.PhysicalPath,
                DirectoryPath = "/",
                FileSize = content.Length,
                CreatedAt = DateTime.UtcNow,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = processingStart
            }, CancellationToken.None);
            _fileScheduler
                .Setup(s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()))
                .Returns(async (FileProcessingLease lease, CancellationToken ct) =>
                {
                    await projectionStore.UpsertProjectedFileAsync(new FileMetadata
                    {
                        FileKey = lease.FileKey,
                        TenantId = lease.TenantId,
                        VolumeId = "vol-001",
                        PhysicalPath = processingLocation.PhysicalPath,
                        DirectoryPath = "/",
                        FileSize = content.Length,
                        CreatedAt = DateTime.UtcNow,
                        Status = FileProcessingStatus.Completed,
                        ProcessingStartTime = lease.ProcessingStartTimeUtc,
                        CompletedAt = DateTime.UtcNow
                    }, ct);
                });

            var dequeued = await storagePool.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);
            Assert.NotNull(dequeued);
            await storagePool.MarkAsCompletedAsync(
                CreateLease("tenant-001", fileKey, processingStart),
                CancellationToken.None);

            var snapshot = statistics.GetSnapshot(new LocusStatisticsQuery
            {
                From = DateTimeOffset.UtcNow.AddMinutes(-5),
                To = DateTimeOffset.UtcNow.AddMinutes(5),
                TenantId = "tenant-001",
                VolumeId = "vol-001"
            });

            Assert.Equal(1, snapshot.WriteFileCount);
            Assert.Equal(content.Length, snapshot.WriteBytes);
            Assert.Equal(1, snapshot.ReadFileCount);
            Assert.Equal(1, snapshot.DequeuedFileCount);
            Assert.Equal(1, snapshot.CompletedFileCount);
        }

        [Fact]
        public async Task WriteFileAsync_WithoutJournal_RecordsAcceptanceDurationMetric()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>();
            var tenantQuotaProjectionManager = tenantQuotaManager.As<ITenantQuotaProjectionManager>();
            tenantQuotaManager.Setup(m => m.CanAddFileAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);
            tenantQuotaManager.Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            tenantQuotaManager.Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            tenantQuotaProjectionManager
                .Setup(m => m.ApplyAcceptedProjectionAsync("tenant-001", It.IsAny<CancellationToken>()))
                .Returns(async (string _, CancellationToken ct) =>
                {
                    await Task.Delay(2, ct);
                    return true;
                });
            tenantQuotaProjectionManager
                .Setup(m => m.RollbackAcceptedProjectionAsync("tenant-001", It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            var directoryQuotaProjectionManager = directoryQuotaManager.As<IDirectoryQuotaProjectionManager>();
            directoryQuotaManager.Setup(m => m.CanAddFileAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);
            directoryQuotaManager.Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryQuotaManager.Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryQuotaProjectionManager
                .Setup(m => m.ApplyAcceptedProjectionAsync("tenant-001", "/", It.IsAny<CancellationToken>()))
                .Returns(async (string _, string __, CancellationToken ct) =>
                {
                    await Task.Delay(2, ct);
                    return true;
                });
            directoryQuotaProjectionManager
                .Setup(m => m.RollbackAcceptedProjectionAsync("tenant-001", "/", It.IsAny<bool>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var fallbackStoragePool = new StoragePool(
                _metadataRepository,
                tenantQuotaManager.Object,
                directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                allowLegacyNonJournalMode: true);
            await fallbackStoragePool.AddVolumeAsync(_volume1.Object, initialDelayMs: 0, healthCheckDelayMs: 0, ct: CancellationToken.None);

            var content = new MemoryStream(Encoding.UTF8.GetBytes("metric-fallback"));

            using (var metrics = new StoragePoolMetricCapture())
            {
                await fallbackStoragePool.WriteFileAsync(_tenant.Object, content, "metric-fallback.dcm", CancellationToken.None);

                Assert.Equal(1, metrics.GetMeasurementCount("locus.storage_pool.write.acceptance.duration"));
                Assert.Equal(1, metrics.GetMeasurementCount("locus.storage_pool.write.duration"));
            }

            tenantQuotaProjectionManager.Verify(
                m => m.ApplyAcceptedProjectionAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            directoryQuotaProjectionManager.Verify(
                m => m.ApplyAcceptedProjectionAsync("tenant-001", "/", It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task WriteFileAsync_WithLogicalDirectory_PersistsLogicalDirectoryIntoMetadataAndJournal()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("logical-dir"));

            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, "scan.dcm", "/incoming/studies", default);

            var location = await _storagePool.GetFileLocationAsync(_tenant.Object, fileKey, default);

            Assert.NotNull(location);
            Assert.Equal("/incoming/studies", location!.DirectoryPath);

            _queueEventJournal.Verify(
                m => m.AppendAsync(
                    It.Is<QueueEventRecord>(record =>
                        record.EventType == QueueEventType.Accepted
                        && record.FileKey == fileKey
                        && record.DirectoryPath == "/incoming/studies"),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task WriteFileAsync_WithRelativeSegments_NormalizesLogicalDirectoryBeforeQuotaAndJournal()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("logical-dir-normalized"));

            var fileKey = await _storagePool.WriteFileAsync(
                _tenant.Object,
                content,
                "scan.dcm",
                "/incoming/../studies/./ct",
                default);

            var location = await _storagePool.GetFileLocationAsync(_tenant.Object, fileKey, default);

            Assert.NotNull(location);
            Assert.Equal("/studies/ct", location!.DirectoryPath);

            _directoryQuotaManager.Verify(
                manager => manager.IncrementFileCountAsync(
                    "tenant-001",
                    "/studies/ct",
                    It.IsAny<CancellationToken>()),
                Times.Once);

            _queueEventJournal.Verify(
                journal => journal.AppendAsync(
                    It.Is<QueueEventRecord>(record =>
                        record.EventType == QueueEventType.Accepted
                        && record.FileKey == fileKey
                        && record.DirectoryPath == "/studies/ct"),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task WriteFileAsync_WithoutLogicalDirectory_UsesRootDirectory()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("root-dir"));

            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, "scan.dcm", default);

            var location = await _storagePool.GetFileLocationAsync(_tenant.Object, fileKey, default);

            Assert.NotNull(location);
            Assert.Equal("/", location!.DirectoryPath);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_AppendsProcessingStartedQueueEvent()
        {
            var processingStartTime = DateTime.UtcNow;
            _fileScheduler
                .Setup(s => s.GetNextFileForProcessingAsync(_tenant.Object, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new FileLocation
                {
                    FileKey = "processing-001",
                    TenantId = "tenant-001",
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(_volume1Path, "tenant-001", "processing-001.dcm"),
                    DirectoryPath = "/incoming",
                    FileSize = 128,
                    CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                    Status = FileProcessingStatus.Processing,
                    RetryCount = 0,
                    ProcessingStartTime = processingStartTime
                });

            _queueEventJournal.Invocations.Clear();

            var location = await _storagePool.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            Assert.NotNull(location);
            Assert.NotNull(location!.Lease);
            Assert.Equal("tenant-001", location.Lease!.TenantId);
            Assert.Equal("processing-001", location.Lease.FileKey);
            Assert.Equal(processingStartTime, location.Lease.ProcessingStartTimeUtc);
            _queueEventJournal.Verify(
                m => m.AppendAsync(
                    It.Is<QueueEventRecord>(record =>
                        record.EventType == QueueEventType.ProcessingStarted
                        && record.TenantId == "tenant-001"
                        && record.FileKey == "processing-001"
                        && record.Status == FileProcessingStatus.Processing
                        && record.ProcessingStartTimeUtc == processingStartTime),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task WriteFileAsync_ThrowsWhenTenantDisabled()
        {
            // Arrange
            // Setup GetTenantAsync to return a disabled tenant
            var disabledTenantContext = new Mock<ITenantContext>();
            disabledTenantContext.Setup(t => t.TenantId).Returns("tenant-001");
            disabledTenantContext.Setup(t => t.Status).Returns(TenantStatus.Disabled);

            _tenantManager.Setup(m => m.GetTenantAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(disabledTenantContext.Object);

            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));

            // Act & Assert
            await Assert.ThrowsAsync<TenantDisabledException>(() =>
                _storagePool.WriteFileAsync(_tenant.Object, content, null, default));
        }

        [Fact]
        public async Task WriteFileAsync_ThrowsWhenTenantQuotaExceeded()
        {
            // Arrange
            _tenantQuotaManager.Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new TenantQuotaExceededException("tenant-001", 10, 10));

            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));

            // Act & Assert
            await Assert.ThrowsAsync<TenantQuotaExceededException>(() =>
                _storagePool.WriteFileAsync(_tenant.Object, content, null, default));
        }

        [Fact]
        public async Task ReadFileAsync_ReadsFileSuccessfully()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);

            // Act
            using var readStream = await _storagePool.ReadFileAsync(_tenant.Object, fileKey, default);
            using var reader = new StreamReader(readStream);
            var readContent = await reader.ReadToEndAsync();

            // Assert
            Assert.Equal("test content", readContent);
        }

        [Fact]
        public async Task ReadFileAsync_ThrowsWhenFileNotFound()
        {
            // Act & Assert
            await Assert.ThrowsAsync<FileNotFoundException>(() =>
                _storagePool.ReadFileAsync(_tenant.Object, "nonexistent-key", default));
        }

        [Fact]
        public async Task ReadFileAsync_CorrectsMetadataPathCasingWhenCanonicalPathExists()
        {
            var actualPath = Path.Combine(_volume1Path, "tenant-001", "CaseRead.dat");
            var mismatchedCasePath = Path.Combine(_volume1Path, "tenant-001", "caseread.dat");
            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(actualPath)!);
            _fileSystem.File.WriteAllText(actualPath, "case read content");

            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "CaseRead",
                TenantId = "tenant-001",
                VolumeId = "vol-001",
                PhysicalPath = mismatchedCasePath,
                DirectoryPath = "/",
                FileExtension = ".dat",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            using var readStream = await _storagePool.ReadFileAsync(_tenant.Object, "CaseRead", CancellationToken.None);
            using var reader = new StreamReader(readStream);
            var content = await reader.ReadToEndAsync();

            var updated = await _metadataRepository.GetAsync("tenant-001", "CaseRead", CancellationToken.None);
            Assert.NotNull(updated);
            Assert.Equal("case read content", content);

            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                Assert.Equal(mismatchedCasePath, updated!.PhysicalPath);
            else
                Assert.Equal(actualPath, updated!.PhysicalPath);
        }

        [Fact]
        public async Task ReadFileAsync_ThrowsWhenTenantDisabled()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);

            // Setup GetTenantAsync to return a disabled tenant
            var disabledTenantContext = new Mock<ITenantContext>();
            disabledTenantContext.Setup(t => t.TenantId).Returns("tenant-001");
            disabledTenantContext.Setup(t => t.Status).Returns(TenantStatus.Disabled);

            _tenantManager.Setup(m => m.GetTenantAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(disabledTenantContext.Object);

            // Act & Assert
            await Assert.ThrowsAsync<TenantDisabledException>(() =>
                _storagePool.ReadFileAsync(_tenant.Object, fileKey, default));
        }

        [Fact]
        public async Task ReadFileAsync_ThrowsWhenAccessingOtherTenantFile()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);

            var otherTenant = new Mock<ITenantContext>();
            otherTenant.Setup(t => t.TenantId).Returns("tenant-002");
            otherTenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);

            // Act & Assert
            // File doesn't exist from other tenant's perspective (tenant isolation)
            await Assert.ThrowsAsync<FileNotFoundException>(() =>
                _storagePool.ReadFileAsync(otherTenant.Object, fileKey, default));
        }

        // Note: DeleteFileAsync is now internal and should be accessed via MarkAsCompletedAsync
        // These tests have been removed as DeleteFileAsync is no longer part of the public API

        [Fact]
        public async Task GetFileLocationAsync_ReturnsCorrectLocation()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);

            // Act
            var location = await _storagePool.GetFileLocationAsync(_tenant.Object, fileKey, default);

            // Assert
            Assert.NotNull(location);
            Assert.Equal(fileKey, location.FileKey);
            Assert.Equal("tenant-001", location.TenantId);
            Assert.Equal(FileProcessingStatus.Pending, location.Status);
            Assert.False(string.IsNullOrEmpty(location.DirectoryPath));
        }

        [Fact]
        public async Task GetFileLocationAsync_ReturnsNullForNonexistentFile()
        {
            // Act
            var location = await _storagePool.GetFileLocationAsync(_tenant.Object, "nonexistent-key", default);

            // Assert
            Assert.Null(location);
        }

        [Fact]
        public async Task GetFileLocationAsync_ReturnsNullForOtherTenantFile()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);

            var otherTenant = new Mock<ITenantContext>();
            otherTenant.Setup(t => t.TenantId).Returns("tenant-002");

            // Act
            var location = await _storagePool.GetFileLocationAsync(otherTenant.Object, fileKey, default);

            // Assert
            Assert.Null(location);
        }

        [Fact]
        public async Task GetFileLocationAsync_UsesProjectionStoreWhenProvided()
        {
            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);
            projectionStore
                .Setup(store => store.GetProjectedFileAsync("tenant-001", "projection-location", It.IsAny<CancellationToken>()))
                .ReturnsAsync(new FileMetadata
                {
                    FileKey = "projection-location",
                    TenantId = "tenant-001",
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(_volume1Path, "tenant-001", "projection-location.dcm"),
                    DirectoryPath = "/projection",
                    FileSize = 64,
                    CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                    Status = FileProcessingStatus.Pending
                });

            var storagePool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                projectionStore: projectionStore.Object,
                allowLegacyNonJournalMode: true);
            await storagePool.AddVolumeAsync(_volume1.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

            var location = await storagePool.GetFileLocationAsync(_tenant.Object, "projection-location", CancellationToken.None);

            Assert.NotNull(location);
            Assert.Equal("/projection", location!.DirectoryPath);
            projectionStore.VerifyAll();
        }

        [Fact]
        public async Task WriteFileAsync_UsesProjectionWriteStoreWhenProvided()
        {
            var captured = default(FileMetadata);
            var projectionWriteStore = new Mock<IQueueProjectionWriteStore>(MockBehavior.Strict);
            projectionWriteStore
                .Setup(store => store.QueueProjectedFileAsync(It.IsAny<FileMetadata>(), It.IsAny<CancellationToken>()))
                .Callback<FileMetadata, CancellationToken>((metadata, _) => captured = metadata)
                .Returns(Task.CompletedTask);

            var storagePool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                queueEventJournal: _queueEventJournal.Object,
                projectionWriteStore: projectionWriteStore.Object);

            await storagePool.AddVolumeAsync(_volume1.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

            var content = new MemoryStream(Encoding.UTF8.GetBytes("write-store"));

            var fileKey = await storagePool.WriteFileAsync(_tenant.Object, content, "write-store.dcm", CancellationToken.None);

            Assert.NotNull(captured);
            Assert.Equal(fileKey, captured!.FileKey);
            Assert.Equal("tenant-001", captured.TenantId);
            Assert.Equal("/", captured.DirectoryPath);
            Assert.Equal(FileProcessingStatus.Pending, captured.Status);

            projectionWriteStore.Verify(
                store => store.QueueProjectedFileAsync(
                    It.Is<FileMetadata>(metadata =>
                        metadata.FileKey == fileKey
                        && metadata.TenantId == "tenant-001"
                        && metadata.DirectoryPath == "/"),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task GetFileLocationAsync_ThrowsWhenTenantDisabled()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);

            var disabledTenantContext = new Mock<ITenantContext>();
            disabledTenantContext.Setup(t => t.TenantId).Returns("tenant-001");
            disabledTenantContext.Setup(t => t.Status).Returns(TenantStatus.Disabled);

            _tenantManager.Setup(m => m.GetTenantAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(disabledTenantContext.Object);

            await Assert.ThrowsAsync<TenantDisabledException>(() =>
                _storagePool.GetFileLocationAsync(_tenant.Object, fileKey, default));
        }

        [Fact]
        public async Task GetTotalCapacityAsync_ReturnsSumOfAllVolumes()
        {
            // Act
            var totalCapacity = await _storagePool.GetTotalCapacityAsync(default);

            // Assert
            Assert.Equal(2000000000L, totalCapacity); // 1GB + 1GB
        }

        [Fact]
        public async Task GetAvailableSpaceAsync_ReturnsSumOfAllVolumes()
        {
            // Act
            var availableSpace = await _storagePool.GetAvailableSpaceAsync(default);

            // Assert
            Assert.Equal(1100000000L, availableSpace); // 500MB + 600MB
        }

        [Fact]
        public async Task CapacityQueries_ReuseCachedSnapshotWithinRefreshWindow()
        {
            _volume1.Invocations.Clear();
            _volume2.Invocations.Clear();

            var total1 = await _storagePool.GetTotalCapacityAsync(default);
            var total2 = await _storagePool.GetTotalCapacityAsync(default);
            var available1 = await _storagePool.GetAvailableSpaceAsync(default);
            var available2 = await _storagePool.GetAvailableSpaceAsync(default);

            Assert.Equal(2000000000L, total1);
            Assert.Equal(total1, total2);
            Assert.Equal(1100000000L, available1);
            Assert.Equal(available1, available2);

            _volume1.VerifyGet(v => v.IsHealthy, Times.AtMost(1));
            _volume2.VerifyGet(v => v.IsHealthy, Times.AtMost(1));
        }

        [Fact]
        public async Task WriteFileAsync_DistributesFilesAcrossVolumes()
        {
            // This test verifies that files are written to volumes
            // The volume selection algorithm chooses the volume with most available space

            // Arrange
            var content1 = new MemoryStream(Encoding.UTF8.GetBytes("content 1"));
            var content2 = new MemoryStream(Encoding.UTF8.GetBytes("content 2"));

            // Act
            var fileKey1 = await _storagePool.WriteFileAsync(_tenant.Object, content1, null, default);
            var fileKey2 = await _storagePool.WriteFileAsync(_tenant.Object, content2, null, default);

            // Assert
            var location1 = await _storagePool.GetFileLocationAsync(_tenant.Object, fileKey1, default);
            var location2 = await _storagePool.GetFileLocationAsync(_tenant.Object, fileKey2, default);

            Assert.NotNull(location1);
            Assert.NotNull(location2);
            // Both should be written to a volume (in mock file system, all volumes have same space)
            Assert.Contains(location1.VolumeId, new[] { "vol-001", "vol-002" });
            Assert.Contains(location2.VolumeId, new[] { "vol-001", "vol-002" });
        }

        [Fact]
        public async Task WriteFileAsync_RollbacksQuotaOnFailure()
        {
            // Arrange
            // Use null stream to trigger ArgumentNullException
            Stream invalidContent = null!;

            // Act & Assert
            await Assert.ThrowsAsync<ArgumentNullException>(() =>
                _storagePool.WriteFileAsync(_tenant.Object, invalidContent, null, default));

            // Verify quota was not incremented (mock should not have been called)
            _tenantQuotaManager.Verify(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        }

        [Fact]
        public async Task WriteFileAsync_RollsBackTenantQuota_WhenDirectoryQuotaRejected()
        {
            _directoryQuotaManager
                .Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new DirectoryQuotaExceededException("/a", 1, 1));

            var content = new MemoryStream(Encoding.UTF8.GetBytes("quota-fail"));

            await Assert.ThrowsAsync<DirectoryQuotaExceededException>(() =>
                _storagePool.WriteFileAsync(_tenant.Object, content, null, default));

            _tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            _directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task WriteFileAsync_RollsBackBothQuotas_WhenPhysicalWriteFails()
        {
            _volume1
                .Setup(v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new IOException("primary disk full"));
            _volume2
                .Setup(v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new IOException("secondary disk full"));

            var content = new MemoryStream(Encoding.UTF8.GetBytes("write-fail"));

            await Assert.ThrowsAsync<IOException>(() =>
                _storagePool.WriteFileAsync(_tenant.Object, content, null, default));

            _tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            _directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task WriteFileAsync_CleansUpResidualFileWhenWriteThrowsAfterCreatingTarget()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>();
            tenantQuotaManager.Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            tenantQuotaManager.Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            directoryQuotaManager.Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryQuotaManager.Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var fileScheduler = new Mock<IFileScheduler>();
            var storagePool = new StoragePool(
                _metadataRepository,
                tenantQuotaManager.Object,
                directoryQuotaManager.Object,
                _tenantManager.Object,
                fileScheduler.Object,
                _logger.Object,
                allowLegacyNonJournalMode: true);

            var residualPath = Path.Combine(_volume1Path, "tenant-001", "partial.bin");
            var failingVolume = new Mock<IStorageVolume>();
            failingVolume.Setup(v => v.VolumeId).Returns("vol-partial");
            failingVolume.Setup(v => v.MountPath).Returns(_volume1Path);
            failingVolume.Setup(v => v.TotalCapacity).Returns(1_000_000L);
            failingVolume.Setup(v => v.AvailableSpace).Returns(500_000L);
            failingVolume.Setup(v => v.IsHealthy).Returns(true);
            failingVolume.Setup(v => v.BuildPhysicalPath(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<string?>()))
                .Returns(residualPath);
            failingVolume.Setup(v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()))
                .Returns((string path, Stream content, CancellationToken _) =>
                {
                    var directory = Path.GetDirectoryName(path);
                    if (!string.IsNullOrEmpty(directory) && !_fileSystem.Directory.Exists(directory))
                        _fileSystem.Directory.CreateDirectory(directory);

                    using (var stream = _fileSystem.File.Create(path))
                    {
                        var buffer = new byte[4];
                        var bytesRead = content.Read(buffer, 0, buffer.Length);
                        if (bytesRead > 0)
                            stream.Write(buffer, 0, bytesRead);
                    }

                    throw new IOException("partial write");
                });
            failingVolume.Setup(v => v.DeleteAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns((string path, CancellationToken _) =>
                {
                    if (_fileSystem.File.Exists(path))
                        _fileSystem.File.Delete(path);

                    return Task.CompletedTask;
                });

            await storagePool.AddVolumeAsync(failingVolume.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

            using var content = new NonSeekableReadStream(Encoding.UTF8.GetBytes("partial-write-content"));

            await Assert.ThrowsAsync<IOException>(() =>
                storagePool.WriteFileAsync(_tenant.Object, content, "partial.bin", CancellationToken.None));

            Assert.False(_fileSystem.File.Exists(residualPath));
            tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task WriteFileAsync_SeekableStreamRetriesAnotherHealthyVolumeAfterWriteFailure()
        {
            _volume2
                .Setup(v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new IOException("disk full"));

            var content = new MemoryStream(Encoding.UTF8.GetBytes("retry-write"));

            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, "retry.dcm", default);
            var location = await _storagePool.GetFileLocationAsync(_tenant.Object, fileKey, default);

            Assert.NotNull(location);
            Assert.Equal("vol-001", location!.VolumeId);
            Assert.Contains(_volume1Path, location.PhysicalPath, StringComparison.OrdinalIgnoreCase);
            Assert.True(_fileSystem.File.Exists(location.PhysicalPath));
            _tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
            _directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task WriteFileAsync_ThrowsBeforeWriteWhenNoHealthyVolumeCanFitSeekableStream()
        {
            _volume1.SetupGet(v => v.AvailableSpace).Returns(4);
            _volume2.SetupGet(v => v.AvailableSpace).Returns(5);

            var content = new MemoryStream(Encoding.UTF8.GetBytes("too-big"));

            await Assert.ThrowsAsync<InsufficientStorageException>(() =>
                _storagePool.WriteFileAsync(_tenant.Object, content, "too-big.bin", default));

            _volume1.Verify(
                v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()),
                Times.Never);
            _volume2.Verify(
                v => v.WriteAsync(It.IsAny<string>(), It.IsAny<Stream>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task AddVolumeAsync_ForceRefreshesCachedHealthProbeDuringMountRetries()
        {
            var storagePool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                allowLegacyNonJournalMode: true);
            var volume = new RefreshingHealthTestVolume("vol-refresh", _volume1Path);

            await storagePool.AddVolumeAsync(volume, initialDelayMs: 0, healthCheckDelayMs: 0, ct: CancellationToken.None);

            Assert.True(volume.FreshProbeCount >= 3);
        }

        [Fact]
        public async Task WriteFileAsync_PreservesFileExtension()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("PDF content"));

            // Act
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, "invoice.pdf", default);

            // Assert
            Assert.False(string.IsNullOrEmpty(fileKey));

            // Verify file metadata contains original file name and extension
            var location = await _storagePool.GetFileLocationAsync(_tenant.Object, fileKey, default);
            Assert.NotNull(location);

            // Physical path should contain the extension
            Assert.EndsWith(".pdf", location.PhysicalPath);

            // Verify file exists on disk with extension
            Assert.True(_fileSystem.File.Exists(location.PhysicalPath));
        }

        [Fact]
        public async Task WriteFileAsync_WithoutFileName_NoExtension()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("content without extension"));

            // Act
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);

            // Assert
            Assert.False(string.IsNullOrEmpty(fileKey));

            // Verify physical path does not have an extension
            var location = await _storagePool.GetFileLocationAsync(_tenant.Object, fileKey, default);
            Assert.NotNull(location);
            Assert.DoesNotContain(".", Path.GetFileName(location.PhysicalPath));
        }

        [Fact]
        public async Task WriteFileAsync_DifferentExtensions_PreservesCorrectly()
        {
            // Arrange & Act
            var pdfContent = new MemoryStream(Encoding.UTF8.GetBytes("PDF"));
            var docxContent = new MemoryStream(Encoding.UTF8.GetBytes("DOCX"));
            var jpgContent = new MemoryStream(Encoding.UTF8.GetBytes("JPG"));

            var pdfKey = await _storagePool.WriteFileAsync(_tenant.Object, pdfContent, "document.pdf", default);
            var docxKey = await _storagePool.WriteFileAsync(_tenant.Object, docxContent, "report.docx", default);
            var jpgKey = await _storagePool.WriteFileAsync(_tenant.Object, jpgContent, "photo.jpg", default);

            // Assert
            var pdfLocation = await _storagePool.GetFileLocationAsync(_tenant.Object, pdfKey, default);
            var docxLocation = await _storagePool.GetFileLocationAsync(_tenant.Object, docxKey, default);
            var jpgLocation = await _storagePool.GetFileLocationAsync(_tenant.Object, jpgKey, default);

            Assert.NotNull(pdfLocation);
            Assert.NotNull(docxLocation);
            Assert.NotNull(jpgLocation);

            Assert.EndsWith(".pdf", pdfLocation.PhysicalPath);
            Assert.EndsWith(".docx", docxLocation.PhysicalPath);
            Assert.EndsWith(".jpg", jpgLocation.PhysicalPath);
        }

        [Fact]
        public async Task WriteFileAsync_NonSeekableStream_PersistsActualFileSize()
        {
            using var nonSeekable = new NonSeekableReadStream(Encoding.UTF8.GetBytes("non-seekable-content"));

            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, nonSeekable, "payload.bin", default);
            var info = await _storagePool.GetFileInfoAsync(_tenant.Object, fileKey, default);

            Assert.NotNull(info);
            Assert.Equal("non-seekable-content".Length, info!.FileSize);
        }

        [Fact]
        public async Task GetFileInfoAsync_ThrowsWhenTenantDisabled()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("test content"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);

            var disabledTenantContext = new Mock<ITenantContext>();
            disabledTenantContext.Setup(t => t.TenantId).Returns("tenant-001");
            disabledTenantContext.Setup(t => t.Status).Returns(TenantStatus.Disabled);

            _tenantManager.Setup(m => m.GetTenantAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(disabledTenantContext.Object);

            await Assert.ThrowsAsync<TenantDisabledException>(() =>
                _storagePool.GetFileInfoAsync(_tenant.Object, fileKey, default));
        }

        [Fact]
        public async Task MarkAsCompletedAsync_ConcurrentDuplicateCalls_LeavesCompletedStateOnce()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("to complete"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);
            var processingStart = DateTime.UtcNow;

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Processing;
            metadata.ProcessingStartTime = processingStart;
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            _fileScheduler
                .Setup(s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()))
                .Returns(async (FileProcessingLease lease, CancellationToken token) =>
                {
                    var current = await _metadataRepository.GetAsync(lease.TenantId, lease.FileKey, token);
                    if (current != null)
                    {
                        current.Status = FileProcessingStatus.Completed;
                        current.ProcessingStartTime = null;
                        current.CompletedAt = DateTime.UtcNow;
                        await _metadataRepository.AddOrUpdateAsync(current, token);
                    }
                });

            var tasks = Enumerable.Range(0, 20)
                .Select(_ => _storagePool.MarkAsCompletedAsync(CreateLease("tenant-001", fileKey, processingStart), CancellationToken.None))
                .ToArray();

            // Act
            await Task.WhenAll(tasks);

            // Assert
            _tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
            _directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);

            var metadataAfterCompletion = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadataAfterCompletion);
            Assert.Equal(FileProcessingStatus.Completed, metadataAfterCompletion!.Status);
            Assert.Null(metadataAfterCompletion.ProcessingStartTime);
            Assert.NotNull(metadataAfterCompletion.CompletedAt);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WithStaleLease_DoesNotDecrementQuotaOrInvokeScheduler()
        {
            // Arrange
            var content = new MemoryStream(Encoding.UTF8.GetBytes("stale lease"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);
            var activeProcessingStart = DateTime.UtcNow;
            var staleProcessingStart = activeProcessingStart.AddMinutes(-1);

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Processing;
            metadata.ProcessingStartTime = activeProcessingStart;
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            // Act
            var exception = await Assert.ThrowsAsync<FileProcessingLeaseMismatchException>(() =>
                _storagePool.MarkAsCompletedAsync(CreateLease("tenant-001", fileKey, staleProcessingStart), CancellationToken.None));

            // Assert
            Assert.Equal(fileKey, exception.FileKey);
            Assert.Equal(staleProcessingStart, exception.ExpectedProcessingStartTimeUtc);
            Assert.Equal(activeProcessingStart, exception.ActualProcessingStartTimeUtc);

            _directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
            _tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
            _fileScheduler.Verify(
                m => m.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()),
                Times.Never);

            var metadataAfterFailure = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadataAfterFailure);
            Assert.Equal(FileProcessingStatus.Processing, metadataAfterFailure!.Status);
            Assert.Equal(activeProcessingStart, metadataAfterFailure.ProcessingStartTime);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenSameLeaseWasAlreadyFailed_CompletesReleasedLease()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("complete after fail"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);
            var processingStart = DateTime.UtcNow;

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Processing;
            metadata.ProcessingStartTime = processingStart;
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            _fileScheduler
                .Setup(s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("released completion should be resolved in StoragePool"));

            _fileScheduler
                .Setup(s => s.MarkAsFailedAsync(
                    It.Is<FileProcessingLease>(lease =>
                        lease.TenantId == "tenant-001"
                        && lease.FileKey == fileKey
                        && lease.ProcessingStartTimeUtc == processingStart),
                    "decode failed",
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    var current = await _metadataRepository.GetAsync("tenant-001", fileKey, CancellationToken.None);
                    Assert.NotNull(current);
                    current!.Status = FileProcessingStatus.Pending;
                    current.ProcessingStartTime = null;
                    current.LastError = "decode failed";
                    current.LastFailedAt = DateTime.UtcNow;
                    current.AvailableForProcessingAt = DateTime.UtcNow.AddSeconds(1);
                    current.Metadata = new Dictionary<string, string>
                    {
                        ["queue.released_lease_start_utc"] = processingStart.ToString("O")
                    };
                    await _metadataRepository.AddOrUpdateAsync(current, CancellationToken.None);
                });

            var lease = CreateLease("tenant-001", fileKey, processingStart);

            await _storagePool.MarkAsFailedAsync(lease, "decode failed", CancellationToken.None);
            await _storagePool.MarkAsCompletedAsync(lease, CancellationToken.None);

            _fileScheduler.Verify(
                s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()),
                Times.Never);

            var metadataAfterRelease = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadataAfterRelease);
            Assert.Equal(FileProcessingStatus.Completed, metadataAfterRelease!.Status);
            Assert.Null(metadataAfterRelease.ProcessingStartTime);
            Assert.NotNull(metadataAfterRelease.CompletedAt);
            Assert.Null(metadataAfterRelease.LastError);
            Assert.Null(metadataAfterRelease.AvailableForProcessingAt);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenSameLeaseWasRecoveredToPending_CompletesReleasedLease()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("complete after timeout recovery"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);
            var processingStart = DateTime.UtcNow;

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Processing;
            metadata.ProcessingStartTime = processingStart;
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var reset = await _metadataRepository.TryResetTimedOutFileAsync(
                "tenant-001",
                fileKey,
                processingStart,
                DateTime.UtcNow,
                CancellationToken.None);
            Assert.True(reset);

            _fileScheduler
                .Setup(s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("released completion should be resolved in StoragePool"));

            await _storagePool.MarkAsCompletedAsync(
                CreateLease("tenant-001", fileKey, processingStart),
                CancellationToken.None);

            _fileScheduler.Verify(
                s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()),
                Times.Never);

            var metadataAfterRelease = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadataAfterRelease);
            Assert.Equal(FileProcessingStatus.Completed, metadataAfterRelease!.Status);
            Assert.Null(metadataAfterRelease.ProcessingStartTime);
            Assert.NotNull(metadataAfterRelease.CompletedAt);
            Assert.Null(metadataAfterRelease.AvailableForProcessingAt);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenReleasedLeaseIsCompletedAndSchedulerHandlesJournal_PersistsCompletionEvents()
        {
            var queueDirectory = Path.Combine(Path.GetTempPath(), $"locus-test-queue-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(queueDirectory);

            var managedScheduler = new Mock<IFileScheduler>();
            managedScheduler
                .As<IQueueEventManagedFileScheduler>()
                .SetupGet(s => s.HandlesQueueJournal)
                .Returns(true);
            managedScheduler
                .Setup(s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("released completion should be resolved in StoragePool"));

            try
            {
                using var journal = new FileQueueEventJournal(
                    _fileSystem,
                    new Mock<ILogger<FileQueueEventJournal>>().Object,
                    new QueueEventJournalOptions
                    {
                        QueueDirectory = queueDirectory,
                        JournalFormat = JournalFormat.BinaryV1
                    });

                var storagePool = new StoragePool(
                    _metadataRepository,
                    _tenantQuotaManager.Object,
                    _directoryQuotaManager.Object,
                    _tenantManager.Object,
                    managedScheduler.Object,
                    _logger.Object,
                    queueEventJournal: journal);
                await storagePool.AddVolumeAsync(_volume1.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

                var content = new MemoryStream(Encoding.UTF8.GetBytes("complete after scheduler-owned journal release"));
                var fileKey = await storagePool.WriteFileAsync(_tenant.Object, content, "released.dcm", CancellationToken.None);
                var processingStart = DateTime.UtcNow.AddMinutes(-1);

                var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
                Assert.NotNull(metadata);
                metadata!.Status = FileProcessingStatus.Pending;
                metadata.ProcessingStartTime = null;
                metadata.LastError = "decode failed";
                metadata.LastFailedAt = DateTime.UtcNow.AddSeconds(-30);
                metadata.AvailableForProcessingAt = DateTime.UtcNow.AddMinutes(1);
                metadata.OriginalFileName = "released.dcm";
                metadata.FileExtension = ".dcm";
                metadata.Metadata = new Dictionary<string, string>
                {
                    ["queue.released_lease_start_utc"] = processingStart.ToString("O")
                };
                await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

                await storagePool.MarkAsCompletedAsync(
                    CreateLease("tenant-001", fileKey, processingStart),
                    CancellationToken.None);

                var batch = await journal.ReadBatchAsync("tenant-001", 0, 10, CancellationToken.None);
                var records = batch.Records.Where(record => record.FileKey == fileKey).ToArray();

                managedScheduler.Verify(
                    s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()),
                    Times.Never);
                Assert.Equal(3, records.Length);
                Assert.Equal(QueueEventType.Accepted, records[0].EventType);
                Assert.Equal(QueueEventType.ProcessingCompleted, records[1].EventType);
                Assert.Equal("tenant-001", records[1].TenantId);
                Assert.Equal(fileKey, records[1].FileKey);
                Assert.Equal(FileProcessingStatus.Completed, records[1].Status);
                Assert.Equal(processingStart, records[1].ProcessingStartTimeUtc);
                Assert.Equal(".dcm", records[1].FileExtension);
                Assert.Equal(QueueEventType.DeleteRequested, records[2].EventType);
                Assert.Equal("tenant-001", records[2].TenantId);
                Assert.Equal(fileKey, records[2].FileKey);
                Assert.Equal(FileProcessingStatus.DeleteRequested, records[2].Status);

                var metadataAfterRelease = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
                Assert.NotNull(metadataAfterRelease);
                Assert.Equal(FileProcessingStatus.Completed, metadataAfterRelease!.Status);
                Assert.Null(metadataAfterRelease.ProcessingStartTime);
                Assert.NotNull(metadataAfterRelease.CompletedAt);
            }
            finally
            {
                CleanupTestDirectory(queueDirectory);
            }
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenRealSchedulerFailedSameLease_PersistsCompletedAfterFailureEvents()
        {
            var queueDirectory = Path.Combine(Path.GetTempPath(), $"locus-test-queue-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(queueDirectory);

            try
            {
                using var journal = new FileQueueEventJournal(
                    _fileSystem,
                    new Mock<ILogger<FileQueueEventJournal>>().Object,
                    new QueueEventJournalOptions
                    {
                        QueueDirectory = queueDirectory,
                        JournalFormat = JournalFormat.BinaryV1
                    });

                var scheduler = new FileScheduler(
                    _metadataRepository,
                    _fileSystem,
                    new Mock<ILogger<FileScheduler>>().Object,
                    queueEventJournal: journal);
                var storagePool = new StoragePool(
                    _metadataRepository,
                    _tenantQuotaManager.Object,
                    _directoryQuotaManager.Object,
                    _tenantManager.Object,
                    scheduler,
                    _logger.Object,
                    queueEventJournal: journal);
                await storagePool.AddVolumeAsync(_volume1.Object, initialDelayMs: 0, healthCheckDelayMs: 0);

                var content = new MemoryStream(Encoding.UTF8.GetBytes("real scheduler same lease"));
                var fileKey = await storagePool.WriteFileAsync(_tenant.Object, content, "same-lease.dcm", CancellationToken.None);
                var location = await storagePool.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

                Assert.NotNull(location);
                Assert.Equal(fileKey, location!.FileKey);
                Assert.NotNull(location.Lease);

                var lease = location.Lease!;
                using (await storagePool.ReadFileAsync(_tenant.Object, fileKey, CancellationToken.None))
                {
                }

                await storagePool.MarkAsFailedAsync(lease, "decode failed", CancellationToken.None);
                await storagePool.MarkAsCompletedAsync(lease, CancellationToken.None);

                var batch = await journal.ReadBatchAsync("tenant-001", 0, 10, CancellationToken.None);
                var records = batch.Records.Where(record => record.FileKey == fileKey).ToArray();

                Assert.Equal(
                    new[]
                    {
                        QueueEventType.Accepted,
                        QueueEventType.ProcessingStarted,
                        QueueEventType.ProcessingFailed,
                        QueueEventType.ProcessingCompleted,
                        QueueEventType.DeleteRequested
                    },
                    records.Select(record => record.EventType).ToArray());
                Assert.Equal(lease.ProcessingStartTimeUtc, records[1].ProcessingStartTimeUtc);
                Assert.Equal(lease.ProcessingStartTimeUtc, records[2].ProcessingStartTimeUtc);
                Assert.Equal(lease.ProcessingStartTimeUtc, records[3].ProcessingStartTimeUtc);
                Assert.Equal(FileProcessingStatus.Pending, records[2].Status);
                Assert.Equal(FileProcessingStatus.Completed, records[3].Status);
                Assert.Equal(FileProcessingStatus.DeleteRequested, records[4].Status);

                var metadataAfterRelease = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
                Assert.NotNull(metadataAfterRelease);
                Assert.Equal(FileProcessingStatus.Completed, metadataAfterRelease!.Status);
                Assert.Null(metadataAfterRelease.ProcessingStartTime);
                Assert.NotNull(metadataAfterRelease.CompletedAt);
                Assert.Null(metadataAfterRelease.LastError);
            }
            finally
            {
                CleanupTestDirectory(queueDirectory);
            }
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenDifferentLeaseWasAlreadyFailed_ThrowsLeaseMismatch()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("stale complete after different fail"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);
            var staleProcessingStart = DateTime.UtcNow.AddMinutes(-2);
            var failedProcessingStart = DateTime.UtcNow.AddMinutes(-1);

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Processing;
            metadata.ProcessingStartTime = failedProcessingStart;
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            _fileScheduler
                .Setup(s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("stale completion should not run"));

            _fileScheduler
                .Setup(s => s.MarkAsFailedAsync(
                    It.Is<FileProcessingLease>(lease =>
                        lease.TenantId == "tenant-001"
                        && lease.FileKey == fileKey
                        && lease.ProcessingStartTimeUtc == failedProcessingStart),
                    "retry failed",
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    var current = await _metadataRepository.GetAsync("tenant-001", fileKey, CancellationToken.None);
                    Assert.NotNull(current);
                    current!.Status = FileProcessingStatus.Pending;
                    current.ProcessingStartTime = null;
                    current.LastError = "retry failed";
                    current.LastFailedAt = DateTime.UtcNow;
                    current.AvailableForProcessingAt = DateTime.UtcNow.AddSeconds(1);
                    await _metadataRepository.AddOrUpdateAsync(current, CancellationToken.None);
                });

            await _storagePool.MarkAsFailedAsync(
                CreateLease("tenant-001", fileKey, failedProcessingStart),
                "retry failed",
                CancellationToken.None);

            var exception = await Assert.ThrowsAsync<FileProcessingLeaseMismatchException>(() =>
                _storagePool.MarkAsCompletedAsync(
                    CreateLease("tenant-001", fileKey, staleProcessingStart),
                    CancellationToken.None));

            Assert.Equal(fileKey, exception.FileKey);
            Assert.Equal(staleProcessingStart, exception.ExpectedProcessingStartTimeUtc);
            Assert.Null(exception.ActualProcessingStartTimeUtc);
            _fileScheduler.Verify(
                s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenSameLeaseIsFailingConcurrently_WaitsAndCompletesReleasedLease()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("concurrent complete after fail"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);
            var processingStart = DateTime.UtcNow;
            var failedReleaseUpdated = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var allowFailedReleaseToReturn = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Processing;
            metadata.ProcessingStartTime = processingStart;
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            _fileScheduler
                .Setup(s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("released completion should be resolved in StoragePool"));

            _fileScheduler
                .Setup(s => s.MarkAsFailedAsync(
                    It.Is<FileProcessingLease>(lease =>
                        lease.TenantId == "tenant-001"
                        && lease.FileKey == fileKey
                        && lease.ProcessingStartTimeUtc == processingStart),
                    "decode failed",
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    var current = await _metadataRepository.GetAsync("tenant-001", fileKey, CancellationToken.None);
                    Assert.NotNull(current);
                    current!.Status = FileProcessingStatus.Pending;
                    current.ProcessingStartTime = null;
                    current.LastError = "decode failed";
                    current.LastFailedAt = DateTime.UtcNow;
                    current.AvailableForProcessingAt = DateTime.UtcNow.AddSeconds(1);
                    current.Metadata = new Dictionary<string, string>
                    {
                        ["queue.released_lease_start_utc"] = processingStart.ToString("O")
                    };
                    await _metadataRepository.AddOrUpdateAsync(current, CancellationToken.None);
                    failedReleaseUpdated.SetResult(true);
                    await allowFailedReleaseToReturn.Task;
                });

            var lease = CreateLease("tenant-001", fileKey, processingStart);
            var failedReleaseTask = _storagePool.MarkAsFailedAsync(lease, "decode failed", CancellationToken.None);

            await failedReleaseUpdated.Task;
            var completedReleaseTask = _storagePool.MarkAsCompletedAsync(lease, CancellationToken.None);

            var firstFinished = await Task.WhenAny(completedReleaseTask, Task.Delay(TimeSpan.FromMilliseconds(100)));
            Assert.NotSame(completedReleaseTask, firstFinished);

            allowFailedReleaseToReturn.SetResult(true);
            await failedReleaseTask;
            await completedReleaseTask;

            _fileScheduler.Verify(
                s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()),
                Times.Never);

            var metadataAfterRelease = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadataAfterRelease);
            Assert.Equal(FileProcessingStatus.Completed, metadataAfterRelease!.Status);
            Assert.Null(metadataAfterRelease.ProcessingStartTime);
            Assert.NotNull(metadataAfterRelease.CompletedAt);
            Assert.Null(metadataAfterRelease.LastError);
            Assert.Null(metadataAfterRelease.AvailableForProcessingAt);
        }

        [Fact]
        public async Task MarkAsFailedAsync_WhenSameLeaseWasAlreadyCompleted_ReturnsIdempotently()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("return after complete"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);
            var processingStart = DateTime.UtcNow;

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Processing;
            metadata.ProcessingStartTime = processingStart;
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            _fileScheduler
                .Setup(s => s.MarkAsCompletedAsync(
                    It.Is<FileProcessingLease>(lease =>
                        lease.TenantId == "tenant-001"
                        && lease.FileKey == fileKey
                        && lease.ProcessingStartTimeUtc == processingStart),
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    var current = await _metadataRepository.GetAsync("tenant-001", fileKey, CancellationToken.None);
                    Assert.NotNull(current);
                    current!.Status = FileProcessingStatus.Completed;
                    current.ProcessingStartTime = null;
                    current.CompletedAt = DateTime.UtcNow;
                    current.Metadata = new Dictionary<string, string>
                    {
                        ["queue.released_lease_start_utc"] = processingStart.ToString("O")
                    };
                    await _metadataRepository.AddOrUpdateAsync(current, CancellationToken.None);
                });

            _fileScheduler
                .Setup(s => s.MarkAsFailedAsync(
                    It.IsAny<FileProcessingLease>(),
                    It.IsAny<string>(),
                    It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("failure should not run after completed release"));

            var lease = CreateLease("tenant-001", fileKey, processingStart);

            await _storagePool.MarkAsCompletedAsync(lease, CancellationToken.None);
            await _storagePool.MarkAsFailedAsync(lease, "return to queue", CancellationToken.None);

            _fileScheduler.Verify(
                s => s.MarkAsFailedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);

            var metadataAfterRelease = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadataAfterRelease);
            Assert.Equal(FileProcessingStatus.Completed, metadataAfterRelease!.Status);
            Assert.Null(metadataAfterRelease.ProcessingStartTime);
            Assert.NotNull(metadataAfterRelease.CompletedAt);
        }

        [Fact]
        public async Task MarkAsFailedAsync_WhenDifferentLeaseWasAlreadyCompleted_ThrowsLeaseMismatch()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("stale return after complete"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);
            var completedProcessingStart = DateTime.UtcNow.AddMinutes(-1);
            var staleProcessingStart = DateTime.UtcNow.AddMinutes(-2);

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Completed;
            metadata.ProcessingStartTime = null;
            metadata.CompletedAt = DateTime.UtcNow;
            metadata.Metadata = new Dictionary<string, string>
            {
                ["queue.released_lease_start_utc"] = completedProcessingStart.ToString("O")
            };
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var exception = await Assert.ThrowsAsync<FileProcessingLeaseMismatchException>(() =>
                _storagePool.MarkAsFailedAsync(
                    CreateLease("tenant-001", fileKey, staleProcessingStart),
                    "return to queue",
                    CancellationToken.None));

            Assert.Equal(fileKey, exception.FileKey);
            Assert.Equal(staleProcessingStart, exception.ExpectedProcessingStartTimeUtc);
            Assert.Equal(FileProcessingStatus.Completed, exception.ActualStatus);
            _fileScheduler.Verify(
                s => s.MarkAsFailedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenFileIsPlainPending_ThrowsLeaseMismatch()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("plain pending"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, null, default);
            var processingStart = DateTime.UtcNow;

            var exception = await Assert.ThrowsAsync<FileProcessingLeaseMismatchException>(() =>
                _storagePool.MarkAsCompletedAsync(CreateLease("tenant-001", fileKey, processingStart), CancellationToken.None));

            Assert.Equal(fileKey, exception.FileKey);
            Assert.Equal(processingStart, exception.ExpectedProcessingStartTimeUtc);
            Assert.Null(exception.ActualProcessingStartTimeUtc);
            _fileScheduler.Verify(
                s => s.MarkAsCompletedAsync(It.IsAny<FileProcessingLease>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenCompletionFails_KeepsQuotaAndMetadata()
        {
            var tenantQuotaManager = new TenantQuotaManager(
                _quotaRepository,
                new Mock<ILogger<TenantQuotaManager>>().Object);
            var directoryQuotaManager = new DirectoryQuotaManager(
                _quotaRepository,
                new Mock<ILogger<DirectoryQuotaManager>>().Object);
            var failingScheduler = new Mock<IFileScheduler>();

            var storagePool = new StoragePool(
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _tenantManager.Object,
                failingScheduler.Object,
                _logger.Object,
                allowLegacyNonJournalMode: true);

            const string tenantId = "tenant-001";
            const string directoryPath = "/compensate";
            const string targetFileKey = "compensate-1";
            var processingStart = DateTime.UtcNow;

            await tenantQuotaManager.SetTenantLimitAsync(tenantId, 2, CancellationToken.None);
            await directoryQuotaManager.SetLimitAsync(tenantId, directoryPath, 2, CancellationToken.None);

            await tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);

            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = targetFileKey,
                TenantId = tenantId,
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(_volume1Path, "compensate-1.dat"),
                DirectoryPath = directoryPath,
                FileSize = 1,
                Status = FileProcessingStatus.Processing,
                CreatedAt = DateTime.UtcNow,
                ProcessingStartTime = processingStart
            }, CancellationToken.None);

            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "compensate-2",
                TenantId = tenantId,
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(_volume1Path, "compensate-2.dat"),
                DirectoryPath = directoryPath,
                FileSize = 1,
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            failingScheduler
                .Setup(s => s.MarkAsCompletedAsync(
                    It.Is<FileProcessingLease>(lease =>
                        lease.TenantId == tenantId
                        && lease.FileKey == targetFileKey
                        && lease.ProcessingStartTimeUtc == processingStart),
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    await tenantQuotaManager.SetTenantLimitAsync(tenantId, 1, CancellationToken.None);
                    await directoryQuotaManager.SetLimitAsync(tenantId, directoryPath, 1, CancellationToken.None);
                    throw new IOException("forced completion failure");
                });

            await Assert.ThrowsAsync<IOException>(() =>
                storagePool.MarkAsCompletedAsync(CreateLease(tenantId, targetFileKey, processingStart), CancellationToken.None));

            var tenantCount = await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None);
            var directoryCount = await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            var metadata = await _metadataRepository.GetByFileKeyAsync(targetFileKey, CancellationToken.None);

            Assert.Equal(2, tenantCount);
            Assert.Equal(2, directoryCount);
            Assert.NotNull(metadata);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_AppendsProcessingCompletedAndDeleteRequestedQueueEvents()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("complete-event"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, "done.dcm", CancellationToken.None);
            var processingStart = DateTime.UtcNow;

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Processing;
            metadata.ProcessingStartTime = processingStart;
            metadata.OriginalFileName = "done.dcm";
            metadata.FileExtension = ".dcm";
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            _fileScheduler
                .Setup(s => s.MarkAsCompletedAsync(
                    It.Is<FileProcessingLease>(lease =>
                        lease.TenantId == "tenant-001"
                        && lease.FileKey == fileKey
                        && lease.ProcessingStartTimeUtc == processingStart),
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    var current = await _metadataRepository.GetAsync("tenant-001", fileKey, CancellationToken.None);
                    Assert.NotNull(current);
                    current!.Status = FileProcessingStatus.Completed;
                    current.ProcessingStartTime = null;
                    current.CompletedAt = DateTime.UtcNow;
                    await _metadataRepository.AddOrUpdateAsync(current, CancellationToken.None);
                });

            _queueEventJournal.Invocations.Clear();

            await _storagePool.MarkAsCompletedAsync(CreateLease("tenant-001", fileKey, processingStart), CancellationToken.None);

            _queueEventJournal.Verify(
                m => m.AppendBatchAsync(
                    It.Is<IReadOnlyList<QueueEventRecord>>(records =>
                        records.Count == 2
                        && records[0].EventType == QueueEventType.ProcessingCompleted
                        && records[0].TenantId == "tenant-001"
                        && records[0].FileKey == fileKey
                        && records[0].Status == FileProcessingStatus.Completed
                        && records[0].ProcessingStartTimeUtc == processingStart
                        && records[0].FileExtension == ".dcm"
                        && records[1].EventType == QueueEventType.DeleteRequested
                        && records[1].TenantId == "tenant-001"
                        && records[1].FileKey == fileKey
                        && records[1].Status == FileProcessingStatus.DeleteRequested),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_WhenFallbackJournalAppendFails_ResetsProcessingStateAndThrows()
        {
            var processingStart = DateTime.UtcNow;
            var location = new FileLocation
            {
                FileKey = "processing-start",
                TenantId = "tenant-001",
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(_volume1Path, "tenant-001", "processing-start.dcm"),
                DirectoryPath = "/projection",
                FileSize = 12,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = processingStart
            };

            _fileScheduler
                .Setup(s => s.GetNextFileForProcessingAsync(_tenant.Object, It.IsAny<CancellationToken>()))
                .ReturnsAsync(location);
            _fileScheduler
                .Setup(s => s.ResetProcessingStatusAsync("tenant-001", "processing-start", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            _queueEventJournal
                .Setup(m => m.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new IOException("journal unavailable"));

            await Assert.ThrowsAsync<IOException>(() =>
                _storagePool.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None));

            _fileScheduler.Verify(
                s => s.ResetProcessingStatusAsync("tenant-001", "processing-start", It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_UsesProjectionStoreForLeaseValidationAndEventPayload()
        {
            var processingStart = DateTime.UtcNow.AddMinutes(-2);
            var completedAt = DateTime.UtcNow.AddMinutes(-1);
            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);
            projectionStore
                .SetupSequence(store => store.GetProjectedFileAsync("tenant-001", "projection-complete", It.IsAny<CancellationToken>()))
                .ReturnsAsync(new FileMetadata
                {
                    FileKey = "projection-complete",
                    TenantId = "tenant-001",
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(_volume1Path, "tenant-001", "projection-complete.dcm"),
                    DirectoryPath = "/projection",
                    FileSize = 8,
                    CreatedAt = DateTime.UtcNow.AddMinutes(-3),
                    Status = FileProcessingStatus.Processing,
                    ProcessingStartTime = processingStart
                })
                .ReturnsAsync(new FileMetadata
                {
                    FileKey = "projection-complete",
                    TenantId = "tenant-001",
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(_volume1Path, "tenant-001", "projection-complete.dcm"),
                    DirectoryPath = "/projection",
                    FileSize = 8,
                    CreatedAt = DateTime.UtcNow.AddMinutes(-3),
                    Status = FileProcessingStatus.Completed,
                    CompletedAt = completedAt
                });

            var storagePool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                queueEventJournal: _queueEventJournal.Object,
                projectionStore: projectionStore.Object);

            _fileScheduler
                .Setup(s => s.MarkAsCompletedAsync(
                    It.Is<FileProcessingLease>(lease =>
                        lease.TenantId == "tenant-001"
                        && lease.FileKey == "projection-complete"
                        && lease.ProcessingStartTimeUtc == processingStart),
                    It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            _queueEventJournal.Invocations.Clear();

            await storagePool.MarkAsCompletedAsync(
                CreateLease("tenant-001", "projection-complete", processingStart),
                CancellationToken.None);

            _queueEventJournal.Verify(
                m => m.AppendBatchAsync(
                    It.Is<IReadOnlyList<QueueEventRecord>>(records =>
                        records.Count == 2
                        && records[0].EventType == QueueEventType.ProcessingCompleted
                        && records[0].FileKey == "projection-complete"
                        && records[0].DirectoryPath == "/projection"
                        && records[1].EventType == QueueEventType.DeleteRequested
                        && records[1].FileKey == "projection-complete"
                        && records[1].DirectoryPath == "/projection"),
                    It.IsAny<CancellationToken>()),
                Times.Once);
            projectionStore.VerifyAll();
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenFallbackJournalAppendFails_RestoresProcessingProjectionAndThrows()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("complete-rollback"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, "rollback.dcm", CancellationToken.None);
            var processingStart = DateTime.UtcNow;

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Processing;
            metadata.ProcessingStartTime = processingStart;
            metadata.CompletedAt = null;
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            _fileScheduler
                .Setup(s => s.MarkAsCompletedAsync(
                    It.Is<FileProcessingLease>(lease =>
                        lease.TenantId == "tenant-001"
                        && lease.FileKey == fileKey
                        && lease.ProcessingStartTimeUtc == processingStart),
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    var current = await _metadataRepository.GetAsync("tenant-001", fileKey, CancellationToken.None);
                    Assert.NotNull(current);
                    current!.Status = FileProcessingStatus.Completed;
                    current.ProcessingStartTime = null;
                    current.CompletedAt = DateTime.UtcNow;
                    await _metadataRepository.AddOrUpdateAsync(current, CancellationToken.None);
                });

            _queueEventJournal
                .Setup(m => m.AppendBatchAsync(It.IsAny<IReadOnlyList<QueueEventRecord>>(), It.IsAny<CancellationToken>()))
                .ThrowsAsync(new IOException("journal unavailable"));

            await Assert.ThrowsAsync<IOException>(() =>
                _storagePool.MarkAsCompletedAsync(
                    CreateLease("tenant-001", fileKey, processingStart),
                    CancellationToken.None));

            var restored = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(restored);
            Assert.Equal(FileProcessingStatus.Processing, restored!.Status);
            Assert.Equal(processingStart, restored.ProcessingStartTime);
            Assert.Null(restored.CompletedAt);
        }

        [Fact]
        public async Task MarkAsFailedAsync_AppendsProcessingFailedQueueEvent()
        {
            var content = new MemoryStream(Encoding.UTF8.GetBytes("failed-event"));
            var fileKey = await _storagePool.WriteFileAsync(_tenant.Object, content, "failed.dcm", CancellationToken.None);
            var processingStart = DateTime.UtcNow;
            var retryAt = DateTime.UtcNow.AddMinutes(1);

            var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            metadata!.Status = FileProcessingStatus.Processing;
            metadata.ProcessingStartTime = processingStart;
            metadata.OriginalFileName = "failed.dcm";
            metadata.FileExtension = ".dcm";
            await _metadataRepository.AddOrUpdateAsync(metadata, CancellationToken.None);

            _fileScheduler
                .Setup(s => s.MarkAsFailedAsync(
                    It.Is<FileProcessingLease>(lease =>
                        lease.TenantId == "tenant-001"
                        && lease.FileKey == fileKey
                        && lease.ProcessingStartTimeUtc == processingStart),
                    "decode failed",
                    It.IsAny<CancellationToken>()))
                .Returns(async () =>
                {
                    var current = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
                    Assert.NotNull(current);
                    current!.Status = FileProcessingStatus.Pending;
                    current.ProcessingStartTime = null;
                    current.RetryCount = 1;
                    current.LastError = "decode failed";
                    current.LastFailedAt = DateTime.UtcNow;
                    current.AvailableForProcessingAt = retryAt;
                    await _metadataRepository.AddOrUpdateAsync(current, CancellationToken.None);
                });

            _queueEventJournal.Invocations.Clear();

            await _storagePool.MarkAsFailedAsync(CreateLease("tenant-001", fileKey, processingStart), "decode failed", CancellationToken.None);

            _queueEventJournal.Verify(
                m => m.AppendAsync(
                    It.Is<QueueEventRecord>(record =>
                        record.EventType == QueueEventType.ProcessingFailed
                        && record.TenantId == "tenant-001"
                        && record.FileKey == fileKey
                        && record.Status == FileProcessingStatus.Pending
                        && record.RetryCount == 1
                        && record.ErrorMessage == "decode failed"
                        && record.AvailableForProcessingAtUtc == retryAt),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task MarkAsFailedAsync_UsesProjectionStoreForQueueEventPayload()
        {
            var processingStart = DateTime.UtcNow.AddMinutes(-2);
            var retryAt = DateTime.UtcNow.AddMinutes(1);
            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);
            projectionStore
                .Setup(store => store.GetProjectedFileAsync("tenant-001", "projection-failed", It.IsAny<CancellationToken>()))
                .ReturnsAsync(new FileMetadata
                {
                    FileKey = "projection-failed",
                    TenantId = "tenant-001",
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(_volume1Path, "tenant-001", "projection-failed.dcm"),
                    DirectoryPath = "/projection",
                    FileSize = 8,
                    CreatedAt = DateTime.UtcNow.AddMinutes(-3),
                    Status = FileProcessingStatus.Pending,
                    RetryCount = 1,
                    LastError = "decode failed",
                    LastFailedAt = DateTime.UtcNow,
                    AvailableForProcessingAt = retryAt
                });

            var storagePool = new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                queueEventJournal: _queueEventJournal.Object,
                projectionStore: projectionStore.Object);

            _fileScheduler
                .Setup(s => s.MarkAsFailedAsync(
                    It.Is<FileProcessingLease>(lease =>
                        lease.TenantId == "tenant-001"
                        && lease.FileKey == "projection-failed"
                        && lease.ProcessingStartTimeUtc == processingStart),
                    "decode failed",
                    It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            _queueEventJournal.Invocations.Clear();

            await storagePool.MarkAsFailedAsync(
                CreateLease("tenant-001", "projection-failed", processingStart),
                "decode failed",
                CancellationToken.None);

            _queueEventJournal.Verify(
                m => m.AppendAsync(
                    It.Is<QueueEventRecord>(record =>
                        record.EventType == QueueEventType.ProcessingFailed
                        && record.FileKey == "projection-failed"
                        && record.DirectoryPath == "/projection"
                        && record.AvailableForProcessingAtUtc == retryAt),
                    It.IsAny<CancellationToken>()),
                Times.Once);
            projectionStore.VerifyAll();
        }

        [Fact]
        public void Constructor_WithNonPositiveCompletionGuardStripeCount_Throws()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => new StoragePool(
                _metadataRepository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _fileScheduler.Object,
                _logger.Object,
                completionGuardStripeCount: 0));
        }

        private sealed class NonSeekableReadStream : Stream
        {
            private readonly MemoryStream _inner;

            public NonSeekableReadStream(byte[] bytes)
            {
                _inner = new MemoryStream(bytes);
            }

            public override bool CanRead => true;

            public override bool CanSeek => false;

            public override bool CanWrite => false;

            public override long Length => throw new NotSupportedException();

            public override long Position
            {
                get => throw new NotSupportedException();
                set => throw new NotSupportedException();
            }

            public override void Flush()
            {
            }

            public override int Read(byte[] buffer, int offset, int count)
            {
                return _inner.Read(buffer, offset, count);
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

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                    _inner.Dispose();

                base.Dispose(disposing);
            }
        }

        private sealed class RefreshingHealthTestVolume : IStorageVolume, IStorageVolumeHealthProbe
        {
            public RefreshingHealthTestVolume(string volumeId, string mountPath)
            {
                VolumeId = volumeId;
                MountPath = mountPath;
            }

            public int FreshProbeCount { get; private set; }

            public string VolumeId { get; }

            public string MountPath { get; }

            public long TotalCapacity => 1_024;

            public long AvailableSpace => 1_024;

            public bool IsHealthy
            {
                get => false;
            }

            public int ShardingDepth => 0;

            public bool ProbeHealth()
            {
                FreshProbeCount++;
                return FreshProbeCount >= 2;
            }

            public string BuildPhysicalPath(string tenantId, string fileKey, string? fileExtension)
                => Path.Combine(MountPath, tenantId, string.IsNullOrEmpty(fileExtension) ? fileKey : fileKey + fileExtension);

            public Task DeleteAsync(string path, CancellationToken ct = default) => Task.CompletedTask;

            public Task<Stream> ReadAsync(string path, CancellationToken ct = default)
                => Task.FromResult<Stream>(new MemoryStream());

            public Task WriteAsync(string path, Stream content, CancellationToken ct = default) => Task.CompletedTask;
        }
    }
}
