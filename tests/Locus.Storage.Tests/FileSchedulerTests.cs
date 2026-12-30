using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Exceptions;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    [Collection("sqlite-pool")]
    public class FileSchedulerTests : IDisposable
    {
        private readonly IFileSystem _fileSystem;
        private readonly MetadataRepository _repository;
        private readonly Mock<ILogger<FileScheduler>> _logger;
        private readonly FileScheduler _scheduler;
        private readonly string _metadataDir;
        private readonly Mock<ITenantContext> _tenant;

        public FileSchedulerTests()
        {
            // Use real file system for tests (SQLite requires real file system)
            _fileSystem = new System.IO.Abstractions.FileSystem();

            // Setup repositories with unique temporary directories
            var testId = Guid.NewGuid().ToString("N").Substring(0, 8);
            _metadataDir = Path.Combine(Path.GetTempPath(), $"locus-test-scheduler-{testId}");
            _fileSystem.Directory.CreateDirectory(_metadataDir);

            var repoLogger = new Mock<ILogger<MetadataRepository>>();
            _repository = new MetadataRepository(
                _fileSystem,
                repoLogger.Object,
                _metadataDir,
                enableBackgroundPersistence: false);

            _logger = new Mock<ILogger<FileScheduler>>();
            _scheduler = new FileScheduler(_repository, _fileSystem, _logger.Object, allowLegacyNonJournalMode: true);

            _tenant = new Mock<ITenantContext>();
            _tenant.Setup(t => t.TenantId).Returns("tenant-001");
            _tenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
        }

        public void Dispose()
        {
            _repository?.Dispose();
            SqliteConnection.ClearAllPools();

            // Cleanup temporary test directory
            try
            {
                if (_fileSystem.Directory.Exists(_metadataDir))
                    _fileSystem.Directory.Delete(_metadataDir, recursive: true);
            }
            catch
            {
                // Ignore cleanup errors in tests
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

        private FileScheduler CreateSchedulerWithTimedOutRecovery(
            TimeSpan? processingTimeout = null,
            int emptyQueueBatchSize = FileScheduler.DefaultEmptyQueueTimedOutReclaimBatchSize,
            int backgroundBatchSize = FileScheduler.DefaultBackgroundTimedOutReclaimBatchSize,
            TimeSpan? cooldown = null,
            IProcessingTimeoutRecoveryCoordinator? coordinator = null)
        {
            var recoveryService = CreateRecoveryService(coordinator);

            return new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                allowLegacyNonJournalMode: true,
                processingTimeoutRecoveryService: recoveryService,
                processingTimeout: processingTimeout ?? TimeSpan.FromMinutes(30),
                emptyQueueTimedOutReclaimBatchSize: emptyQueueBatchSize,
                backgroundTimedOutReclaimBatchSize: backgroundBatchSize,
                timedOutReclaimCooldown: cooldown ?? TimeSpan.Zero,
                enableBackgroundTimedOutReclaim: backgroundBatchSize > 0);
        }

        private IProcessingTimeoutRecoveryService CreateRecoveryService(
            IProcessingTimeoutRecoveryCoordinator? coordinator = null)
        {
            return new ProcessingTimeoutRecoveryService(
                new MetadataRepositoryQueueProjectionCleanupStore(_repository),
                coordinator ?? new ProcessingTimeoutRecoveryCoordinator(),
                new Mock<ILogger<ProcessingTimeoutRecoveryService>>().Object);
        }

        [Fact]
        public void Constructor_WithoutJournal_RequiresExplicitLegacyAllowance()
        {
            var ex = Assert.Throws<InvalidOperationException>(() =>
                new FileScheduler(_repository, _fileSystem, _logger.Object));

            Assert.Contains("legacy non-journal mode", ex.Message);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_ReturnsOldestPendingFile()
        {
            // Arrange
            var file1 = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-10)
            };

            var file2 = new FileMetadata
            {
                FileKey = "file-002",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-5)
            };

            await _repository.AddOrUpdateAsync(file1, CancellationToken.None);
            await _repository.AddOrUpdateAsync(file2, CancellationToken.None);

            // Act
            var location = await _scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            // Assert
            Assert.NotNull(location);
            Assert.Equal("file-001", location.FileKey);
            Assert.Equal(FileProcessingStatus.Processing, location.Status);
            Assert.NotNull(location.Lease);
            Assert.Equal("tenant-001", location.Lease!.TenantId);
            Assert.Equal("file-001", location.Lease.FileKey);
            Assert.Equal(location.ProcessingStartTime, location.Lease.ProcessingStartTimeUtc);

            // Verify file is marked as processing in repository
            var metadata = await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Processing, metadata.Status);
            Assert.NotNull(metadata.ProcessingStartTime);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_ReturnsNullWhenNoFilesAvailable()
        {
            // Act
            var result = await _scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            // Assert
            Assert.Null(result);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_UsesProjectionStoreWhenProvided()
        {
            var processingStart = DateTime.UtcNow;
            var projected = new FileMetadata
            {
                FileKey = "projected-file-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                CreatedAt = processingStart.AddMinutes(-1),
                ProcessingStartTime = processingStart,
                PhysicalPath = "/projected/file-001.dat",
                DirectoryPath = "/logical/inbox"
            };

            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);
            projectionStore
                .Setup(m => m.LeaseNextPendingFileAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(projected);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                projectionStore: projectionStore.Object,
                allowLegacyNonJournalMode: true);

            var location = await scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            Assert.NotNull(location);
            Assert.Equal("projected-file-001", location!.FileKey);
            Assert.Equal("/logical/inbox", location.DirectoryPath);
            Assert.NotNull(location.Lease);
            Assert.Equal(processingStart, location.Lease!.ProcessingStartTimeUtc);
            projectionStore.Verify(
                m => m.LeaseNextPendingFileAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_UsesProjectionStoreWhenProvided()
        {
            var missingPath = Path.Combine(_metadataDir, "projection-missing-file.dat");
            var projected = new FileMetadata
            {
                FileKey = "projection-orphan",
                TenantId = "tenant-001",
                PhysicalPath = missingPath,
                DirectoryPath = "/",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            };

            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);
            projectionStore
                .Setup(m => m.GetProjectedTenantIdsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { "tenant-001" });
            projectionStore
                .Setup(m => m.GetProjectedFilesAsync("tenant-001", 0, 500, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { projected });
            projectionStore
                .Setup(m => m.RemoveProjectedFileAsync("tenant-001", "projection-orphan", It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);

            var scheduler = new FileScheduler(
                projectionStore.Object,
                _fileSystem,
                _logger.Object,
                allowLegacyNonJournalMode: true);

            var removed = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(1, removed);
            projectionStore.Verify(
                m => m.GetProjectedTenantIdsAsync(It.IsAny<CancellationToken>()),
                Times.Once);
            projectionStore.Verify(
                m => m.GetProjectedFilesAsync("tenant-001", 0, 500, It.IsAny<CancellationToken>()),
                Times.Once);
            projectionStore.Verify(
                m => m.RemoveProjectedFileAsync("tenant-001", "projection-orphan", It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_WhenJournalAppendFails_RollsBackToPending()
        {
            var metadata = new FileMetadata
            {
                FileKey = "file-journal-start",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1),
            };
            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var journal = new Mock<IQueueEventJournal>();
            journal
                .Setup(m => m.AppendAsync(
                    It.Is<QueueEventRecord>(record => record.EventType == QueueEventType.ProcessingStarted),
                    It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("journal append failed"));

            var scheduler = new FileScheduler(_repository, _fileSystem, _logger.Object, queueEventJournal: journal.Object);

            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None));

            var current = await _repository.GetAsync("tenant-001", "file-journal-start", CancellationToken.None);
            Assert.NotNull(current);
            Assert.Equal(FileProcessingStatus.Pending, current!.Status);
            Assert.Null(current.ProcessingStartTime);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_SkipsProcessingFiles()
        {
            // Arrange
            var file1 = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                CreatedAt = DateTime.UtcNow.AddMinutes(-10)
            };

            var file2 = new FileMetadata
            {
                FileKey = "file-002",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-5)
            };

            await _repository.AddOrUpdateAsync(file1, CancellationToken.None);
            await _repository.AddOrUpdateAsync(file2, CancellationToken.None);

            // Act
            var location = await _scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            // Assert
            Assert.NotNull(location);
            Assert.Equal("file-002", location.FileKey);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_RespectsRetryDelay()
        {
            // Arrange
            var file = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                AvailableForProcessingAt = DateTime.UtcNow.AddMinutes(10), // Not available yet
                CreatedAt = DateTime.UtcNow.AddMinutes(-10)
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            // Act
            var result = await _scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            // Assert
            Assert.Null(result);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_ReclaimsTimedOutProcessingFileWhenPendingQueueIsEmpty()
        {
            var originalProcessingStart = DateTime.UtcNow.AddMinutes(-60);
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "timedout-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = originalProcessingStart,
                CreatedAt = DateTime.UtcNow.AddHours(-2)
            }, CancellationToken.None);

            var scheduler = CreateSchedulerWithTimedOutRecovery(
                processingTimeout: TimeSpan.FromMinutes(30),
                backgroundBatchSize: 0);

            var location = await scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            Assert.NotNull(location);
            Assert.Equal("timedout-001", location!.FileKey);
            Assert.Equal(FileProcessingStatus.Processing, location.Status);
            Assert.NotNull(location.Lease);
            Assert.NotEqual(originalProcessingStart, location.Lease!.ProcessingStartTimeUtc);

            var metadata = await _repository.GetAsync("tenant-001", "timedout-001", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Processing, metadata!.Status);
            Assert.Equal(location.Lease.ProcessingStartTimeUtc, metadata.ProcessingStartTime);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_DoesNotReclaimRecentProcessingFileWhenPendingQueueIsEmpty()
        {
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "recent-processing",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = DateTime.UtcNow.AddMinutes(-5),
                CreatedAt = DateTime.UtcNow.AddHours(-1)
            }, CancellationToken.None);

            var scheduler = CreateSchedulerWithTimedOutRecovery(
                processingTimeout: TimeSpan.FromMinutes(30),
                backgroundBatchSize: 0);

            var location = await scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            Assert.Null(location);

            var metadata = await _repository.GetAsync("tenant-001", "recent-processing", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Processing, metadata!.Status);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_SchedulesBackgroundTimedOutReclaimWhenLeaseSucceeds()
        {
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "pending-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-2)
            }, CancellationToken.None);
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "timedout-background",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = DateTime.UtcNow.AddMinutes(-60),
                CreatedAt = DateTime.UtcNow.AddHours(-1)
            }, CancellationToken.None);

            var scheduler = CreateSchedulerWithTimedOutRecovery(
                processingTimeout: TimeSpan.FromMinutes(30),
                emptyQueueBatchSize: 0,
                backgroundBatchSize: 1,
                cooldown: TimeSpan.Zero);

            var location = await scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            Assert.NotNull(location);
            Assert.Equal("pending-001", location!.FileKey);

            FileMetadata? recovered = null;
            for (var attempt = 0; attempt < 20; attempt++)
            {
                recovered = await _repository.GetAsync("tenant-001", "timedout-background", CancellationToken.None);
                if (recovered?.Status == FileProcessingStatus.Pending)
                    break;

                await Task.Delay(25);
            }

            Assert.NotNull(recovered);
            Assert.Equal(FileProcessingStatus.Pending, recovered!.Status);
            Assert.Null(recovered.ProcessingStartTime);
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_RespectsBackgroundTimedOutReclaimCooldown()
        {
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "pending-cooldown-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-3)
            }, CancellationToken.None);
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "pending-cooldown-002",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-2)
            }, CancellationToken.None);

            var recoveryService = new CountingRecoveryService();
            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                allowLegacyNonJournalMode: true,
                processingTimeoutRecoveryService: recoveryService,
                processingTimeout: TimeSpan.FromMinutes(30),
                emptyQueueTimedOutReclaimBatchSize: 0,
                backgroundTimedOutReclaimBatchSize: 1,
                timedOutReclaimCooldown: TimeSpan.FromMinutes(5),
                enableBackgroundTimedOutReclaim: true);

            var first = await scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);
            var second = await scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            Assert.NotNull(first);
            Assert.NotNull(second);

            for (var attempt = 0; attempt < 20 && recoveryService.CallCount == 0; attempt++)
                await Task.Delay(25);

            Assert.Equal(1, recoveryService.CallCount);
        }

        [Fact]
        public async Task GetNextBatchForProcessingAsync_ReclaimsTimedOutProcessingFilesWhenPendingQueueIsEmpty()
        {
            var firstProcessingStart = DateTime.UtcNow.AddMinutes(-90);
            var secondProcessingStart = DateTime.UtcNow.AddMinutes(-80);

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "timedout-batch-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = firstProcessingStart,
                CreatedAt = DateTime.UtcNow.AddHours(-3)
            }, CancellationToken.None);
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "timedout-batch-002",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = secondProcessingStart,
                CreatedAt = DateTime.UtcNow.AddHours(-2)
            }, CancellationToken.None);

            var scheduler = CreateSchedulerWithTimedOutRecovery(
                processingTimeout: TimeSpan.FromMinutes(30),
                emptyQueueBatchSize: 2,
                backgroundBatchSize: 0);

            var locations = (await scheduler.GetNextBatchForProcessingAsync(_tenant.Object, 2, CancellationToken.None)).ToList();

            Assert.Equal(2, locations.Count);
            Assert.Contains(locations, item => item.FileKey == "timedout-batch-001");
            Assert.Contains(locations, item => item.FileKey == "timedout-batch-002");
            Assert.All(locations, item =>
            {
                Assert.Equal(FileProcessingStatus.Processing, item.Status);
                Assert.NotNull(item.Lease);
            });

            var firstMetadata = await _repository.GetAsync("tenant-001", "timedout-batch-001", CancellationToken.None);
            var secondMetadata = await _repository.GetAsync("tenant-001", "timedout-batch-002", CancellationToken.None);
            Assert.NotNull(firstMetadata);
            Assert.NotNull(secondMetadata);
            Assert.Equal(FileProcessingStatus.Processing, firstMetadata!.Status);
            Assert.Equal(FileProcessingStatus.Processing, secondMetadata!.Status);
            Assert.NotEqual(firstProcessingStart, firstMetadata.ProcessingStartTime);
            Assert.NotEqual(secondProcessingStart, secondMetadata.ProcessingStartTime);
        }

        [Fact]
        public async Task GetNextBatchForProcessingAsync_ReturnsBatch()
        {
            // Arrange — add files oldest-first so the FIFO queue returns them in CreatedAt order.
            for (int i = 4; i >= 0; i--)
            {
                var file = new FileMetadata
                {
                    FileKey = $"file-{i:D3}",
                    TenantId = "tenant-001",
                    Status = FileProcessingStatus.Pending,
                    CreatedAt = DateTime.UtcNow.AddMinutes(-i)
                };
                await _repository.AddOrUpdateAsync(file, CancellationToken.None);
            }

            // Act
            var locations = await _scheduler.GetNextBatchForProcessingAsync(_tenant.Object, 3, CancellationToken.None);

            // Assert
            var list = locations.ToList();
            Assert.Equal(3, list.Count);

            // Queue is FIFO — first inserted (file-004, oldest) is returned first.
            Assert.Equal("file-004", list[0].FileKey);
            Assert.Equal("file-003", list[1].FileKey);
            Assert.Equal("file-002", list[2].FileKey);

            // All should be marked as processing
            foreach (var location in list)
            {
                Assert.Equal(FileProcessingStatus.Processing, location.Status);
                Assert.NotNull(location.Lease);
            }
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_IgnoresCancellationAfterQuotaDecrementAndRemovesMetadata()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>();
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            var fileKey = "orphan-cleanup";
            var physicalPath = Path.Combine(_metadataDir, "missing-file.txt");

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                PhysicalPath = physicalPath,
                DirectoryPath = "/",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            using var cts = new CancellationTokenSource();
            tenantQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()))
                .Returns((string _, CancellationToken __) =>
                {
                    cts.Cancel();
                    return Task.CompletedTask;
                });
            directoryQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", "/", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removed = await scheduler.CleanupOrphanedMetadataAsync(cts.Token);

            Assert.Equal(1, removed);
            Assert.Null(await _repository.GetAsync("tenant-001", fileKey, CancellationToken.None));
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_PrefersDeleteSucceededProjectionOverReservationDecrement()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>();
            var tenantProjection = tenantQuotaManager.As<ITenantQuotaProjectionManager>();
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            var directoryProjection = directoryQuotaManager.As<IDirectoryQuotaProjectionManager>();
            var fileKey = "orphan-projection";
            var physicalPath = Path.Combine(_metadataDir, "missing-projection.txt");

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                PhysicalPath = physicalPath,
                DirectoryPath = "/",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            tenantProjection
                .Setup(m => m.ApplyDeleteSucceededProjectionAsync("tenant-001", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryProjection
                .Setup(m => m.ApplyDeleteSucceededProjectionAsync("tenant-001", "/", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removed = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(1, removed);
            tenantProjection.Verify(
                m => m.ApplyDeleteSucceededProjectionAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            directoryProjection.Verify(
                m => m.ApplyDeleteSucceededProjectionAsync("tenant-001", "/", It.IsAny<CancellationToken>()),
                Times.Once);
            tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
            directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_AppliesPendingAcceptedProjectionBeforeDeleteDecrement()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>();
            var tenantProjection = tenantQuotaManager.As<ITenantQuotaProjectionManager>();
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            var directoryProjection = directoryQuotaManager.As<IDirectoryQuotaProjectionManager>();
            var fileKey = "orphan-pending-accepted";
            var physicalPath = Path.Combine(_metadataDir, "missing-pending-accepted.txt");

            var metadata = new FileMetadata
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                PhysicalPath = physicalPath,
                DirectoryPath = "/accepted",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            };
            QueueProjectionMetadataState.MarkAcceptedProjectionPending(metadata);
            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var sequence = new MockSequence();
            tenantProjection
                .InSequence(sequence)
                .Setup(m => m.ApplyAcceptedProjectionAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);
            directoryProjection
                .InSequence(sequence)
                .Setup(m => m.ApplyAcceptedProjectionAsync("tenant-001", "/accepted", It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);
            tenantProjection
                .InSequence(sequence)
                .Setup(m => m.ApplyDeleteSucceededProjectionAsync("tenant-001", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryProjection
                .InSequence(sequence)
                .Setup(m => m.ApplyDeleteSucceededProjectionAsync("tenant-001", "/accepted", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removed = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(1, removed);
            Assert.Null(await _repository.GetAsync("tenant-001", fileKey, CancellationToken.None));
            tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
            directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Theory]
        [InlineData("matching")]
        [InlineData("foreign")]
        [InlineData("missing")]
        [InlineData("matching-in-flight")]
        public async Task CleanupOrphanedMetadataAsync_PendingAcceptedConsumesOnlyMatchingBuiltInOwnerReservation(string ownerCase)
        {
            const string tenantId = "tenant-001";
            const string directoryPath = "/accepted";
            const int tenantProjectedCount = 2;
            const int directoryProjectedCount = 3;
            var quotaDir = Path.Combine(_metadataDir, "quota-owner");
            _fileSystem.Directory.CreateDirectory(quotaDir);
            using var quotaRepository = new DirectoryQuotaRepository(
                _fileSystem,
                new Mock<ILogger<DirectoryQuotaRepository>>().Object,
                quotaDir,
                enableBackgroundFlush: false);
            var tenantQuotaManager = new TenantQuotaManager(
                quotaRepository,
                new Mock<ILogger<TenantQuotaManager>>().Object);
            var directoryQuotaManager = new DirectoryQuotaManager(
                quotaRepository,
                new Mock<ILogger<DirectoryQuotaManager>>().Object);

            for (var i = 0; i < tenantProjectedCount; i++)
                await tenantQuotaManager.ApplyAcceptedProjectionAsync(tenantId, CancellationToken.None);
            await tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            for (var i = 0; i < directoryProjectedCount; i++)
                await directoryQuotaManager.ApplyAcceptedProjectionAsync(tenantId, directoryPath, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);

            var fileKey = "orphan-pending-accepted-owner";
            var metadata = new FileMetadata
            {
                FileKey = fileKey,
                TenantId = tenantId,
                PhysicalPath = Path.Combine(_metadataDir, "missing-pending-accepted-owner.txt"),
                DirectoryPath = directoryPath,
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            };
            var owner = ownerCase switch
            {
                "matching" or "matching-in-flight" => tenantQuotaManager.ReservationOwner,
                "foreign" => Guid.NewGuid().ToString("N"),
                _ => null
            };
            QueueProjectionMetadataState.MarkAcceptedProjectionPending(metadata, owner);
            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                tenantQuotaManager: tenantQuotaManager,
                directoryQuotaManager: directoryQuotaManager,
                allowLegacyNonJournalMode: true);

            var exactInFlight = ownerCase == "matching-in-flight";
            if (exactInFlight)
                tenantQuotaManager.BeginAcceptedProjectionInFlight(tenantId, fileKey);

            try
            {
                var removed = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

                if (exactInFlight)
                {
                    Assert.Equal(0, removed);
                    Assert.NotNull(await _repository.GetAsync(tenantId, fileKey, CancellationToken.None));
                    Assert.Equal(
                        tenantProjectedCount + 1,
                        await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
                    Assert.Equal(
                        tenantProjectedCount,
                        (await quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
                    Assert.Equal(
                        directoryProjectedCount + 1,
                        await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
                    Assert.Equal(
                        directoryProjectedCount,
                        (await quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);
                }
                else
                {
                    Assert.Equal(1, removed);
                    Assert.Null(await _repository.GetAsync(tenantId, fileKey, CancellationToken.None));
                    var remainingReservations = ownerCase == "matching" ? 0 : 1;
                    Assert.Equal(
                        tenantProjectedCount + remainingReservations,
                        await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
                    Assert.Equal(
                        tenantProjectedCount,
                        (await quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
                    Assert.Equal(
                        directoryProjectedCount + remainingReservations,
                        await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
                    Assert.Equal(
                        directoryProjectedCount,
                        (await quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);
                }
            }
            finally
            {
                if (exactInFlight)
                    tenantQuotaManager.EndAcceptedProjectionInFlight(tenantId, fileKey);
            }
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_ThrowsAndKeepsMetadataWhenTenantQuotaDecrementFails()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>(MockBehavior.Strict);
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>(MockBehavior.Strict);
            var fileKey = "orphan-quota-failure";
            var physicalPath = Path.Combine(_metadataDir, "missing-quota-failure.txt");

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                PhysicalPath = physicalPath,
                DirectoryPath = "/",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            tenantQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()))
                .ThrowsAsync(new IOException("quota db busy"));

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var exception = await Assert.ThrowsAsync<IOException>(() =>
                scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None));

            Assert.Equal("quota db busy", exception.Message);
            Assert.NotNull(await _repository.GetAsync("tenant-001", fileKey, CancellationToken.None));
            directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_RollsBackQuotaWhenMetadataRemovalChangesConcurrently()
        {
            var missingPath = Path.Combine(_metadataDir, "projection-remove-false.dat");
            var projected = new FileMetadata
            {
                FileKey = "projection-remove-false",
                TenantId = "tenant-001",
                PhysicalPath = missingPath,
                DirectoryPath = "/",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            };

            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);
            projectionStore
                .Setup(m => m.GetProjectedTenantIdsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { "tenant-001" });
            projectionStore
                .Setup(m => m.GetProjectedFilesAsync("tenant-001", 0, 500, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { projected });
            projectionStore
                .Setup(m => m.RemoveProjectedFileAsync("tenant-001", "projection-remove-false", It.IsAny<CancellationToken>()))
                .ReturnsAsync(false);

            var tenantQuotaManager = new Mock<ITenantQuotaManager>(MockBehavior.Strict);
            tenantQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            tenantQuotaManager
                .Setup(m => m.IncrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>(MockBehavior.Strict);
            directoryQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", "/", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryQuotaManager
                .Setup(m => m.IncrementFileCountAsync("tenant-001", "/", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var scheduler = new FileScheduler(
                projectionStore.Object,
                _fileSystem,
                _logger.Object,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removed = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(0, removed);
            tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            tenantQuotaManager.Verify(
                m => m.IncrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", "/", It.IsAny<CancellationToken>()),
                Times.Once);
            directoryQuotaManager.Verify(
                m => m.IncrementFileCountAsync("tenant-001", "/", It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_NormalizesMissingDirectoryPathToRootQuota()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>();
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            var fileKey = "orphan-root-fallback";
            var physicalPath = Path.Combine(_metadataDir, "missing-root-file.txt");

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                PhysicalPath = physicalPath,
                DirectoryPath = "",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            tenantQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", "/", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removed = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(1, removed);
            tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", "/", It.IsAny<CancellationToken>()),
                Times.Once);
            Assert.Null(await _repository.GetAsync("tenant-001", fileKey, CancellationToken.None));
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_SkipsRowsWhenVolumeIsUnavailableAndPhysicalPathStillExists()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>(MockBehavior.Strict);
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>(MockBehavior.Strict);
            var volumeRegistry = new StorageVolumeRegistry();
            var fileKey = "orphan-volume-unavailable";
            var physicalPath = Path.Combine(_metadataDir, "still-there.dat");
            _fileSystem.File.WriteAllText(physicalPath, "content");

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                VolumeId = "vol-missing",
                PhysicalPath = physicalPath,
                DirectoryPath = "/",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                volumeRegistry: volumeRegistry,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removed = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(0, removed);
            Assert.NotNull(await _repository.GetAsync("tenant-001", fileKey, CancellationToken.None));
            Assert.True(_fileSystem.File.Exists(physicalPath));
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_SkipsRowsWhenVolumeIsUnhealthy()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>(MockBehavior.Strict);
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>(MockBehavior.Strict);
            var volumeRegistry = new StorageVolumeRegistry();
            var volume = new Mock<IStorageVolume>(MockBehavior.Strict);
            var fileKey = "orphan-volume-unhealthy";
            var physicalPath = Path.Combine(_metadataDir, "missing-unhealthy.dat");

            volume.SetupGet(v => v.VolumeId).Returns("vol-unhealthy");
            volume.SetupGet(v => v.IsHealthy).Returns(false);
            volumeRegistry.Register(volume.Object);

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                VolumeId = "vol-unhealthy",
                PhysicalPath = physicalPath,
                DirectoryPath = "/",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                volumeRegistry: volumeRegistry,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removed = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(0, removed);
            Assert.NotNull(await _repository.GetAsync("tenant-001", fileKey, CancellationToken.None));
        }

        [Fact]
        public async Task MarkAsCompletedAsync_UpdatesMetadataToCompleted()
        {
            // Arrange
            var processingStart = DateTime.UtcNow;
            var file = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                PhysicalPath = "/test/file-001.txt",
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = processingStart
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            // Act
            await _scheduler.MarkAsCompletedAsync(CreateLease("tenant-001", "file-001", processingStart), CancellationToken.None);

            // Assert
            var metadata = await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Completed, metadata!.Status);
            Assert.Null(metadata.ProcessingStartTime);
            Assert.NotNull(metadata.CompletedAt);
            Assert.NotNull(metadata.Metadata);
            Assert.True(metadata.Metadata!.TryGetValue("queue.released_lease_start_utc", out var releasedLeaseStart));
            Assert.Equal(processingStart, DateTime.Parse(releasedLeaseStart!, null, System.Globalization.DateTimeStyles.RoundtripKind));
        }

        [Fact]
        public async Task MarkAsCompletedAsync_DoesNotDeletePhysicalFile()
        {
            // Arrange
            var physicalPath = Path.Combine(_metadataDir, "file-001.txt");
            var processingStart = DateTime.UtcNow;

            // Create physical file
            var directory = Path.GetDirectoryName(physicalPath);
            if (!string.IsNullOrEmpty(directory))
                _fileSystem.Directory.CreateDirectory(directory);
            _fileSystem.File.WriteAllText(physicalPath, "test content");

            var file = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                PhysicalPath = physicalPath,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = processingStart
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            // Act
            await _scheduler.MarkAsCompletedAsync(CreateLease("tenant-001", "file-001", processingStart), CancellationToken.None);

            // Assert
            Assert.True(_fileSystem.File.Exists(physicalPath));
        }

        [Fact]
        public async Task MarkAsCompletedAsync_DoesNotUseRegisteredVolumeDelete()
        {
            var physicalPath = Path.Combine(_metadataDir, "volume-delete.txt");
            _fileSystem.File.WriteAllText(physicalPath, "test content");
            var processingStart = DateTime.UtcNow;

            var file = new FileMetadata
            {
                FileKey = "file-volume-delete",
                TenantId = "tenant-001",
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = processingStart
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            var volume = new Mock<IStorageVolume>();
            volume.SetupGet(v => v.VolumeId).Returns("vol-001");
            var registry = new StorageVolumeRegistry();
            registry.Register(volume.Object);
            var scheduler = new FileScheduler(_repository, _fileSystem, _logger.Object, volumeRegistry: registry, allowLegacyNonJournalMode: true);

            await scheduler.MarkAsCompletedAsync(CreateLease("tenant-001", "file-volume-delete", processingStart), CancellationToken.None);

            volume.Verify(v => v.DeleteAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
            Assert.True(_fileSystem.File.Exists(physicalPath));
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenDirectlyRepeatedAfterCompletion_IsIdempotent()
        {
            var file = new FileMetadata
            {
                FileKey = "file-repeat-complete",
                TenantId = "tenant-001",
                PhysicalPath = "/test/file-repeat-complete.txt",
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = DateTime.UtcNow
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            await _scheduler.MarkAsCompletedAsync(
                CreateLease("tenant-001", "file-repeat-complete", file.ProcessingStartTime!.Value),
                CancellationToken.None);
            await _scheduler.MarkAsCompletedAsync(
                CreateLease("tenant-001", "file-repeat-complete", file.ProcessingStartTime!.Value),
                CancellationToken.None);

            var updated = await _repository.GetAsync("tenant-001", "file-repeat-complete", CancellationToken.None);
            Assert.NotNull(updated);
            Assert.Equal(FileProcessingStatus.Completed, updated!.Status);
            Assert.Null(updated.ProcessingStartTime);
            Assert.NotNull(updated.CompletedAt);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WhenJournalBatchAppendFails_LeavesFileProcessing()
        {
            var processingStart = DateTime.UtcNow;
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "file-journal-complete",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = processingStart,
                CreatedAt = DateTime.UtcNow.AddMinutes(-2),
                PhysicalPath = Path.Combine(_metadataDir, "file-journal-complete.dcm"),
                DirectoryPath = "/incoming",
                VolumeId = "vol-001",
            }, CancellationToken.None);

            var journal = new Mock<IQueueEventJournal>();
            journal
                .Setup(m => m.AppendBatchAsync(
                    It.Is<IReadOnlyList<QueueEventRecord>>(records =>
                        records.Count == 2
                        && records[0].EventType == QueueEventType.ProcessingCompleted
                        && records[1].EventType == QueueEventType.DeleteRequested),
                    It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("journal batch append failed"));

            var scheduler = new FileScheduler(_repository, _fileSystem, _logger.Object, queueEventJournal: journal.Object);

            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                scheduler.MarkAsCompletedAsync(
                    CreateLease("tenant-001", "file-journal-complete", processingStart),
                    CancellationToken.None));

            var current = await _repository.GetAsync("tenant-001", "file-journal-complete", CancellationToken.None);
            Assert.NotNull(current);
            Assert.Equal(FileProcessingStatus.Processing, current!.Status);
            Assert.Equal(processingStart, current.ProcessingStartTime);
            Assert.Null(current.CompletedAt);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_FileAlreadyCompleted_KeepsCompletedState()
        {
            var processingStart = DateTime.UtcNow;
            var file = new FileMetadata
            {
                FileKey = "file-already-complete",
                TenantId = "tenant-001",
                PhysicalPath = "/test/file-already-complete.txt",
                Status = FileProcessingStatus.Completed,
                CompletedAt = processingStart.AddSeconds(5)
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            await _scheduler.MarkAsCompletedAsync(
                CreateLease("tenant-001", "file-already-complete", processingStart),
                CancellationToken.None);

            var metadata = await _repository.GetAsync("tenant-001", "file-already-complete", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Completed, metadata!.Status);
            Assert.Equal(file.CompletedAt, metadata.CompletedAt);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_FileAlreadyCompletedWithJournal_ReleasesTransitionGuard()
        {
            var processingStart = DateTime.UtcNow;
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "file-already-complete-journal",
                TenantId = "tenant-001",
                PhysicalPath = "/test/file-already-complete-journal.txt",
                Status = FileProcessingStatus.Completed,
                CompletedAt = processingStart.AddSeconds(5)
            }, CancellationToken.None);

            var journal = new Mock<IQueueEventJournal>();
            var scheduler = new FileScheduler(_repository, _fileSystem, _logger.Object, queueEventJournal: journal.Object);
            var lease = CreateLease("tenant-001", "file-already-complete-journal", processingStart);

            await scheduler.MarkAsCompletedAsync(lease, CancellationToken.None);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(1));
            var ex = await Assert.ThrowsAsync<FileProcessingLeaseMismatchException>(() =>
                scheduler.MarkAsFailedAsync(lease, "stale worker", cts.Token));

            Assert.Equal("file-already-complete-journal", ex.FileKey);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_ThrowsWhenProcessingLeaseChanged()
        {
            var originalLease = DateTime.UtcNow.AddMinutes(-2);
            var replacementLease = DateTime.UtcNow.AddMinutes(-1);
            var physicalPath = Path.Combine(_metadataDir, "lease-complete.txt");
            _fileSystem.File.WriteAllText(physicalPath, "test content");

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "file-lease-complete",
                TenantId = "tenant-001",
                PhysicalPath = physicalPath,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = replacementLease
            }, CancellationToken.None);

            var ex = await Assert.ThrowsAsync<FileProcessingLeaseMismatchException>(() =>
                _scheduler.MarkAsCompletedAsync(CreateLease("tenant-001", "file-lease-complete", originalLease), CancellationToken.None));

            Assert.Equal("file-lease-complete", ex.FileKey);
            Assert.Equal(replacementLease, ex.ActualProcessingStartTimeUtc);
            Assert.True(_fileSystem.File.Exists(physicalPath));

            var metadata = await _repository.GetAsync("tenant-001", "file-lease-complete", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Processing, metadata!.Status);
            Assert.Equal(replacementLease, metadata.ProcessingStartTime);
        }

        [Fact]
        public async Task MarkAsFailedAsync_ReturnsFileToPending()
        {
            // Arrange
            var processingStart = DateTime.UtcNow;
            var file = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                RetryCount = 0,
                ProcessingStartTime = processingStart
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            // Act
            await _scheduler.MarkAsFailedAsync(CreateLease("tenant-001", "file-001", processingStart), "Test error", CancellationToken.None);

            // Assert
            var metadata = await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Pending, metadata.Status);
            Assert.Equal(1, metadata.RetryCount);
            Assert.Equal("Test error", metadata.LastError);
            Assert.NotNull(metadata.LastFailedAt);
            Assert.NotNull(metadata.AvailableForProcessingAt);
            Assert.Null(metadata.ProcessingStartTime);
        }

        [Fact]
        public async Task MarkAsFailedAsync_PermanentlyFailedAfterMaxRetries()
        {
            // Arrange
            var retryPolicy = new FileRetryPolicy { MaxRetryCount = 3 };
            var scheduler = new FileScheduler(_repository, _fileSystem, _logger.Object, retryPolicy, allowLegacyNonJournalMode: true);
            var processingStart = DateTime.UtcNow;

            var file = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                RetryCount = 2, // Already failed twice
                ProcessingStartTime = processingStart
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            // Act - third failure should mark as permanently failed
            await scheduler.MarkAsFailedAsync(CreateLease("tenant-001", "file-001", processingStart), "Final error", CancellationToken.None);

            // Assert
            var metadata = await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.PermanentlyFailed, metadata.Status);
            Assert.Equal(3, metadata.RetryCount);
            Assert.Null(metadata.AvailableForProcessingAt);
        }

        [Fact]
        public async Task MarkAsFailedAsync_WhenJournalAppendFails_LeavesFileProcessing()
        {
            var processingStart = DateTime.UtcNow;
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "file-journal-fail",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = processingStart,
                RetryCount = 0,
                CreatedAt = DateTime.UtcNow.AddMinutes(-2),
                PhysicalPath = Path.Combine(_metadataDir, "file-journal-fail.dcm"),
                DirectoryPath = "/incoming",
                VolumeId = "vol-001",
            }, CancellationToken.None);

            var journal = new Mock<IQueueEventJournal>();
            journal
                .Setup(m => m.AppendAsync(
                    It.Is<QueueEventRecord>(record => record.EventType == QueueEventType.ProcessingFailed),
                    It.IsAny<CancellationToken>()))
                .ThrowsAsync(new InvalidOperationException("journal append failed"));

            var scheduler = new FileScheduler(_repository, _fileSystem, _logger.Object, queueEventJournal: journal.Object);

            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                scheduler.MarkAsFailedAsync(
                    CreateLease("tenant-001", "file-journal-fail", processingStart),
                    "decode failed",
                    CancellationToken.None));

            var current = await _repository.GetAsync("tenant-001", "file-journal-fail", CancellationToken.None);
            Assert.NotNull(current);
            Assert.Equal(FileProcessingStatus.Processing, current!.Status);
            Assert.Equal(processingStart, current.ProcessingStartTime);
            Assert.Equal(0, current.RetryCount);
            Assert.Null(current.LastFailedAt);
        }

        [Fact]
        public async Task MarkAsFailedAsync_WhenJournalProjectionAlreadyReleasedSameLease_IsIdempotent()
        {
            var processingStart = DateTime.UtcNow;
            var processing = new FileMetadata
            {
                FileKey = "file-journal-failed-projected",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = processingStart,
                RetryCount = 0,
                CreatedAt = DateTime.UtcNow.AddMinutes(-2),
                PhysicalPath = Path.Combine(_metadataDir, "file-journal-failed-projected.dcm"),
                DirectoryPath = "/incoming",
                VolumeId = "vol-001",
            };
            var projectedFailure = processing.Clone();
            projectedFailure.Status = FileProcessingStatus.Pending;
            projectedFailure.ProcessingStartTime = null;
            projectedFailure.RetryCount = 1;
            projectedFailure.LastError = "decode failed";
            projectedFailure.LastFailedAt = DateTime.UtcNow;
            projectedFailure.AvailableForProcessingAt = DateTime.UtcNow.AddSeconds(5);
            projectedFailure.Metadata = new Dictionary<string, string>
            {
                ["queue.released_lease_start_utc"] = processingStart.ToString("O")
            };

            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);
            projectionStore
                .SetupSequence(m => m.GetProjectedFileAsync("tenant-001", "file-journal-failed-projected", It.IsAny<CancellationToken>()))
                .ReturnsAsync(processing)
                .ReturnsAsync(projectedFailure);
            projectionStore
                .Setup(m => m.TryUpdateProjectedProcessingFileAsync(
                    "tenant-001",
                    "file-journal-failed-projected",
                    processingStart,
                    It.IsAny<Func<FileMetadata, FileMetadata>>(),
                    It.IsAny<CancellationToken>()))
                .ReturnsAsync((FileMetadata?)null);

            var journal = new Mock<IQueueEventJournal>();
            journal
                .Setup(m => m.AppendAsync(
                    It.Is<QueueEventRecord>(record => record.EventType == QueueEventType.ProcessingFailed),
                    It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var scheduler = new FileScheduler(
                projectionStore.Object,
                _fileSystem,
                _logger.Object,
                queueEventJournal: journal.Object);

            await scheduler.MarkAsFailedAsync(
                CreateLease("tenant-001", "file-journal-failed-projected", processingStart),
                "decode failed",
                CancellationToken.None);

            journal.Verify(
                m => m.AppendAsync(
                    It.Is<QueueEventRecord>(record => record.EventType == QueueEventType.ProcessingFailed),
                    It.IsAny<CancellationToken>()),
                Times.Once);
            projectionStore.Verify(
                m => m.TryUpdateProjectedProcessingFileAsync(
                    "tenant-001",
                    "file-journal-failed-projected",
                    processingStart,
                    It.IsAny<Func<FileMetadata, FileMetadata>>(),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task MarkAsFailedAsync_WhenJournalProjectionWasAlreadyReleasedSameLease_DoesNotAppendAgain()
        {
            var processingStart = DateTime.UtcNow;
            var projectedFailure = new FileMetadata
            {
                FileKey = "file-journal-failed-already-projected",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                ProcessingStartTime = null,
                RetryCount = 1,
                LastError = "decode failed",
                LastFailedAt = DateTime.UtcNow,
                AvailableForProcessingAt = DateTime.UtcNow.AddSeconds(5),
                CreatedAt = DateTime.UtcNow.AddMinutes(-2),
                PhysicalPath = Path.Combine(_metadataDir, "file-journal-failed-already-projected.dcm"),
                DirectoryPath = "/incoming",
                VolumeId = "vol-001",
                Metadata = new Dictionary<string, string>
                {
                    ["queue.released_lease_start_utc"] = processingStart.ToString("O")
                }
            };

            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);
            projectionStore
                .Setup(m => m.GetProjectedFileAsync("tenant-001", "file-journal-failed-already-projected", It.IsAny<CancellationToken>()))
                .ReturnsAsync(projectedFailure);

            var journal = new Mock<IQueueEventJournal>(MockBehavior.Strict);
            var scheduler = new FileScheduler(
                projectionStore.Object,
                _fileSystem,
                _logger.Object,
                queueEventJournal: journal.Object);

            await scheduler.MarkAsFailedAsync(
                CreateLease("tenant-001", "file-journal-failed-already-projected", processingStart),
                "decode failed",
                CancellationToken.None);
            await scheduler.MarkAsFailedAsync(
                CreateLease("tenant-001", "file-journal-failed-already-projected", processingStart),
                "decode failed",
                CancellationToken.None);

            journal.Verify(
                m => m.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()),
                Times.Never);
            projectionStore.Verify(
                m => m.GetProjectedFileAsync(
                    "tenant-001",
                    "file-journal-failed-already-projected",
                    It.IsAny<CancellationToken>()),
                Times.Exactly(2));
            projectionStore.Verify(
                m => m.TryUpdateProjectedProcessingFileAsync(
                    It.IsAny<string>(),
                    It.IsAny<string>(),
                    It.IsAny<DateTime>(),
                    It.IsAny<Func<FileMetadata, FileMetadata>>(),
                    It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task MarkAsFailedAsync_UsesExponentialBackoff()
        {
            // Arrange
            var retryPolicy = new FileRetryPolicy
            {
                InitialRetryDelay = TimeSpan.FromSeconds(5),
                UseExponentialBackoff = true
            };

            var scheduler = new FileScheduler(_repository, _fileSystem, _logger.Object, retryPolicy, allowLegacyNonJournalMode: true);
            var firstProcessingStart = DateTime.UtcNow;

            var file = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                RetryCount = 0,
                ProcessingStartTime = firstProcessingStart
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            // Act - first failure
            await scheduler.MarkAsFailedAsync(CreateLease("tenant-001", "file-001", firstProcessingStart), "Error 1", CancellationToken.None);

            // Assert - delay should be 5 seconds (5 * 2^0)
            var metadata1 = await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None);
            Assert.NotNull(metadata1);
            var delay1 = metadata1.AvailableForProcessingAt!.Value - DateTime.UtcNow;
            Assert.InRange(delay1.TotalSeconds, 4, 6);

            // Act - second failure
            metadata1.Status = FileProcessingStatus.Processing;
            var secondProcessingStart = DateTime.UtcNow.AddTicks(1);
            metadata1.ProcessingStartTime = secondProcessingStart;
            await _repository.AddOrUpdateAsync(metadata1, CancellationToken.None);
            await scheduler.MarkAsFailedAsync(CreateLease("tenant-001", "file-001", secondProcessingStart), "Error 2", CancellationToken.None);

            // Assert - delay should be 10 seconds (5 * 2^1)
            var metadata2 = await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None);
            Assert.NotNull(metadata2);
            var delay2 = metadata2.AvailableForProcessingAt!.Value - DateTime.UtcNow;
            Assert.InRange(delay2.TotalSeconds, 9, 11);
        }

        [Fact]
        public async Task MarkAsFailedAsync_ThrowsWhenProcessingLeaseChanged()
        {
            var originalLease = DateTime.UtcNow.AddMinutes(-2);
            var replacementLease = DateTime.UtcNow.AddMinutes(-1);

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "file-lease-fail",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                RetryCount = 0,
                ProcessingStartTime = replacementLease
            }, CancellationToken.None);

            var ex = await Assert.ThrowsAsync<FileProcessingLeaseMismatchException>(() =>
                _scheduler.MarkAsFailedAsync(CreateLease("tenant-001", "file-lease-fail", originalLease), "stale worker", CancellationToken.None));

            Assert.Equal("file-lease-fail", ex.FileKey);
            Assert.Equal(replacementLease, ex.ActualProcessingStartTimeUtc);

            var metadata = await _repository.GetAsync("tenant-001", "file-lease-fail", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Processing, metadata!.Status);
            Assert.Equal(0, metadata.RetryCount);
            Assert.Equal(replacementLease, metadata.ProcessingStartTime);
        }

        [Fact]
        public async Task ResetProcessingStatusAsync_ResetsFileState()
        {
            // Arrange
            var file = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.PermanentlyFailed,
                RetryCount = 5,
                LastError = "Previous error",
                LastFailedAt = DateTime.UtcNow.AddMinutes(-10),
                AvailableForProcessingAt = DateTime.UtcNow.AddMinutes(10)
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            // Act
            await _scheduler.ResetProcessingStatusAsync("tenant-001", "file-001", CancellationToken.None);

            // Assert
            var metadata = await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Pending, metadata.Status);
            Assert.Equal(0, metadata.RetryCount);
            Assert.Null(metadata.LastError);
            Assert.Null(metadata.LastFailedAt);
            Assert.Null(metadata.AvailableForProcessingAt);
            Assert.Null(metadata.ProcessingStartTime);
        }

        [Fact]
        public async Task ResetProcessingStatusAsync_ThrowsWhenFileIsStillProcessing()
        {
            var leaseStart = DateTime.UtcNow.AddMinutes(-1);
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "file-processing",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing,
                RetryCount = 2,
                LastError = "still running",
                LastFailedAt = DateTime.UtcNow.AddMinutes(-2),
                ProcessingStartTime = leaseStart
            }, CancellationToken.None);

            await Assert.ThrowsAsync<FileAlreadyProcessingException>(() =>
                _scheduler.ResetProcessingStatusAsync("tenant-001", "file-processing", CancellationToken.None));

            var metadata = await _repository.GetAsync("tenant-001", "file-processing", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Processing, metadata!.Status);
            Assert.Equal(2, metadata.RetryCount);
            Assert.Equal("still running", metadata.LastError);
            Assert.Equal(leaseStart, metadata.ProcessingStartTime);
        }

        [Fact]
        public async Task GetFileStatusAsync_ReturnsCorrectStatus()
        {
            // Arrange
            var file = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            // Act
            var status = await _scheduler.GetFileStatusAsync("tenant-001", "file-001", CancellationToken.None);

            // Assert
            Assert.Equal(FileProcessingStatus.Processing, status);
        }

        [Fact]
        public async Task ConcurrentGetNextFile_NoDuplicates()
        {
            // Arrange
            for (int i = 0; i < 10; i++)
            {
                var file = new FileMetadata
                {
                    FileKey = $"file-{i:D3}",
                    TenantId = "tenant-001",
                    Status = FileProcessingStatus.Pending,
                    CreatedAt = DateTime.UtcNow.AddMinutes(-i)
                };
                await _repository.AddOrUpdateAsync(file, CancellationToken.None);
            }

            // Act - simulate 5 threads concurrently getting files
            var tasks = new List<Task<FileLocation?>>();
            for (int i = 0; i < 5; i++)
            {
                tasks.Add(Task.Run(async () =>
                    await _scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None)));
            }

            var locations = await Task.WhenAll(tasks);

            // Assert - all file keys should be unique
            var nonNullLocations = locations.Where(l => l != null).ToList();
            var fileKeys = nonNullLocations.Select(l => l!.FileKey).ToList();
            Assert.Equal(5, fileKeys.Distinct().Count());

            // All should be marked as processing
            foreach (var location in nonNullLocations)
            {
                Assert.NotNull(location);
                Assert.Equal(FileProcessingStatus.Processing, location.Status);
            }
        }

        [Fact]
        public async Task MarkAsProcessingAsync_ThrowsWhenAlreadyProcessing()
        {
            // Arrange
            var file = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Processing
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            // Act & Assert
            await Assert.ThrowsAsync<FileAlreadyProcessingException>(() =>
                _scheduler.MarkAsProcessingAsync("tenant-001", "file-001", CancellationToken.None));
        }

        [Fact]
        public async Task MarkAsProcessingAsync_ThrowsWhenStatusIsNotPending()
        {
            var file = new FileMetadata
            {
                FileKey = "file-failed",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Failed,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1)
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                _scheduler.MarkAsProcessingAsync("tenant-001", "file-failed", CancellationToken.None));

            var metadata = await _repository.GetAsync("tenant-001", "file-failed", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Failed, metadata!.Status);
            Assert.Null(metadata.ProcessingStartTime);
        }

        [Fact]
        public async Task MarkAsProcessingAsync_ThrowsWhenRetryDelayHasNotElapsed()
        {
            var availableAt = DateTime.UtcNow.AddMinutes(10);
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "file-delayed",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                AvailableForProcessingAt = availableAt,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1)
            }, CancellationToken.None);

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                _scheduler.MarkAsProcessingAsync("tenant-001", "file-delayed", CancellationToken.None));

            Assert.Contains("not available for processing", ex.Message);

            var metadata = await _repository.GetAsync("tenant-001", "file-delayed", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Pending, metadata!.Status);
            Assert.Equal(availableAt, metadata.AvailableForProcessingAt);
            Assert.Null(metadata.ProcessingStartTime);
        }

        [Fact]
        public async Task MarkAsProcessingAsync_ConcurrentCalls_OnlyOneSucceeds()
        {
            var file = new FileMetadata
            {
                FileKey = "file-race",
                TenantId = "tenant-001",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1)
            };

            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            var tasks = Enumerable.Range(0, 16)
                .Select(async _ =>
                {
                    try
                    {
                        await _scheduler.MarkAsProcessingAsync("tenant-001", "file-race", CancellationToken.None);
                        return (Exception?)null;
                    }
                    catch (Exception ex)
                    {
                        return ex;
                    }
                })
                .ToArray();

            var results = await Task.WhenAll(tasks);

            Assert.Single(results, result => result == null);
            foreach (var ex in results.Where(result => result != null))
                Assert.IsType<FileAlreadyProcessingException>(ex);

            var metadata = await _repository.GetAsync("tenant-001", "file-race", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Processing, metadata!.Status);
            Assert.NotNull(metadata.ProcessingStartTime);
        }

        [Fact]
        public async Task MarkAsFailedAsync_RequiresTenantScopedLease()
        {
            var processingStart = DateTime.UtcNow;

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "cross-tenant-file",
                TenantId = "tenant-002",
                Status = FileProcessingStatus.Processing,
                RetryCount = 0,
                ProcessingStartTime = processingStart
            }, CancellationToken.None);

            await _scheduler.MarkAsFailedAsync(
                CreateLease("tenant-002", "cross-tenant-file", processingStart),
                "cross-tenant failure",
                CancellationToken.None);

            var metadata = await _repository.GetAsync("tenant-002", "cross-tenant-file", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Pending, metadata!.Status);
            Assert.Equal(1, metadata.RetryCount);
            Assert.Equal("cross-tenant failure", metadata.LastError);
        }

        [Fact]
        public async Task GetFileStatusAsync_ThrowsWhenFileNotFound()
        {
            // Act & Assert
            // Fix 2: GetFileStatusAsync now throws FileNotFoundException (not FileAlreadyProcessingException)
            // when the file key does not exist in any tenant's metadata.
            await Assert.ThrowsAsync<FileNotFoundException>(() =>
                _scheduler.GetFileStatusAsync("tenant-001", "nonexistent", CancellationToken.None));
        }

        [Fact]
        public async Task GetNextFileForProcessingAsync_ReturnsPendingFileWithoutPhysicalExistenceCheck()
        {
            // Arrange
            // File.Exists is intentionally removed from the hot allocation path.
            // Physical-file existence is now validated by CleanupOrphanedMetadataAsync
            // (maintenance path), not on every GetNext call.
            var file1 = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                PhysicalPath = "/test/missing-file.txt", // Physical file absent — scheduler no longer checks
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-10)
            };

            var file2 = new FileMetadata
            {
                FileKey = "file-002",
                TenantId = "tenant-001",
                PhysicalPath = Path.Combine(_metadataDir, "existing-file.txt"),
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-5)
            };

            await _repository.AddOrUpdateAsync(file1, CancellationToken.None);
            await _repository.AddOrUpdateAsync(file2, CancellationToken.None);

            // Act — scheduler returns the oldest Pending file (FIFO), regardless of physical existence
            var location = await _scheduler.GetNextFileForProcessingAsync(_tenant.Object, CancellationToken.None);

            // Assert — file-001 is returned first (oldest CreatedAt); no file is skipped or removed
            Assert.NotNull(location);
            Assert.Equal("file-001", location.FileKey);

            // file-001 metadata still present (not removed by the scheduler)
            var metadata1 = await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None);
            Assert.NotNull(metadata1);
            Assert.Equal(FileProcessingStatus.Processing, metadata1.Status);
        }

        [Fact]
        public async Task GetNextBatchForProcessingAsync_ReturnsAllPendingFilesWithoutPhysicalExistenceCheck()
        {
            // Arrange
            // File.Exists is intentionally removed from the hot allocation path.
            // Physical-file existence is now validated by CleanupOrphanedMetadataAsync.
            var file1 = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                PhysicalPath = "/test/missing-file1.txt", // Physical file absent — scheduler no longer checks
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-10)
            };

            var file2 = new FileMetadata
            {
                FileKey = "file-002",
                TenantId = "tenant-001",
                PhysicalPath = Path.Combine(_metadataDir, "existing-file.txt"),
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-5)
            };

            var file3 = new FileMetadata
            {
                FileKey = "file-003",
                TenantId = "tenant-001",
                PhysicalPath = "/test/missing-file3.txt", // Physical file absent — scheduler no longer checks
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow.AddMinutes(-3)
            };

            await _repository.AddOrUpdateAsync(file1, CancellationToken.None);
            await _repository.AddOrUpdateAsync(file2, CancellationToken.None);
            await _repository.AddOrUpdateAsync(file3, CancellationToken.None);

            // Act — all 3 files are returned; no existence check is performed
            var locations = await _scheduler.GetNextBatchForProcessingAsync(_tenant.Object, 3, CancellationToken.None);

            // Assert — all 3 files allocated as Processing
            var list = locations.ToList();
            Assert.Equal(3, list.Count);
            Assert.Contains(list, l => l.FileKey == "file-001");
            Assert.Contains(list, l => l.FileKey == "file-002");
            Assert.Contains(list, l => l.FileKey == "file-003");

            // All metadata records still present (none removed by the scheduler)
            Assert.NotNull(await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None));
            Assert.NotNull(await _repository.GetAsync("tenant-001", "file-003", CancellationToken.None));
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_RemovesMetadataForMissingFiles()
        {
            // Arrange
            var file1 = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                PhysicalPath = "/test/missing-file1.txt", // File doesn't exist
                Status = FileProcessingStatus.Pending
            };

            var physicalPath2 = Path.Combine(_metadataDir, "existing-file2.txt");
            var file2 = new FileMetadata
            {
                FileKey = "file-002",
                TenantId = "tenant-001",
                PhysicalPath = physicalPath2,
                Status = FileProcessingStatus.Pending
            };

            var file3 = new FileMetadata
            {
                FileKey = "file-003",
                TenantId = "tenant-001",
                PhysicalPath = "/test/missing-file3.txt", // File doesn't exist
                Status = FileProcessingStatus.Processing
            };

            // Only create physical file for file2
            _fileSystem.File.WriteAllText(physicalPath2, "test content");

            await _repository.AddOrUpdateAsync(file1, CancellationToken.None);
            await _repository.AddOrUpdateAsync(file2, CancellationToken.None);
            await _repository.AddOrUpdateAsync(file3, CancellationToken.None);

            // Act
            var removedCount = await _scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            // Assert
            Assert.Equal(2, removedCount);

            // Verify orphaned metadata removed
            Assert.Null(await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None));
            Assert.NotNull(await _repository.GetAsync("tenant-001", "file-002", CancellationToken.None)); // Should exist
            Assert.Null(await _repository.GetAsync("tenant-001", "file-003", CancellationToken.None));
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_RemovesAllMissingRowsAcrossPagesInSingleRun()
        {
            const int fileCount = 501;
            var createdAt = DateTime.UtcNow.AddMinutes(-10);

            for (var i = 0; i < fileCount; i++)
            {
                await _repository.AddOrUpdateAsync(new FileMetadata
                {
                    FileKey = $"missing-{i:D4}",
                    TenantId = "tenant-001",
                    PhysicalPath = Path.Combine(_metadataDir, $"missing-{i:D4}.dat"),
                    CreatedAt = createdAt.AddTicks(i),
                    Status = FileProcessingStatus.Completed,
                    CompletedAt = createdAt.AddMinutes(1)
                }, CancellationToken.None);
            }

            var removedCount = await _scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(fileCount, removedCount);
            Assert.Empty(await _repository.GetByTenantAsync("tenant-001", CancellationToken.None));
        }

        private sealed class CountingRecoveryService : IProcessingTimeoutRecoveryService
        {
            private int _callCount;

            public int CallCount => Volatile.Read(ref _callCount);

            public Task<ProcessingTimeoutRecoveryResult> RecoverTimedOutFilesAsync(
                string tenantId,
                int batchSize,
                DateTime nowUtc,
                TimeSpan timeout,
                CancellationToken ct = default)
            {
                Interlocked.Increment(ref _callCount);
                return Task.FromResult(new ProcessingTimeoutRecoveryResult(true, 0, 0));
            }
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_CorrectsPhysicalPathCasingInsteadOfRemovingMetadata()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>(MockBehavior.Strict);
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>(MockBehavior.Strict);
            var volumeRegistry = new StorageVolumeRegistry();
            var volume = new Mock<IStorageVolume>(MockBehavior.Strict);
            var tenantRoot = Path.Combine(_metadataDir, "tenant-001");
            var actualPath = Path.Combine(tenantRoot, "CaseScheduler.dat");
            var mismatchedCasePath = Path.Combine(tenantRoot, "casescheduler.dat");

            _fileSystem.Directory.CreateDirectory(tenantRoot);
            _fileSystem.File.WriteAllText(actualPath, "content");

            volume.SetupGet(v => v.VolumeId).Returns("vol-001");
            volume.SetupGet(v => v.IsHealthy).Returns(true);
            volume.SetupGet(v => v.MountPath).Returns(_metadataDir);
            volume.SetupGet(v => v.ShardingDepth).Returns(0);
            volume.Setup(v => v.BuildPhysicalPath("tenant-001", "CaseScheduler", ".dat")).Returns(actualPath);
            volumeRegistry.Register(volume.Object);

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "CaseScheduler",
                TenantId = "tenant-001",
                VolumeId = "vol-001",
                PhysicalPath = mismatchedCasePath,
                DirectoryPath = "/",
                FileExtension = ".dat",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                volumeRegistry: volumeRegistry,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removedCount = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            var updated = await _repository.GetAsync("tenant-001", "CaseScheduler", CancellationToken.None);
            Assert.NotNull(updated);

            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                Assert.Equal(mismatchedCasePath, updated!.PhysicalPath);
            else
                Assert.Equal(actualPath, updated!.PhysicalPath);

            Assert.Equal(0, removedCount);
            tenantQuotaManager.VerifyNoOtherCalls();
            directoryQuotaManager.VerifyNoOtherCalls();
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_ReturnsZeroWhenNoTenantExists()
        {
            // A fresh install has no tenant databases yet. The budgeted scan must return cleanly
            // instead of failing on the emptied tenant list.
            var removedCount = await _scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(0, removedCount);
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_ReturnsZeroWhenNoOrphans()
        {
            // Arrange
            var physicalPath = Path.Combine(_metadataDir, "existing-file3.txt");
            var file = new FileMetadata
            {
                FileKey = "file-001",
                TenantId = "tenant-001",
                PhysicalPath = physicalPath,
                Status = FileProcessingStatus.Pending
            };

            _fileSystem.File.WriteAllText(physicalPath, "test content");
            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            // Act
            var removedCount = await _scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            // Assert
            Assert.Equal(0, removedCount);
            Assert.NotNull(await _repository.GetAsync("tenant-001", "file-001", CancellationToken.None));
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_RemovesMissingRowsForColdTenantsLoadedFromDisk()
        {
            var coldTenantId = $"tenant-cold-{Guid.NewGuid():N}";

            using (var seedRepository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir,
                enableBackgroundPersistence: false))
            {
                await seedRepository.AddOrUpdateAsync(new FileMetadata
                {
                    FileKey = "cold-file",
                    TenantId = coldTenantId,
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(_metadataDir, "missing-cold-file.dat"),
                    DirectoryPath = "/",
                    Status = FileProcessingStatus.Pending,
                    CreatedAt = DateTime.UtcNow
                }, CancellationToken.None);
            }

            await TestFileWaits.ReleaseFileHandlesAsync(Path.Combine(_metadataDir, coldTenantId, "metadata.db"));
            SqliteConnection.ClearAllPools();

            var tenantQuotaManager = new Mock<ITenantQuotaManager>(MockBehavior.Strict);
            tenantQuotaManager
                .Setup(m => m.DecrementFileCountAsync(coldTenantId, It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>(MockBehavior.Strict);
            directoryQuotaManager
                .Setup(m => m.DecrementFileCountAsync(coldTenantId, "/", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            using (var reopenedRepository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir,
                enableBackgroundPersistence: false))
            {
                var scheduler = new FileScheduler(
                    reopenedRepository,
                    _fileSystem,
                    _logger.Object,
                    tenantQuotaManager: tenantQuotaManager.Object,
                    directoryQuotaManager: directoryQuotaManager.Object,
                    allowLegacyNonJournalMode: true);

                var removedCount = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

                Assert.Equal(1, removedCount);
                Assert.Null(await reopenedRepository.GetAsync(coldTenantId, "cold-file", CancellationToken.None));
            }

            tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync(coldTenantId, It.IsAny<CancellationToken>()),
                Times.Once);
            directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync(coldTenantId, "/", It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_RemovesAllRowsSharingMissingPhysicalPath()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>(MockBehavior.Strict);
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>(MockBehavior.Strict);
            var sharedMissingPath = Path.Combine(_metadataDir, "shared-missing-file.dat");

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "dup-file-001",
                TenantId = "tenant-001",
                PhysicalPath = sharedMissingPath,
                DirectoryPath = "/",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "dup-file-002",
                TenantId = "tenant-001",
                PhysicalPath = sharedMissingPath,
                DirectoryPath = "/",
                Status = FileProcessingStatus.Failed,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            tenantQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", "/", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removedCount = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(2, removedCount);
            Assert.Null(await _repository.GetAsync("tenant-001", "dup-file-001", CancellationToken.None));
            Assert.Null(await _repository.GetAsync("tenant-001", "dup-file-002", CancellationToken.None));
            tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Exactly(2));
            directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", "/", It.IsAny<CancellationToken>()),
                Times.Exactly(2));
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_DoesNotDecrementQuotaForDeadLetteredRows()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>(MockBehavior.Strict);
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>(MockBehavior.Strict);

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "deadletter-orphan",
                TenantId = "tenant-001",
                PhysicalPath = Path.Combine(_metadataDir, "missing-deadlettered-file.dat"),
                DirectoryPath = "/deadletter",
                Status = FileProcessingStatus.DeadLettered,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "pending-orphan",
                TenantId = "tenant-001",
                PhysicalPath = Path.Combine(_metadataDir, "missing-pending-file.dat"),
                DirectoryPath = "/deadletter",
                Status = FileProcessingStatus.Pending,
                CreatedAt = DateTime.UtcNow
            }, CancellationToken.None);

            tenantQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", "/deadletter", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removedCount = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(2, removedCount);
            Assert.Null(await _repository.GetAsync("tenant-001", "deadletter-orphan", CancellationToken.None));
            Assert.Null(await _repository.GetAsync("tenant-001", "pending-orphan", CancellationToken.None));
            tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", "/deadletter", It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_AppliesDeleteSucceededProjectionBeforeRemovingMissingRows()
        {
            var tenantQuotaManager = new Mock<ITenantQuotaManager>(MockBehavior.Strict);
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>(MockBehavior.Strict);

            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "delete-succeeded-orphan",
                TenantId = "tenant-001",
                PhysicalPath = Path.Combine(_metadataDir, "missing-delete-succeeded-file.dat"),
                DirectoryPath = "/done",
                Status = FileProcessingStatus.DeleteSucceeded,
                CompletedAt = DateTime.UtcNow.AddMinutes(-5),
                DeleteSucceededAt = DateTime.UtcNow.AddMinutes(-4),
                CreatedAt = DateTime.UtcNow.AddMinutes(-10)
            }, CancellationToken.None);

            tenantQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            directoryQuotaManager
                .Setup(m => m.DecrementFileCountAsync("tenant-001", "/done", It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                tenantQuotaManager: tenantQuotaManager.Object,
                directoryQuotaManager: directoryQuotaManager.Object,
                allowLegacyNonJournalMode: true);

            var removedCount = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(1, removedCount);
            Assert.Null(await _repository.GetAsync("tenant-001", "delete-succeeded-orphan", CancellationToken.None));
            tenantQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", It.IsAny<CancellationToken>()),
                Times.Once);
            directoryQuotaManager.Verify(
                m => m.DecrementFileCountAsync("tenant-001", "/done", It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_RemovesOnlyUpToScanBudgetPerRun()
        {
            const int totalFiles = 1200;
            var createdAt = DateTime.UtcNow.AddHours(-1);

            for (var i = 0; i < totalFiles; i++)
            {
                await _repository.AddOrUpdateAsync(new FileMetadata
                {
                    FileKey = $"budget-{i:D4}",
                    TenantId = "tenant-001",
                    PhysicalPath = Path.Combine(_metadataDir, $"budget-{i:D4}.dat"),
                    CreatedAt = createdAt.AddTicks(i),
                    Status = FileProcessingStatus.Completed,
                    CompletedAt = createdAt.AddMinutes(1)
                }, CancellationToken.None);
            }

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                allowLegacyNonJournalMode: true,
                maxOrphanMetadataScanPerRun: 500);

            var removedCount = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            // A bounded run must stop at the budget instead of walking the whole tenant: this scan
            // shares the cleanup loop with physical deletion, and an unbounded walk starved it.
            Assert.Equal(500, removedCount);
            Assert.Equal(totalFiles - 500, (await _repository.GetByTenantAsync("tenant-001", CancellationToken.None)).Count());
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_ResumesBudgetedScanAcrossRunsWithoutStarvingTail()
        {
            const int totalFiles = 1200;
            var createdAt = DateTime.UtcNow.AddHours(-1);

            for (var i = 0; i < totalFiles; i++)
            {
                await _repository.AddOrUpdateAsync(new FileMetadata
                {
                    FileKey = $"resume-{i:D4}",
                    TenantId = "tenant-001",
                    PhysicalPath = Path.Combine(_metadataDir, $"resume-{i:D4}.dat"),
                    CreatedAt = createdAt.AddTicks(i),
                    Status = FileProcessingStatus.Completed,
                    CompletedAt = createdAt.AddMinutes(1)
                }, CancellationToken.None);
            }

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                allowLegacyNonJournalMode: true,
                maxOrphanMetadataScanPerRun: 500);

            // Each run must resume where the previous one stopped. Re-reading the head every time
            // would leave the tail of the table permanently unscanned.
            var first = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);
            var second = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);
            var third = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(500, first);
            Assert.Equal(500, second);
            Assert.Equal(200, third);
            Assert.Empty(await _repository.GetByTenantAsync("tenant-001", CancellationToken.None));
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_ConvergesAcrossAllTenantsWhenBudgetIsSmallerThanOneTenant()
        {
            const int perTenant = 600;
            var createdAt = DateTime.UtcNow.AddHours(-1);

            foreach (var tenantId in new[] { "tenant-001", "tenant-002" })
            {
                for (var i = 0; i < perTenant; i++)
                {
                    await _repository.AddOrUpdateAsync(new FileMetadata
                    {
                        FileKey = $"rotate-{i:D4}",
                        TenantId = tenantId,
                        PhysicalPath = Path.Combine(_metadataDir, tenantId, $"rotate-{i:D4}.dat"),
                        CreatedAt = createdAt.AddTicks(i),
                        Status = FileProcessingStatus.Completed,
                        CompletedAt = createdAt.AddMinutes(1)
                    }, CancellationToken.None);
                }
            }

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                allowLegacyNonJournalMode: true,
                maxOrphanMetadataScanPerRun: 500);

            // A budget smaller than one tenant's row count must not let the first tenant in the list
            // consume every run: the starting tenant rotates, and each tenant keeps its own cursor.
            var removed = 0;
            for (var run = 0; run < 4; run++)
                removed += await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(perTenant * 2, removed);
            Assert.Empty(await _repository.GetByTenantAsync("tenant-001", CancellationToken.None));
            Assert.Empty(await _repository.GetByTenantAsync("tenant-002", CancellationToken.None));
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_UnlimitedBudgetStillRemovesEveryRow()
        {
            const int totalFiles = 501;
            var createdAt = DateTime.UtcNow.AddHours(-1);

            for (var i = 0; i < totalFiles; i++)
            {
                await _repository.AddOrUpdateAsync(new FileMetadata
                {
                    FileKey = $"unlimited-{i:D4}",
                    TenantId = "tenant-001",
                    PhysicalPath = Path.Combine(_metadataDir, $"unlimited-{i:D4}.dat"),
                    CreatedAt = createdAt.AddTicks(i),
                    Status = FileProcessingStatus.Completed,
                    CompletedAt = createdAt.AddMinutes(1)
                }, CancellationToken.None);
            }

            // Zero means unlimited — the documented opt-out that restores pre-change behaviour.
            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                allowLegacyNonJournalMode: true,
                maxOrphanMetadataScanPerRun: 0);

            var removedCount = await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(totalFiles, removedCount);
            Assert.Empty(await _repository.GetByTenantAsync("tenant-001", CancellationToken.None));
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_SkipsRowsDeletedConcurrentlyInsteadOfSkippingScan()
        {
            // Keyset paging must not lose rows when a row earlier in the ordering disappears mid-scan,
            // which is what offset paging does (all later rows shift down one position).
            const int totalFiles = 600;
            var createdAt = DateTime.UtcNow.AddHours(-1);

            for (var i = 0; i < totalFiles; i++)
            {
                await _repository.AddOrUpdateAsync(new FileMetadata
                {
                    FileKey = $"shift-{i:D4}",
                    TenantId = "tenant-001",
                    PhysicalPath = Path.Combine(_metadataDir, $"shift-{i:D4}.dat"),
                    CreatedAt = createdAt.AddTicks(i),
                    Status = FileProcessingStatus.Completed,
                    CompletedAt = createdAt.AddMinutes(1)
                }, CancellationToken.None);
            }

            // Drop a row from the very front of the ordering before the scan runs.
            await _repository.RemoveAsync("tenant-001", "shift-0000", CancellationToken.None);

            var removedCount = await _scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.Equal(totalFiles - 1, removedCount);
            Assert.Empty(await _repository.GetByTenantAsync("tenant-001", CancellationToken.None));
        }

        [Theory]
        [InlineData(1)]
        [InlineData(250)]
        [InlineData(499)]
        public async Task CleanupOrphanedMetadataAsync_BudgetSmallerThanOnePageStillAdvancesCursor(int budget)
        {
            // Regression: the saved cursor is a page boundary, so a run that stopped mid-page left it
            // unchanged and the next run re-read the same rows forever. Any budget below one page used
            // to strand every orphan past the first page. The constructor rounds the budget up to whole
            // pages, so a sub-page value must still drain the tenant across runs.
            const int totalFiles = 1300;
            const int firstOrphan = 1000;
            var createdAt = DateTime.UtcNow.AddHours(-1);

            for (var i = 0; i < totalFiles; i++)
            {
                var physicalPath = Path.Combine(_metadataDir, $"subpage-{i:D4}.dat");
                if (i < firstOrphan)
                    _fileSystem.File.WriteAllText(physicalPath, "x");

                await _repository.AddOrUpdateAsync(new FileMetadata
                {
                    FileKey = $"subpage-{i:D4}",
                    TenantId = "tenant-001",
                    DirectoryPath = "/docs",
                    PhysicalPath = physicalPath,
                    CreatedAt = createdAt.AddTicks(i),
                    Status = FileProcessingStatus.Completed,
                    CompletedAt = createdAt.AddMinutes(1)
                }, CancellationToken.None);
            }

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                allowLegacyNonJournalMode: true,
                maxOrphanMetadataScanPerRun: budget);

            var removed = 0;
            for (var run = 0; run < 10; run++)
                removed += await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            var remaining = (await _repository.GetByTenantAsync("tenant-001", CancellationToken.None)).ToList();

            Assert.Equal(totalFiles - firstOrphan, removed);
            Assert.All(remaining, metadata => Assert.True(
                metadata.FileKey.CompareTo($"subpage-{firstOrphan:D4}") < 0,
                $"tail orphan {metadata.FileKey} was never reconciled with budget {budget}"));
            Assert.Equal(firstOrphan, remaining.Count);
        }

        [Theory]
        [InlineData(-1)]
        [InlineData(int.MinValue)]
        public void Constructor_WithNegativeOrphanMetadataScanBudget_Throws(int budget)
        {
            // Zero is the documented "unlimited" sentinel, so a negative value must not be clamped to
            // it. Clamping would silently disable the bound the option exists to provide.
            var ex = Assert.Throws<ArgumentOutOfRangeException>(() => new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                allowLegacyNonJournalMode: true,
                maxOrphanMetadataScanPerRun: budget));

            Assert.Contains("MaxOrphanMetadataScanPerRun", ex.Message);
        }

        [Fact]
        public async Task CleanupOrphanedMetadataAsync_ForgetsCursorOfTenantThatNoLongerExists()
        {
            // A tenant that disappears mid-scan must not leave its resume cursor behind for the
            // lifetime of the process.
            const int totalFiles = 700;
            var createdAt = DateTime.UtcNow.AddHours(-1);

            for (var i = 0; i < totalFiles; i++)
            {
                await _repository.AddOrUpdateAsync(new FileMetadata
                {
                    FileKey = $"gone-{i:D4}",
                    TenantId = "tenant-gone",
                    PhysicalPath = Path.Combine(_metadataDir, $"gone-{i:D4}.dat"),
                    CreatedAt = createdAt.AddTicks(i),
                    Status = FileProcessingStatus.Completed,
                    CompletedAt = createdAt.AddMinutes(1)
                }, CancellationToken.None);
            }

            var scheduler = new FileScheduler(
                _repository,
                _fileSystem,
                _logger.Object,
                allowLegacyNonJournalMode: true,
                maxOrphanMetadataScanPerRun: 500);

            // First run stops at the budget and therefore leaves a cursor for tenant-gone.
            await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            var cursorsField = typeof(FileScheduler).GetField(
                "_orphanScanCursors",
                System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            Assert.True(ContainsCursor(cursorsField.GetValue(scheduler)!, "tenant-gone"));

            // Drop every remaining row for the tenant so it no longer reports any projected tenant id.
            foreach (var metadata in (await _repository.GetByTenantAsync("tenant-gone", CancellationToken.None)).ToList())
                await _repository.RemoveAsync("tenant-gone", metadata.FileKey, CancellationToken.None);

            await scheduler.CleanupOrphanedMetadataAsync(CancellationToken.None);

            Assert.False(ContainsCursor(cursorsField.GetValue(scheduler)!, "tenant-gone"));
        }

        private static bool ContainsCursor(object cursors, string tenantId)
        {
            var dictionary = (System.Collections.IDictionary)cursors;
            return dictionary.Contains(tenantId);
        }
    }
}
