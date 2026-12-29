using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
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
    public sealed class StoragePoolLeaseTransitionTests : IDisposable
    {
        private readonly IFileSystem _fileSystem;
        private readonly MetadataRepository _repository;
        private readonly CountingProjectionStore _projectionStore;
        private readonly Mock<IQueueEventJournal> _journal;
        private readonly Mock<ITenantQuotaManager> _tenantQuotaManager;
        private readonly Mock<IDirectoryQuotaManager> _directoryQuotaManager;
        private readonly Mock<ITenantManager> _tenantManager;
        private readonly Mock<ILogger<FileScheduler>> _schedulerLogger;
        private readonly Mock<ILogger<StoragePool>> _poolLogger;
        private readonly FileScheduler _scheduler;
        private readonly StoragePool _storagePool;
        private readonly string _metadataPath;

        public StoragePoolLeaseTransitionTests()
        {
            _fileSystem = new System.IO.Abstractions.FileSystem();
            _metadataPath = Path.Combine(Path.GetTempPath(), $"locus-test-lease-transition-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(_metadataPath);

            _repository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataPath,
                enableBackgroundPersistence: false);
            _projectionStore = new CountingProjectionStore(new MetadataRepositoryQueueProjectionStore(_repository));
            _journal = new Mock<IQueueEventJournal>();
            _journal
                .Setup(journal => journal.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            _journal
                .Setup(journal => journal.AppendBatchAsync(It.IsAny<IReadOnlyList<QueueEventRecord>>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            _tenantQuotaManager = new Mock<ITenantQuotaManager>();
            _directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            _tenantManager = new Mock<ITenantManager>();
            _schedulerLogger = new Mock<ILogger<FileScheduler>>();
            _poolLogger = new Mock<ILogger<StoragePool>>();

            _scheduler = new FileScheduler(
                _projectionStore,
                _fileSystem,
                _schedulerLogger.Object,
                queueEventJournal: _journal.Object);
            _storagePool = new StoragePool(
                _repository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                _scheduler,
                _poolLogger.Object,
                queueEventJournal: _journal.Object,
                projectionStore: _projectionStore);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WithBuiltInScheduler_UsesSingleProjectionLookup()
        {
            var processingStart = DateTime.UtcNow;
            await AddProcessingFileAsync("complete-once", processingStart);
            _projectionStore.Reset();

            await _storagePool.MarkAsCompletedAsync(
                CreateLease("complete-once", processingStart),
                CancellationToken.None);

            Assert.Equal(1, _projectionStore.GetProjectedFileCallCount);
            var metadata = await _repository.GetAsync("tenant-001", "complete-once", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Completed, metadata!.Status);
            Assert.Null(metadata.ProcessingStartTime);
            Assert.NotNull(metadata.CompletedAt);
            _journal.Verify(
                journal => journal.AppendBatchAsync(
                    It.Is<IReadOnlyList<QueueEventRecord>>(records =>
                        records.Count == 2
                        && records[0].EventType == QueueEventType.ProcessingCompleted
                        && records[1].EventType == QueueEventType.DeleteRequested),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task MarkAsFailedAsync_WithBuiltInScheduler_UsesSingleProjectionLookup()
        {
            var processingStart = DateTime.UtcNow;
            await AddProcessingFileAsync("failed-once", processingStart);
            _projectionStore.Reset();

            await _storagePool.MarkAsFailedAsync(
                CreateLease("failed-once", processingStart),
                "decode failed",
                CancellationToken.None);

            Assert.Equal(1, _projectionStore.GetProjectedFileCallCount);
            var metadata = await _repository.GetAsync("tenant-001", "failed-once", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Pending, metadata!.Status);
            Assert.Equal(1, metadata.RetryCount);
            Assert.Equal("decode failed", metadata.LastError);
            Assert.Null(metadata.ProcessingStartTime);
            _journal.Verify(
                journal => journal.AppendAsync(
                    It.Is<QueueEventRecord>(record =>
                        record.EventType == QueueEventType.ProcessingFailed
                        && record.FileKey == "failed-once"),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task MarkAsCompletedAsync_WithBuiltInScheduler_AfterSameLeaseFailed_CompletesReleasedLease()
        {
            var processingStart = DateTime.UtcNow;
            await AddProcessingFileAsync("released-complete", processingStart);
            var lease = CreateLease("released-complete", processingStart);
            await _storagePool.MarkAsFailedAsync(lease, "decode failed", CancellationToken.None);
            _projectionStore.Reset();
            _journal.Invocations.Clear();

            await _storagePool.MarkAsCompletedAsync(lease, CancellationToken.None);

            Assert.Equal(1, _projectionStore.GetProjectedFileCallCount);
            var metadata = await _repository.GetAsync("tenant-001", "released-complete", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Completed, metadata!.Status);
            Assert.Null(metadata.ProcessingStartTime);
            Assert.Null(metadata.LastError);
            Assert.NotNull(metadata.CompletedAt);
            _journal.Verify(
                journal => journal.AppendBatchAsync(
                    It.Is<IReadOnlyList<QueueEventRecord>>(records =>
                        records.Count == 2
                        && records[0].EventType == QueueEventType.ProcessingCompleted
                        && records[0].ProcessingStartTimeUtc == processingStart
                        && records[1].EventType == QueueEventType.DeleteRequested),
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task MarkAsFailedAsync_WithBuiltInScheduler_AfterSameLeaseCompleted_IsIdempotent()
        {
            var processingStart = DateTime.UtcNow;
            await AddProcessingFileAsync("completed-then-failed", processingStart);
            var lease = CreateLease("completed-then-failed", processingStart);
            await _storagePool.MarkAsCompletedAsync(lease, CancellationToken.None);
            _projectionStore.Reset();
            _journal.Invocations.Clear();

            await _storagePool.MarkAsFailedAsync(lease, "late failure", CancellationToken.None);

            Assert.Equal(1, _projectionStore.GetProjectedFileCallCount);
            var metadata = await _repository.GetAsync("tenant-001", "completed-then-failed", CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.Equal(FileProcessingStatus.Completed, metadata!.Status);
            Assert.Equal(0, metadata.RetryCount);
            Assert.Null(metadata.LastError);
            _journal.Verify(
                journal => journal.AppendAsync(It.IsAny<QueueEventRecord>(), It.IsAny<CancellationToken>()),
                Times.Never);
            _journal.Verify(
                journal => journal.AppendBatchAsync(It.IsAny<IReadOnlyList<QueueEventRecord>>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task LegacyMode_WithBuiltInScheduler_CompletesAndFailsLeases()
        {
            var legacyScheduler = new FileScheduler(
                _projectionStore,
                _fileSystem,
                _schedulerLogger.Object,
                allowLegacyNonJournalMode: true);
            var legacyPool = new StoragePool(
                _repository,
                _tenantQuotaManager.Object,
                _directoryQuotaManager.Object,
                _tenantManager.Object,
                legacyScheduler,
                _poolLogger.Object,
                allowLegacyNonJournalMode: true,
                projectionStore: _projectionStore);

            var firstStart = DateTime.UtcNow;
            await AddProcessingFileAsync("legacy-complete", firstStart);
            await legacyPool.MarkAsCompletedAsync(
                CreateLease("legacy-complete", firstStart),
                CancellationToken.None);

            var completed = await _repository.GetAsync("tenant-001", "legacy-complete", CancellationToken.None);
            Assert.NotNull(completed);
            Assert.Equal(FileProcessingStatus.Completed, completed!.Status);

            var secondStart = DateTime.UtcNow;
            await AddProcessingFileAsync("legacy-fail", secondStart);
            await legacyPool.MarkAsFailedAsync(
                CreateLease("legacy-fail", secondStart),
                "legacy failure",
                CancellationToken.None);

            var failed = await _repository.GetAsync("tenant-001", "legacy-fail", CancellationToken.None);
            Assert.NotNull(failed);
            Assert.Equal(FileProcessingStatus.Pending, failed!.Status);
            Assert.Equal(1, failed.RetryCount);
            Assert.Equal("legacy failure", failed.LastError);
        }

        private async Task AddProcessingFileAsync(string fileKey, DateTime processingStart)
        {
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = fileKey,
                TenantId = "tenant-001",
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(_metadataPath, fileKey + ".bin"),
                DirectoryPath = "/",
                FileSize = 8,
                CreatedAt = processingStart.AddMinutes(-1),
                Status = FileProcessingStatus.Processing,
                ProcessingStartTime = processingStart
            }, CancellationToken.None);
        }

        private static FileProcessingLease CreateLease(string fileKey, DateTime processingStart)
        {
            return new FileProcessingLease
            {
                TenantId = "tenant-001",
                FileKey = fileKey,
                ProcessingStartTimeUtc = processingStart
            };
        }

        public void Dispose()
        {
            _repository.Dispose();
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

        private sealed class CountingProjectionStore : IQueueProjectionStore
        {
            private readonly IQueueProjectionStore _inner;
            private int _getProjectedFileCalls;

            public CountingProjectionStore(IQueueProjectionStore inner)
            {
                _inner = inner ?? throw new ArgumentNullException(nameof(inner));
            }

            public int GetProjectedFileCallCount => Volatile.Read(ref _getProjectedFileCalls);

            public void Reset()
            {
                Interlocked.Exchange(ref _getProjectedFileCalls, 0);
            }

            public Task<IReadOnlyList<string>> GetProjectedTenantIdsAsync(CancellationToken ct = default)
            {
                return _inner.GetProjectedTenantIdsAsync(ct);
            }

            public Task<FileMetadata?> LeaseNextPendingFileAsync(string tenantId, CancellationToken ct = default)
            {
                return _inner.LeaseNextPendingFileAsync(tenantId, ct);
            }

            public Task<IReadOnlyList<FileMetadata>> LeaseNextPendingBatchAsync(
                string tenantId,
                int batchSize,
                CancellationToken ct = default)
            {
                return _inner.LeaseNextPendingBatchAsync(tenantId, batchSize, ct);
            }

            public Task<FileMetadata?> GetProjectedFileAsync(
                string tenantId,
                string fileKey,
                CancellationToken ct = default)
            {
                Interlocked.Increment(ref _getProjectedFileCalls);
                return _inner.GetProjectedFileAsync(tenantId, fileKey, ct);
            }

            public Task<FileMetadata?> TryUpdateProjectedProcessingFileAsync(
                string tenantId,
                string fileKey,
                DateTime expectedProcessingStartTimeUtc,
                Func<FileMetadata, FileMetadata> updateFactory,
                CancellationToken ct = default)
            {
                return _inner.TryUpdateProjectedProcessingFileAsync(
                    tenantId,
                    fileKey,
                    expectedProcessingStartTimeUtc,
                    updateFactory,
                    ct);
            }

            public Task<FileMetadata?> TryMarkProjectedPendingFileAsProcessingAsync(
                string tenantId,
                string fileKey,
                DateTime processingStartTimeUtc,
                CancellationToken ct = default)
            {
                return _inner.TryMarkProjectedPendingFileAsProcessingAsync(
                    tenantId,
                    fileKey,
                    processingStartTimeUtc,
                    ct);
            }

            public Task<FileMetadata?> TryResetProjectedFileToPendingAsync(
                string tenantId,
                string fileKey,
                CancellationToken ct = default)
            {
                return _inner.TryResetProjectedFileToPendingAsync(tenantId, fileKey, ct);
            }

            public Task UpsertProjectedFileAsync(FileMetadata metadata, CancellationToken ct = default)
            {
                return _inner.UpsertProjectedFileAsync(metadata, ct);
            }

            public Task<bool> RemoveProjectedFileAsync(
                string tenantId,
                string fileKey,
                CancellationToken ct = default)
            {
                return _inner.RemoveProjectedFileAsync(tenantId, fileKey, ct);
            }

            public Task<IReadOnlyList<FileMetadata>> GetProjectedFilesAsync(
                string tenantId,
                CancellationToken ct = default)
            {
                return _inner.GetProjectedFilesAsync(tenantId, ct);
            }

            public Task<IReadOnlyList<FileMetadata>> GetProjectedFilesAsync(
                string tenantId,
                int skip,
                int take,
                CancellationToken ct = default)
            {
                return _inner.GetProjectedFilesAsync(tenantId, skip, take, ct);
            }
        }
    }
}
