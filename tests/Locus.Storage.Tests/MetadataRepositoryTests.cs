using System;
using System.Collections.Concurrent;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Dapper;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage.Statistics;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    [Collection("sqlite-pool")]
    public class MetadataRepositoryTests : IDisposable
    {
        private const string ReleasedLeaseStartUtcKey = "queue.released_lease_start_utc";
        private readonly IFileSystem _fileSystem;
        private readonly MetadataRepository _repository;
        private readonly string _metadataDir;
        private readonly string _tenantId = "tenant-001";

        public MetadataRepositoryTests()
        {
            _fileSystem = new System.IO.Abstractions.FileSystem();
            var testId = Guid.NewGuid().ToString("N").Substring(0, 8);
            _metadataDir = Path.Combine(Path.GetTempPath(), $"locus-test-metadata-{testId}");
            _fileSystem.Directory.CreateDirectory(_metadataDir);

            var logger = new Mock<ILogger<MetadataRepository>>();
            _repository = new MetadataRepository(_fileSystem, logger.Object, _metadataDir);
        }

        [Fact]
        public async Task GetByTenantAsync_PagedRead_ReturnsRequestedSliceWithHotStateOverlay()
        {
            var createdAt = DateTime.UtcNow.AddMinutes(-10);
            for (var index = 0; index < 5; index++)
            {
                var metadata = CreateMetadata($"paged-{index}", FileProcessingStatus.Pending);
                metadata.CreatedAt = createdAt.AddSeconds(index);
                await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);
            }

            var page = await _repository.GetByTenantAsync(_tenantId, skip: 1, take: 2, CancellationToken.None);

            Assert.Equal(new[] { "paged-1", "paged-2" }, page.Select(metadata => metadata.FileKey));

            var hot = CreateMetadata("paged-0", FileProcessingStatus.Processing);
            hot.CreatedAt = createdAt;
            hot.ProcessingStartTime = DateTime.UtcNow;
            await _repository.AddOrUpdateAsync(hot, CancellationToken.None);

            var firstPage = await _repository.GetByTenantAsync(_tenantId, 0, 1, CancellationToken.None);

            var projected = Assert.Single(firstPage);
            Assert.Equal("paged-0", projected.FileKey);
            Assert.Equal(FileProcessingStatus.Processing, projected.Status);
        }

        [Fact]
        public async Task GetNextPendingFileAsync_DecrementsPendingCounter()
        {
            var file = CreateMetadata("file-001", FileProcessingStatus.Pending);
            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            Assert.Equal(1, GetPendingCount(_repository, _tenantId));

            var allocated = await _repository.GetNextPendingFileAsync(_tenantId, CancellationToken.None);

            Assert.NotNull(allocated);
            Assert.Equal(FileProcessingStatus.Processing, allocated!.Status);
            Assert.Equal(0, GetPendingCount(_repository, _tenantId));
        }

        [Fact]
        public async Task AddOrUpdateAsync_WhenStatisticsRecorderProvided_RecordsInlineSqlitePersistenceBatch()
        {
            var statistics = new InMemoryLocusStatisticsRecorder(new LocusStatisticsOptions
            {
                Enabled = true,
                WindowSize = TimeSpan.FromMinutes(1),
                Retention = TimeSpan.FromMinutes(5),
                Dimensions = new LocusStatisticsDimensionOptions
                {
                    TenantId = true
                }
            });
            using var repository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                Path.Combine(_metadataDir, "statistics-inline"),
                enableBackgroundPersistence: false,
                statisticsRecorder: statistics);

            await repository.AddOrUpdateAsync(CreateMetadata("sqlite-statistics", FileProcessingStatus.Pending), CancellationToken.None);

            var snapshot = statistics.GetSnapshot(new LocusStatisticsQuery
            {
                From = DateTimeOffset.UtcNow.AddMinutes(-1),
                To = DateTimeOffset.UtcNow.AddMinutes(1),
                TenantId = _tenantId
            });

            Assert.Equal(1, snapshot.SqlitePersistedOperationCount);
            Assert.Contains(snapshot.Measurements, m => m.Name == "metadata.sqlite.persisted.batch.count" && m.Value == 1);
            Assert.Contains(snapshot.Measurements, m => m.Name == "metadata.sqlite.persisted.operation.count" && m.Value == 1);
        }

        [Fact]
        public async Task GetNextPendingBatchAsync_DecrementsPendingCounterForAllocatedFiles()
        {
            await _repository.AddOrUpdateAsync(CreateMetadata("file-001", FileProcessingStatus.Pending), CancellationToken.None);
            await _repository.AddOrUpdateAsync(CreateMetadata("file-002", FileProcessingStatus.Pending), CancellationToken.None);
            await _repository.AddOrUpdateAsync(CreateMetadata("file-003", FileProcessingStatus.Pending), CancellationToken.None);

            Assert.Equal(3, GetPendingCount(_repository, _tenantId));

            var allocated = await _repository.GetNextPendingBatchAsync(_tenantId, 2, CancellationToken.None);

            Assert.Equal(2, allocated.Count());
            Assert.Equal(1, GetPendingCount(_repository, _tenantId));
        }

        [Fact]
        public async Task TryResetTimedOutFileAsync_IncrementsPendingCounter()
        {
            var processingStart = DateTime.UtcNow.AddMinutes(-10);
            var file = CreateMetadata("file-001", FileProcessingStatus.Processing);
            file.ProcessingStartTime = processingStart;
            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            Assert.Equal(0, GetPendingCount(_repository, _tenantId));

            // Use the modern per-file API: first discover timed-out files, then reset each one.
            var cutoff = DateTime.UtcNow.AddMinutes(-1);
            var timedOut = await _repository.GetProcessingTimedOutAsync(_tenantId, cutoff, 10, CancellationToken.None);

            Assert.Single(timedOut);

            var reset = await _repository.TryResetTimedOutFileAsync(
                _tenantId,
                timedOut[0].FileKey,
                timedOut[0].ProcessingStartTime!.Value,
                DateTime.UtcNow,
                CancellationToken.None);

            Assert.True(reset);
            Assert.Equal(1, GetPendingCount(_repository, _tenantId));
        }

        [Fact]
        public async Task TryResetTimedOutFileAsync_MarksReleasedLease()
        {
            var processingStart = DateTime.UtcNow.AddMinutes(-10);
            var file = CreateMetadata("file-timeout-release", FileProcessingStatus.Processing);
            file.ProcessingStartTime = processingStart;
            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            var reset = await _repository.TryResetTimedOutFileAsync(
                _tenantId,
                file.FileKey,
                processingStart,
                DateTime.UtcNow,
                CancellationToken.None);

            Assert.True(reset);

            var metadata = await _repository.GetAsync(_tenantId, file.FileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.NotNull(metadata!.Metadata);
            Assert.True(metadata.Metadata!.TryGetValue(ReleasedLeaseStartUtcKey, out var releasedLeaseStart));
            Assert.Equal(processingStart, DateTime.Parse(releasedLeaseStart!, null, System.Globalization.DateTimeStyles.RoundtripKind));
        }

        [Fact]
        public async Task TryResetTimedOutFileAsync_ReturnsFalseWhenRecordWasRemovedConcurrently()
        {
            var file = CreateMetadata("file-reset-race", FileProcessingStatus.Processing);
            file.ProcessingStartTime = DateTime.UtcNow.AddMinutes(-15);
            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            var timedOut = await _repository.GetProcessingTimedOutAsync(
                _tenantId,
                DateTime.UtcNow.AddMinutes(-1),
                1,
                CancellationToken.None);
            Assert.Single(timedOut);

            await _repository.RemoveAsync(_tenantId, file.FileKey, CancellationToken.None);

            var reset = await _repository.TryResetTimedOutFileAsync(
                _tenantId,
                file.FileKey,
                timedOut[0].ProcessingStartTime!.Value,
                DateTime.UtcNow,
                CancellationToken.None);

            Assert.False(reset);
            Assert.Null(await _repository.GetAsync(_tenantId, file.FileKey, CancellationToken.None));
        }

        [Fact]
        public async Task TryRemovePermanentlyFailedFileAsync_ReturnsFalseWhenRecordChangedConcurrently()
        {
            var file = CreateMetadata("file-remove-race", FileProcessingStatus.PermanentlyFailed);
            file.LastFailedAt = DateTime.UtcNow.AddDays(-10);
            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            var candidates = await _repository.GetPermanentlyFailedOlderThanAsync(
                _tenantId,
                DateTime.UtcNow.AddDays(-1),
                1,
                CancellationToken.None);
            Assert.Single(candidates);

            var updated = candidates[0].Clone();
            updated.Status = FileProcessingStatus.Pending;
            updated.LastFailedAt = null;
            await _repository.AddOrUpdateAsync(updated, CancellationToken.None);

            var removed = await _repository.TryRemovePermanentlyFailedFileAsync(
                _tenantId,
                file.FileKey,
                candidates[0].LastFailedAt!.Value,
                CancellationToken.None);

            Assert.False(removed);

            var current = await _repository.GetAsync(_tenantId, file.FileKey, CancellationToken.None);
            Assert.NotNull(current);
            Assert.Equal(FileProcessingStatus.Pending, current!.Status);
        }

        [Fact]
        public async Task GetAllTenantIdsAsync_IncludesInMemoryTenantWithoutDbFile()
        {
            const string inMemoryTenant = "tenant-memory-only";
            var activeFiles = GetActiveFiles(_repository);
            activeFiles.TryAdd(inMemoryTenant, new ConcurrentDictionary<string, FileMetadata>());

            var tenantIds = (await _repository.GetAllTenantIdsAsync(CancellationToken.None)).ToList();

            Assert.Contains(inMemoryTenant, tenantIds);
        }

        [Fact]
        public async Task GetAllTenantIdsAsync_EnumeratesSubdirectoriesAsTenantIds()
        {
            // Each tenant gets its own subdirectory; only directory names are returned as tenant IDs.
            const string tenantA = "tenant-subdir-a";
            const string tenantB = "tenant-subdir-b";
            _fileSystem.Directory.CreateDirectory(Path.Combine(_metadataDir, tenantA));
            _fileSystem.Directory.CreateDirectory(Path.Combine(_metadataDir, tenantB));
            // A stray file in the root dir should not appear as a tenant ID.
            _fileSystem.File.WriteAllText(Path.Combine(_metadataDir, "stray.db"), "data");

            var tenantIds = (await _repository.GetAllTenantIdsAsync(CancellationToken.None)).ToList();

            Assert.Contains(tenantA, tenantIds);
            Assert.Contains(tenantB, tenantIds);
            Assert.DoesNotContain("stray", tenantIds);
            Assert.DoesNotContain("stray.db", tenantIds);
        }

        [Fact]
        public async Task GetAllTenantIdsAsync_RefreshesDirectorySnapshotAfterCacheWindow()
        {
            const string tenantA = "tenant-cache-a";
            const string tenantB = "tenant-cache-b";

            _fileSystem.Directory.CreateDirectory(Path.Combine(_metadataDir, tenantA));
            var first = (await _repository.GetAllTenantIdsAsync(CancellationToken.None)).ToList();
            Assert.Contains(tenantA, first);

            _fileSystem.Directory.CreateDirectory(Path.Combine(_metadataDir, tenantB));

            // The tenant-directory snapshot is cached for one second; poll it instead of assuming
            // a fixed sleep is long enough to cover the refresh window.
            var deadline = DateTime.UtcNow.AddSeconds(5);
            List<string> second;
            while (true)
            {
                second = (await _repository.GetAllTenantIdsAsync(CancellationToken.None)).ToList();
                if (second.Contains(tenantB))
                    break;

                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException(
                        $"Tenant '{tenantB}' did not appear in the tenant-directory snapshot within 5s; " +
                        "the cached directory listing did not refresh.");
                }

                await Task.Delay(25);
            }

            Assert.Contains(tenantB, second);
        }

        [Fact]
        public async Task GetAllTenantIdsAsync_IncludesInMemoryTenantWithinDirectoryCacheWindow()
        {
            const string memoryTenant = "tenant-hot-memory";

            var first = (await _repository.GetAllTenantIdsAsync(CancellationToken.None)).ToList();
            Assert.DoesNotContain(memoryTenant, first);

            var activeFiles = GetActiveFiles(_repository);
            activeFiles.TryAdd(memoryTenant, new ConcurrentDictionary<string, FileMetadata>());

            var second = (await _repository.GetAllTenantIdsAsync(CancellationToken.None)).ToList();
            Assert.Contains(memoryTenant, second);
        }

        [Fact]
        public async Task GetAsync_RetriesInitializationAfterTransientRecoveryFailure()
        {
            var tenantId = $"tenant-recovery-retry-{Guid.NewGuid():N}";
            var tenantDir = Path.Combine(_metadataDir, tenantId);
            _fileSystem.Directory.CreateDirectory(tenantDir);

            using var repository = new TestableRecoveryMetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir);

            repository.FailInitialization(3);

            await Assert.ThrowsAnyAsync<Exception>(() =>
                repository.GetAsync(tenantId, "file-001", CancellationToken.None));

            var retrieved = await repository.GetAsync(tenantId, "file-001", CancellationToken.None);

            Assert.Null(retrieved);
        }

        [Fact]
        public async Task GetAsync_DoesNotPublishSecondLazyDuringInitializationRecovery()
        {
            var tenantId = $"tenant-recovery-race-{Guid.NewGuid():N}";
            var tenantDir = Path.Combine(_metadataDir, tenantId);
            _fileSystem.Directory.CreateDirectory(tenantDir);
            _fileSystem.File.WriteAllText(Path.Combine(tenantDir, "metadata.db"), "corrupted");

            using var repository = new BlockingRecoveryMetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir);

            var first = Task.Run(() => repository.GetAsync(tenantId, "file-001", CancellationToken.None));
            Assert.True(
                repository.WaitForRecoveryOpenStarted(TimeSpan.FromSeconds(5)),
                "The first initialization attempt did not enter recovery.");

            var second = Task.Run(() => repository.GetAsync(tenantId, "file-001", CancellationToken.None));

            // Recovery is still parked inside the first Lazy factory, so the second caller must wait
            // on the same per-tenant database gate instead of publishing a competing Lazy.
            Assert.False(second.IsCompleted);

            // Releasing recovery lets both callers run to completion. The expected open count is
            // three: the injected failure, the recovery open, and the retry after the rebuild.
            // A competing Lazy published during the factory would open a fourth connection.
            repository.AllowRecoveryOpen();

            Assert.Null(await first);
            Assert.Null(await second);
            Assert.Equal(3, repository.OpenCallCount);
        }

        [Fact]
        public async Task GetAsync_RebuildsReadonlyCorruptedDatabaseDuringInitializationRecovery()
        {
            var tenantId = $"tenant-recovery-readonly-{Guid.NewGuid():N}";
            var tenantDir = Path.Combine(_metadataDir, tenantId);
            _fileSystem.Directory.CreateDirectory(tenantDir);
            var dbPath = Path.Combine(tenantDir, "metadata.db");
            _fileSystem.File.WriteAllText(dbPath, "corrupted");
            File.SetAttributes(dbPath, File.GetAttributes(dbPath) | FileAttributes.ReadOnly);

            using var repository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir,
                enableBackgroundPersistence: false);

            var file = await repository.GetAsync(tenantId, "file-001", CancellationToken.None);

            Assert.Null(file);
            Assert.False(new System.IO.FileInfo(dbPath).IsReadOnly);
        }

        [Fact]
        public async Task AddOrUpdateAsync_ClearsReadOnlyDatabaseAttributeAndPersistsUpdate()
        {
            var tenantId = $"tenant-readonly-{Guid.NewGuid():N}";

            using (var writer = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir,
                enableBackgroundPersistence: false))
            {
                await writer.AddOrUpdateAsync(CreateMetadata("file-001", FileProcessingStatus.Pending, tenantId), CancellationToken.None);
            }

            SqliteConnection.ClearAllPools();

            var dbPath = Path.Combine(_metadataDir, tenantId, "metadata.db");
            File.SetAttributes(dbPath, File.GetAttributes(dbPath) | FileAttributes.ReadOnly);

            using (var repository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir,
                enableBackgroundPersistence: false))
            {
                await repository.AddOrUpdateAsync(CreateMetadata("file-002", FileProcessingStatus.Pending, tenantId), CancellationToken.None);
            }

            Assert.False(new System.IO.FileInfo(dbPath).IsReadOnly);

            using (var reader = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir,
                enableBackgroundPersistence: false))
            {
                var files = (await reader.GetByTenantAsync(tenantId, CancellationToken.None)).ToList();
                Assert.Contains(files, file => file.FileKey == "file-001");
                Assert.Contains(files, file => file.FileKey == "file-002");
            }
        }

        [Fact]
        public async Task OptimizeDatabaseAsync_ClearsReadOnlyDatabaseAttributeBeforeVacuum()
        {
            var tenantId = $"tenant-vacuum-readonly-{Guid.NewGuid():N}";

            using (var writer = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir,
                enableBackgroundPersistence: false))
            {
                await writer.AddOrUpdateAsync(CreateMetadata("file-001", FileProcessingStatus.Pending, tenantId), CancellationToken.None);
            }

            SqliteConnection.ClearAllPools();

            var dbPath = Path.Combine(_metadataDir, tenantId, "metadata.db");
            File.SetAttributes(dbPath, File.GetAttributes(dbPath) | FileAttributes.ReadOnly);

            using var repository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir,
                enableBackgroundPersistence: false);

            var (before, after) = await repository.OptimizeDatabaseAsync(tenantId, CancellationToken.None);

            Assert.True(before > 0);
            Assert.False(new System.IO.FileInfo(dbPath).IsReadOnly);
            Assert.True(after >= 0);
        }

        [Fact]
        public async Task BeginDatabaseRebuildAsync_ClearsReadOnlyDatabaseAttributeBeforeBackupAndDelete()
        {
            var tenantId = $"tenant-rebuild-readonly-{Guid.NewGuid():N}";

            using (var writer = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir,
                enableBackgroundPersistence: false))
            {
                await writer.AddOrUpdateAsync(CreateMetadata("file-001", FileProcessingStatus.Pending, tenantId), CancellationToken.None);
            }

            SqliteConnection.ClearAllPools();

            var dbPath = Path.Combine(_metadataDir, tenantId, "metadata.db");
            File.SetAttributes(dbPath, File.GetAttributes(dbPath) | FileAttributes.ReadOnly);

            using var repository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir,
                enableBackgroundPersistence: false);

            using var handle = await repository.BeginDatabaseRebuildAsync(tenantId, CancellationToken.None);

            Assert.NotNull(handle.BackupPath);
            Assert.True(_fileSystem.File.Exists(handle.BackupPath!));
            Assert.False(_fileSystem.File.Exists(dbPath));
            Assert.False(_fileSystem.FileInfo.New(dbPath).Exists);
            Assert.False(_fileSystem.FileInfo.New(handle.BackupPath!).IsReadOnly);
        }

        [Fact]
        public async Task AddOrUpdateDirectAsync_WhenDatabaseCorruptsAfterInitialization_RebuildsAndPersistsLatestHotState()
        {
            var tenantId = $"tenant-runtime-corrupt-{Guid.NewGuid():N}";

            using var repository = new RuntimeCorruptionMetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir);

            var first = CreateMetadata("file-001", FileProcessingStatus.Pending, tenantId);
            await InvokeAddOrUpdateDirectAsync(repository, first);

            repository.CorruptPublishedConnectionSchema(tenantId);

            var second = CreateMetadata("file-002", FileProcessingStatus.Pending, tenantId);
            await InvokeAddOrUpdateDirectAsync(repository, second);

            var persistedFirst = ReadPersistedMetadata(_metadataDir, tenantId, "file-001");
            var persistedSecond = ReadPersistedMetadata(_metadataDir, tenantId, "file-002");

            Assert.NotNull(persistedFirst);
            Assert.NotNull(persistedSecond);
            Assert.Equal(FileProcessingStatus.Pending, persistedFirst!.Status);
            Assert.Equal(FileProcessingStatus.Pending, persistedSecond!.Status);
        }

        [Fact]
        public async Task ProjectionBatch_FailedDeleteFlush_RollsBackInMemoryProjection()
        {
            const string fileKey = "batch-delete-rollback";
            var metadata = CreateMetadata(fileKey, FileProcessingStatus.Completed);
            metadata.CompletedAt = DateTime.UtcNow;
            await InvokeAddOrUpdateDirectAsync(_repository, metadata);

            var batch = BeginProjectionBatch(_repository, _tenantId);
            var removed = await InvokeBatchRemoveProjectedFileAsync(batch, fileKey);
            Assert.True(removed);

            DisposeTenantDatabaseConnection(_repository, _tenantId);

            await Assert.ThrowsAnyAsync<Exception>(() => InvokeBatchFlushAsync(batch));

            var current = await _repository.GetAsync(_tenantId, fileKey, CancellationToken.None);
            var persisted = ReadPersistedMetadata(_metadataDir, _tenantId, fileKey);

            Assert.NotNull(current);
            Assert.Equal(FileProcessingStatus.Completed, current!.Status);
            Assert.NotNull(persisted);
            Assert.Equal(FileProcessingStatus.Completed, persisted!.Status);
        }

        [Fact]
        public async Task ProjectionBatch_FailedUpsertFlush_RollsBackInMemoryProjection()
        {
            const string fileKey = "batch-upsert-rollback";
            var metadata = CreateMetadata(fileKey, FileProcessingStatus.Pending);
            Assert.Null(await _repository.GetAsync(_tenantId, fileKey, CancellationToken.None));

            var batch = BeginProjectionBatch(_repository, _tenantId);
            await InvokeBatchUpsertProjectedFileAsync(batch, metadata);

            DisposeTenantDatabaseConnection(_repository, _tenantId);

            await Assert.ThrowsAnyAsync<Exception>(() => InvokeBatchFlushAsync(batch));

            Assert.Null(await _repository.GetAsync(_tenantId, fileKey, CancellationToken.None));
            Assert.Null(ReadPersistedMetadata(_metadataDir, _tenantId, fileKey));
        }

        [Fact]
        public async Task ProjectionBatch_StalePendingUpsert_DoesNotOverwriteConcurrentProcessingLease()
        {
            const string fileKey = "batch-stale-pending";
            var pending = CreateMetadata(fileKey, FileProcessingStatus.Pending);
            pending.Metadata = new Dictionary<string, string>
            {
                ["queue.accepted_projection_applied"] = bool.FalseString
            };
            await _repository.AddOrUpdateAsync(pending, CancellationToken.None);

            var batch = BeginProjectionBatch(_repository, _tenantId);
            var staleProjection = await InvokeBatchTryGetProjectedFileAsync(batch, fileKey);
            Assert.NotNull(staleProjection);

            var leased = await _repository.GetNextPendingFileAsync(_tenantId, CancellationToken.None);
            Assert.NotNull(leased);
            Assert.Equal(FileProcessingStatus.Processing, leased!.Status);
            Assert.NotNull(leased.ProcessingStartTime);

            staleProjection!.Metadata = new Dictionary<string, string>(staleProjection.Metadata!)
            {
                ["queue.accepted_projection_applied"] = bool.TrueString
            };
            await InvokeBatchUpsertProjectedFileAsync(batch, staleProjection);
            await InvokeBatchFlushAsync(batch);

            var current = await _repository.GetAsync(_tenantId, fileKey, CancellationToken.None);

            Assert.NotNull(current);
            Assert.Equal(FileProcessingStatus.Processing, current!.Status);
            Assert.Equal(leased.ProcessingStartTime, current.ProcessingStartTime);
            Assert.True(current.Metadata!.TryGetValue("queue.accepted_projection_applied", out var acceptedApplied));
            Assert.Equal(bool.TrueString, acceptedApplied);
        }

        [Fact]
        public async Task ProjectionBatch_RollbackAfterStalePendingUpsert_DoesNotRollbackConcurrentProcessingLease()
        {
            const string fileKey = "batch-stale-pending-failed";
            var pending = CreateMetadata(fileKey, FileProcessingStatus.Pending);
            pending.Metadata = new Dictionary<string, string>
            {
                ["queue.accepted_projection_applied"] = bool.FalseString
            };
            await _repository.AddOrUpdateAsync(pending, CancellationToken.None);

            var batch = BeginProjectionBatch(_repository, _tenantId);
            var staleProjection = await InvokeBatchTryGetProjectedFileAsync(batch, fileKey);
            Assert.NotNull(staleProjection);

            var leased = await _repository.GetNextPendingFileAsync(_tenantId, CancellationToken.None);
            Assert.NotNull(leased);
            Assert.Equal(FileProcessingStatus.Processing, leased!.Status);
            Assert.NotNull(leased.ProcessingStartTime);

            staleProjection!.Metadata = new Dictionary<string, string>(staleProjection.Metadata!)
            {
                ["queue.accepted_projection_applied"] = bool.TrueString
            };
            await InvokeBatchUpsertProjectedFileAsync(batch, staleProjection);
            InvokeBatchRollbackInMemoryProjection(batch);

            var current = await _repository.GetAsync(_tenantId, fileKey, CancellationToken.None);

            Assert.NotNull(current);
            Assert.Equal(FileProcessingStatus.Processing, current!.Status);
            Assert.Equal(leased.ProcessingStartTime, current.ProcessingStartTime);
        }

        [Fact]
        public async Task ProjectionBatch_AcceptedMarkerOnly_PreservesPendingFifo()
        {
            var ct = TestContext.Current.CancellationToken;
            var first = CreateMetadata("fifo-first", FileProcessingStatus.Pending);
            var second = CreateMetadata("fifo-second", FileProcessingStatus.Pending);
            QueueProjectionMetadataState.MarkAcceptedProjectionPending(first);

            await _repository.AddOrUpdateAsync(first, ct);
            await _repository.AddOrUpdateAsync(second, ct);

            var applied = first.Clone();
            QueueProjectionMetadataState.MarkAcceptedProjectionApplied(applied);
            var batch = _repository.BeginProjectionBatch(_tenantId);
            await batch.UpsertProjectedFileAsync(applied, ct);
            await batch.FlushAsync(ct);

            var allocatedFirst = await _repository.GetNextPendingFileAsync(_tenantId, ct);
            Assert.NotNull(allocatedFirst);
            Assert.Equal(first.FileKey, allocatedFirst!.FileKey);
            Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionApplied(allocatedFirst));

            var allocatedSecond = await _repository.GetNextPendingFileAsync(_tenantId, ct);
            Assert.NotNull(allocatedSecond);
            Assert.Equal(second.FileKey, allocatedSecond!.FileKey);
        }

        [Fact]
        public async Task ProjectionBatch_ClearingFutureAvailability_AllocatesImmediately()
        {
            var ct = TestContext.Current.CancellationToken;
            var delayed = CreateMetadata("delayed-ready", FileProcessingStatus.Pending);
            delayed.AvailableForProcessingAt = DateTime.UtcNow.AddDays(1);
            QueueProjectionMetadataState.MarkAcceptedProjectionPending(delayed);
            await _repository.AddOrUpdateAsync(delayed, ct);

            var ready = delayed.Clone();
            ready.AvailableForProcessingAt = null;
            QueueProjectionMetadataState.MarkAcceptedProjectionApplied(ready);
            var batch = _repository.BeginProjectionBatch(_tenantId);
            await batch.UpsertProjectedFileAsync(ready, ct);
            await batch.FlushAsync(ct);

            var allocated = await _repository.GetNextPendingFileAsync(_tenantId, ct);
            Assert.NotNull(allocated);
            Assert.Equal(delayed.FileKey, allocated!.FileKey);
            Assert.Null(allocated.AvailableForProcessingAt);
            Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionApplied(allocated));
        }

        [Fact]
        public async Task ProjectionBatch_CommittedDelete_DoesNotRollbackWhenCheckpointFails()
        {
            const string tenantId = "tenant-checkpoint";
            const string fileKey = "batch-delete-checkpoint";
            var metadataDir = Path.Combine(Path.GetTempPath(), $"locus-test-metadata-checkpoint-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(metadataDir);

            using (var repository = new CheckpointFailingMetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                metadataDir))
            {
                var metadata = CreateMetadata(fileKey, FileProcessingStatus.Completed, tenantId);
                metadata.CompletedAt = DateTime.UtcNow;
                await InvokeAddOrUpdateDirectAsync(repository, metadata);

                var batch = BeginProjectionBatch(repository, tenantId);
                var removed = await InvokeBatchRemoveProjectedFileAsync(batch, fileKey);
                Assert.True(removed);

                repository.FailNextCheckpoint();
                await InvokeBatchFlushAsync(batch);

                Assert.Null(await repository.GetAsync(tenantId, fileKey, CancellationToken.None));
                Assert.Null(ReadPersistedMetadata(metadataDir, tenantId, fileKey));
            }

            try
            {
                if (_fileSystem.Directory.Exists(metadataDir))
                    _fileSystem.Directory.Delete(metadataDir, recursive: true);
            }
            catch
            {
                // Ignore cleanup failures in tests.
            }
        }

        [Theory]
        [InlineData("../tenant-escape")]
        [InlineData("tenant/escape")]
        [InlineData("tenant\\escape")]
        public async Task AddOrUpdateAsync_RejectsPathTraversalTenantIds(string tenantId)
        {
            var metadata = CreateMetadata("tenant-path-validation", FileProcessingStatus.Pending, tenantId);

            await Assert.ThrowsAsync<ArgumentException>(() =>
                _repository.AddOrUpdateAsync(metadata, CancellationToken.None));
        }

        [Fact]
        public async Task GetByFileKeyAsync_ReturnsMetadataAcrossTenants()
        {
            await _repository.AddOrUpdateAsync(CreateMetadata("file-tenant-1", FileProcessingStatus.Pending, "tenant-001"), CancellationToken.None);
            await _repository.AddOrUpdateAsync(CreateMetadata("file-tenant-2", FileProcessingStatus.Pending, "tenant-002"), CancellationToken.None);

            var result = await _repository.GetByFileKeyAsync("file-tenant-2", CancellationToken.None);

            Assert.NotNull(result);
            Assert.Equal("tenant-002", result!.TenantId);
            Assert.Equal("file-tenant-2", result.FileKey);
        }

        [Fact]
        public async Task GetByFileKeyAsync_ReturnsDetachedClone()
        {
            var original = CreateMetadata("file-clone", FileProcessingStatus.Pending);
            await _repository.AddOrUpdateAsync(original, CancellationToken.None);

            var snapshot = await _repository.GetByFileKeyAsync("file-clone", CancellationToken.None);
            Assert.NotNull(snapshot);

            snapshot!.Status = FileProcessingStatus.PermanentlyFailed;
            snapshot.LastError = "mutated-outside";

            var current = await _repository.GetAsync(_tenantId, "file-clone", CancellationToken.None);
            Assert.NotNull(current);
            Assert.Equal(FileProcessingStatus.Pending, current!.Status);
            Assert.Null(current.LastError);
        }

        [Fact]
        public async Task GetByTenantAsync_ReturnsDetachedClones()
        {
            var original = CreateMetadata("tenant-clone", FileProcessingStatus.Pending);
            await _repository.AddOrUpdateAsync(original, CancellationToken.None);

            var tenantEntries = (await _repository.GetByTenantAsync(_tenantId, CancellationToken.None)).ToList();
            var snapshot = Assert.Single(tenantEntries);
            snapshot.Status = FileProcessingStatus.Processing;
            snapshot.LastError = "mutated-outside";

            var current = await _repository.GetAsync(_tenantId, "tenant-clone", CancellationToken.None);
            Assert.NotNull(current);
            Assert.Equal(FileProcessingStatus.Pending, current!.Status);
            Assert.Null(current.LastError);
        }

        [Fact]
        public async Task GetByFileKeyAsync_ReturnsNullAfterRemove()
        {
            await _repository.AddOrUpdateAsync(CreateMetadata("file-remove", FileProcessingStatus.Pending), CancellationToken.None);
            await _repository.RemoveAsync(_tenantId, "file-remove", CancellationToken.None);

            var result = await _repository.GetByFileKeyAsync("file-remove", CancellationToken.None);

            Assert.Null(result);
        }

        [Fact]
        public async Task ExistsByPhysicalPathAsync_ReturnsTrueForIndexedPath()
        {
            var metadata = CreateMetadata("file-path", FileProcessingStatus.Pending);
            metadata.PhysicalPath = Path.Combine(_metadataDir, "tenant-001", "file-path.dat");

            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var exists = await _repository.ExistsByPhysicalPathAsync(
                _tenantId,
                metadata.PhysicalPath,
                CancellationToken.None);

            Assert.True(exists);
        }

        [Fact]
        public async Task ExistsByPhysicalPathAsync_TracksPathUpdateAndRemove()
        {
            var metadata = CreateMetadata("file-move", FileProcessingStatus.Pending);
            var oldPath = Path.Combine(_metadataDir, "tenant-001", "old", "file-move.dat");
            var newPath = Path.Combine(_metadataDir, "tenant-001", "new", "file-move.dat");

            metadata.PhysicalPath = oldPath;
            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);

            metadata.PhysicalPath = newPath;
            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var oldExists = await _repository.ExistsByPhysicalPathAsync(_tenantId, oldPath, CancellationToken.None);
            var newExists = await _repository.ExistsByPhysicalPathAsync(_tenantId, newPath, CancellationToken.None);
            Assert.False(oldExists);
            Assert.True(newExists);

            await _repository.RemoveAsync(_tenantId, metadata.FileKey, CancellationToken.None);
            var existsAfterRemove = await _repository.ExistsByPhysicalPathAsync(_tenantId, newPath, CancellationToken.None);
            Assert.False(existsAfterRemove);
        }

        [Fact]
        public async Task ExistsByPhysicalPathAsync_RespectsPlatformCaseSensitivity()
        {
            var metadata = CreateMetadata("file-case", FileProcessingStatus.Pending);
            var actualPath = Path.Combine(_metadataDir, "tenant-001", "CaseFile.dat");
            var mismatchedCasePath = Path.Combine(_metadataDir, "tenant-001", "casefile.dat");

            metadata.PhysicalPath = actualPath;
            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var exists = await _repository.ExistsByPhysicalPathAsync(_tenantId, mismatchedCasePath, CancellationToken.None);

            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                Assert.True(exists);
            else
                Assert.False(exists);
        }

        [Fact]
        public async Task GetWritePathStatisticsSnapshot_TracksProjectionEnqueueSubphases()
        {
            var diagnostics = Assert.IsAssignableFrom<IQueueProjectionWritePathDiagnostics>(_repository);

            var pending = CreateMetadata("diag-pending", FileProcessingStatus.Pending);
            await _repository.AddOrUpdateAsync(pending, CancellationToken.None);

            var processing = CreateMetadata("diag-processing", FileProcessingStatus.Processing);
            processing.ProcessingStartTime = DateTime.UtcNow.AddMinutes(-2);
            await _repository.AddOrUpdateAsync(processing, CancellationToken.None);

            var snapshot = diagnostics.GetWritePathStatisticsSnapshot();
            Assert.Equal(2, snapshot.ProjectedWriteCount);
            Assert.Equal(2, snapshot.ValidationCount);
            Assert.Equal(2, snapshot.CacheAndIndexCount);
            Assert.Equal(2, snapshot.CacheMutationCount);
            Assert.Equal(2, snapshot.PhysicalPathIndexCount);
            Assert.Equal(2, snapshot.PendingQueueUpdateCount);
            Assert.Equal(2, snapshot.StatusIndexUpdateCount);
            Assert.Equal(2, snapshot.PersistenceEnqueueCount);
        }

        [Fact]
        public async Task GetNextPendingFileAsync_BoundedDequeuesEventuallyAllocatesUnderStaleQueue()
        {
            var metadata = CreateMetadata("stale-heavy", FileProcessingStatus.Pending);
            for (int i = 0; i < 700; i++)
            {
                metadata.CreatedAt = DateTime.UtcNow.AddTicks(i);
                await _repository.AddOrUpdateAsync(metadata.Clone(), CancellationToken.None);
            }

            FileMetadata? allocated = null;
            for (int i = 0; i < 20 && allocated == null; i++)
            {
                allocated = await _repository.GetNextPendingFileAsync(_tenantId, CancellationToken.None);
            }

            Assert.NotNull(allocated);
            Assert.Equal(FileProcessingStatus.Processing, allocated!.Status);
        }

        [Fact]
        public async Task GetNextPendingFileAsync_ConcurrentAllocators_DoNotDuplicateAllocations()
        {
            const int fileCount = 128;
            for (var i = 0; i < fileCount; i++)
            {
                var metadata = CreateMetadata($"concurrent-single-{i:D3}", FileProcessingStatus.Pending);
                metadata.CreatedAt = DateTime.UtcNow.AddTicks(i);
                await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);
            }

            var allocations = await Task.WhenAll(
                Enumerable.Range(0, fileCount)
                    .Select(_ => _repository.GetNextPendingFileAsync(_tenantId, CancellationToken.None)));

            var allocated = allocations.Where(x => x != null).Select(x => x!).ToList();
            Assert.Equal(fileCount, allocated.Count);
            Assert.Equal(fileCount, allocated.Select(x => x.FileKey).Distinct().Count());
            Assert.All(allocated, x => Assert.Equal(FileProcessingStatus.Processing, x.Status));
        }

        [Fact]
        public async Task GetNextPendingFileAsync_UnderLockContention_PrefetchesAndBatchCanDrainRemaining()
        {
            const int fileCount = 4;
            for (var i = 0; i < fileCount; i++)
            {
                var metadata = CreateMetadata($"prefetch-{i:D2}", FileProcessingStatus.Pending);
                metadata.CreatedAt = DateTime.UtcNow.AddTicks(i);
                await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);
            }

            var tenantLocks = GetTenantLocks(_repository);
            var tenantLock = tenantLocks.GetOrAdd(_tenantId, _ => new SemaphoreSlim(1, 1));

            await tenantLock.WaitAsync();
            var firstTask = _repository.GetNextPendingFileAsync(_tenantId, CancellationToken.None);
            Assert.False(firstTask.IsCompleted);
            tenantLock.Release();

            var first = await firstTask;
            Assert.NotNull(first);
            Assert.Equal(0, GetPendingCount(_repository, _tenantId));

            var remaining = (await _repository.GetNextPendingBatchAsync(_tenantId, fileCount - 1, CancellationToken.None)).ToList();
            Assert.Equal(fileCount - 1, remaining.Count);

            var allocated = remaining.Prepend(first!).ToList();
            Assert.Equal(fileCount, allocated.Select(x => x.FileKey).Distinct().Count());
            Assert.All(allocated, x => Assert.Equal(FileProcessingStatus.Processing, x.Status));
        }

        [Fact]
        public async Task GetNextPendingBatchAsync_UnderLockContentionWithCancellation_ReturnsPrefetchedRemainder()
        {
            var ct = TestContext.Current.CancellationToken;
            const int fileCount = 4;
            for (var i = 0; i < fileCount; i++)
            {
                var metadata = CreateMetadata($"prefetch-cancel-{i:D2}", FileProcessingStatus.Pending);
                metadata.CreatedAt = DateTime.UtcNow.AddTicks(i);
                await _repository.AddOrUpdateAsync(metadata, ct);
            }

            var tenantLocks = GetTenantLocks(_repository);
            var tenantLock = tenantLocks.GetOrAdd(_tenantId, _ => new SemaphoreSlim(1, 1));

            await tenantLock.WaitAsync(ct);
            Task<FileMetadata?> firstTask;
            try
            {
                firstTask = _repository.GetNextPendingFileAsync(_tenantId, ct);
                Assert.False(firstTask.IsCompleted);
            }
            finally
            {
                tenantLock.Release();
            }

            var first = await firstTask.WaitAsync(TimeSpan.FromSeconds(5), ct);
            Assert.NotNull(first);
            Assert.Equal(0, GetPendingCount(_repository, _tenantId));

            await tenantLock.WaitAsync(ct);
            try
            {
                using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                var batchTask = _repository.GetNextPendingBatchAsync(_tenantId, fileCount, cts.Token);
                cts.Cancel();

                var remaining = (await batchTask.WaitAsync(TimeSpan.FromSeconds(5), ct)).ToList();
                Assert.Equal(fileCount - 1, remaining.Count);
                Assert.Equal(fileCount - 1, remaining.Select(x => x.FileKey).Distinct().Count());
                Assert.DoesNotContain(first!.FileKey, remaining.Select(x => x.FileKey));
                Assert.All(remaining, x =>
                {
                    Assert.Equal(FileProcessingStatus.Processing, x.Status);
                    Assert.NotNull(x.ProcessingStartTime);
                });
            }
            finally
            {
                tenantLock.Release();
            }
        }

        [Fact]
        public async Task GetNextPendingFileAsync_PrefetchStaleEntry_IsDiscardedAfterTimeoutReset()
        {
            const int fileCount = 4;
            for (var i = 0; i < fileCount; i++)
            {
                var metadata = CreateMetadata($"prefetch-stale-{i:D2}", FileProcessingStatus.Pending);
                metadata.CreatedAt = DateTime.UtcNow.AddTicks(i);
                await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);
            }

            var tenantLocks = GetTenantLocks(_repository);
            var tenantLock = tenantLocks.GetOrAdd(_tenantId, _ => new SemaphoreSlim(1, 1));

            await tenantLock.WaitAsync();
            var firstTask = _repository.GetNextPendingFileAsync(_tenantId, CancellationToken.None);
            Assert.False(firstTask.IsCompleted);
            tenantLock.Release();

            var first = await firstTask;
            Assert.NotNull(first);
            Assert.Equal("prefetch-stale-00", first!.FileKey);

            var staleCandidate = await _repository.GetAsync(_tenantId, "prefetch-stale-01", CancellationToken.None);
            Assert.NotNull(staleCandidate);
            Assert.Equal(FileProcessingStatus.Processing, staleCandidate!.Status);
            Assert.NotNull(staleCandidate.ProcessingStartTime);

            var reset = await _repository.TryResetTimedOutFileAsync(
                _tenantId,
                staleCandidate.FileKey,
                staleCandidate.ProcessingStartTime!.Value,
                DateTime.UtcNow,
                CancellationToken.None);
            Assert.True(reset);

            var allocated = await _repository.GetNextPendingFileAsync(_tenantId, CancellationToken.None);
            Assert.NotNull(allocated);

            var current = await _repository.GetAsync(_tenantId, allocated!.FileKey, CancellationToken.None);
            Assert.NotNull(current);
            Assert.Equal(FileProcessingStatus.Processing, current!.Status);
            Assert.Equal(allocated.ProcessingStartTime, current.ProcessingStartTime);
        }

        [Fact]
        public async Task GetNextPendingFileAsync_ClearsReleasedLeaseMarkerWhenReleasingAgain()
        {
            var releasedProcessingStart = DateTime.UtcNow.AddMinutes(-10);
            var file = CreateMetadata("released-marker-clear", FileProcessingStatus.Pending);
            file.AvailableForProcessingAt = DateTime.UtcNow.AddMilliseconds(-1);
            file.Metadata = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                [ReleasedLeaseStartUtcKey] = releasedProcessingStart.ToString("O")
            };
            await _repository.AddOrUpdateAsync(file, CancellationToken.None);

            var allocated = await _repository.GetNextPendingFileAsync(_tenantId, CancellationToken.None);

            Assert.NotNull(allocated);
            Assert.Equal(FileProcessingStatus.Processing, allocated!.Status);
            Assert.False(allocated.Metadata?.ContainsKey(ReleasedLeaseStartUtcKey) == true);

            var current = await _repository.GetAsync(_tenantId, file.FileKey, CancellationToken.None);
            Assert.NotNull(current);
            Assert.False(current!.Metadata?.ContainsKey(ReleasedLeaseStartUtcKey) == true);
        }

        [Fact]
        public async Task GetNextPendingBatchAsync_ConcurrentAllocators_DoNotOverlapFileKeys()
        {
            const int batchSize = 8;
            const int workerCount = 16;
            var totalFiles = batchSize * workerCount;

            for (var i = 0; i < totalFiles; i++)
            {
                var metadata = CreateMetadata($"concurrent-batch-{i:D3}", FileProcessingStatus.Pending);
                metadata.CreatedAt = DateTime.UtcNow.AddTicks(i);
                await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);
            }

            var batches = await Task.WhenAll(
                Enumerable.Range(0, workerCount)
                    .Select(_ => _repository.GetNextPendingBatchAsync(_tenantId, batchSize, CancellationToken.None)));

            var allocated = batches.SelectMany(x => x).ToList();
            Assert.Equal(totalFiles, allocated.Count);
            Assert.Equal(totalFiles, allocated.Select(x => x.FileKey).Distinct().Count());
            Assert.All(allocated, x => Assert.Equal(FileProcessingStatus.Processing, x.Status));
        }

        [Fact]
        public async Task GetProcessingTimedOutAsync_DoesNotRepeatAfterStatusTransition()
        {
            var oldA = CreateMetadata("proc-a", FileProcessingStatus.Processing);
            oldA.ProcessingStartTime = DateTime.UtcNow.AddMinutes(-30);
            var oldB = CreateMetadata("proc-b", FileProcessingStatus.Processing);
            oldB.ProcessingStartTime = DateTime.UtcNow.AddMinutes(-20);
            var oldC = CreateMetadata("proc-c", FileProcessingStatus.Processing);
            oldC.ProcessingStartTime = DateTime.UtcNow.AddMinutes(-10);

            await _repository.AddOrUpdateAsync(oldA, CancellationToken.None);
            await _repository.AddOrUpdateAsync(oldB, CancellationToken.None);
            await _repository.AddOrUpdateAsync(oldC, CancellationToken.None);

            var cutoff = DateTime.UtcNow.AddMinutes(-5);
            var firstBatch = await _repository.GetProcessingTimedOutAsync(_tenantId, cutoff, 2, CancellationToken.None);
            Assert.Equal(2, firstBatch.Count);

            foreach (var item in firstBatch)
            {
                var updated = item.Clone();
                updated.Status = FileProcessingStatus.Pending;
                updated.ProcessingStartTime = null;
                await _repository.AddOrUpdateAsync(updated, CancellationToken.None);
            }

            var secondBatch = await _repository.GetProcessingTimedOutAsync(_tenantId, cutoff, 2, CancellationToken.None);
            Assert.Single(secondBatch);
            Assert.Equal("proc-c", secondBatch[0].FileKey);
        }

        [Fact]
        public async Task GetProcessingTimedOutAsync_ReturnsOldestFirst()
        {
            var first = CreateMetadata("order-a", FileProcessingStatus.Processing);
            first.CreatedAt = DateTime.UtcNow.AddMinutes(-40);
            first.ProcessingStartTime = DateTime.UtcNow.AddMinutes(-30);
            var second = CreateMetadata("order-b", FileProcessingStatus.Processing);
            second.CreatedAt = DateTime.UtcNow.AddMinutes(-39);
            second.ProcessingStartTime = DateTime.UtcNow.AddMinutes(-20);
            var third = CreateMetadata("order-c", FileProcessingStatus.Processing);
            third.CreatedAt = DateTime.UtcNow.AddMinutes(-38);
            third.ProcessingStartTime = DateTime.UtcNow.AddMinutes(-10);

            await _repository.AddOrUpdateAsync(second, CancellationToken.None);
            await _repository.AddOrUpdateAsync(third, CancellationToken.None);
            await _repository.AddOrUpdateAsync(first, CancellationToken.None);

            var cutoff = DateTime.UtcNow.AddMinutes(-5);
            var batch = await _repository.GetProcessingTimedOutAsync(_tenantId, cutoff, 3, CancellationToken.None);

            Assert.Equal(["order-a", "order-b", "order-c"], batch.Select(x => x.FileKey).ToArray());
        }

        [Fact]
        public async Task GetProcessingTimedOutAsync_DoesNotDuplicateWithinSingleBatch()
        {
            var metadata = CreateMetadata("proc-dup", FileProcessingStatus.Processing);
            metadata.ProcessingStartTime = DateTime.UtcNow.AddMinutes(-15);

            for (int i = 0; i < 12; i++)
            {
                await _repository.AddOrUpdateAsync(metadata.Clone(), CancellationToken.None);
            }

            var cutoff = DateTime.UtcNow.AddMinutes(-5);
            var batch = await _repository.GetProcessingTimedOutAsync(_tenantId, cutoff, 10, CancellationToken.None);

            Assert.Single(batch);
            Assert.Equal("proc-dup", batch[0].FileKey);
        }

        [Fact]
        public async Task GetPermanentlyFailedOlderThanAsync_DoesNotRepeatAfterRemove()
        {
            var oldA = CreateMetadata("failed-a", FileProcessingStatus.PermanentlyFailed);
            oldA.LastFailedAt = DateTime.UtcNow.AddDays(-10);
            var oldB = CreateMetadata("failed-b", FileProcessingStatus.PermanentlyFailed);
            oldB.LastFailedAt = DateTime.UtcNow.AddDays(-9);
            var oldC = CreateMetadata("failed-c", FileProcessingStatus.PermanentlyFailed);
            oldC.LastFailedAt = DateTime.UtcNow.AddDays(-8);

            await _repository.AddOrUpdateAsync(oldA, CancellationToken.None);
            await _repository.AddOrUpdateAsync(oldB, CancellationToken.None);
            await _repository.AddOrUpdateAsync(oldC, CancellationToken.None);

            var cutoff = DateTime.UtcNow.AddDays(-7);
            var firstBatch = await _repository.GetPermanentlyFailedOlderThanAsync(_tenantId, cutoff, 2, CancellationToken.None);
            Assert.Equal(2, firstBatch.Count);

            foreach (var item in firstBatch)
            {
                await _repository.RemoveAsync(_tenantId, item.FileKey, CancellationToken.None);
            }

            var secondBatch = await _repository.GetPermanentlyFailedOlderThanAsync(_tenantId, cutoff, 2, CancellationToken.None);
            Assert.Single(secondBatch);
            Assert.Equal("failed-c", secondBatch[0].FileKey);
        }

        [Fact]
        public async Task AddOrUpdateAsync_WhenPersistenceChannelIsSaturated_UsesCoalescingFallback()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();
            var saturatedDir = Path.Combine(_metadataDir, $"saturated-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(saturatedDir);
            var saturatedRepo = new MetadataRepository(
                _fileSystem,
                logger.Object,
                saturatedDir,
                enableBackgroundPersistence: true,
                maxDrainBatchSize: 1,
                persistenceQueueSoftMergeThresholdPercent: 100,
                maxPersistenceQueueSize: 1);

            try
            {
                var metadata = CreateMetadata("coalesce-file", FileProcessingStatus.Pending);
                var deadline = DateTime.UtcNow.AddSeconds(5);
                for (var attempt = 0;
                     attempt < 500
                     && DateTime.UtcNow < deadline
                     && GetPrivateIntField(saturatedRepo, "_coalescedLogCounter") == 0;
                     attempt++)
                {
                    metadata.RetryCount = attempt;
                    await saturatedRepo.AddOrUpdateAsync(metadata.Clone(), CancellationToken.None);
                }

                var coalesceLogCounter = GetPrivateIntField(saturatedRepo, "_coalescedLogCounter");
                var coalescedDepth = GetPrivateIntField(saturatedRepo, "_coalescedDepth");
                Assert.True(
                    coalesceLogCounter > 0 || coalescedDepth > 0,
                    "The saturated persistence queue never coalesced a write.");
            }
            finally
            {
                saturatedRepo.Dispose();
                SqliteConnection.ClearAllPools();
                if (_fileSystem.Directory.Exists(saturatedDir))
                    _fileSystem.Directory.Delete(saturatedDir, recursive: true);
            }
        }

        [Fact]
        public async Task AddOrUpdateAsync_WhenSqliteWriteFails_RequeuesFailedBatchForRetry()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();
            var blockedDir = Path.Combine(_metadataDir, $"blocked-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(blockedDir);

            var blockedRepo = new MetadataRepository(
                _fileSystem,
                logger.Object,
                blockedDir,
                enableBackgroundPersistence: true,
                maxDrainBatchSize: 1,
                persistenceIntervalSeconds: 1);

            var tenantId = "tenant-blocked";
            var tenantDir = Path.Combine(blockedDir, tenantId);
            _fileSystem.Directory.CreateDirectory(tenantDir);
            var dbPath = Path.Combine(tenantDir, "metadata.db");

            try
            {
                _fileSystem.Directory.CreateDirectory(dbPath);
                var metadata = CreateMetadata("retry-file", FileProcessingStatus.Pending, tenantId);
                await blockedRepo.AddOrUpdateAsync(metadata, CancellationToken.None);

                var observedRequeue = SpinWait.SpinUntil(
                    () => GetPrivateIntField(blockedRepo, "_coalescedDepth") > 0,
                    TimeSpan.FromSeconds(3));

                Assert.True(observedRequeue);
            }
            finally
            {
                blockedRepo.Dispose();
                SqliteConnection.ClearAllPools();
                if (_fileSystem.Directory.Exists(blockedDir))
                    _fileSystem.Directory.Delete(blockedDir, recursive: true);
            }
        }

        [Fact]
        public void DrainPersistenceBatch_WhenQueuedOperationIsOlderThanCoalescedOperation_PersistsLatestOperation()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();
            var orderedDir = Path.Combine(_metadataDir, $"ordered-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(orderedDir);
            var tenantId = "tenant-ordered";
            var fileKey = "ordered-file";

            var repository = new MetadataRepository(
                _fileSystem,
                logger.Object,
                orderedDir,
                enableBackgroundPersistence: false,
                maxDrainBatchSize: 2,
                maxPersistenceQueueSize: 2);

            try
            {
                var older = CreateMetadata(fileKey, FileProcessingStatus.Pending, tenantId);
                older.RetryCount = 1;

                var newer = older.Clone();
                newer.Status = FileProcessingStatus.Completed;
                newer.RetryCount = 2;
                newer.CompletedAt = DateTime.UtcNow;

                Assert.True(InvokeTryWritePersistenceOperation(repository, older));
                InvokeCoalescePersistenceOperation(repository, newer);

                Assert.True(InvokeDrainPersistenceBatch(repository));

                var persisted = ReadPersistedMetadata(orderedDir, tenantId, fileKey);
                Assert.NotNull(persisted);
                Assert.Equal(FileProcessingStatus.Completed, persisted!.Status);
                Assert.Equal(2, persisted.RetryCount);
            }
            finally
            {
                repository.Dispose();
                SqliteConnection.ClearAllPools();
                if (_fileSystem.Directory.Exists(orderedDir))
                    _fileSystem.Directory.Delete(orderedDir, recursive: true);
            }
        }

        [Fact]
        public void DrainPersistenceBatch_WhenCoalescedOperationIsOlderThanQueuedOperation_PersistsLatestOperation()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();
            var orderedDir = Path.Combine(_metadataDir, $"ordered-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(orderedDir);
            var tenantId = "tenant-ordered";
            var fileKey = "ordered-file";

            var repository = new MetadataRepository(
                _fileSystem,
                logger.Object,
                orderedDir,
                enableBackgroundPersistence: false,
                maxDrainBatchSize: 2,
                maxPersistenceQueueSize: 2);

            try
            {
                var older = CreateMetadata(fileKey, FileProcessingStatus.Pending, tenantId);
                older.RetryCount = 1;

                var newer = older.Clone();
                newer.Status = FileProcessingStatus.Completed;
                newer.RetryCount = 2;
                newer.CompletedAt = DateTime.UtcNow;

                InvokeCoalescePersistenceOperation(repository, older);
                Assert.True(InvokeTryWritePersistenceOperation(repository, newer));

                Assert.True(InvokeDrainPersistenceBatch(repository));

                var persisted = ReadPersistedMetadata(orderedDir, tenantId, fileKey);
                Assert.NotNull(persisted);
                Assert.Equal(FileProcessingStatus.Completed, persisted!.Status);
                Assert.Equal(2, persisted.RetryCount);
            }
            finally
            {
                repository.Dispose();
                SqliteConnection.ClearAllPools();
                if (_fileSystem.Directory.Exists(orderedDir))
                    _fileSystem.Directory.Delete(orderedDir, recursive: true);
            }
        }

        [Fact]
        public void DrainPersistenceBatch_WithLargeQueuedBatch_PersistsAllOperationsInSingleTransaction()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();
            var batchDir = Path.Combine(_metadataDir, $"large-batch-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(batchDir);
            var tenantId = "tenant-large-batch";
            const int operationCount = 8000;

            var repository = new MetadataRepository(
                _fileSystem,
                logger.Object,
                batchDir,
                enableBackgroundPersistence: false,
                maxDrainBatchSize: operationCount,
                maxPersistenceQueueSize: operationCount);

            try
            {
                for (var i = 0; i < operationCount; i++)
                {
                    var metadata = CreateMetadata($"large-batch-{i:D4}", FileProcessingStatus.Pending, tenantId);
                    Assert.True(InvokeTryWritePersistenceOperation(repository, metadata));
                }

                Assert.True(InvokeDrainPersistenceBatch(repository));

                Assert.Equal(operationCount, CountPersistedMetadataRows(batchDir, tenantId));
                Assert.NotNull(ReadPersistedMetadata(batchDir, tenantId, "large-batch-0000"));
                Assert.NotNull(ReadPersistedMetadata(batchDir, tenantId, "large-batch-7999"));
            }
            finally
            {
                repository.Dispose();
                SqliteConnection.ClearAllPools();
                if (_fileSystem.Directory.Exists(batchDir))
                    _fileSystem.Directory.Delete(batchDir, recursive: true);
            }
        }

        [Fact]
        public async Task StartupLoad_BatchedPendingLoad_PreservesCreatedAtOrder()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();
            var tenantId = "tenant-startup-batch";
            var startupDir = Path.Combine(_metadataDir, $"startup-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(startupDir);

            var createdTimes = Enumerable.Range(0, 6)
                .Select(i => DateTime.UtcNow.AddMinutes(-10).AddSeconds(i))
                .ToArray();
            var insertionOrder = new[] { 3, 1, 5, 0, 4, 2 };

            using (var writer = new MetadataRepository(
                _fileSystem,
                logger.Object,
                startupDir,
                enableBackgroundPersistence: false,
                startupLoadBatchSize: 2))
            {
                foreach (var index in insertionOrder)
                {
                    var metadata = CreateMetadata($"startup-file-{index:D2}", FileProcessingStatus.Pending, tenantId);
                    metadata.CreatedAt = createdTimes[index];
                    await writer.AddOrUpdateAsync(metadata, CancellationToken.None);
                }
            }

            using (var reader = new MetadataRepository(
                _fileSystem,
                logger.Object,
                startupDir,
                enableBackgroundPersistence: false,
                startupLoadBatchSize: 2))
            {
                var allocated = new System.Collections.Generic.List<string>();
                for (int i = 0; i < insertionOrder.Length; i++)
                {
                    var next = await reader.GetNextPendingFileAsync(tenantId, CancellationToken.None);
                    Assert.NotNull(next);
                    allocated.Add(next!.FileKey);
                }

                var expected = createdTimes
                    .Select((createdAt, index) => new { createdAt, index })
                    .OrderBy(x => x.createdAt)
                    .Select(x => $"startup-file-{x.index:D2}")
                    .ToArray();

                Assert.Equal(expected, allocated);
            }
        }

        [Fact]
        public async Task StartupLoad_LoadsOnlyHotStatesIntoMemory()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();
            var tenantId = "tenant-hot-startup";
            var startupDir = Path.Combine(_metadataDir, $"hot-startup-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(startupDir);

            using (var writer = new MetadataRepository(
                _fileSystem,
                logger.Object,
                startupDir,
                enableBackgroundPersistence: false,
                startupLoadBatchSize: 2))
            {
                foreach (FileProcessingStatus status in Enum.GetValues(typeof(FileProcessingStatus)))
                {
                    var metadata = CreateMetadata($"file-{status}", status, tenantId);
                    metadata.CreatedAt = DateTime.UtcNow.AddMinutes(-10);
                    metadata.ProcessingStartTime = status == FileProcessingStatus.Processing
                        ? DateTime.UtcNow.AddMinutes(-5)
                        : (DateTime?)null;
                    metadata.CompletedAt = status == FileProcessingStatus.Completed
                        || status == FileProcessingStatus.DeleteRequested
                        || status == FileProcessingStatus.DeleteSucceeded
                            ? DateTime.UtcNow.AddMinutes(-4)
                            : (DateTime?)null;
                    metadata.DeleteSucceededAt = status == FileProcessingStatus.DeleteSucceeded
                        ? DateTime.UtcNow.AddMinutes(-3)
                        : (DateTime?)null;
                    metadata.LastFailedAt = status == FileProcessingStatus.Failed
                        || status == FileProcessingStatus.PermanentlyFailed
                            ? DateTime.UtcNow.AddMinutes(-2)
                            : (DateTime?)null;
                    metadata.DeadLetteredAt = status == FileProcessingStatus.DeadLettered
                        ? DateTime.UtcNow.AddMinutes(-1)
                        : (DateTime?)null;

                    await writer.AddOrUpdateAsync(metadata, CancellationToken.None);
                }
            }

            using (var reader = new MetadataRepository(
                _fileSystem,
                logger.Object,
                startupDir,
                enableBackgroundPersistence: false,
                startupLoadBatchSize: 2))
            {
                await reader.GetNextPendingFileAsync(tenantId, CancellationToken.None);

                var activeFiles = GetActiveFiles(reader);
                Assert.True(activeFiles.TryGetValue(tenantId, out var tenantCache));
                Assert.Contains("file-Pending", tenantCache.Keys);
                Assert.Contains("file-Processing", tenantCache.Keys);
                Assert.Contains("file-Failed", tenantCache.Keys);
                Assert.DoesNotContain("file-Completed", tenantCache.Keys);
                Assert.DoesNotContain("file-DeleteRequested", tenantCache.Keys);
                Assert.DoesNotContain("file-DeleteSucceeded", tenantCache.Keys);
                Assert.DoesNotContain("file-PermanentlyFailed", tenantCache.Keys);
                Assert.DoesNotContain("file-DeadLettered", tenantCache.Keys);
            }
        }

        [Fact]
        public async Task DatabaseInitialization_CreatesColdStateCompositeIndexes()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();
            var tenantId = "tenant-indexes";
            var indexDir = Path.Combine(_metadataDir, $"indexes-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(indexDir);

            using (var repository = new MetadataRepository(
                _fileSystem,
                logger.Object,
                indexDir,
                enableBackgroundPersistence: false))
            {
                await repository.AddOrUpdateAsync(
                    CreateMetadata("index-file", FileProcessingStatus.Pending, tenantId),
                    CancellationToken.None);
            }

            var dbPath = Path.Combine(indexDir, tenantId, "metadata.db");
            using var conn = new SqliteConnection($"Data Source={dbPath}");
            conn.Open();

            var indexes = conn.Query<string>(
                "SELECT name FROM sqlite_master WHERE type = 'index' ORDER BY name;")
                .ToArray();

            Assert.Contains("idx_files_tenant_status_completed_at", indexes);
            Assert.Contains("idx_files_tenant_status_last_failed_at", indexes);
            Assert.Contains("idx_files_tenant_physical_path", indexes);
            Assert.Contains("idx_files_tenant_status_created_at", indexes);
            // Backs the paged/keyset tenant listings. Without it SQLite satisfies
            // ORDER BY created_at, file_key with a temp B-tree over the whole tenant, which made a
            // single orphan-scan page take tens of seconds at production scale.
            Assert.Contains("idx_files_tenant_created_at_file_key", indexes);
        }

        [Fact]
        public async Task ColdCleanupQueries_ReturnColdRowsThatAreNotInMemory()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();
            var tenantId = "tenant-cold-query";
            var coldDir = Path.Combine(_metadataDir, $"cold-query-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(coldDir);
            var oldTime = DateTime.UtcNow.AddHours(-2);

            using (var writer = new MetadataRepository(
                _fileSystem,
                logger.Object,
                coldDir,
                enableBackgroundPersistence: false))
            {
                var completed = CreateMetadata("completed-cold", FileProcessingStatus.Completed, tenantId);
                completed.CompletedAt = oldTime;
                await writer.AddOrUpdateAsync(completed, CancellationToken.None);

                var deleteRequested = CreateMetadata("delete-requested-cold", FileProcessingStatus.DeleteRequested, tenantId);
                deleteRequested.CompletedAt = oldTime;
                await writer.AddOrUpdateAsync(deleteRequested, CancellationToken.None);

                var failed = CreateMetadata("permanent-cold", FileProcessingStatus.PermanentlyFailed, tenantId);
                failed.LastFailedAt = oldTime;
                await writer.AddOrUpdateAsync(failed, CancellationToken.None);
            }

            using (var reader = new MetadataRepository(
                _fileSystem,
                logger.Object,
                coldDir,
                enableBackgroundPersistence: false))
            {
                await reader.GetNextPendingFileAsync(tenantId, CancellationToken.None);
                var tenantCache = GetActiveFiles(reader).TryGetValue(tenantId, out var cache)
                    ? cache
                    : new ConcurrentDictionary<string, FileMetadata>();

                Assert.DoesNotContain("completed-cold", tenantCache.Keys);
                Assert.DoesNotContain("delete-requested-cold", tenantCache.Keys);
                Assert.DoesNotContain("permanent-cold", tenantCache.Keys);

                var cutoff = DateTime.UtcNow.AddMinutes(-30);
                var completedRows = await reader.GetCompletedOlderThanAsync(tenantId, cutoff, 10, null, CancellationToken.None);
                var deleteRequestedRows = await reader.GetDeleteRequestedOlderThanAsync(tenantId, cutoff, 10, null, CancellationToken.None);
                var permanentlyFailedRows = await reader.GetPermanentlyFailedOlderThanAsync(tenantId, cutoff, 10, null, CancellationToken.None);

                Assert.Contains(completedRows, m => m.FileKey == "completed-cold");
                Assert.Contains(deleteRequestedRows, m => m.FileKey == "delete-requested-cold");
                Assert.Contains(permanentlyFailedRows, m => m.FileKey == "permanent-cold");
            }
        }

        [Fact]
        public async Task TryConvergeMissingFileToDeleteSucceededAsync_UpdatesMatchingProjectedRow()
        {
            var physicalPath = Path.Combine(_metadataDir, "missing-converge.dat");
            var metadata = CreateMetadata("missing-converge", FileProcessingStatus.Completed);
            metadata.PhysicalPath = physicalPath;
            metadata.CompletedAt = DateTime.UtcNow.AddMinutes(-5);
            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var deleteSucceededAt = DateTime.UtcNow;

            var converged = await InvokeTryConvergeMissingFileToDeleteSucceededAsync(
                _repository,
                _tenantId,
                "missing-converge",
                physicalPath,
                deleteSucceededAt);

            var reloaded = await _repository.GetAsync(_tenantId, "missing-converge", CancellationToken.None);
            Assert.True(converged);
            Assert.NotNull(reloaded);
            Assert.Equal(FileProcessingStatus.DeleteSucceeded, reloaded!.Status);
            Assert.Equal(deleteSucceededAt, reloaded.DeleteSucceededAt);
        }

        [Fact]
        public async Task TryConvergeMissingFileToDeleteSucceededAsync_ReturnsFalseWhenPhysicalPathChanged()
        {
            var originalPath = Path.Combine(_metadataDir, "missing-original.dat");
            var metadata = CreateMetadata("missing-path-changed", FileProcessingStatus.Completed);
            metadata.PhysicalPath = Path.Combine(_metadataDir, "missing-new.dat");
            metadata.CompletedAt = DateTime.UtcNow.AddMinutes(-5);
            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var converged = await InvokeTryConvergeMissingFileToDeleteSucceededAsync(
                _repository,
                _tenantId,
                "missing-path-changed",
                originalPath,
                DateTime.UtcNow);

            var reloaded = await _repository.GetAsync(_tenantId, "missing-path-changed", CancellationToken.None);
            Assert.False(converged);
            Assert.NotNull(reloaded);
            Assert.Equal(FileProcessingStatus.Completed, reloaded!.Status);
        }

        [Fact]
        public async Task TryConvergeMissingFileToDeleteSucceededAsync_ReturnsFalseWhenRowWasRemoved()
        {
            var physicalPath = Path.Combine(_metadataDir, "missing-removed.dat");
            var metadata = CreateMetadata("missing-removed", FileProcessingStatus.Completed);
            metadata.PhysicalPath = physicalPath;
            metadata.CompletedAt = DateTime.UtcNow.AddMinutes(-5);
            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);
            await new MetadataRepositoryQueueProjectionStore(_repository)
                .RemoveProjectedFileAsync(_tenantId, "missing-removed", CancellationToken.None);

            var converged = await InvokeTryConvergeMissingFileToDeleteSucceededAsync(
                _repository,
                _tenantId,
                "missing-removed",
                physicalPath,
                DateTime.UtcNow);

            Assert.False(converged);
            Assert.Null(await _repository.GetAsync(_tenantId, "missing-removed", CancellationToken.None));
        }

        [Fact]
        public async Task AddOrUpdateAsync_TransitionToColdStatus_RemovesFromHotCache()
        {
            var tenantId = "tenant-cold-transition";
            var metadata = CreateMetadata("transition-file", FileProcessingStatus.Pending, tenantId);
            await _repository.AddOrUpdateAsync(metadata, CancellationToken.None);

            var completed = metadata.Clone();
            completed.Status = FileProcessingStatus.Completed;
            completed.CompletedAt = DateTime.UtcNow;
            await _repository.AddOrUpdateAsync(completed, CancellationToken.None);

            var activeFiles = GetActiveFiles(_repository);
            Assert.True(activeFiles.TryGetValue(tenantId, out var tenantCache));
            Assert.DoesNotContain("transition-file", tenantCache.Keys);

            var rows = await _repository.GetCompletedOlderThanAsync(
                tenantId,
                DateTime.UtcNow.AddSeconds(1),
                10,
                null,
                CancellationToken.None);
            Assert.Contains(rows, m => m.FileKey == "transition-file");
        }

        [Fact]
        public async Task ExistsByPhysicalPathAsync_FindsColdMetadataFromDatabase()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();
            var tenantId = "tenant-cold-path";
            var pathDir = Path.Combine(_metadataDir, $"cold-path-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(pathDir);
            var physicalPath = Path.Combine(pathDir, "completed.dat");

            using (var writer = new MetadataRepository(
                _fileSystem,
                logger.Object,
                pathDir,
                enableBackgroundPersistence: false))
            {
                var completed = CreateMetadata("completed-path", FileProcessingStatus.Completed, tenantId);
                completed.PhysicalPath = physicalPath;
                completed.CompletedAt = DateTime.UtcNow.AddMinutes(-10);
                await writer.AddOrUpdateAsync(completed, CancellationToken.None);
            }

            using (var reader = new MetadataRepository(
                _fileSystem,
                logger.Object,
                pathDir,
                enableBackgroundPersistence: false))
            {
                Assert.True(await reader.ExistsByPhysicalPathAsync(tenantId, physicalPath, CancellationToken.None));
            }
        }

        [Fact]
        public async Task GetByStatusAsync_ReturnsColdRowsFromDatabase()
        {
            var tenantId = "tenant-status-list";
            var completed = CreateMetadata("completed-status-list", FileProcessingStatus.Completed, tenantId);
            completed.CompletedAt = DateTime.UtcNow.AddMinutes(-10);
            await _repository.AddOrUpdateAsync(completed, CancellationToken.None);

            var rows = (await _repository.GetByStatusAsync(FileProcessingStatus.Completed, CancellationToken.None)).ToList();

            Assert.Contains(rows, m => m.FileKey == "completed-status-list");
        }

        [Fact]
        public async Task GetByTenantAsync_ReturnsHotAndColdRows()
        {
            var tenantId = "tenant-full-list";
            await _repository.AddOrUpdateAsync(CreateMetadata("pending-list", FileProcessingStatus.Pending, tenantId), CancellationToken.None);

            var completed = CreateMetadata("completed-list", FileProcessingStatus.Completed, tenantId);
            completed.CompletedAt = DateTime.UtcNow.AddMinutes(-10);
            await _repository.AddOrUpdateAsync(completed, CancellationToken.None);

            var rows = (await _repository.GetByTenantAsync(tenantId, CancellationToken.None)).ToList();

            Assert.Contains(rows, m => m.FileKey == "pending-list");
            Assert.Contains(rows, m => m.FileKey == "completed-list");
        }

        [Fact]
        public async Task GetAllAsync_IncludesColdRowsAcrossTenants()
        {
            var tenantId = "tenant-all-cold";
            var completed = CreateMetadata("completed-all", FileProcessingStatus.Completed, tenantId);
            completed.CompletedAt = DateTime.UtcNow.AddMinutes(-10);
            await _repository.AddOrUpdateAsync(completed, CancellationToken.None);
            await _repository.AddOrUpdateAsync(
                CreateMetadata("pending-all", FileProcessingStatus.Pending, tenantId),
                CancellationToken.None);

            var rows = (await _repository.GetAllAsync(CancellationToken.None)).ToList();

            Assert.Contains(rows, m => m.TenantId == tenantId && m.FileKey == "completed-all");
            Assert.Contains(rows, m => m.TenantId == tenantId && m.FileKey == "pending-all");
        }

        [Fact]
        public void Constructor_ThrowsWhenStartupLoadBatchSizeIsNotPositive()
        {
            var logger = new Mock<ILogger<MetadataRepository>>();

            Assert.Throws<ArgumentException>(() => new MetadataRepository(
                _fileSystem,
                logger.Object,
                _metadataDir,
                enableBackgroundPersistence: false,
                startupLoadBatchSize: 0));
        }

        public void Dispose()
        {
            _repository.Dispose();
            SqliteConnection.ClearAllPools();

            try
            {
                if (_fileSystem.Directory.Exists(_metadataDir))
                    _fileSystem.Directory.Delete(_metadataDir, recursive: true);
            }
            catch
            {
                // Ignore cleanup failures in tests.
            }
        }

        private FileMetadata CreateMetadata(string fileKey, FileProcessingStatus status, string? tenantId = null)
        {
            return new FileMetadata
            {
                FileKey = fileKey,
                TenantId = tenantId ?? _tenantId,
                VolumeId = "vol-001",
                PhysicalPath = $"/test/{fileKey}.dat",
                DirectoryPath = "/",
                FileSize = 1024,
                Status = status,
                CreatedAt = DateTime.UtcNow
            };
        }

        private static int GetPendingCount(MetadataRepository repository, string tenantId)
        {
            var field = typeof(MetadataRepository).GetField("_pendingFileCounts", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(field);

            var counters = (ConcurrentDictionary<string, int>)field!.GetValue(repository)!;
            return counters.TryGetValue(tenantId, out var count) ? count : 0;
        }

        private static ConcurrentDictionary<string, ConcurrentDictionary<string, FileMetadata>> GetActiveFiles(MetadataRepository repository)
        {
            var field = typeof(MetadataRepository).GetField("_activeFiles", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(field);

            return (ConcurrentDictionary<string, ConcurrentDictionary<string, FileMetadata>>)field!.GetValue(repository)!;
        }

        private static Task InvokeAddOrUpdateDirectAsync(MetadataRepository repository, FileMetadata metadata)
        {
            var method = typeof(MetadataRepository).GetMethod(
                "AddOrUpdateDirectAsync",
                BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(method);

            return (Task)method!.Invoke(repository, new object[] { metadata, CancellationToken.None })!;
        }

        private static Task<bool> InvokeTryConvergeMissingFileToDeleteSucceededAsync(
            MetadataRepository repository,
            string tenantId,
            string fileKey,
            string expectedPhysicalPath,
            DateTime deleteSucceededAtUtc)
        {
            var method = typeof(MetadataRepository).GetMethod(
                "TryConvergeMissingFileToDeleteSucceededAsync",
                BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(method);

            return (Task<bool>)method!.Invoke(
                repository,
                new object[] { tenantId, fileKey, expectedPhysicalPath, deleteSucceededAtUtc, CancellationToken.None })!;
        }

        private static object BeginProjectionBatch(MetadataRepository repository, string tenantId)
        {
            var method = typeof(MetadataRepository).GetMethod(
                "BeginProjectionBatch",
                BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(method);

            return method!.Invoke(repository, new object[] { tenantId })!;
        }

        private static Task InvokeBatchUpsertProjectedFileAsync(object batch, FileMetadata metadata)
        {
            var method = batch.GetType().GetMethod("UpsertProjectedFileAsync");
            Assert.NotNull(method);

            return (Task)method!.Invoke(batch, new object[] { metadata, CancellationToken.None })!;
        }

        private static Task<FileMetadata?> InvokeBatchTryGetProjectedFileAsync(object batch, string fileKey)
        {
            var method = batch.GetType().GetMethod("TryGetProjectedFileAsync");
            Assert.NotNull(method);

            return (Task<FileMetadata?>)method!.Invoke(batch, new object[] { fileKey, CancellationToken.None })!;
        }

        private static Task<bool> InvokeBatchRemoveProjectedFileAsync(object batch, string fileKey)
        {
            var method = batch.GetType().GetMethod("RemoveProjectedFileAsync");
            Assert.NotNull(method);

            return (Task<bool>)method!.Invoke(batch, new object[] { fileKey, CancellationToken.None })!;
        }

        private static Task InvokeBatchFlushAsync(object batch)
        {
            var method = batch.GetType().GetMethod("FlushAsync");
            Assert.NotNull(method);

            try
            {
                return (Task)method!.Invoke(batch, new object[] { CancellationToken.None })!;
            }
            catch (TargetInvocationException ex) when (ex.InnerException != null)
            {
                return Task.FromException(ex.InnerException);
            }
        }

        private static void InvokeBatchRollbackInMemoryProjection(object batch)
        {
            var method = batch.GetType().GetMethod("RollbackInMemoryProjection", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(method);

            method!.Invoke(batch, Array.Empty<object>());
        }

        private static void DisposeTenantDatabaseConnection(MetadataRepository repository, string tenantId)
        {
            var field = typeof(MetadataRepository).GetField("_databases", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(field);

            var databases = (ConcurrentDictionary<string, Lazy<SqliteConnection>>)field!.GetValue(repository)!;
            Assert.True(databases.TryGetValue(tenantId, out var lazyConnection));
            Assert.True(lazyConnection!.IsValueCreated);

            lazyConnection.Value.Dispose();
        }

        private static ConcurrentDictionary<string, SemaphoreSlim> GetTenantLocks(MetadataRepository repository)
        {
            var field = typeof(MetadataRepository).GetField("_tenantLocks", BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(field);

            return (ConcurrentDictionary<string, SemaphoreSlim>)field!.GetValue(repository)!;
        }

        private static int GetPrivateIntField(MetadataRepository repository, string fieldName)
        {
            var field = typeof(MetadataRepository).GetField(fieldName, BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(field);

            return (int)field!.GetValue(repository)!;
        }

        private static bool InvokeTryWritePersistenceOperation(MetadataRepository repository, FileMetadata metadata)
        {
            var operation = CreatePersistenceOperation(repository, metadata);
            var method = typeof(MetadataRepository).GetMethod(
                "TryWritePersistenceOperation",
                BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(method);

            return (bool)method!.Invoke(repository, new[] { operation })!;
        }

        private static void InvokeCoalescePersistenceOperation(MetadataRepository repository, FileMetadata metadata)
        {
            var operation = CreatePersistenceOperation(repository, metadata);
            var method = typeof(MetadataRepository).GetMethod(
                "CoalescePersistenceOperation",
                BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(method);

            method!.Invoke(repository, new[] { operation, 0, "test" });
        }

        private static bool InvokeDrainPersistenceBatch(MetadataRepository repository)
        {
            var method = typeof(MetadataRepository).GetMethod(
                "DrainPersistenceBatch",
                BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(method);

            return (bool)method!.Invoke(repository, Array.Empty<object>())!;
        }

        private static object CreatePersistenceOperation(MetadataRepository repository, FileMetadata metadata)
        {
            var method = typeof(MetadataRepository).GetMethod(
                "CreatePersistenceUpsert",
                BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(method);

            return method!.Invoke(repository, new object[] { metadata })!;
        }

        private static FileMetadata? ReadPersistedMetadata(string metadataDirectory, string tenantId, string fileKey)
        {
            var dbPath = Path.Combine(metadataDirectory, tenantId, "metadata.db");
            using var connection = new SqliteConnection($"Data Source={dbPath}");
            connection.Open();

            using var command = connection.CreateCommand();
            command.CommandText = @"
SELECT file_key, tenant_id, volume_id, physical_path, directory_path, file_size,
       created_at, status, retry_count, last_failed_at, last_error,
       processing_start_time, completed_at, delete_succeeded_at, dead_lettered_at,
       available_for_processing_at, original_file_name, file_extension, metadata_json
FROM files
WHERE file_key = $file_key;";
            command.Parameters.AddWithValue("$file_key", fileKey);

            using var reader = command.ExecuteReader();
            if (!reader.Read())
                return null;

            return new FileMetadata
            {
                FileKey = reader.GetString(0),
                TenantId = reader.GetString(1),
                VolumeId = reader.GetString(2),
                PhysicalPath = reader.GetString(3),
                DirectoryPath = reader.GetString(4),
                FileSize = reader.GetInt64(5),
                CreatedAt = DateTime.Parse(reader.GetString(6), null, System.Globalization.DateTimeStyles.RoundtripKind),
                Status = (FileProcessingStatus)reader.GetInt32(7),
                RetryCount = reader.GetInt32(8),
                LastFailedAt = reader.IsDBNull(9) ? null : DateTime.Parse(reader.GetString(9), null, System.Globalization.DateTimeStyles.RoundtripKind),
                LastError = reader.IsDBNull(10) ? null : reader.GetString(10),
                ProcessingStartTime = reader.IsDBNull(11) ? null : DateTime.Parse(reader.GetString(11), null, System.Globalization.DateTimeStyles.RoundtripKind),
                CompletedAt = reader.IsDBNull(12) ? null : DateTime.Parse(reader.GetString(12), null, System.Globalization.DateTimeStyles.RoundtripKind),
                DeleteSucceededAt = reader.IsDBNull(13) ? null : DateTime.Parse(reader.GetString(13), null, System.Globalization.DateTimeStyles.RoundtripKind),
                DeadLetteredAt = reader.IsDBNull(14) ? null : DateTime.Parse(reader.GetString(14), null, System.Globalization.DateTimeStyles.RoundtripKind),
                AvailableForProcessingAt = reader.IsDBNull(15) ? null : DateTime.Parse(reader.GetString(15), null, System.Globalization.DateTimeStyles.RoundtripKind),
                OriginalFileName = reader.IsDBNull(16) ? null : reader.GetString(16),
                FileExtension = reader.IsDBNull(17) ? null : reader.GetString(17),
            };
        }

        private static long CountPersistedMetadataRows(string metadataDirectory, string tenantId)
        {
            var dbPath = Path.Combine(metadataDirectory, tenantId, "metadata.db");
            using var connection = new SqliteConnection($"Data Source={dbPath}");
            connection.Open();

            using var command = connection.CreateCommand();
            command.CommandText = "SELECT COUNT(1) FROM files;";
            return (long)command.ExecuteScalar()!;
        }

        [Fact]
        public async Task GetPageAfterKeyAsync_ReturnsPagesInCreatedAtFileKeyOrderWithoutGapsOrRepeats()
        {
            var baseTime = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

            // Deliberately reuse timestamps so paging has to break ties on file_key.
            for (var i = 0; i < 250; i++)
            {
                await _repository.AddOrUpdateAsync(new FileMetadata
                {
                    FileKey = $"key-{(char)('a' + (i % 5))}{i:D4}",
                    TenantId = _tenantId,
                    VolumeId = "default",
                    PhysicalPath = $"/data/key-{i:D4}.dcm",
                    DirectoryPath = "/data",
                    CreatedAt = baseTime.AddSeconds(i / 5),
                    Status = FileProcessingStatus.Completed,
                    CompletedAt = baseTime.AddMinutes(1)
                }, CancellationToken.None);
            }

            var seen = new System.Collections.Generic.List<string>();
            string? afterCreatedAt = null;
            string? afterFileKey = null;

            while (true)
            {
                var page = await _repository.GetPageAfterKeyAsync(
                    _tenantId, afterCreatedAt, afterFileKey, 40, CancellationToken.None);

                if (page.Files.Count == 0)
                    break;

                foreach (var file in page.Files)
                    seen.Add(file.FileKey);

                afterCreatedAt = page.NextCreatedAt;
                afterFileKey = page.NextFileKey;
            }

            Assert.Equal(250, seen.Count);
            Assert.Equal(seen.Count, seen.Distinct().Count());

            var ordered = await _repository.GetByTenantAsync(_tenantId, 0, 250, CancellationToken.None);
            Assert.Equal(ordered.Select(f => f.FileKey), seen);
        }

        [Fact]
        public async Task GetPageAfterKeyAsync_ReturnsEmptyPageWithNullCursorWhenTenantHasNoRows()
        {
            var page = await _repository.GetPageAfterKeyAsync(
                "tenant-with-no-rows", null, null, 10, CancellationToken.None);

            Assert.Empty(page.Files);
            Assert.Null(page.NextCreatedAt);
            Assert.Null(page.NextFileKey);
            Assert.Empty(ProjectedFilesPage.Empty.Files);
        }

        [Fact]
        public async Task GetPageAfterKeyAsync_RejectsHalfSuppliedCursor()
        {
            await Assert.ThrowsAsync<ArgumentException>(() =>
                _repository.GetPageAfterKeyAsync(
                    _tenantId, "2026-01-01T00:00:00.0000000Z", null, 10, CancellationToken.None));

            await Assert.ThrowsAsync<ArgumentException>(() =>
                _repository.GetPageAfterKeyAsync(
                    _tenantId, null, "file-key", 10, CancellationToken.None));
        }

        [Fact]
        public async Task GetPageAfterKeyAsync_AdvancesPastEmptyCreatedAtCursor()
        {
            // An empty created_at must still be a usable cursor. If emptiness were mistaken for
            // "no cursor", the scan would re-read page one forever and never reach the tail.
            var dbPath = Path.Combine(_metadataDir, "tenant-empty-created-at", "metadata.db");
            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(dbPath)!);
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "empty-created-at",
                TenantId = "tenant-empty-created-at",
                VolumeId = "default",
                PhysicalPath = "/data/empty.dcm",
                DirectoryPath = "/data",
                CreatedAt = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc),
                Status = FileProcessingStatus.Completed
            }, CancellationToken.None);
            using (var connection = new SqliteConnection($"Data Source={dbPath}"))
            {
                connection.Open();
                connection.Execute("UPDATE files SET created_at = '' WHERE file_key = 'empty-created-at';");
            }

            var repository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDir);

            var first = await repository.GetPageAfterKeyAsync(
                "tenant-empty-created-at", null, null, 10, CancellationToken.None);

            Assert.Single(first.Files);
            Assert.Equal(string.Empty, first.NextCreatedAt);
            Assert.Equal("empty-created-at", first.NextFileKey);

            var second = await repository.GetPageAfterKeyAsync(
                "tenant-empty-created-at", first.NextCreatedAt, first.NextFileKey, 10, CancellationToken.None);

            // Progress, not a re-read of page one.
            Assert.Empty(second.Files);
        }

        [Fact]
        public async Task TenantListing_IsServedByCoveringIndexWithoutTempBTreeSort()
        {
            await _repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "plan-0001",
                TenantId = _tenantId,
                VolumeId = "default",
                PhysicalPath = "/data/plan-0001.dcm",
                DirectoryPath = "/data",
                CreatedAt = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc),
                Status = FileProcessingStatus.Completed,
                CompletedAt = new DateTime(2026, 1, 1, 0, 1, 0, DateTimeKind.Utc)
            }, CancellationToken.None);

            var dbPath = Path.Combine(_metadataDir, _tenantId, "metadata.db");
            using var connection = new SqliteConnection($"Data Source={dbPath}");
            connection.Open();

            // EXPLAIN QUERY PLAN yields (id, parent, notused, detail); the detail column is the last one.
            var plan = new System.Collections.Generic.List<string>();
            using (var command = connection.CreateCommand())
            {
                command.CommandText = @"EXPLAIN QUERY PLAN
                    SELECT * FROM files
                    WHERE tenant_id = @tenantId
                    ORDER BY created_at ASC, file_key ASC
                    LIMIT 500;";
                command.Parameters.AddWithValue("@tenantId", _tenantId);

                using var reader = command.ExecuteReader();
                while (reader.Read())
                    plan.Add(reader.GetString(3));
            }

            // A temp B-tree here means SQLite sorts the whole tenant on every page read, which is what
            // made a single orphan-scan page take ~95s on a 1.9M-row production database.
            Assert.DoesNotContain(plan, step => step.Contains("TEMP B-TREE"));
            Assert.Contains(plan, step => step.Contains("idx_files_tenant_created_at_file_key"));
        }

        private sealed class CheckpointFailingMetadataRepository : MetadataRepository
        {
            private bool _failNextCheckpoint;

            public CheckpointFailingMetadataRepository(
                IFileSystem fileSystem,
                ILogger<MetadataRepository> logger,
                string metadataDirectory)
                : base(
                    fileSystem,
                    logger,
                    metadataDirectory,
                    new SqliteOptions { CheckpointAfterBatch = true },
                    enableBackgroundPersistence: false)
            {
            }

            public void FailNextCheckpoint()
            {
                _failNextCheckpoint = true;
            }

            protected override void CheckpointAfterCommittedBatch(SqliteConnection connection)
            {
                if (_failNextCheckpoint)
                {
                    _failNextCheckpoint = false;
                    throw new InvalidOperationException("Injected checkpoint failure after commit.");
                }

                base.CheckpointAfterCommittedBatch(connection);
            }
        }

        private sealed class TestableRecoveryMetadataRepository : MetadataRepository
        {
            private int _failuresRemaining;

            public TestableRecoveryMetadataRepository(
                IFileSystem fileSystem,
                ILogger<MetadataRepository> logger,
                string metadataDirectory)
                : base(
                    fileSystem,
                    logger,
                    metadataDirectory,
                    enableBackgroundPersistence: false)
            {
            }

            public void FailInitialization(int times)
            {
                _failuresRemaining = times;
            }

            protected override SqliteConnection OpenAndInitializeConnection(string dbPath)
            {
                if (Interlocked.Decrement(ref _failuresRemaining) >= 0)
                    throw new IOException("Injected initialization failure.");

                return base.OpenAndInitializeConnection(dbPath);
            }
        }

        private sealed class BlockingRecoveryMetadataRepository : MetadataRepository
        {
            private readonly ManualResetEventSlim _recoveryOpenStarted = new ManualResetEventSlim(false);
            private readonly ManualResetEventSlim _allowRecoveryOpen = new ManualResetEventSlim(false);
            private int _openCallCount;

            public BlockingRecoveryMetadataRepository(
                IFileSystem fileSystem,
                ILogger<MetadataRepository> logger,
                string metadataDirectory)
                : base(
                    fileSystem,
                    logger,
                    metadataDirectory,
                    enableBackgroundPersistence: false)
            {
            }

            public int OpenCallCount => Volatile.Read(ref _openCallCount);

            public bool WaitForRecoveryOpenStarted(TimeSpan timeout)
            {
                return _recoveryOpenStarted.Wait(timeout);
            }

            public void AllowRecoveryOpen()
            {
                _allowRecoveryOpen.Set();
            }

            protected override SqliteConnection OpenAndInitializeConnection(string dbPath)
            {
                var call = Interlocked.Increment(ref _openCallCount);
                if (call == 1)
                    throw new IOException("Injected initialization failure.");

                if (call == 2)
                {
                    _recoveryOpenStarted.Set();
                    Assert.True(
                        _allowRecoveryOpen.Wait(TimeSpan.FromSeconds(5)),
                        "Timed out waiting to continue recovery initialization.");
                }

                return base.OpenAndInitializeConnection(dbPath);
            }
        }

        private sealed class RuntimeCorruptionMetadataRepository : MetadataRepository
        {
            public RuntimeCorruptionMetadataRepository(
                IFileSystem fileSystem,
                ILogger<MetadataRepository> logger,
                string metadataDirectory)
                : base(
                    fileSystem,
                    logger,
                    metadataDirectory,
                    enableBackgroundPersistence: false)
            {
            }

            public void CorruptPublishedConnectionSchema(string tenantId)
            {
                var databasesField = typeof(MetadataRepository).GetField("_databases", BindingFlags.NonPublic | BindingFlags.Instance);
                Assert.NotNull(databasesField);

                var databases = (ConcurrentDictionary<string, Lazy<SqliteConnection>>)databasesField!.GetValue(this)!;
                Assert.True(databases.TryGetValue(tenantId, out var lazyConn));
                Assert.True(lazyConn!.IsValueCreated);

                using var command = lazyConn.Value.CreateCommand();
                command.CommandText = @"
PRAGMA writable_schema=ON;
UPDATE sqlite_master
SET sql = 'CREATE TABLE files_broken('
WHERE type = 'table' AND name = 'files';
PRAGMA schema_version = 123456;
PRAGMA writable_schema=OFF;";
                command.ExecuteNonQuery();
            }
        }
    }
}
