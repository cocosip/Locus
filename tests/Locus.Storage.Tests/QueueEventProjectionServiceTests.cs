using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Text.Json.Nodes;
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
    public class QueueEventProjectionServiceTests : IDisposable
    {
        private readonly IFileSystem _fileSystem;
        private readonly List<IDisposable> _trackedDisposables;
        private readonly string _rootDirectory;
        private readonly string _metadataDirectory;
        private readonly string _quotaDirectory;
        private readonly string _queueDirectory;
        private readonly string _volumeDirectory;
        private readonly MetadataRepository _metadataRepository;
        private readonly DirectoryQuotaRepository _quotaRepository;

        public QueueEventProjectionServiceTests()
        {
            _fileSystem = new System.IO.Abstractions.FileSystem();
            _trackedDisposables = new List<IDisposable>();
            _rootDirectory = Path.Combine(Path.GetTempPath(), $"locus-test-projector-{Guid.NewGuid():N}");
            _metadataDirectory = Path.Combine(_rootDirectory, "metadata");
            _quotaDirectory = Path.Combine(_rootDirectory, "quota");
            _queueDirectory = Path.Combine(_rootDirectory, "queue");
            _volumeDirectory = Path.Combine(_rootDirectory, "volume");

            _fileSystem.Directory.CreateDirectory(_metadataDirectory);
            _fileSystem.Directory.CreateDirectory(_quotaDirectory);
            _fileSystem.Directory.CreateDirectory(_queueDirectory);
            _fileSystem.Directory.CreateDirectory(_volumeDirectory);

            _metadataRepository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDirectory,
                enableBackgroundPersistence: false);
            _quotaRepository = new DirectoryQuotaRepository(
                _fileSystem,
                new Mock<ILogger<DirectoryQuotaRepository>>().Object,
                _quotaDirectory,
                enableBackgroundFlush: false);
        }

        [Theory]
        [InlineData("../tenant-escape")]
        [InlineData("tenant/escape")]
        [InlineData("tenant\\escape")]
        public async Task MaintenanceTenantOperations_RejectPathTraversalTenantIds(string tenantId)
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);

            await Assert.ThrowsAsync<ArgumentException>(() => service.ReplayTenantAsync(tenantId, CancellationToken.None));
            await Assert.ThrowsAsync<ArgumentException>(() => service.RebuildTenantAsync(tenantId, CancellationToken.None));
            await Assert.ThrowsAsync<ArgumentException>(() => service.SnapshotTenantAsync(tenantId, CancellationToken.None));
        }

        [Fact]
        public async Task RebuildTenantAsync_AfterSnapshot_RefreshesWarmManagersAndPreservesConfiguredQuotas()
        {
            var tenantManager = CreateTenantQuotaManager();
            var directoryManager = CreateDirectoryQuotaManager();
            const string tenantId = "tenant-audit-warm-quota";
            const string activeDirectoryPath = "/dir";
            const string obsoleteDirectoryPath = "/stale";
            const string disabledDirectoryPath = "/disabled";

            await tenantManager.SetTenantLimitAsync(tenantId, 1, CancellationToken.None);
            await directoryManager.SetLimitAsync(tenantId, activeDirectoryPath, 1, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, obsoleteDirectoryPath, 2, CancellationToken.None);
            await directoryManager.SetLimitAsync(tenantId, disabledDirectoryPath, 0, CancellationToken.None);

            Assert.Equal(0, await tenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(0, await directoryManager.GetFileCountAsync(tenantId, activeDirectoryPath, CancellationToken.None));
            Assert.Equal(2, await directoryManager.GetFileCountAsync(tenantId, obsoleteDirectoryPath, CancellationToken.None));
            Assert.Equal(0, await directoryManager.GetFileCountAsync(tenantId, disabledDirectoryPath, CancellationToken.None));

            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "dir", "file.dcm");
            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1 });
            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                TenantId = tenantId,
                FileKey = "file-audit-warm-quota",
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = activeDirectoryPath,
                FileSize = 1,
                CreatedAt = DateTime.UtcNow,
                Status = FileProcessingStatus.Completed,
                CompletedAt = DateTime.UtcNow,
                OriginalFileName = "file.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            var service = CreateProjectionService(tenantManager, directoryManager);
            await service.SnapshotTenantAsync(tenantId, CancellationToken.None);
            await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            var tenantQuota = await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None);
            var directoryQuota = await _quotaRepository.GetAsync(tenantId, activeDirectoryPath, CancellationToken.None);
            var disabledQuota = await _quotaRepository.GetAsync(tenantId, disabledDirectoryPath, CancellationToken.None);
            Assert.NotNull(tenantQuota);
            Assert.NotNull(directoryQuota);
            Assert.NotNull(disabledQuota);
            Assert.Equal((1, 1, true), (tenantQuota!.CurrentCount, tenantQuota.MaxCount, tenantQuota.Enabled));
            Assert.Equal((1, 1, true), (directoryQuota!.CurrentCount, directoryQuota.MaxCount, directoryQuota.Enabled));
            Assert.Equal((0, 0, false), (disabledQuota!.CurrentCount, disabledQuota.MaxCount, disabledQuota.Enabled));
            Assert.Null(await _quotaRepository.GetAsync(tenantId, obsoleteDirectoryPath, CancellationToken.None));

            Assert.Equal(1, await tenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await tenantManager.GetEffectiveLimitAsync(tenantId, CancellationToken.None));
            Assert.False(await tenantManager.CanAddFileAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryManager.GetFileCountAsync(tenantId, activeDirectoryPath, CancellationToken.None));
            Assert.Equal(1, await directoryManager.GetLimitAsync(tenantId, activeDirectoryPath, CancellationToken.None));
            Assert.False(await directoryManager.CanAddFileAsync(tenantId, activeDirectoryPath, CancellationToken.None));

            Assert.Equal(0, await directoryManager.GetFileCountAsync(tenantId, obsoleteDirectoryPath, CancellationToken.None));
            Assert.Null(await _quotaRepository.GetAsync(tenantId, obsoleteDirectoryPath, CancellationToken.None));

            Assert.Equal(0, await directoryManager.GetFileCountAsync(tenantId, disabledDirectoryPath, CancellationToken.None));
            Assert.Equal(0, await directoryManager.GetLimitAsync(tenantId, disabledDirectoryPath, CancellationToken.None));
            Assert.True(await directoryManager.CanAddFileAsync(tenantId, disabledDirectoryPath, CancellationToken.None));
            disabledQuota = await _quotaRepository.GetAsync(tenantId, disabledDirectoryPath, CancellationToken.None);
            Assert.NotNull(disabledQuota);
            Assert.Equal((0, 0, false), (disabledQuota!.CurrentCount, disabledQuota.MaxCount, disabledQuota.Enabled));
        }

        [Fact]
        public async Task ExecuteAsync_WaitsForStartupCoordinatorBeforeReadingJournal()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = new Mock<IQueueEventJournal>(MockBehavior.Strict);
            var startupCoordinator = new LocusStartupCoordinator();

            var service = TrackDisposable(new QueueEventProjectionService(
                journal.Object,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                startupCoordinator: startupCoordinator));

            await service.StartAsync(CancellationToken.None);
            try
            {
                await Task.Delay(100);
                journal.Verify(j => j.GetTenantIdsAsync(It.IsAny<CancellationToken>()), Times.Never);

                journal
                    .Setup(j => j.GetTenantIdsAsync(It.IsAny<CancellationToken>()))
                    .ReturnsAsync(Array.Empty<string>());

                startupCoordinator.MarkVolumesReady();
                startupCoordinator.MarkTenantsReady();
                startupCoordinator.MarkDatabaseHealthReady();

                await WaitUntilAsync(() =>
                {
                    try
                    {
                        journal.Verify(j => j.GetTenantIdsAsync(It.IsAny<CancellationToken>()), Times.AtLeastOnce);
                        return Task.FromResult(true);
                    }
                    catch (MockException)
                    {
                        return Task.FromResult(false);
                    }
                }, TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public async Task ExecuteAsync_RebuildsAcceptedEventIntoMetadataAndQuota()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-001";
            const string fileKey = "file-001";
            const string directoryPath = "/incoming";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "file-001.dcm");
            var fileBytes = new byte[] { 1, 2, 3, 4 };

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, fileBytes);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = fileBytes.Length,
                Status = FileProcessingStatus.Pending,
                RetryCount = 0,
                OriginalFileName = "scan.dcm",
                FileExtension = ".dcm",
                ImportOperationId = "watcher-operation-replay"
            }, CancellationToken.None);

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object));

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(async () =>
                {
                    var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
                    var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
                    return metadata != null && _fileSystem.File.Exists(cursorPath);
                }, TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var rebuilt = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            var tenantCount = await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None);
            var directoryCount = await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");

            Assert.NotNull(rebuilt);
            Assert.Equal(fileKey, rebuilt!.FileKey);
            Assert.Equal(physicalPath, rebuilt.PhysicalPath);
            Assert.Equal(".dcm", rebuilt.FileExtension);
            Assert.Equal("watcher-operation-replay", rebuilt.Metadata!["locus.import_operation_id"]);
            Assert.Equal(1, tenantCount);
            Assert.Equal(1, directoryCount);
            Assert.True(_fileSystem.File.Exists(cursorPath));
        }

        [Fact]
        public async Task ExecuteAsync_RotatesTenantsAcrossCycles_WhenTenantBatchLimitIsLowerThanTenantCount()
        {
            var journal = new TrackingQueueEventJournal(
                new[] { "tenant-001", "tenant-002", "tenant-003", "tenant-004", "tenant-005" });
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 2,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(1),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(1),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object));

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () => Task.FromResult(journal.ReadTenantIds.Contains("tenant-005")),
                    TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            Assert.Contains("tenant-001", journal.ReadTenantIds);
            Assert.Contains("tenant-002", journal.ReadTenantIds);
            Assert.Contains("tenant-003", journal.ReadTenantIds);
            Assert.Contains("tenant-004", journal.ReadTenantIds);
            Assert.Contains("tenant-005", journal.ReadTenantIds);
        }

        [Fact]
        public async Task ReplayTenantAsync_AcceptedEventOnExistingPendingProjection_SettlesQuotaAndMarksMetadata()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-existing-accepted";
            const string fileKey = "file-existing-accepted";
            const string directoryPath = "/logical/incoming";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "file-existing-accepted.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3 });

            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                TenantId = tenantId,
                FileKey = fileKey,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                Status = FileProcessingStatus.Pending,
                Metadata = new Dictionary<string, string>
                {
                    ["queue.accepted_projection_applied"] = bool.FalseString
                }
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);

            await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);

            Assert.NotNull(rebuilt);
            Assert.True(rebuilt!.Metadata!.TryGetValue("queue.accepted_projection_applied", out var acceptedApplied));
            Assert.Equal(bool.TrueString, acceptedApplied);
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
        }

        [Theory]
        [InlineData("same")]
        [InlineData("foreign")]
        [InlineData("ownerless")]
        [InlineData("absent")]
        public async Task ReplayTenantAsync_AcceptedProjection_ConsumesReservationOnlyForOwnedPendingMetadata(string ownership)
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-accepted-ownership";
            const string fileKey = "file-accepted-ownership";
            const string directoryPath = "/incoming";
            var accepted = CreateAcceptedEvent(tenantId, fileKey);
            await journal.AppendAsync(accepted, CancellationToken.None);

            // Two live reservations belong to other in-flight writes in this process.
            await tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);

            if (!string.Equals(ownership, "absent", StringComparison.Ordinal))
            {
                var pending = new FileMetadata
                {
                    TenantId = tenantId,
                    FileKey = fileKey,
                    VolumeId = accepted.VolumeId!,
                    PhysicalPath = accepted.PhysicalPath!,
                    DirectoryPath = directoryPath,
                    FileSize = accepted.FileSize ?? 4,
                    CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                    Status = FileProcessingStatus.Pending
                };
                var owner = ownership switch
                {
                    "same" => tenantQuotaManager.ReservationOwner,
                    "foreign" => Guid.NewGuid().ToString("N"),
                    _ => null
                };
                QueueProjectionMetadataState.MarkAcceptedProjectionPending(pending, owner);
                await _metadataRepository.AddOrUpdateAsync(pending, CancellationToken.None);
            }

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);

            await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            var expectedTotal = string.Equals(ownership, "same", StringComparison.Ordinal) ? 2 : 3;
            Assert.Equal(expectedTotal, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(expectedTotal, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);
            var projected = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);
            Assert.NotNull(projected);
            Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionApplied(projected!));
        }

        [Fact]
        public async Task ReplayTenantAsync_AcceptedProjectionWhileWriteInFlight_DefersUntilOwnerEnqueueCompletes()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-accepted-inflight";
            const string fileKey = "file-accepted-inflight";
            const string directoryPath = "/incoming";
            var accepted = CreateAcceptedEvent(tenantId, fileKey);
            await journal.AppendAsync(accepted, CancellationToken.None);

            await tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            await tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var beforeTenantCount = await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None);
            var beforeDirectoryCount = await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            var beforePersistedTenant = (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))?.CurrentCount ?? 0;
            var beforePersistedDirectory = (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))?.CurrentCount ?? 0;
            tenantQuotaManager.BeginAcceptedProjectionInFlight(tenantId, fileKey);
            try
            {
                var deferredState = await service.ReplayTenantAsync(tenantId, CancellationToken.None);

                Assert.Equal(0, deferredState.CursorOffset);
                Assert.True(deferredState.LagBytes > 0);
                Assert.Null(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
                Assert.Equal(beforeTenantCount, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
                Assert.Equal(beforeDirectoryCount, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
                Assert.Equal(beforePersistedTenant, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))?.CurrentCount ?? 0);
                Assert.Equal(beforePersistedDirectory, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))?.CurrentCount ?? 0);
                Assert.False(_fileSystem.File.Exists(
                    Path.Combine(_queueDirectory, tenantId, "projection.deadletter.jsonl")));

                // The originating write completes its owner-tagged pending metadata enqueue
                // before releasing the in-flight guard.
                var pending = new FileMetadata
                {
                    TenantId = tenantId,
                    FileKey = fileKey,
                    VolumeId = accepted.VolumeId!,
                    PhysicalPath = accepted.PhysicalPath!,
                    DirectoryPath = directoryPath,
                    FileSize = accepted.FileSize ?? 4,
                    CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                    Status = FileProcessingStatus.Pending
                };
                QueueProjectionMetadataState.MarkAcceptedProjectionPending(
                    pending,
                    tenantQuotaManager.ReservationOwner);
                await _metadataRepository.AddOrUpdateAsync(pending, CancellationToken.None);
            }
            finally
            {
                tenantQuotaManager.EndAcceptedProjectionInFlight(tenantId, fileKey);
            }

            Assert.False(tenantQuotaManager.IsAcceptedProjectionInFlight(tenantId, fileKey));

            await service.ReplayTenantAsync(tenantId, CancellationToken.None);
            await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(2, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(2, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);
            var projected = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);
            Assert.NotNull(projected);
            Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionApplied(projected!));
        }

        [Fact]
        public async Task RebuildTenantAsync_AcceptedProjectionWhileWriteInFlight_DefersWithoutChangingQuota()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-rebuild-inflight";
            const string fileKey = "file-rebuild-inflight";
            const string directoryPath = "/incoming";
            var accepted = CreateAcceptedEvent(tenantId, fileKey);
            await journal.AppendAsync(accepted, CancellationToken.None);

            await tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var beforeState = await service.GetTenantStateAsync(tenantId, CancellationToken.None);
            var beforeTenantCount = await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None);
            var beforeDirectoryCount = await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            var beforePersistedTenant = (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))?.CurrentCount ?? 0;
            var beforePersistedDirectory = (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))?.CurrentCount ?? 0;
            tenantQuotaManager.BeginAcceptedProjectionInFlight(tenantId, fileKey);
            try
            {
                var deferredError = await Assert.ThrowsAnyAsync<IOException>(
                    () => service.RebuildTenantAsync(tenantId, CancellationToken.None));

                Assert.Contains("in flight", deferredError.Message, StringComparison.Ordinal);
                var afterState = await service.GetTenantStateAsync(tenantId, CancellationToken.None);
                Assert.Equal(beforeState.CursorOffset, afterState.CursorOffset);
                Assert.Equal(beforeState.LagBytes, afterState.LagBytes);
                Assert.Null(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
                Assert.Equal(beforeTenantCount, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
                Assert.Equal(beforeDirectoryCount, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
                Assert.Equal(beforePersistedTenant, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))?.CurrentCount ?? 0);
                Assert.Equal(beforePersistedDirectory, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))?.CurrentCount ?? 0);
                Assert.False(_fileSystem.File.Exists(
                    Path.Combine(_queueDirectory, tenantId, "projection.deadletter.jsonl")));
            }
            finally
            {
                tenantQuotaManager.EndAcceptedProjectionInFlight(tenantId, fileKey);
            }
        }

        [Theory]
        [InlineData("tenant")]
        [InlineData("directory")]
        public async Task ReplayTenantAsync_WhenAcceptedQuotaApplyFails_RollsBackOnlyAppliedSteps(string failingStep)
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-quota-apply-failure";
            const string fileKey = "file-quota-apply-failure";
            const string directoryPath = "/incoming";
            var accepted = CreateAcceptedEvent(tenantId, fileKey);
            await journal.AppendAsync(accepted, CancellationToken.None);

            var pending = new FileMetadata
            {
                TenantId = tenantId,
                FileKey = fileKey,
                VolumeId = accepted.VolumeId!,
                PhysicalPath = accepted.PhysicalPath!,
                DirectoryPath = directoryPath,
                FileSize = accepted.FileSize ?? 4,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                Status = FileProcessingStatus.Pending
            };
            QueueProjectionMetadataState.MarkAcceptedProjectionPending(pending);
            await _metadataRepository.AddOrUpdateAsync(pending, CancellationToken.None);

            await _quotaRepository.SetCurrentCountAsync(tenantId, tenantId, 0, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, directoryPath, 2, CancellationToken.None);
            var quotaDatabasePath = Path.Combine(_quotaDirectory, tenantId, "quotas.db");
            Assert.True(_fileSystem.File.Exists(quotaDatabasePath));
            var failingPath = string.Equals(failingStep, "tenant", StringComparison.Ordinal) ? tenantId : directoryPath;
            await SetPathScopedQuotaWriteFailureTriggerAsync(quotaDatabasePath, failingPath, enabled: true, CancellationToken.None);

            try
            {
                var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);

                var quotaError = await Assert.ThrowsAsync<SqliteException>(
                    () => service.ReplayTenantAsync(tenantId, CancellationToken.None));

                Assert.Equal(19, quotaError.SqliteErrorCode);
                Assert.Equal(0, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
                Assert.Equal(2, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
                Assert.Equal(0, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
                Assert.Equal(2, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);
                var metadata = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);
                Assert.NotNull(metadata);
                Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionPending(metadata!));
            }
            finally
            {
                await SetPathScopedQuotaWriteFailureTriggerAsync(quotaDatabasePath, failingPath, enabled: false, CancellationToken.None);
            }
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task RebuildTenantAsync_PendingAcceptedProjection_ReconcilesReservationOwner(bool sameOwner)
        {
            const string tenantId = "tenant-rebuild-pending-owner";
            const string fileKey = "file-rebuild-pending-owner";
            const string directoryPath = "/incoming";
            var tenantManager = CreateTenantQuotaManager();
            var directoryManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            var accepted = CreateAcceptedEvent(tenantId, fileKey);
            await journal.AppendAsync(accepted, CancellationToken.None);

            await tenantManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await tenantManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await directoryManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            await directoryManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);

            var pending = new FileMetadata
            {
                TenantId = tenantId,
                FileKey = fileKey,
                VolumeId = accepted.VolumeId!,
                PhysicalPath = accepted.PhysicalPath!,
                DirectoryPath = directoryPath,
                FileSize = accepted.FileSize ?? 4,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                Status = FileProcessingStatus.Pending
            };
            var owner = sameOwner ? tenantManager.ReservationOwner : Guid.NewGuid().ToString("N");
            QueueProjectionMetadataState.MarkAcceptedProjectionPending(pending, owner);
            await _metadataRepository.AddOrUpdateAsync(pending, CancellationToken.None);

            Assert.Equal(2, await tenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(2, await directoryManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));

            var service = CreateProjectionService(journal, tenantManager, directoryManager);
            var snapshotPath = Path.Combine(_queueDirectory, tenantId, "projection.snapshot.json");
            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(snapshotPath)!);
            _fileSystem.File.WriteAllText(snapshotPath, "{malformed");

            await Assert.ThrowsAsync<InvalidDataException>(
                () => service.RebuildTenantAsync(tenantId, CancellationToken.None));

            Assert.Equal(2, await tenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(2, await directoryManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            var rejected = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);
            Assert.NotNull(rejected);
            Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionPending(rejected!));
            Assert.Equal(owner, rejected!.Metadata![QueueProjectionMetadataState.ReservationOwnerKey]);

            _fileSystem.File.Delete(snapshotPath);
            await service.RebuildTenantAsync(tenantId, CancellationToken.None);
            await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            var expectedManagerCount = sameOwner ? 2 : 3;
            Assert.Equal(expectedManagerCount, await tenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(expectedManagerCount, await directoryManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);

            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);
            Assert.NotNull(rebuilt);
            Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionApplied(rebuilt!));
            Assert.False(rebuilt!.Metadata!.ContainsKey(QueueProjectionMetadataState.ReservationOwnerKey));
        }

        [Fact]
        public async Task RebuildTenantAsync_CursorPersistenceFailure_ReplayRecoversPendingCompletion()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-crash-recovery";
            const string fileKey = "file-projection-crash-recovery";
            const string directoryPath = "/incoming";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);

            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            var cursorTempPath = cursorPath + ".tmp";
            _fileSystem.Directory.CreateDirectory(cursorTempPath);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var cursorError = await Assert.ThrowsAnyAsync<Exception>(
                () => service.RebuildTenantAsync(tenantId, CancellationToken.None));
            Assert.True(
                cursorError is UnauthorizedAccessException or IOException,
                $"Expected UnauthorizedAccessException or IOException, but got: {cursorError}");

            var metadata = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);
            Assert.NotNull(metadata);
            Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionApplied(metadata!));
            var completion = _metadataRepository.ReadProjectionCompletion(tenantId);
            Assert.NotNull(completion);
            var pendingCompletion = completion!.Value;
            Assert.False(string.IsNullOrWhiteSpace(pendingCompletion.Id));
            Assert.False(string.IsNullOrWhiteSpace(pendingCompletion.Payload));
            Assert.False(_fileSystem.File.Exists(cursorPath));
            Assert.Equal(new[] { tenantId }, _metadataRepository.EnumeratePendingProjectionTenants(CancellationToken.None).ToArray());

            _fileSystem.Directory.Delete(cursorTempPath);

            var recoveryService = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var tailOffset = await journal.GetTailOffsetAsync(tenantId, CancellationToken.None);
            Assert.True(tailOffset > 0);

            var recoveredState = await recoveryService.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(tailOffset, recoveredState.CursorOffset);
            Assert.Equal(0, recoveredState.LagBytes);
            Assert.True(_fileSystem.File.Exists(cursorPath));
            Assert.Null(_metadataRepository.ReadProjectionCompletion(tenantId));
            Assert.Empty(_metadataRepository.EnumeratePendingProjectionTenants(CancellationToken.None));
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);

            var repeatedState = await recoveryService.ReplayTenantAsync(tenantId, CancellationToken.None);
            Assert.Equal(tailOffset, repeatedState.CursorOffset);
            Assert.Equal(0, repeatedState.LagBytes);
            Assert.Null(_metadataRepository.ReadProjectionCompletion(tenantId));
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
        }

        [Fact]
        public async Task RebuildTenantAsync_QuotaWriteFailure_RetainsPendingCompletionForSameServiceRetry()
        {
            const string tenantId = "tenant-projection-quota-recovery";
            const string fileKey = "file-projection-quota-recovery";
            const string directoryPath = "/incoming";
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            var accepted = CreateAcceptedEvent(tenantId, fileKey);
            await journal.AppendAsync(accepted, CancellationToken.None);

            await tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);

            var pending = new FileMetadata
            {
                TenantId = tenantId,
                FileKey = fileKey,
                VolumeId = accepted.VolumeId!,
                PhysicalPath = accepted.PhysicalPath!,
                DirectoryPath = directoryPath,
                FileSize = accepted.FileSize ?? 4,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                Status = FileProcessingStatus.Pending
            };
            QueueProjectionMetadataState.MarkAcceptedProjectionPending(pending, tenantQuotaManager.ReservationOwner);
            await _metadataRepository.AddOrUpdateAsync(pending, CancellationToken.None);

            var quotaDatabasePath = Path.Combine(_quotaDirectory, tenantId, "quotas.db");
            Assert.True(_fileSystem.File.Exists(quotaDatabasePath));
            await SetQuotaWriteFailureTriggerAsync(quotaDatabasePath, enabled: true, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");

            var quotaError = await Assert.ThrowsAsync<SqliteException>(
                () => service.RebuildTenantAsync(tenantId, CancellationToken.None));
            Assert.Equal(19, quotaError.SqliteErrorCode);

            var committed = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);
            Assert.NotNull(committed);
            Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionApplied(committed!));
            Assert.NotNull(_metadataRepository.ReadProjectionCompletion(tenantId));
            Assert.Contains(tenantId, _metadataRepository.EnumeratePendingProjectionTenants(CancellationToken.None));
            Assert.False(_fileSystem.File.Exists(cursorPath));

            await SetQuotaWriteFailureTriggerAsync(quotaDatabasePath, enabled: false, CancellationToken.None);

            var tailOffset = await journal.GetTailOffsetAsync(tenantId, CancellationToken.None);
            var recoveredState = await service.GetTenantStateAsync(tenantId, CancellationToken.None);

            Assert.Equal(tailOffset, recoveredState.CursorOffset);
            Assert.True(_fileSystem.File.Exists(cursorPath));
            Assert.Null(_metadataRepository.ReadProjectionCompletion(tenantId));
            Assert.Empty(_metadataRepository.EnumeratePendingProjectionTenants(CancellationToken.None));
            Assert.Equal(2, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(2, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);
            var settled = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);
            Assert.NotNull(settled);
            Assert.True(QueueProjectionMetadataState.IsAcceptedProjectionApplied(settled!));
            Assert.False(settled!.Metadata!.ContainsKey(QueueProjectionMetadataState.ReservationOwnerKey));

            await service.ReplayTenantAsync(tenantId, CancellationToken.None);
            Assert.Equal(2, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(2, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
        }

        [Fact]
        public async Task StartupRecovery_AfterForcedCursorFailure_ClearsPendingRowAndRestoresCursorAndCounts()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-startup-recovery";
            const string fileKey = "file-projection-startup-recovery";
            const string directoryPath = "/incoming";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);

            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            var cursorTempPath = cursorPath + ".tmp";
            _fileSystem.Directory.CreateDirectory(cursorTempPath);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var cursorError = await Assert.ThrowsAnyAsync<Exception>(
                () => service.RebuildTenantAsync(tenantId, CancellationToken.None));
            Assert.True(
                cursorError is UnauthorizedAccessException or IOException,
                $"Expected UnauthorizedAccessException or IOException, but got: {cursorError}");

            Assert.NotNull(_metadataRepository.ReadProjectionCompletion(tenantId));
            Assert.Contains(
                tenantId,
                _metadataRepository.EnumeratePendingProjectionTenants(CancellationToken.None));
            Assert.False(_fileSystem.File.Exists(cursorPath));

            _fileSystem.Directory.Delete(cursorTempPath);
            journal.Dispose();
            _metadataRepository.Dispose();
            _quotaRepository.Dispose();

            using var reopenedMetadataRepository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDirectory,
                enableBackgroundPersistence: false);
            using var reopenedQuotaRepository = new DirectoryQuotaRepository(
                _fileSystem,
                new Mock<ILogger<DirectoryQuotaRepository>>().Object,
                _quotaDirectory,
                enableBackgroundFlush: false);
            var reopenedTenantQuotaManager = new TenantQuotaManager(
                reopenedQuotaRepository,
                new Mock<ILogger<TenantQuotaManager>>().Object);
            var reopenedDirectoryQuotaManager = new DirectoryQuotaManager(
                reopenedQuotaRepository,
                new Mock<ILogger<DirectoryQuotaManager>>().Object);
            var reopenedJournal = CreateJournal();
            var recoveryService = TrackDisposable(new QueueEventProjectionService(
                reopenedJournal,
                reopenedMetadataRepository,
                reopenedTenantQuotaManager,
                reopenedDirectoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                quotaMaintenanceStore: new DirectoryQuotaRepositoryProjectionMaintenanceStore(
                    reopenedQuotaRepository)));

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(
                TestContext.Current.CancellationToken);
            timeoutCts.CancelAfter(TimeSpan.FromSeconds(10));
            await recoveryService.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () => Task.FromResult(
                        _fileSystem.File.Exists(cursorPath)
                        && reopenedMetadataRepository.ReadProjectionCompletion(tenantId) == null),
                    TimeSpan.FromSeconds(30)).WaitAsync(timeoutCts.Token);
            }
            finally
            {
                await recoveryService.StopAsync(CancellationToken.None);
            }

            Assert.Null(reopenedMetadataRepository.ReadProjectionCompletion(tenantId));
            Assert.Empty(reopenedMetadataRepository.EnumeratePendingProjectionTenants(CancellationToken.None));
            Assert.True(_fileSystem.File.Exists(cursorPath));
            Assert.Equal(1, await reopenedTenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(
                1,
                await reopenedDirectoryQuotaManager.GetFileCountAsync(
                    tenantId,
                    directoryPath,
                    CancellationToken.None));
            Assert.Equal(
                1,
                (await reopenedQuotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
            Assert.Equal(
                1,
                (await reopenedQuotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenPrepublishFails_DoesNotRetainPendingCompletion()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-prepublish-failure";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, "file-prepublish-failure"), CancellationToken.None);

            var snapshotPath = Path.Combine(_queueDirectory, tenantId, "projection.snapshot.json");
            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(snapshotPath)!);
            _fileSystem.File.WriteAllText(snapshotPath, "{malformed");

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await Assert.ThrowsAsync<InvalidDataException>(() => service.RebuildTenantAsync(tenantId, CancellationToken.None));

            Assert.Null(_metadataRepository.ReadProjectionCompletion(tenantId));
            Assert.Empty(_metadataRepository.EnumeratePendingProjectionTenants(CancellationToken.None));
            Assert.False(_fileSystem.File.Exists(Path.Combine(_queueDirectory, tenantId, "projector.cursor.json")));
        }

        [Fact]
        public async Task ReplayTenantAsync_DoesNotAdvanceCursorWhenPhysicalFileCannotBeVerified()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-deferred-accepted";
            const string fileKey = "file-deferred-accepted";
            const string directoryPath = "/incoming";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "file-deferred-accepted.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3, 4 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Pending,
                OriginalFileName = "deferred.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");

            using (var lease = _fileSystem.File.Open(physicalPath, FileMode.Open, FileAccess.Read, FileShare.None))
            {
                var deferredState = await service.ReplayTenantAsync(tenantId, CancellationToken.None);

                Assert.Null(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
                Assert.Equal(0, deferredState.CursorOffset);
                Assert.True(deferredState.LagBytes > 0);
                Assert.False(_fileSystem.File.Exists(cursorPath));
            }

            var recoveredState = await service.ReplayTenantAsync(tenantId, CancellationToken.None);
            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);

            Assert.NotNull(rebuilt);
            Assert.Equal(fileKey, rebuilt!.FileKey);
            Assert.Equal(0, recoveredState.LagBytes);
            Assert.True(recoveredState.CursorOffset > 0);
            Assert.True(_fileSystem.File.Exists(cursorPath));
        }

        [Fact]
        public async Task ExecuteAsync_ProjectsFailedEventWithRetryDelay()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-002";
            const string fileKey = "file-002";
            const string directoryPath = "/incoming";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "file-002.dcm");
            var retryAt = DateTime.UtcNow.AddMinutes(2);

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 7, 8, 9 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow.AddSeconds(-10),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                OriginalFileName = "scan2.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            var processingStartTime = DateTime.UtcNow.AddSeconds(-5);
            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingStarted,
                OccurredAtUtc = processingStartTime,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTimeUtc = processingStartTime
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingFailed,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                RetryCount = 1,
                AvailableForProcessingAtUtc = retryAt,
                ErrorMessage = "decode failed",
                OriginalFileName = "scan2.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(async () =>
                {
                    var metadata = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
                    return metadata != null && metadata.Status == FileProcessingStatus.Pending && metadata.RetryCount == 1;
                }, TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var rebuilt = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            var tenantCount = await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None);
            var directoryCount = await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None);

            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.Pending, rebuilt!.Status);
            Assert.Equal(1, rebuilt.RetryCount);
            Assert.Equal("decode failed", rebuilt.LastError);
            Assert.Equal(retryAt, rebuilt.AvailableForProcessingAt);
            Assert.Null(rebuilt.ProcessingStartTime);
            Assert.Equal(1, tenantCount);
            Assert.Equal(1, directoryCount);
        }

        [Fact]
        public async Task ExecuteAsync_ProjectsCompletedEventIntoCompletedState()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-003";
            const string fileKey = "file-003";
            const string directoryPath = "/done";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "done", "file-003.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3, 4, 5 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow.AddSeconds(-20),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 5,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            var processingStartTime = DateTime.UtcNow.AddSeconds(-10);
            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingStarted,
                OccurredAtUtc = processingStartTime,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 5,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTimeUtc = processingStartTime
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingCompleted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 5,
                Status = FileProcessingStatus.Completed,
                ProcessingStartTimeUtc = processingStartTime
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => Task.FromResult(_fileSystem.File.Exists(cursorPath)), TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var rebuilt = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            var tenantCount = await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None);
            var directoryCount = await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None);

            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.Completed, rebuilt!.Status);
            Assert.NotNull(rebuilt.CompletedAt);
            Assert.NotNull(rebuilt.Metadata);
            Assert.True(rebuilt.Metadata!.TryGetValue("queue.released_lease_start_utc", out var releasedLeaseStart));
            Assert.Equal(processingStartTime, DateTime.Parse(releasedLeaseStart!, null, System.Globalization.DateTimeStyles.RoundtripKind));
            Assert.Equal(1, tenantCount);
            Assert.Equal(1, directoryCount);
        }

        [Fact]
        public async Task ExecuteAsync_DeleteRequestedPromotesProjectionToDeleteRequestedState()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-003b";
            const string fileKey = "file-003b";
            const string directoryPath = "/done";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "done", "file-003b.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3, 4, 5 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow.AddSeconds(-20),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 5,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            var processingStartTime = DateTime.UtcNow.AddSeconds(-10);
            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingStarted,
                OccurredAtUtc = processingStartTime,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 5,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTimeUtc = processingStartTime
            }, CancellationToken.None);

            var deleteRequestedAt = DateTime.UtcNow;
            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.DeleteRequested,
                OccurredAtUtc = deleteRequestedAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 5,
                Status = FileProcessingStatus.DeleteRequested
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => Task.FromResult(_fileSystem.File.Exists(cursorPath)), TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var rebuilt = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);

            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.DeleteRequested, rebuilt!.Status);
            Assert.Null(rebuilt.ProcessingStartTime);
            Assert.NotNull(rebuilt.CompletedAt);
            Assert.True(rebuilt.CompletedAt.Value >= processingStartTime);
        }

        [Fact]
        public async Task ReplayTenantAsync_DeleteRequestedAfterCompletedPreservesReleasedLeaseMarker()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-delete-preserve-lease";
            const string fileKey = "file-delete-preserve-lease";
            const string directoryPath = "/done";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "done", "file-delete-preserve-lease.dcm");
            var acceptedAt = DateTime.UtcNow.AddSeconds(-30);
            var processingStartTime = DateTime.UtcNow.AddSeconds(-20);
            var completedAt = DateTime.UtcNow.AddSeconds(-10);
            var deleteRequestedAt = DateTime.UtcNow.AddSeconds(-5);

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3, 4, 5 });

            await journal.AppendBatchAsync(
                new[]
                {
                    new QueueEventRecord
                    {
                        TenantId = tenantId,
                        FileKey = fileKey,
                        EventType = QueueEventType.Accepted,
                        OccurredAtUtc = acceptedAt,
                        VolumeId = "vol-001",
                        PhysicalPath = physicalPath,
                        DirectoryPath = directoryPath,
                        FileSize = 5,
                        Status = FileProcessingStatus.Pending
                    },
                    new QueueEventRecord
                    {
                        TenantId = tenantId,
                        FileKey = fileKey,
                        EventType = QueueEventType.ProcessingStarted,
                        OccurredAtUtc = processingStartTime,
                        VolumeId = "vol-001",
                        PhysicalPath = physicalPath,
                        DirectoryPath = directoryPath,
                        FileSize = 5,
                        Status = FileProcessingStatus.Processing,
                        ProcessingStartTimeUtc = processingStartTime
                    },
                    new QueueEventRecord
                    {
                        TenantId = tenantId,
                        FileKey = fileKey,
                        EventType = QueueEventType.ProcessingCompleted,
                        OccurredAtUtc = completedAt,
                        VolumeId = "vol-001",
                        PhysicalPath = physicalPath,
                        DirectoryPath = directoryPath,
                        FileSize = 5,
                        Status = FileProcessingStatus.Completed,
                        ProcessingStartTimeUtc = processingStartTime
                    },
                    new QueueEventRecord
                    {
                        TenantId = tenantId,
                        FileKey = fileKey,
                        EventType = QueueEventType.DeleteRequested,
                        OccurredAtUtc = deleteRequestedAt,
                        VolumeId = "vol-001",
                        PhysicalPath = physicalPath,
                        DirectoryPath = directoryPath,
                        FileSize = 5,
                        Status = FileProcessingStatus.DeleteRequested
                    }
                },
                CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);

            await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);

            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.DeleteRequested, rebuilt!.Status);
            Assert.NotNull(rebuilt.Metadata);
            Assert.True(rebuilt.Metadata!.TryGetValue("queue.released_lease_start_utc", out var releasedLeaseStart));
            Assert.Equal(
                processingStartTime,
                DateTime.Parse(releasedLeaseStart!, null, System.Globalization.DateTimeStyles.RoundtripKind));
        }

        [Fact]
        public async Task ExecuteAsync_ReplaysEndToEndLifecycleToFinalDeleteSucceededState()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-004";
            const string fileKey = "file-004";
            const string directoryPath = "/dicom";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "dicom", "file-004.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 9, 8, 7, 6 });

            var acceptedAt = DateTime.UtcNow.AddSeconds(-30);
            var firstProcessingStart = DateTime.UtcNow.AddSeconds(-20);
            var retryAt = DateTime.UtcNow.AddSeconds(-5);
            var secondProcessingStart = DateTime.UtcNow.AddSeconds(-2);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = acceptedAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Pending,
                OriginalFileName = "study.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingStarted,
                OccurredAtUtc = firstProcessingStart,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTimeUtc = firstProcessingStart
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingFailed,
                OccurredAtUtc = DateTime.UtcNow.AddSeconds(-10),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Pending,
                RetryCount = 1,
                AvailableForProcessingAtUtc = retryAt,
                ErrorMessage = "temporary failure",
                OriginalFileName = "study.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingStarted,
                OccurredAtUtc = secondProcessingStart,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTimeUtc = secondProcessingStart
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingCompleted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Completed,
                ProcessingStartTimeUtc = secondProcessingStart,
                OriginalFileName = "study.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            _fileSystem.File.Delete(physicalPath);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.DeleteRequested,
                OccurredAtUtc = DateTime.UtcNow.AddMilliseconds(500),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.DeleteRequested,
                OriginalFileName = "study.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.DeleteSucceeded,
                OccurredAtUtc = DateTime.UtcNow.AddSeconds(1),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.DeleteSucceeded,
                OriginalFileName = "study.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => Task.FromResult(_fileSystem.File.Exists(cursorPath)), TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var rebuilt = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            var tenantCount = await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None);
            var directoryCount = await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None);

            Assert.Null(rebuilt);
            Assert.Equal(0, tenantCount);
            Assert.Equal(0, directoryCount);
        }

        [Fact]
        public async Task ReplayTenantAsync_DeleteSucceededTreatsConcurrentMetadataRemovalAsProjected()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);

            const string tenantId = "tenant-delete-concurrent-remove";
            const string fileKey = "file-delete-concurrent-remove";
            const string directoryPath = "/dicom";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "dicom", "file.dcm");
            var completedAt = DateTime.UtcNow.AddMinutes(-2);
            var deleteSucceededAt = DateTime.UtcNow.AddMinutes(-1);
            var existing = new FileMetadata
            {
                TenantId = tenantId,
                FileKey = fileKey,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                CreatedAt = completedAt.AddMinutes(-3),
                Status = FileProcessingStatus.DeleteSucceeded,
                CompletedAt = completedAt,
                DeleteSucceededAt = deleteSucceededAt,
                OriginalFileName = "study.dcm",
                FileExtension = ".dcm"
            };

            await tenantQuotaManager.ApplyAcceptedProjectionAsync(tenantId, CancellationToken.None);
            await directoryQuotaManager.ApplyAcceptedProjectionAsync(tenantId, directoryPath, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.DeleteSucceeded,
                OccurredAtUtc = deleteSucceededAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.DeleteSucceeded,
                OriginalFileName = "study.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            projectionStore
                .SetupSequence(store => store.GetProjectedFileAsync(tenantId, fileKey, It.IsAny<CancellationToken>()))
                .ReturnsAsync(existing)
                .ReturnsAsync((FileMetadata?)null);
            projectionStore
                .Setup(store => store.RemoveProjectedFileAsync(tenantId, fileKey, It.IsAny<CancellationToken>()))
                .ReturnsAsync(false);
            projectionStore
                .Setup(store => store.GetProjectedFilesAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(Array.Empty<FileMetadata>());

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                metadataRepository: null,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                projectionStore: projectionStore.Object,
                quotaMaintenanceStore: CreateQuotaMaintenanceStore()));

            var state = await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(0, state.LagBytes);
            Assert.Equal(0, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(0, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            projectionStore.Verify(
                store => store.RemoveProjectedFileAsync(tenantId, fileKey, It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task ReplayTenantAsync_DeadLetteredEventAppliesQuotaDecrementAndKeepsMetadata()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-deadletter-001";
            const string fileKey = "file-deadletter-001";
            const string directoryPath = "/failed";
            var deadLetterPath = Path.Combine(
                _volumeDirectory,
                ".deadletter",
                tenantId,
                DateTime.UtcNow.ToString("yyyyMMdd"),
                "fi",
                "le",
                "file-deadletter-001.dcm");
            var deadLetteredAt = DateTime.UtcNow;

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(deadLetterPath)!);
            _fileSystem.File.WriteAllBytes(deadLetterPath, new byte[] { 4, 5, 6 });

            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                TenantId = tenantId,
                FileKey = fileKey,
                VolumeId = "vol-001",
                PhysicalPath = deadLetterPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                CreatedAt = DateTime.UtcNow.AddMinutes(-5),
                Status = FileProcessingStatus.DeadLettered,
                RetryCount = 3,
                LastError = "final processing failure",
                LastFailedAt = DateTime.UtcNow.AddMinutes(-2),
                DeadLetteredAt = deadLetteredAt.AddSeconds(-1),
                Metadata = new Dictionary<string, string>
                {
                    ["queue.accepted_projection_applied"] = bool.TrueString,
                    ["queue.dead_letter_projection_applied"] = bool.FalseString
                }
            }, CancellationToken.None);

            await tenantQuotaManager.ApplyAcceptedProjectionAsync(tenantId, CancellationToken.None);
            await directoryQuotaManager.ApplyAcceptedProjectionAsync(tenantId, directoryPath, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.DeadLettered,
                OccurredAtUtc = deadLetteredAt,
                VolumeId = "vol-001",
                PhysicalPath = deadLetterPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.DeadLettered,
                RetryCount = 3,
                ErrorMessage = "final processing failure",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);

            await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);

            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.DeadLettered, rebuilt!.Status);
            Assert.Equal(deadLetterPath, rebuilt.PhysicalPath);
            Assert.Equal(deadLetteredAt, rebuilt.DeadLetteredAt);
            Assert.True(rebuilt.Metadata!.TryGetValue("queue.dead_letter_projection_applied", out var deadLetterApplied));
            Assert.Equal(bool.TrueString, deadLetterApplied);
            Assert.Equal(0, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(0, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
        }

        [Fact]
        public async Task ExecuteAsync_IgnoresStaleStartedReplayAfterFailure()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-005";
            const string fileKey = "file-005";
            const string directoryPath = "/dicom";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "dicom", "file-005.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 1, 1 });

            var startedAt = DateTime.UtcNow.AddSeconds(-20);
            var failedAt = DateTime.UtcNow.AddSeconds(-10);
            var retryAt = DateTime.UtcNow.AddMinutes(1);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow.AddSeconds(-30),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingStarted,
                OccurredAtUtc = startedAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTimeUtc = startedAt
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingFailed,
                OccurredAtUtc = failedAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                RetryCount = 1,
                AvailableForProcessingAtUtc = retryAt,
                ErrorMessage = "temporary failure"
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingStarted,
                OccurredAtUtc = startedAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTimeUtc = startedAt
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => Task.FromResult(_fileSystem.File.Exists(cursorPath)), TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var rebuilt = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);

            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.Pending, rebuilt!.Status);
            Assert.Equal(1, rebuilt.RetryCount);
            Assert.Equal(failedAt, rebuilt.LastFailedAt);
            Assert.Null(rebuilt.ProcessingStartTime);
        }

        [Fact]
        public async Task ExecuteAsync_IgnoresStaleFailedReplayAfterNewerStarted()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-006";
            const string fileKey = "file-006";
            const string directoryPath = "/dicom";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "dicom", "file-006.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 2, 2, 2 });

            var firstStartedAt = DateTime.UtcNow.AddSeconds(-20);
            var failureAt = DateTime.UtcNow.AddSeconds(-15);
            var secondStartedAt = DateTime.UtcNow.AddSeconds(-5);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow.AddSeconds(-30),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingStarted,
                OccurredAtUtc = firstStartedAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTimeUtc = firstStartedAt
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingFailed,
                OccurredAtUtc = failureAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                RetryCount = 1,
                AvailableForProcessingAtUtc = DateTime.UtcNow.AddMinutes(1),
                ErrorMessage = "temporary failure",
                ProcessingStartTimeUtc = firstStartedAt
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingStarted,
                OccurredAtUtc = secondStartedAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTimeUtc = secondStartedAt
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingFailed,
                OccurredAtUtc = failureAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                RetryCount = 1,
                AvailableForProcessingAtUtc = DateTime.UtcNow.AddMinutes(1),
                ErrorMessage = "temporary failure",
                ProcessingStartTimeUtc = firstStartedAt
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => Task.FromResult(_fileSystem.File.Exists(cursorPath)), TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var rebuilt = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);

            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.Processing, rebuilt!.Status);
            Assert.Equal(secondStartedAt, rebuilt.ProcessingStartTime);
        }

        [Fact]
        public async Task ReplayTenantAsync_DrainsLagWithoutStartingHostedLoop()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-007";
            const string fileKey = "file-007";
            const string directoryPath = "/replay";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "replay", "file-007.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 4, 4, 4 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);

            var before = await service.GetTenantStateAsync(tenantId, CancellationToken.None);
            Assert.True(before.LagBytes > 0);

            var after = await service.ReplayTenantAsync(tenantId, CancellationToken.None);
            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);

            Assert.NotNull(rebuilt);
            Assert.Equal(0, after.LagBytes);
            Assert.True(after.JournalSizeBytes >= after.CursorOffset);
        }

        [Fact]
        public async Task RebuildTenantAsync_RemovesStaleProjectionAndReconcilesQuota()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var cleanupService = CreateCleanupService(tenantQuotaManager, directoryQuotaManager);
            var journal = CreateJournal();

            const string tenantId = "tenant-008";
            const string fileKey = "file-008";
            const string directoryPath = "/incoming";
            const string staleFileKey = "stale-008";
            const string staleDirectoryPath = "/stale";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "file-008.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 8, 8, 8 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                TenantId = tenantId,
                FileKey = staleFileKey,
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(_volumeDirectory, tenantId, "stale", "stale-008.dcm"),
                DirectoryPath = staleDirectoryPath,
                FileSize = 1,
                CreatedAt = DateTime.UtcNow,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            await _quotaRepository.SetCurrentCountAsync(tenantId, tenantId, 5, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, directoryPath, 3, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, staleDirectoryPath, 2, CancellationToken.None);

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                cleanupService));

            var state = await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(0, state.LagBytes);
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
            Assert.Null(await _metadataRepository.GetAsync(tenantId, staleFileKey, CancellationToken.None));
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(0, await directoryQuotaManager.GetFileCountAsync(tenantId, staleDirectoryPath, CancellationToken.None));
        }

        [Fact]
        public async Task RebuildTenantAsync_WithoutCleanupService_ReconcilesQuotaViaMaintenanceStore()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-008-maint";
            const string fileKey = "file-008-maint";
            const string directoryPath = "/incoming";
            const string staleDirectoryPath = "/stale";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "file-008-maint.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 8, 8, 9 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                TenantId = tenantId,
                FileKey = "stale-008-maint",
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(_volumeDirectory, tenantId, "stale", "stale-008-maint.dcm"),
                DirectoryPath = staleDirectoryPath,
                FileSize = 1,
                CreatedAt = DateTime.UtcNow,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            await _quotaRepository.SetCurrentCountAsync(tenantId, tenantId, 5, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, directoryPath, 3, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, staleDirectoryPath, 2, CancellationToken.None);

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                storageCleanupService: null,
                projectionStore: null,
                quotaMaintenanceStore: CreateQuotaMaintenanceStore()));

            var state = await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(0, state.LagBytes);
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(0, await directoryQuotaManager.GetFileCountAsync(tenantId, staleDirectoryPath, CancellationToken.None));
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task RebuildTenantAsync_RepeatedWithWarmManagers_PreservesProjectedCountsAndInFlightReservations(bool useMaintenanceHelper)
        {
            const string tenantId = "tenant-rebuild-warm-reservation";
            const string fileKey = "file-rebuild-warm-reservation";
            const string directoryPath = "/incoming";
            var tenantManager = CreateTenantQuotaManager();
            var directoryManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);

            Assert.Null(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
            Assert.Equal(0, await tenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(0, await directoryManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));

            var service = useMaintenanceHelper
                ? CreateProjectionService(journal, tenantManager, directoryManager)
                : TrackDisposable(new QueueEventProjectionService(
                    journal,
                    _metadataRepository,
                    tenantManager,
                    directoryManager,
                    _fileSystem,
                    new QueueEventJournalOptions
                    {
                        QueueDirectory = _queueDirectory,
                        Enabled = true,
                        EnableProjection = true,
                        MaxRecordsPerTenantPerCycle = 16,
                        MaxTenantsPerCycle = 4,
                        BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                        IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                        MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                    },
                    new Mock<ILogger<QueueEventProjectionService>>().Object));

            await service.RebuildTenantAsync(tenantId, CancellationToken.None);
            await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
            var tenantQuota = await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None);
            var directoryQuota = await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None);
            Assert.NotNull(tenantQuota);
            Assert.NotNull(directoryQuota);
            Assert.Equal(1, tenantQuota!.CurrentCount);
            Assert.Equal(1, directoryQuota!.CurrentCount);
            Assert.Equal(1, await tenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(1, await CreateTenantQuotaManager().GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await CreateDirectoryQuotaManager().GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));

            await tenantManager.IncrementFileCountAsync(tenantId, CancellationToken.None);
            await directoryManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            Assert.Equal(2, await tenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(2, await directoryManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));

            await service.RebuildTenantAsync(tenantId, CancellationToken.None);
            await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            tenantQuota = await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None);
            directoryQuota = await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None);
            Assert.Equal(1, tenantQuota!.CurrentCount);
            Assert.Equal(1, directoryQuota!.CurrentCount);
            Assert.Equal(2, await tenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(2, await directoryManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            var freshTenantManager = CreateTenantQuotaManager();
            var freshDirectoryManager = CreateDirectoryQuotaManager();
            Assert.Equal(1, await freshTenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await freshDirectoryManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));

            await tenantManager.DecrementFileCountAsync(tenantId, CancellationToken.None);
            await directoryManager.DecrementFileCountAsync(tenantId, directoryPath, CancellationToken.None);
            Assert.Equal(1, await tenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(1, await freshTenantManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await freshDirectoryManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task RebuildTenantAsync_WithBuiltInQuotaStore_PreservesConfigurationWithoutDatabaseBackup(bool staged)
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-quota-reconcile";
            const string fileKey = "file-quota-reconcile";
            const string activeDirectoryPath = "/active";
            const string inactiveDirectoryPath = "/inactive";
            const string disabledDirectoryPath = "/disabled";
            const string staleDirectoryPath = "/stale";

            static DirectoryQuota CreateQuota(string directoryPath, int maxCount, bool enabled) => new DirectoryQuota
            {
                DirectoryPath = directoryPath,
                MaxCount = maxCount,
                Enabled = enabled,
                CreatedAt = DateTime.UtcNow,
                LastUpdated = DateTime.UtcNow
            };

            await _quotaRepository.UpdateAsync(tenantId, CreateQuota(tenantId, 10, enabled: true), CancellationToken.None);
            await _quotaRepository.UpdateAsync(tenantId, CreateQuota(activeDirectoryPath, 5, enabled: true), CancellationToken.None);
            await _quotaRepository.UpdateAsync(tenantId, CreateQuota(inactiveDirectoryPath, 3, enabled: true), CancellationToken.None);
            await _quotaRepository.UpdateAsync(tenantId, CreateQuota(disabledDirectoryPath, 0, enabled: false), CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, staleDirectoryPath, 2, CancellationToken.None);

            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                TenantId = tenantId,
                FileKey = fileKey,
                VolumeId = "vol-001",
                PhysicalPath = Path.Combine(_volumeDirectory, tenantId, "active", "file-quota-reconcile.dcm"),
                DirectoryPath = activeDirectoryPath,
                FileSize = 3,
                CreatedAt = DateTime.UtcNow,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                projectionStore: staged ? null : new FaultInjectingProjectionStore(
                    new MetadataRepositoryQueueProjectionStore(_metadataRepository),
                    "unused-failure-key"),
                quotaMaintenanceStore: CreateQuotaMaintenanceStore()));

            var snapshotState = await service.SnapshotTenantAsync(tenantId, CancellationToken.None);
            Assert.Equal(1, snapshotState.SnapshotFileCount);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var state = await service.RebuildTenantAsync(tenantId, cts.Token).WaitAsync(cts.Token);

            Assert.Equal(0, state.LagBytes);
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));

            var tenantQuota = await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None);
            Assert.NotNull(tenantQuota);
            Assert.Equal(1, tenantQuota!.CurrentCount);
            Assert.Equal(10, tenantQuota.MaxCount);
            Assert.True(tenantQuota.Enabled);

            var activeQuota = await _quotaRepository.GetAsync(tenantId, activeDirectoryPath, CancellationToken.None);
            Assert.NotNull(activeQuota);
            Assert.Equal(1, activeQuota!.CurrentCount);
            Assert.Equal(5, activeQuota.MaxCount);
            Assert.True(activeQuota.Enabled);

            var inactiveQuota = await _quotaRepository.GetAsync(tenantId, inactiveDirectoryPath, CancellationToken.None);
            Assert.NotNull(inactiveQuota);
            Assert.Equal(0, inactiveQuota!.CurrentCount);
            Assert.Equal(3, inactiveQuota.MaxCount);
            Assert.True(inactiveQuota.Enabled);

            var disabledQuota = await _quotaRepository.GetAsync(tenantId, disabledDirectoryPath, CancellationToken.None);
            Assert.NotNull(disabledQuota);
            Assert.Equal(0, disabledQuota!.CurrentCount);
            Assert.Equal(0, disabledQuota.MaxCount);
            Assert.False(disabledQuota.Enabled);

            Assert.Null(await _quotaRepository.GetAsync(tenantId, staleDirectoryPath, CancellationToken.None));
            Assert.Empty(_fileSystem.Directory.GetFiles(_quotaDirectory, "*.corrupted.*", SearchOption.AllDirectories));
        }

        [Fact]
        public async Task RebuildTenantAsync_WithoutCleanupService_ExcludesDeadLetteredMetadataFromQuotaRebuild()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-deadletter-rebuild";
            const string fileKey = "file-deadletter-rebuild";
            const string directoryPath = "/failed";
            var deadLetterPath = Path.Combine(
                _volumeDirectory,
                ".deadletter",
                tenantId,
                DateTime.UtcNow.ToString("yyyyMMdd"),
                "fi",
                "le",
                "file-deadletter-rebuild.dcm");
            var acceptedAt = DateTime.UtcNow.AddMinutes(-2);
            var deadLetteredAt = acceptedAt.AddMinutes(1);

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(deadLetterPath)!);
            _fileSystem.File.WriteAllBytes(deadLetterPath, new byte[] { 8, 9, 10 });

            await journal.AppendBatchAsync(
                new[]
                {
                    new QueueEventRecord
                    {
                        TenantId = tenantId,
                        FileKey = fileKey,
                        EventType = QueueEventType.Accepted,
                        OccurredAtUtc = acceptedAt,
                        VolumeId = "vol-001",
                        PhysicalPath = deadLetterPath,
                        DirectoryPath = directoryPath,
                        FileSize = 3,
                        Status = FileProcessingStatus.Pending
                    },
                    new QueueEventRecord
                    {
                        TenantId = tenantId,
                        FileKey = fileKey,
                        EventType = QueueEventType.DeadLettered,
                        OccurredAtUtc = deadLetteredAt,
                        VolumeId = "vol-001",
                        PhysicalPath = deadLetterPath,
                        DirectoryPath = directoryPath,
                        FileSize = 3,
                        Status = FileProcessingStatus.DeadLettered,
                        RetryCount = 3
                    }
                },
                CancellationToken.None);

            await _quotaRepository.SetCurrentCountAsync(tenantId, tenantId, 5, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, directoryPath, 5, CancellationToken.None);

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                storageCleanupService: null,
                projectionStore: null,
                quotaMaintenanceStore: CreateQuotaMaintenanceStore()));

            var state = await service.RebuildTenantAsync(tenantId, CancellationToken.None);
            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);

            Assert.Equal(0, state.LagBytes);
            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.DeadLettered, rebuilt!.Status);
            Assert.Equal(0, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(0, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
        }

        [Fact]
        public async Task SnapshotTenantAsync_AllowsRebuildToRestoreProjectionWithoutJournalReplay()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var cleanupService = CreateCleanupService(tenantQuotaManager, directoryQuotaManager);
            var journal = CreateJournal();

            const string tenantId = "tenant-009";
            const string fileKey = "file-009";
            const string directoryPath = "/snapshot";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "snapshot", "file-009.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 9, 9, 9 });

            await _metadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                TenantId = tenantId,
                FileKey = fileKey,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                CreatedAt = DateTime.UtcNow.AddMinutes(-1),
                Status = FileProcessingStatus.Pending,
                OriginalFileName = "snapshot.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                cleanupService));

            var snapshotState = await service.SnapshotTenantAsync(tenantId, CancellationToken.None);

            Assert.True(snapshotState.HasSnapshot);
            Assert.Equal(1, snapshotState.SnapshotFileCount);

            await _metadataRepository.RemoveAsync(tenantId, fileKey, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, tenantId, 0, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, directoryPath, 0, CancellationToken.None);

            var rebuiltState = await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            Assert.True(rebuiltState.HasSnapshot);
            Assert.Equal(0, rebuiltState.LagBytes);

            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);
            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.Pending, rebuilt!.Status);
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
        }

        [Fact]
        public async Task SnapshotTenantAsync_AllowsRebuildToRestorePendingCompletedAndDeleteRequestedWithoutJournalReplay()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var cleanupService = CreateCleanupService(tenantQuotaManager, directoryQuotaManager);
            var journal = CreateJournal();

            const string tenantId = "tenant-mixed-snapshot";
            const string directoryPath = "/snapshot-mixed";
            var createdAt = DateTime.UtcNow.AddMinutes(-10);

            var files = new[]
            {
                new FileMetadata
                {
                    TenantId = tenantId,
                    FileKey = "file-mixed-pending",
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(_volumeDirectory, tenantId, "snapshot-mixed", "pending.dcm"),
                    DirectoryPath = directoryPath,
                    FileSize = 3,
                    CreatedAt = createdAt,
                    Status = FileProcessingStatus.Pending,
                    OriginalFileName = "pending.dcm",
                    FileExtension = ".dcm"
                },
                new FileMetadata
                {
                    TenantId = tenantId,
                    FileKey = "file-mixed-completed",
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(_volumeDirectory, tenantId, "snapshot-mixed", "completed.dcm"),
                    DirectoryPath = directoryPath,
                    FileSize = 3,
                    CreatedAt = createdAt.AddSeconds(1),
                    Status = FileProcessingStatus.Completed,
                    CompletedAt = createdAt.AddSeconds(2),
                    OriginalFileName = "completed.dcm",
                    FileExtension = ".dcm"
                },
                new FileMetadata
                {
                    TenantId = tenantId,
                    FileKey = "file-mixed-delete-requested",
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(_volumeDirectory, tenantId, "snapshot-mixed", "delete-requested.dcm"),
                    DirectoryPath = directoryPath,
                    FileSize = 3,
                    CreatedAt = createdAt.AddSeconds(3),
                    Status = FileProcessingStatus.DeleteRequested,
                    CompletedAt = createdAt.AddSeconds(4),
                    OriginalFileName = "delete-requested.dcm",
                    FileExtension = ".dcm"
                }
            };

            foreach (var file in files)
            {
                _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(file.PhysicalPath)!);
                _fileSystem.File.WriteAllBytes(file.PhysicalPath, new byte[] { 1, 2, 3 });
                await _metadataRepository.AddOrUpdateAsync(file, CancellationToken.None);
            }

            static string FormatStatuses(IEnumerable<FileMetadata> metadata)
            {
                return string.Join(
                    ", ",
                    metadata
                        .OrderBy(item => item.FileKey, StringComparer.Ordinal)
                        .Select(item => $"{item.FileKey}={item.Status}"));
            }

            var before = (await _metadataRepository.GetByTenantAsync(tenantId, CancellationToken.None)).ToList();
            var beforeByKey = before.ToDictionary(item => item.FileKey, StringComparer.Ordinal);
            var allPresentBefore = before.Count == 3
                && files.All(file =>
                    beforeByKey.TryGetValue(file.FileKey, out var actual)
                    && actual.Status == file.Status
                    && _fileSystem.File.Exists(file.PhysicalPath));
            Assert.True(
                allPresentBefore,
                $"Expected all 3 rows and physical files before snapshot; actual count={before.Count}, statuses=[{FormatStatuses(before)}]");

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                cleanupService));

            var snapshotState = await service.SnapshotTenantAsync(tenantId, CancellationToken.None);

            foreach (var file in files)
                await _metadataRepository.RemoveAsync(tenantId, file.FileKey, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, tenantId, 0, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, directoryPath, 0, CancellationToken.None);

            var rebuiltState = await service.RebuildTenantAsync(tenantId, CancellationToken.None);
            var after = (await _metadataRepository.GetByTenantAsync(tenantId, CancellationToken.None)).ToList();
            var afterByKey = after.ToDictionary(item => item.FileKey, StringComparer.Ordinal);
            var allRestored = after.Count == 3
                && files.All(file =>
                    afterByKey.TryGetValue(file.FileKey, out var actual)
                    && actual.Status == file.Status);

            Assert.True(
                allRestored,
                $"Expected all 3 files restored; SnapshotFileCount={snapshotState.SnapshotFileCount}, " +
                $"RebuiltSnapshotFileCount={rebuiltState.SnapshotFileCount}; " +
                $"Before=[{FormatStatuses(before)}]; After=[{FormatStatuses(after)}]");
        }

        [Fact]
        public async Task SnapshotTenantAsync_UsesProjectionStoreAsSnapshotSource()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            var projectionStore = new Mock<IQueueProjectionStore>(MockBehavior.Strict);

            const string tenantId = "tenant-snapshot-projection-store";
            const string fileKey = "file-snapshot-projection-store";
            const string directoryPath = "/projection";
            var createdAt = DateTime.UtcNow.AddMinutes(-2);

            projectionStore
                .Setup(store => store.GetProjectedFilesAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[]
                {
                    new FileMetadata
                    {
                        TenantId = tenantId,
                        FileKey = fileKey,
                        VolumeId = "vol-001",
                        PhysicalPath = Path.Combine(_volumeDirectory, tenantId, "projection", "file.dcm"),
                        DirectoryPath = directoryPath,
                        FileSize = 12,
                        CreatedAt = createdAt,
                        Status = FileProcessingStatus.Pending,
                        OriginalFileName = "file.dcm",
                        FileExtension = ".dcm"
                    }
                });

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                metadataRepository: null,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                projectionStore: projectionStore.Object));

            var state = await service.SnapshotTenantAsync(tenantId, CancellationToken.None);
            var snapshotPath = Path.Combine(_queueDirectory, tenantId, "projection.snapshot.json");

            Assert.True(state.HasSnapshot);
            Assert.Equal(1, state.SnapshotFileCount);
            Assert.True(_fileSystem.File.Exists(snapshotPath));
            projectionStore.Verify(store => store.GetProjectedFilesAsync(tenantId, It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ExecuteAsync_AutomaticallySnapshotsTenantAfterProjectionCatchesUp()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-auto-snapshot";
            const string fileKey = "file-auto-snapshot";
            const string directoryPath = "/auto-snapshot";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "auto-snapshot", "file-auto-snapshot.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3, 4 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Pending,
                OriginalFileName = "auto-snapshot.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    EnableAutomaticSnapshots = true,
                    AutomaticSnapshotInterval = TimeSpan.FromHours(1),
                    MinBytesBeforeAutomaticSnapshot = long.MaxValue,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object));

            var snapshotPath = Path.Combine(_queueDirectory, tenantId, "projection.snapshot.json");
            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => Task.FromResult(_fileSystem.File.Exists(snapshotPath)), TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var state = await service.GetTenantStateAsync(tenantId, CancellationToken.None);
            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);

            Assert.True(state.HasSnapshot);
            Assert.True(state.SnapshotCursorOffset > 0);
            Assert.Equal(1, state.SnapshotFileCount);
            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.Pending, rebuilt!.Status);
        }

        [Fact]
        public async Task ReplayTenantAsync_WithSnapshotAndCompaction_AllowsRebuildFromCompactedJournal()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var cleanupService = CreateCleanupService(tenantQuotaManager, directoryQuotaManager);
            var journal = CreateJournal();

            const string tenantId = "tenant-010";
            const string fileKey = "file-010";
            const string directoryPath = "/compact";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "compact", "file-010.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 0, 1, 0 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    EnableCompaction = true,
                    MinBytesBeforeCompaction = 1,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                cleanupService));

            var replayState = await service.ReplayTenantAsync(tenantId, CancellationToken.None);
            var baseOffset = await journal.GetBaseOffsetAsync(tenantId, CancellationToken.None);

            Assert.True(replayState.HasSnapshot);
            Assert.True(baseOffset > 0);

            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            _fileSystem.File.WriteAllText(cursorPath, "{\"offset\":0}");

            var recoveredState = await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(baseOffset, recoveredState.CursorOffset);
            Assert.Equal(0, recoveredState.LagBytes);

            await _metadataRepository.RemoveAsync(tenantId, fileKey, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, tenantId, 0, CancellationToken.None);
            await _quotaRepository.SetCurrentCountAsync(tenantId, directoryPath, 0, CancellationToken.None);

            var rebuiltState = await service.RebuildTenantAsync(tenantId, CancellationToken.None);
            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);

            Assert.True(rebuiltState.HasSnapshot);
            Assert.Equal(0, rebuiltState.LagBytes);
            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.Pending, rebuilt!.Status);
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
        }

        [Fact]
        public async Task ReplayTenantAsync_WithSnapshotAndCompaction_RestoresDeleteRequested()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var cleanupService = CreateCleanupService(tenantQuotaManager, directoryQuotaManager);
            var journal = CreateJournal();

            const string tenantId = "tenant-010-delete-requested";
            const string fileKey = "file-010-delete-requested";
            const string directoryPath = "/compact-delete-requested";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "compact-delete-requested", "file-010-delete-requested.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 0, 1, 0 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.DeleteRequested,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.DeleteRequested
            }, CancellationToken.None);

            var service = TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    EnableCompaction = true,
                    MinBytesBeforeCompaction = 1,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                cleanupService));

            var replayState = await service.ReplayTenantAsync(tenantId, CancellationToken.None);
            var baseOffset = await journal.GetBaseOffsetAsync(tenantId, CancellationToken.None);
            var beforeRebuild = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);

            Assert.True(baseOffset > 0);
            Assert.NotNull(beforeRebuild);
            Assert.Equal(FileProcessingStatus.DeleteRequested, beforeRebuild!.Status);

            var rebuiltState = await service.RebuildTenantAsync(tenantId, CancellationToken.None);
            var rebuilt = await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);

            Assert.True(
                rebuilt?.Status == FileProcessingStatus.DeleteRequested,
                $"Expected DeleteRequested after rebuild; SnapshotFileCount={rebuiltState.SnapshotFileCount}, " +
                $"CursorOffset={rebuiltState.CursorOffset}, BeforeStatus={beforeRebuild.Status}, " +
                $"AfterStatus={rebuilt?.Status.ToString() ?? "null"}, " +
                $"PhysicalFileExists={_fileSystem.File.Exists(physicalPath)}");
        }

        [Fact]
        public async Task ReplayTenantAsync_ProjectsProcessingTimedOutBackToPendingWithoutFailureSemantics()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-timeout-001";
            const string fileKey = "timeout-file-001";
            const string directoryPath = "/incoming";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "timeout-file-001.dcm");
            var processingStartTime = DateTime.UtcNow.AddMinutes(-10);
            var resetAt = DateTime.UtcNow.AddMinutes(-1);

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow.AddMinutes(-15),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                RetryCount = 0,
                OriginalFileName = "timeout-file-001.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingStarted,
                OccurredAtUtc = processingStartTime,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Processing,
                ProcessingStartTimeUtc = processingStartTime
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingTimedOut,
                OccurredAtUtc = resetAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                ProcessingStartTimeUtc = processingStartTime,
                RetryCount = 0,
                AvailableForProcessingAtUtc = resetAt,
                OriginalFileName = "timeout-file-001.dcm",
                FileExtension = ".dcm"
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            var rebuilt = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.Pending, rebuilt!.Status);
            Assert.Null(rebuilt.ProcessingStartTime);
            Assert.Equal(resetAt, rebuilt.AvailableForProcessingAt);
            Assert.Null(rebuilt.LastFailedAt);
            Assert.Null(rebuilt.LastError);
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
        }

        [Fact]
        public async Task ExecuteAsync_IgnoresStaleProcessingTimedOutWhenFileIsAlreadyPlainPending()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-timeout-stale";
            const string fileKey = "timeout-file-stale";
            const string directoryPath = "/incoming";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "timeout-file-stale.dcm");
            var processingStartTime = DateTime.UtcNow.AddMinutes(-10);
            var resetAt = DateTime.UtcNow.AddMinutes(-1);

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3 });

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow.AddMinutes(-15),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.ProcessingTimedOut,
                OccurredAtUtc = resetAt,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                ProcessingStartTimeUtc = processingStartTime,
                AvailableForProcessingAtUtc = resetAt
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            var rebuilt = await _metadataRepository.GetByFileKeyAsync(fileKey, CancellationToken.None);
            Assert.NotNull(rebuilt);
            Assert.Equal(FileProcessingStatus.Pending, rebuilt!.Status);
            Assert.Null(rebuilt.ProcessingStartTime);
            Assert.Null(rebuilt.AvailableForProcessingAt);
        }

        [Fact]
        public async Task ReplayTenantAsync_WhenSequenceGapDetected_TriggersRecoveryAndReportsGapState()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var initialJournal = CreateJournal(JournalFormat.JsonLines);
            var cleanupService = new Mock<IStorageCleanupService>(MockBehavior.Strict);

            const string tenantId = "tenant-sequence-gap";
            const string directoryPath = "/incoming";
            var createdAt = DateTime.UtcNow;

            for (var i = 1; i <= 4; i++)
            {
                var fileKey = "file-gap-00" + i;
                var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", fileKey + ".dcm");
                _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
                _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { (byte)i, 2, 3, 4 });

                await initialJournal.AppendAsync(new QueueEventRecord
                {
                    TenantId = tenantId,
                    FileKey = fileKey,
                    EventType = QueueEventType.Accepted,
                    OccurredAtUtc = createdAt.AddSeconds(i),
                    VolumeId = "vol-001",
                    PhysicalPath = physicalPath,
                    DirectoryPath = directoryPath,
                    FileSize = 4,
                    Status = FileProcessingStatus.Pending,
                }, CancellationToken.None);
            }

            initialJournal.Dispose();

            var journalPath = Path.Combine(_queueDirectory, tenantId, "queue.log");
            var lines = _fileSystem.File.ReadAllLines(journalPath);
            _fileSystem.File.WriteAllLines(journalPath, new[] { lines[0], lines[2], lines[3] });

            cleanupService
                .Setup(service => service.RecoverOrphanedFilesAsync(
                    It.Is<ITenantContext>(tenant => tenant.TenantId == tenantId),
                    It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var replayJournal = CreateJournal(JournalFormat.JsonLines);
            var service = CreateProjectionService(replayJournal, tenantQuotaManager, directoryQuotaManager, cleanupService.Object);

            QueueProjectionTenantState state;
            using (var metrics = new QueueJournalMetricCapture())
            {
                state = await service.ReplayTenantAsync(tenantId, CancellationToken.None);
                Assert.Equal(1, metrics.GetCount("locus.queue_journal.sequence_gap.detected"));
                Assert.Equal(1, metrics.GetCount("locus.queue_journal.sequence_gap.recovery_attempted"));
                Assert.Equal(0, metrics.GetCount("locus.queue_journal.sequence_gap.recovery_failed"));
            }

            Assert.True(state.GapDetected);
            Assert.Equal(4, state.LastProjectedSequenceNumber);
            Assert.True(state.LastGapDetectedAtUtc.HasValue);
            Assert.Equal(2L, state.GapExpectedSequenceNumber);
            Assert.Equal(3L, state.GapObservedSequenceNumber);
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, "file-gap-001", CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, "file-gap-003", CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, "file-gap-004", CancellationToken.None));
            Assert.Null(await _metadataRepository.GetAsync(tenantId, "file-gap-002", CancellationToken.None));

            cleanupService.Verify(service => service.RecoverOrphanedFilesAsync(
                It.Is<ITenantContext>(tenant => tenant.TenantId == tenantId),
                It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task GetTenantStateAsync_AfterJournalTailRepair_ExposesJournalHealthDiagnostics()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var initialJournal = CreateJournal(JournalFormat.BinaryV1);

            const string tenantId = "tenant-journal-health";

            await initialJournal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = "file-001",
                EventType = QueueEventType.Accepted,
            }, CancellationToken.None);

            await initialJournal.AppendAsync(new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = "file-002",
                EventType = QueueEventType.Accepted,
            }, CancellationToken.None);

            initialJournal.Dispose();

            var journalPath = Path.Combine(_queueDirectory, tenantId, "queue.log");
            using (var stream = _fileSystem.File.Open(journalPath, FileMode.Append, FileAccess.Write, FileShare.Read))
            {
                var corruptTail = new byte[] { 1, 2, 3, 4, 5 };
                stream.Write(corruptTail, 0, corruptTail.Length);
            }

            var repairedJournal = CreateJournal(JournalFormat.BinaryV1);
            await repairedJournal.ReadBatchAsync(tenantId, 0, 10, CancellationToken.None);

            var service = CreateProjectionService(repairedJournal, tenantQuotaManager, directoryQuotaManager);
            var state = await service.GetTenantStateAsync(tenantId, CancellationToken.None);

            Assert.Equal(nameof(JournalFormat.BinaryV1), state.JournalFormat);
            Assert.True(state.JournalCorruptTailDetected);
            Assert.True(state.LastJournalCorruptTailDetectedAtUtc.HasValue);
            Assert.True(state.LastJournalCorruptTailOffset.HasValue);
            Assert.True(state.JournalAutoRepairCount >= 1);
        }

        public void Dispose()
        {
            foreach (var disposable in _trackedDisposables)
            {
                try
                {
                    disposable.Dispose();
                }
                catch
                {
                }
            }

            _metadataRepository.Dispose();
            _quotaRepository.Dispose();
            SqliteConnection.ClearAllPools();

            try
            {
                if (_fileSystem.Directory.Exists(_rootDirectory))
                    _fileSystem.Directory.Delete(_rootDirectory, recursive: true);
            }
            catch
            {
            }
        }

        private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan timeout)
        {
            var stopwatch = Stopwatch.StartNew();
            while (stopwatch.Elapsed < timeout)
            {
                if (await condition().ConfigureAwait(false))
                    return;

                await Task.Delay(25).ConfigureAwait(false);
            }

            throw new TimeoutException("Condition was not satisfied within the expected timeout.");
        }

        [Fact]
        public async Task ExecuteAsync_SingleTenantProjectionFailure_DoesNotStarveOtherTenants()
        {
            var journal = CreateJournal();
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var projectionStore = new FaultInjectingProjectionStore(
                new MetadataRepositoryQueueProjectionStore(_metadataRepository),
                failureFileKey: "poison-file");

            await journal.AppendAsync(CreateAcceptedEvent("tenant-a", "poison-file"), CancellationToken.None);
            await journal.AppendAsync(CreateAcceptedEvent("tenant-b", "healthy-file"), CancellationToken.None);

            var service = CreateProjectionServiceWithStore(
                journal,
                tenantQuotaManager,
                directoryQuotaManager,
                projectionStore,
                maxProjectionAttemptsPerRecord: 1000);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    async () => await _metadataRepository.GetByFileKeyAsync("healthy-file", CancellationToken.None) != null,
                    TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var healthy = await _metadataRepository.GetByFileKeyAsync("healthy-file", CancellationToken.None);
            var poison = await _metadataRepository.GetByFileKeyAsync("poison-file", CancellationToken.None);

            Assert.NotNull(healthy);
            Assert.Null(poison);
        }

        [Fact]
        public async Task ExecuteAsync_PoisonRecord_IsQuarantinedAndProjectionContinues()
        {
            var journal = CreateJournal();
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var projectionStore = new FaultInjectingProjectionStore(
                new MetadataRepositoryQueueProjectionStore(_metadataRepository),
                failureFileKey: "poison-file");

            const string tenantId = "tenant-quarantine";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, "poison-file"), CancellationToken.None);
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, "healthy-file"), CancellationToken.None);

            var service = CreateProjectionServiceWithStore(
                journal,
                tenantQuotaManager,
                directoryQuotaManager,
                projectionStore,
                maxProjectionAttemptsPerRecord: 2);

            var deadLetterPath = Path.Combine(_queueDirectory, tenantId, "projection.deadletter.jsonl");
            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () =>
                    {
                        if (!_fileSystem.File.Exists(deadLetterPath))
                            return Task.FromResult(false);

                        try
                        {
                            return Task.FromResult(
                                _fileSystem.File.ReadAllText(deadLetterPath).Contains("poison-file", StringComparison.Ordinal));
                        }
                        catch (IOException)
                        {
                            // The projector appends the dead-letter entry from its background loop;
                            // a reader polling the file can briefly collide with that writer on Windows.
                            return Task.FromResult(false);
                        }
                    },
                    TimeSpan.FromSeconds(10));

                await WaitUntilAsync(
                    async () => await _metadataRepository.GetByFileKeyAsync("healthy-file", CancellationToken.None) != null,
                    TimeSpan.FromSeconds(10));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var poison = await _metadataRepository.GetByFileKeyAsync("poison-file", CancellationToken.None);
            var healthy = await _metadataRepository.GetByFileKeyAsync("healthy-file", CancellationToken.None);

            Assert.Null(poison);
            Assert.NotNull(healthy);
            Assert.StartsWith("{\"writtenAtUtc\":", _fileSystem.File.ReadAllText(deadLetterPath));
        }

        private QueueEventRecord CreateAcceptedEvent(string tenantId, string fileKey)
        {
            var directoryPath = "/incoming";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", fileKey + ".dcm");
            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3, 4 });

            return new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Pending,
                RetryCount = 0,
                OriginalFileName = fileKey + ".dcm",
                FileExtension = ".dcm"
            };
        }

        private static async Task SetQuotaWriteFailureTriggerAsync(string databasePath, bool enabled, CancellationToken ct)
        {
            var statements = enabled
                ? new[]
                {
                    "CREATE TRIGGER fail_quota_insert BEFORE INSERT ON quotas BEGIN SELECT RAISE(ABORT, 'simulated quota write failure'); END;",
                    "CREATE TRIGGER fail_quota_update BEFORE UPDATE ON quotas BEGIN SELECT RAISE(ABORT, 'simulated quota write failure'); END;"
                }
                : new[]
                {
                    "DROP TRIGGER IF EXISTS fail_quota_insert;",
                    "DROP TRIGGER IF EXISTS fail_quota_update;"
                };

            using var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadWrite;Pooling=False");
            await connection.OpenAsync(ct);
            foreach (var statement in statements)
            {
                using var command = connection.CreateCommand();
                command.CommandText = statement;
                await command.ExecuteNonQueryAsync(ct);
            }
        }

        private static async Task SetPathScopedQuotaWriteFailureTriggerAsync(
            string databasePath,
            string directoryPath,
            bool enabled,
            CancellationToken ct)
        {
            var escapedPath = directoryPath.Replace("'", "''");
            var statements = enabled
                ? new[]
                {
                    $"CREATE TRIGGER fail_path_quota_insert BEFORE INSERT ON quotas WHEN NEW.directory_path = '{escapedPath}' BEGIN SELECT RAISE(ABORT, 'simulated quota write failure'); END;",
                    $"CREATE TRIGGER fail_path_quota_update BEFORE UPDATE ON quotas WHEN NEW.directory_path = '{escapedPath}' BEGIN SELECT RAISE(ABORT, 'simulated quota write failure'); END;"
                }
                : new[]
                {
                    "DROP TRIGGER IF EXISTS fail_path_quota_insert;",
                    "DROP TRIGGER IF EXISTS fail_path_quota_update;"
                };

            using var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadWrite;Pooling=False");
            await connection.OpenAsync(ct);
            foreach (var statement in statements)
            {
                using var command = connection.CreateCommand();
                command.CommandText = statement;
                await command.ExecuteNonQueryAsync(ct);
            }
        }

        private QueueEventProjectionService CreateProjectionServiceWithStore(
            FileQueueEventJournal journal,
            TenantQuotaManager tenantQuotaManager,
            DirectoryQuotaManager directoryQuotaManager,
            IQueueProjectionStore projectionStore,
            int maxProjectionAttemptsPerRecord)
        {
            return TrackDisposable(new QueueEventProjectionService(
                journal,
                metadataRepository: null,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1),
                    MaxProjectionAttemptsPerRecord = maxProjectionAttemptsPerRecord
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                projectionStore: projectionStore));
        }

        private TenantQuotaManager CreateTenantQuotaManager()
        {
            return new TenantQuotaManager(
                _quotaRepository,
                new Mock<ILogger<TenantQuotaManager>>().Object);
        }

        private DirectoryQuotaManager CreateDirectoryQuotaManager()
        {
            return new DirectoryQuotaManager(
                _quotaRepository,
                new Mock<ILogger<DirectoryQuotaManager>>().Object);
        }

        private StorageCleanupService CreateCleanupService(TenantQuotaManager tenantQuotaManager, DirectoryQuotaManager directoryQuotaManager)
        {
            return new StorageCleanupService(
                _metadataRepository,
                _quotaRepository,
                tenantQuotaManager,
                _fileSystem,
                new Mock<ILogger<StorageCleanupService>>().Object,
                _metadataDirectory,
                _quotaDirectory,
                directoryQuotaManager: directoryQuotaManager,
                allowLegacyNonJournalMode: true);
        }

        private IQuotaProjectionMaintenanceStore CreateQuotaMaintenanceStore()
        {
            return new DirectoryQuotaRepositoryProjectionMaintenanceStore(_quotaRepository);
        }

        private FileQueueEventJournal CreateJournal()
        {
            return CreateJournal(JournalFormat.BinaryV1);
        }

        private FileQueueEventJournal CreateJournal(JournalFormat format)
        {
            return TrackDisposable(new FileQueueEventJournal(
                _fileSystem,
                new Mock<ILogger<FileQueueEventJournal>>().Object,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    JournalFormat = format,
                }));
        }

        private QueueEventProjectionService CreateProjectionService(
            TenantQuotaManager tenantQuotaManager,
            DirectoryQuotaManager directoryQuotaManager)
        {
            return CreateProjectionService(CreateJournal(), tenantQuotaManager, directoryQuotaManager);
        }

        private QueueEventProjectionService CreateProjectionService(
            FileQueueEventJournal journal,
            TenantQuotaManager tenantQuotaManager,
            DirectoryQuotaManager directoryQuotaManager,
            IStorageCleanupService? storageCleanupService = null)
        {
            return TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                storageCleanupService,
                quotaMaintenanceStore: CreateQuotaMaintenanceStore()));
        }

        private QueueEventProjectionService CreateProjectionService(
            IQueueEventJournal journal,
            TenantQuotaManager tenantQuotaManager,
            DirectoryQuotaManager directoryQuotaManager)
        {
            return TrackDisposable(new QueueEventProjectionService(
                journal,
                _metadataRepository,
                tenantQuotaManager,
                directoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                quotaMaintenanceStore: CreateQuotaMaintenanceStore()));
        }

        private T TrackDisposable<T>(T disposable)
            where T : IDisposable
        {
            _trackedDisposables.Add(disposable);
            return disposable;
        }

        private sealed class FaultInjectingProjectionStore : IQueueProjectionStore
        {
            private readonly IQueueProjectionStore _inner;
            private readonly string _failureFileKey;

            public FaultInjectingProjectionStore(IQueueProjectionStore inner, string failureFileKey)
            {
                _inner = inner;
                _failureFileKey = failureFileKey;
            }

            public Task<IReadOnlyList<string>> GetProjectedTenantIdsAsync(CancellationToken ct = default)
                => _inner.GetProjectedTenantIdsAsync(ct);

            public Task<FileMetadata?> LeaseNextPendingFileAsync(string tenantId, CancellationToken ct = default)
                => _inner.LeaseNextPendingFileAsync(tenantId, ct);

            public Task<IReadOnlyList<FileMetadata>> LeaseNextPendingBatchAsync(string tenantId, int batchSize, CancellationToken ct = default)
                => _inner.LeaseNextPendingBatchAsync(tenantId, batchSize, ct);

            public Task<FileMetadata?> GetProjectedFileAsync(string tenantId, string fileKey, CancellationToken ct = default)
                => _inner.GetProjectedFileAsync(tenantId, fileKey, ct);

            public Task<FileMetadata?> TryUpdateProjectedProcessingFileAsync(
                string tenantId,
                string fileKey,
                DateTime expectedProcessingStartTimeUtc,
                Func<FileMetadata, FileMetadata> updateFactory,
                CancellationToken ct = default)
                => _inner.TryUpdateProjectedProcessingFileAsync(tenantId, fileKey, expectedProcessingStartTimeUtc, updateFactory, ct);

            public Task<FileMetadata?> TryMarkProjectedPendingFileAsProcessingAsync(
                string tenantId,
                string fileKey,
                DateTime processingStartTimeUtc,
                CancellationToken ct = default)
                => _inner.TryMarkProjectedPendingFileAsProcessingAsync(tenantId, fileKey, processingStartTimeUtc, ct);

            public Task<FileMetadata?> TryResetProjectedFileToPendingAsync(string tenantId, string fileKey, CancellationToken ct = default)
                => _inner.TryResetProjectedFileToPendingAsync(tenantId, fileKey, ct);

            public Task UpsertProjectedFileAsync(FileMetadata metadata, CancellationToken ct = default)
            {
                if (string.Equals(metadata.FileKey, _failureFileKey, StringComparison.Ordinal))
                    throw new InvalidOperationException($"Injected projection failure for file '{metadata.FileKey}'.");

                return _inner.UpsertProjectedFileAsync(metadata, ct);
            }

            public Task<bool> RemoveProjectedFileAsync(string tenantId, string fileKey, CancellationToken ct = default)
                => _inner.RemoveProjectedFileAsync(tenantId, fileKey, ct);

            public Task<IReadOnlyList<FileMetadata>> GetProjectedFilesAsync(string tenantId, CancellationToken ct = default)
                => _inner.GetProjectedFilesAsync(tenantId, ct);

            public Task<IReadOnlyList<FileMetadata>> GetProjectedFilesAsync(string tenantId, int skip, int take, CancellationToken ct = default)
                => _inner.GetProjectedFilesAsync(tenantId, skip, take, ct);
        }

        [Fact]
        public async Task ReplayTenantAsync_BatchFailure_RollsBackQuotaAppliedByEarlierRecords()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();

            const string tenantId = "tenant-quota-rollback";
            const string fileKey = "file-quota-rollback";
            const string directoryPath = "/incoming";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "quota-rollback.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3 });

            var validRecord = new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                OriginalFileName = "quota-rollback.dcm",
                FileExtension = ".dcm"
            };
            var poisonRecord = new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = string.Empty,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                OriginalFileName = "poison.dcm",
                FileExtension = ".dcm"
            };

            var journal = new ScriptedQueueEventJournal(new[] { validRecord, poisonRecord });
            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);

            // MaxProjectionAttemptsPerRecord defaults to 5, so attempts 1..4 retry the batch.
            for (var attempt = 0; attempt < 4; attempt++)
            {
                await Assert.ThrowsAnyAsync<Exception>(() => service.ReplayTenantAsync(tenantId, CancellationToken.None));
            }

            Assert.Equal(0, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(0, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Null(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
            Assert.Equal(0L, journal.LastReadOffset);

            // The next attempt quarantines the poison record and keeps the valid projection.
            await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
            Assert.True(_fileSystem.File.Exists(
                Path.Combine(_queueDirectory, tenantId, "projection.deadletter.jsonl")));
        }

        [Fact]
        public async Task ReplayTenantAsync_DeferredRecord_RollsBackQuotaAppliedByEarlierRecords()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();

            const string tenantId = "tenant-quota-deferred";
            const string directoryPath = "/incoming";
            var firstPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "first.dcm");
            var deferredPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "deferred.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(firstPath)!);
            _fileSystem.File.WriteAllBytes(firstPath, new byte[] { 1, 2, 3 });
            _fileSystem.File.WriteAllBytes(deferredPath, new byte[] { 4, 5, 6 });

            await journal.AppendBatchAsync(new[]
            {
                new QueueEventRecord
                {
                    TenantId = tenantId,
                    FileKey = "file-first",
                    EventType = QueueEventType.Accepted,
                    OccurredAtUtc = DateTime.UtcNow,
                    VolumeId = "vol-001",
                    PhysicalPath = firstPath,
                    DirectoryPath = directoryPath,
                    FileSize = 3,
                    Status = FileProcessingStatus.Pending
                },
                new QueueEventRecord
                {
                    TenantId = tenantId,
                    FileKey = "file-deferred",
                    EventType = QueueEventType.Accepted,
                    OccurredAtUtc = DateTime.UtcNow,
                    VolumeId = "vol-001",
                    PhysicalPath = deferredPath,
                    DirectoryPath = directoryPath,
                    FileSize = 3,
                    Status = FileProcessingStatus.Pending
                }
            }, CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);

            using (var lease = _fileSystem.File.Open(deferredPath, FileMode.Open, FileAccess.Read, FileShare.None))
            {
                await service.ReplayTenantAsync(tenantId, CancellationToken.None);

                // The first record was projected before the deferral; its quota delta must be undone.
                Assert.Equal(0, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
                Assert.Equal(0, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
                Assert.Null(await _metadataRepository.GetAsync(tenantId, "file-first", CancellationToken.None));
            }

            await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(2, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(2, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, "file-first", CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, "file-deferred", CancellationToken.None));
        }

        [Fact]
        public async Task ReplayTenantAsync_PostCommitFailure_KeepsQuotaDeltasApplied()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();

            const string tenantId = "tenant-quota-post-commit";
            const string fileKey = "file-quota-post-commit";
            const string directoryPath = "/incoming";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "post-commit.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3 });

            var journal = new ScriptedQueueEventJournal(new[]
            {
                new QueueEventRecord
                {
                    TenantId = tenantId,
                    FileKey = fileKey,
                    EventType = QueueEventType.Accepted,
                    OccurredAtUtc = DateTime.UtcNow,
                    VolumeId = "vol-001",
                    PhysicalPath = physicalPath,
                    DirectoryPath = directoryPath,
                    FileSize = 3,
                    Status = FileProcessingStatus.Pending
                }
            });
            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);

            // Compaction/tail checks run after the batch commits; failing there must not undo the
            // committed metadata or the quota deltas that belong to it.
            journal.FailTailOffsetReads = true;

            await Assert.ThrowsAnyAsync<Exception>(() => service.ReplayTenantAsync(tenantId, CancellationToken.None));

            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
        }

        [Fact]
        public async Task ReplayTenantAsync_BatchFailure_RollsBackQuotaDecrementAppliedByEarlierRecords()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();

            const string tenantId = "tenant-quota-delete-rollback";
            const string fileKey = "file-quota-delete-rollback";
            const string directoryPath = "/incoming";
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", "delete-rollback.dcm");

            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3 });

            var acceptedRecord = new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending
            };

            var firstService = CreateProjectionService(
                new ScriptedQueueEventJournal(new[] { acceptedRecord }),
                tenantQuotaManager,
                directoryQuotaManager);
            await firstService.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));

            var deleteRecord = new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.DeleteSucceeded,
                OccurredAtUtc = DateTime.UtcNow.AddSeconds(1)
            };
            var poisonRecord = new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = string.Empty,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow.AddSeconds(2),
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = 3,
                Status = FileProcessingStatus.Pending
            };

            // The first replay advanced the persisted cursor to offset 50.
            var service = CreateProjectionService(
                new ScriptedQueueEventJournal(new[] { deleteRecord, poisonRecord }, startOffset: 50),
                tenantQuotaManager,
                directoryQuotaManager);

            for (var attempt = 0; attempt < 4; attempt++)
            {
                await Assert.ThrowsAnyAsync<Exception>(() => service.ReplayTenantAsync(tenantId, CancellationToken.None));
            }

            // The decrement was applied before the batch failed and must be rolled back with it.
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));

            // Quarantining the poison record lets the delete projection apply exactly once.
            await service.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(0, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(0, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Null(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
        }

        [Fact]
        public async Task ProjectionRecovery_OlderCursorWithEqualOffset_IsRejectedUntilExplicitRebuildAdvancesGeneration()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-generation-restore";
            const string fileKey = "file-projection-generation-restore";
            const string directoryPath = "/incoming";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");

            await service.RebuildTenantAsync(tenantId, CancellationToken.None);
            var olderCursorText = _fileSystem.File.ReadAllText(cursorPath);
            var olderCursor = JsonNode.Parse(olderCursorText)!.AsObject();
            var firstGenerationNode = olderCursor["generation"];
            Assert.NotNull(firstGenerationNode);
            var firstGeneration = firstGenerationNode!.GetValue<long>();
            Assert.True(firstGeneration > 0);

            await service.RebuildTenantAsync(tenantId, CancellationToken.None);
            var latestCursor = JsonNode.Parse(_fileSystem.File.ReadAllText(cursorPath))!.AsObject();
            var secondGenerationNode = latestCursor["generation"];
            Assert.NotNull(secondGenerationNode);
            var secondGeneration = secondGenerationNode!.GetValue<long>();
            Assert.True(secondGeneration > firstGeneration);
            Assert.Equal(
                olderCursor["offset"]!.GetValue<long>(),
                latestCursor["offset"]!.GetValue<long>());

            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            _fileSystem.File.WriteAllText(cursorPath, olderCursorText);

            var restoredService = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await Assert.ThrowsAsync<InvalidDataException>(
                () => restoredService.ReplayTenantAsync(tenantId, CancellationToken.None));

            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(olderCursorText, _fileSystem.File.ReadAllText(cursorPath));

            await restoredService.RebuildTenantAsync(tenantId, CancellationToken.None);

            var fixedCursor = JsonNode.Parse(_fileSystem.File.ReadAllText(cursorPath))!.AsObject();
            var fixedGenerationNode = fixedCursor["generation"];
            Assert.NotNull(fixedGenerationNode);
            Assert.True(fixedGenerationNode!.GetValue<long>() > secondGeneration);
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
        }

        [Fact]
        public async Task GetTenantStateAsync_WhenDurableCursorOffsetBeyondJournalTail_RejectsWithoutCaching()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-cursor-range";
            const string fileKey = "file-projection-cursor-range";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            var durable = _metadataRepository.ReadProjectionGeneration(tenantId);
            Assert.NotNull(durable);
            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            var cursor = JsonNode.Parse(_fileSystem.File.ReadAllText(cursorPath))!.AsObject();
            Assert.Equal(durable!.Value.Generation, cursor["generation"]!.GetValue<long>());

            var tailOffset = await journal.GetTailOffsetAsync(tenantId, CancellationToken.None);
            cursor["offset"] = tailOffset + 1;
            var rejectedCursorText = cursor.ToJsonString();
            _fileSystem.File.WriteAllText(cursorPath, rejectedCursorText);

            var freshService = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var first = await Assert.ThrowsAsync<InvalidDataException>(
                () => freshService.GetTenantStateAsync(tenantId, CancellationToken.None));
            Assert.Contains("generation", first.Message, StringComparison.OrdinalIgnoreCase);
            var second = await Assert.ThrowsAsync<InvalidDataException>(
                () => freshService.GetTenantStateAsync(tenantId, CancellationToken.None));
            Assert.Contains("generation", second.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(rejectedCursorText, _fileSystem.File.ReadAllText(cursorPath));
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ProjectionRecovery_SameGenerationCursorBelowDurableFloor_IsRejectedWithoutQuotaDelta(bool useDurableFloorMinusOne)
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-same-generation-floor";
            const string fileKey = "file-projection-same-generation-floor";
            const string directoryPath = "/incoming";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            var durable = _metadataRepository.ReadProjectionGeneration(tenantId);
            Assert.NotNull(durable);
            Assert.True(durable!.Value.CursorOffset > 0);

            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            var cursor = JsonNode.Parse(_fileSystem.File.ReadAllText(cursorPath))!.AsObject();
            Assert.Equal(durable.Value.Generation, cursor["generation"]!.GetValue<long>());
            cursor["offset"] = useDurableFloorMinusOne ? durable.Value.CursorOffset - 1 : 0;
            var rejectedCursorText = cursor.ToJsonString();
            _fileSystem.File.WriteAllText(cursorPath, rejectedCursorText);

            var freshService = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var error = await Assert.ThrowsAsync<InvalidDataException>(
                () => freshService.ReplayTenantAsync(tenantId, CancellationToken.None));

            Assert.Contains("generation", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(rejectedCursorText, _fileSystem.File.ReadAllText(cursorPath));
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);
        }

        [Fact]
        public async Task ProjectionRecovery_BlockedCursorPostCommit_QuotaAdmissionFailsUntilUnblocked()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-admission";
            const string fileKey = "file-projection-admission";
            const string directoryPath = "/incoming";
            const string unrelatedTenantId = "tenant-projection-admission-other";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);

            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            var cursorTempPath = cursorPath + ".tmp";
            _fileSystem.Directory.CreateDirectory(cursorTempPath);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var rebuildError = await Assert.ThrowsAnyAsync<Exception>(
                () => service.RebuildTenantAsync(tenantId, CancellationToken.None));
            Assert.True(
                rebuildError is UnauthorizedAccessException or IOException,
                $"Expected UnauthorizedAccessException or IOException, but got: {rebuildError}");
            Assert.NotNull(_metadataRepository.ReadProjectionCompletion(tenantId));
            Assert.False(_fileSystem.File.Exists(cursorPath));

            static async Task AssertBlockedAsync(Func<Task> operation)
            {
                var error = await Assert.ThrowsAnyAsync<Exception>(operation);
                Assert.True(
                    error is UnauthorizedAccessException or IOException,
                    $"Expected UnauthorizedAccessException or IOException, but got: {error}");
            }

            await AssertBlockedAsync(() => tenantQuotaManager.CanAddFileAsync(tenantId, CancellationToken.None));
            await AssertBlockedAsync(() => tenantQuotaManager.IncrementFileCountAsync(tenantId, CancellationToken.None));
            await AssertBlockedAsync(() => directoryQuotaManager.CanAddFileAsync(tenantId, directoryPath, CancellationToken.None));
            await AssertBlockedAsync(() => directoryQuotaManager.IncrementFileCountAsync(tenantId, directoryPath, CancellationToken.None));

            await tenantQuotaManager.IncrementFileCountAsync(unrelatedTenantId, CancellationToken.None);
            await directoryQuotaManager.IncrementFileCountAsync(unrelatedTenantId, directoryPath, CancellationToken.None);
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(unrelatedTenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(unrelatedTenantId, directoryPath, CancellationToken.None));
            Assert.NotNull(_metadataRepository.ReadProjectionCompletion(tenantId));

            _fileSystem.Directory.Delete(cursorTempPath);

            Assert.True(await directoryQuotaManager.CanAddFileAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.True(await tenantQuotaManager.CanAddFileAsync(tenantId, CancellationToken.None));

            Assert.Null(_metadataRepository.ReadProjectionCompletion(tenantId));
            Assert.Empty(_metadataRepository.EnumeratePendingProjectionTenants(CancellationToken.None));
            Assert.True(_fileSystem.File.Exists(cursorPath));
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, tenantId, CancellationToken.None))!.CurrentCount);
            Assert.Equal(1, (await _quotaRepository.GetAsync(tenantId, directoryPath, CancellationToken.None))!.CurrentCount);
        }

        [Fact]
        public async Task ProjectionRecovery_CorruptPendingCursorGeneration_ThrowsInvalidDataAndLeavesPendingAndNoCursor()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-pending-generation";
            const string fileKey = "file-projection-pending-generation";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);

            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            var cursorTempPath = cursorPath + ".tmp";
            _fileSystem.Directory.CreateDirectory(cursorTempPath);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var rebuildError = await Assert.ThrowsAnyAsync<Exception>(
                () => service.RebuildTenantAsync(tenantId, CancellationToken.None));
            Assert.True(
                rebuildError is UnauthorizedAccessException or IOException,
                $"Expected UnauthorizedAccessException or IOException, but got: {rebuildError}");

            var pending = _metadataRepository.ReadProjectionCompletion(tenantId);
            Assert.NotNull(pending);
            var completionId = pending!.Value.Id;
            var payloadNode = JsonNode.Parse(pending.Value.Payload)!.AsObject();
            var projectionCursorNode = payloadNode["projectionCursor"] as JsonObject;
            Assert.NotNull(projectionCursorNode);
            var generationNode = projectionCursorNode!["generation"];
            Assert.NotNull(generationNode);
            projectionCursorNode["generation"] = generationNode!.GetValue<long>() + 1;
            var corruptedPayload = payloadNode.ToJsonString();

            var databasePath = Path.Combine(_metadataDirectory, tenantId, "metadata.db");
            using (var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadWrite;Pooling=False"))
            {
                await connection.OpenAsync(CancellationToken.None);
                using var command = connection.CreateCommand();
                command.CommandText = "UPDATE main.projection_pending SET payload = @payload WHERE id = @id;";
                command.Parameters.AddWithValue("@payload", corruptedPayload);
                command.Parameters.AddWithValue("@id", completionId);
                Assert.Equal(1, await command.ExecuteNonQueryAsync(CancellationToken.None));
            }

            var freshService = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await Assert.ThrowsAsync<InvalidDataException>(
                () => freshService.GetTenantStateAsync(tenantId, CancellationToken.None));

            var intactPending = _metadataRepository.ReadProjectionCompletion(tenantId);
            Assert.NotNull(intactPending);
            Assert.Equal(completionId, intactPending!.Value.Id);
            Assert.Equal(corruptedPayload, intactPending.Value.Payload);
            Assert.False(_fileSystem.File.Exists(cursorPath));
        }

        [Fact]
        public async Task ProjectionRecovery_LegacyPendingCursorWithoutGeneration_RecoversAndReplaysIdempotently()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-legacy-pending";
            const string fileKey = "file-projection-legacy-pending";
            const string directoryPath = "/incoming";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);

            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            var cursorTempPath = cursorPath + ".tmp";
            _fileSystem.Directory.CreateDirectory(cursorTempPath);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var rebuildError = await Assert.ThrowsAnyAsync<Exception>(
                () => service.RebuildTenantAsync(tenantId, CancellationToken.None));
            Assert.True(
                rebuildError is UnauthorizedAccessException or IOException,
                $"Expected UnauthorizedAccessException or IOException, but got: {rebuildError}");

            var pending = _metadataRepository.ReadProjectionCompletion(tenantId);
            Assert.NotNull(pending);
            var completionId = pending!.Value.Id;
            var payloadNode = JsonNode.Parse(pending.Value.Payload)!.AsObject();
            var projectionCursorNode = payloadNode["projectionCursor"] as JsonObject;
            Assert.NotNull(projectionCursorNode);
            Assert.True(projectionCursorNode!.Remove("generation"));
            var legacyPayload = payloadNode.ToJsonString();

            var databasePath = Path.Combine(_metadataDirectory, tenantId, "metadata.db");
            using (var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadWrite;Pooling=False"))
            {
                await connection.OpenAsync(CancellationToken.None);
                using (var dropCommand = connection.CreateCommand())
                {
                    dropCommand.CommandText = "DROP TABLE IF EXISTS main.projection_generation;";
                    await dropCommand.ExecuteNonQueryAsync(CancellationToken.None);
                }
                using var command = connection.CreateCommand();
                command.CommandText = "UPDATE main.projection_pending SET payload = @payload WHERE id = @id;";
                command.Parameters.AddWithValue("@payload", legacyPayload);
                command.Parameters.AddWithValue("@id", completionId);
                Assert.Equal(1, await command.ExecuteNonQueryAsync(CancellationToken.None));
            }

            _fileSystem.Directory.Delete(cursorTempPath);

            var expectedOffset = await journal.GetTailOffsetAsync(tenantId, CancellationToken.None);
            var freshService = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var state = await freshService.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(expectedOffset, state.CursorOffset);
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
            Assert.Null(_metadataRepository.ReadProjectionCompletion(tenantId));
            Assert.Empty(_metadataRepository.EnumeratePendingProjectionTenants(CancellationToken.None));
            var cursorText = _fileSystem.File.ReadAllText(cursorPath);
            var cursor = JsonNode.Parse(cursorText)!.AsObject();
            Assert.Equal(expectedOffset, cursor["offset"]!.GetValue<long>());

            await freshService.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(cursorText, _fileSystem.File.ReadAllText(cursorPath));
            Assert.Equal(1, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(1, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.Null(_metadataRepository.ReadProjectionCompletion(tenantId));
        }

        [Fact]
        public async Task ProjectionRecovery_EmptyGenerationTableOnReopen_ThrowsInvalidData()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-empty-generation";
            const string fileKey = "file-projection-empty-generation";
            const string directoryPath = "/incoming";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            var databasePath = Path.Combine(_metadataDirectory, tenantId, "metadata.db");
            using (var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadWrite;Pooling=False"))
            {
                await connection.OpenAsync(CancellationToken.None);
                using var command = connection.CreateCommand();
                command.CommandText = "DELETE FROM main.projection_generation;";
                Assert.Equal(1, await command.ExecuteNonQueryAsync(CancellationToken.None));
            }

            using var reopenedMetadataRepository = new MetadataRepository(
                _fileSystem,
                new Mock<ILogger<MetadataRepository>>().Object,
                _metadataDirectory,
                enableBackgroundPersistence: false);
            using var reopenedQuotaRepository = new DirectoryQuotaRepository(
                _fileSystem,
                new Mock<ILogger<DirectoryQuotaRepository>>().Object,
                _quotaDirectory,
                enableBackgroundFlush: false);
            var reopenedTenantQuotaManager = new TenantQuotaManager(
                reopenedQuotaRepository,
                new Mock<ILogger<TenantQuotaManager>>().Object);
            var reopenedDirectoryQuotaManager = new DirectoryQuotaManager(
                reopenedQuotaRepository,
                new Mock<ILogger<DirectoryQuotaManager>>().Object);
            using var reopenedService = new QueueEventProjectionService(
                journal,
                reopenedMetadataRepository,
                reopenedTenantQuotaManager,
                reopenedDirectoryQuotaManager,
                _fileSystem,
                new QueueEventJournalOptions
                {
                    QueueDirectory = _queueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                },
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                quotaMaintenanceStore: new DirectoryQuotaRepositoryProjectionMaintenanceStore(
                    reopenedQuotaRepository));

            var replayError = await Assert.ThrowsAsync<InvalidDataException>(
                () => reopenedService.ReplayTenantAsync(tenantId, CancellationToken.None));
            Assert.Contains("restore or repair", replayError.Message, StringComparison.OrdinalIgnoreCase);
            var rebuildError = await Assert.ThrowsAsync<InvalidDataException>(
                () => reopenedService.RebuildTenantAsync(tenantId, CancellationToken.None));
            Assert.Contains("restore or repair", rebuildError.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(1, await reopenedTenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(
                1,
                await reopenedDirectoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
        }

        [Fact]
        public async Task ProjectionGeneration_SurvivesOrdinaryReplayAndDiskReload_WithoutDuplicateProjection()
        {
            var tenantQuotaManager = CreateTenantQuotaManager();
            var directoryQuotaManager = CreateDirectoryQuotaManager();
            var journal = CreateJournal();
            const string tenantId = "tenant-projection-generation-replay";
            const string firstFileKey = "file-projection-generation-replay-1";
            const string secondFileKey = "file-projection-generation-replay-2";
            const string directoryPath = "/incoming";
            await journal.AppendAsync(CreateAcceptedEvent(tenantId, firstFileKey), CancellationToken.None);

            var service = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await service.RebuildTenantAsync(tenantId, CancellationToken.None);

            var cursorPath = Path.Combine(_queueDirectory, tenantId, "projector.cursor.json");
            var rebuiltCursor = JsonNode.Parse(_fileSystem.File.ReadAllText(cursorPath))!.AsObject();
            var generationNode = rebuiltCursor["generation"];
            Assert.NotNull(generationNode);
            var generation = generationNode!.GetValue<long>();
            Assert.True(generation > 0);

            await journal.AppendAsync(CreateAcceptedEvent(tenantId, secondFileKey), CancellationToken.None);
            var expectedOffset = await journal.GetTailOffsetAsync(tenantId, CancellationToken.None);

            var replayer = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            await replayer.ReplayTenantAsync(tenantId, CancellationToken.None);

            var replayedCursor = JsonNode.Parse(_fileSystem.File.ReadAllText(cursorPath))!.AsObject();
            Assert.Equal(generation, replayedCursor["generation"]!.GetValue<long>());
            Assert.Equal(expectedOffset, replayedCursor["offset"]!.GetValue<long>());

            var reloadedService = CreateProjectionService(journal, tenantQuotaManager, directoryQuotaManager);
            var reloadedState = await reloadedService.ReplayTenantAsync(tenantId, CancellationToken.None);

            Assert.Equal(expectedOffset, reloadedState.CursorOffset);
            var reloadedCursor = JsonNode.Parse(_fileSystem.File.ReadAllText(cursorPath))!.AsObject();
            Assert.Equal(generation, reloadedCursor["generation"]!.GetValue<long>());
            Assert.Equal(expectedOffset, reloadedCursor["offset"]!.GetValue<long>());
            Assert.Equal(2, await tenantQuotaManager.GetFileCountAsync(tenantId, CancellationToken.None));
            Assert.Equal(2, await directoryQuotaManager.GetFileCountAsync(tenantId, directoryPath, CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, firstFileKey, CancellationToken.None));
            Assert.NotNull(await _metadataRepository.GetAsync(tenantId, secondFileKey, CancellationToken.None));
        }

        private sealed class TrackingQueueEventJournal : IQueueEventJournal
        {
            private readonly IReadOnlyList<string> _tenantIds;

            public TrackingQueueEventJournal(IReadOnlyList<string> tenantIds)
            {
                _tenantIds = tenantIds;
                ReadTenantIds = new HashSet<string>(StringComparer.Ordinal);
            }

            public HashSet<string> ReadTenantIds { get; }

            public Task AppendAsync(QueueEventRecord record, CancellationToken ct = default)
            {
                throw new NotSupportedException();
            }

            public Task AppendBatchAsync(IReadOnlyList<QueueEventRecord> records, CancellationToken ct = default)
            {
                throw new NotSupportedException();
            }

            public Task<QueueEventReadBatch> ReadBatchAsync(
                string tenantId,
                long offset,
                int maxRecords,
                CancellationToken ct = default)
            {
                ReadTenantIds.Add(tenantId);
                return Task.FromResult(new QueueEventReadBatch(Array.Empty<QueueEventRecord>(), offset, reachedEndOfFile: true));
            }

            public Task<long> CompactAsync(string tenantId, long processedOffset, CancellationToken ct = default)
            {
                throw new NotSupportedException();
            }

            public Task<long> GetTailOffsetAsync(string tenantId, CancellationToken ct = default)
            {
                return Task.FromResult(0L);
            }

            public Task<long> GetBaseOffsetAsync(string tenantId, CancellationToken ct = default)
            {
                return Task.FromResult(0L);
            }

            public Task<IReadOnlyList<string>> GetTenantIdsAsync(CancellationToken ct = default)
            {
                return Task.FromResult(_tenantIds);
            }
        }

        private sealed class ScriptedQueueEventJournal : IQueueEventJournal
        {
            private readonly IReadOnlyList<QueueEventRecord> _records;
            private readonly long[] _offsets;

            public ScriptedQueueEventJournal(IReadOnlyList<QueueEventRecord> records, long startOffset = 0)
            {
                _records = records ?? throw new ArgumentNullException(nameof(records));
                _offsets = new long[records.Count + 1];
                _offsets[0] = startOffset;
                for (var index = 0; index < records.Count; index++)
                    _offsets[index + 1] = _offsets[index] + 50;
            }

            public long LastReadOffset { get; private set; }

            public bool FailTailOffsetReads { get; set; }

            public Task AppendAsync(QueueEventRecord record, CancellationToken ct = default)
                => throw new NotSupportedException();

            public Task AppendBatchAsync(IReadOnlyList<QueueEventRecord> records, CancellationToken ct = default)
                => throw new NotSupportedException();

            public Task<QueueEventReadBatch> ReadBatchAsync(
                string tenantId,
                long offset,
                int maxRecords,
                CancellationToken ct = default)
            {
                LastReadOffset = offset;

                var index = Array.IndexOf(_offsets, offset);
                if (index < 0 || index >= _records.Count)
                {
                    return Task.FromResult(new QueueEventReadBatch(
                        Array.Empty<QueueEventRecord>(),
                        offset,
                        reachedEndOfFile: true));
                }

                var take = Math.Min(Math.Max(1, maxRecords), _records.Count - index);
                var slice = new QueueEventRecord[take];
                for (var i = 0; i < take; i++)
                    slice[i] = _records[index + i];

                return Task.FromResult(new QueueEventReadBatch(
                    slice,
                    _offsets[index + take],
                    reachedEndOfFile: index + take == _records.Count));
            }

            public Task<long> CompactAsync(string tenantId, long processedOffset, CancellationToken ct = default)
                => throw new NotSupportedException();

            public Task<long> GetTailOffsetAsync(string tenantId, CancellationToken ct = default)
            {
                if (FailTailOffsetReads)
                    throw new IOException("Injected journal tail read failure.");

                return Task.FromResult(_offsets[_offsets.Length - 1]);
            }

            public Task<long> GetBaseOffsetAsync(string tenantId, CancellationToken ct = default)
                => Task.FromResult(0L);

            public Task<IReadOnlyList<string>> GetTenantIdsAsync(CancellationToken ct = default)
                => Task.FromResult((IReadOnlyList<string>)new[] { _records[0].TenantId });
        }
    }
}
