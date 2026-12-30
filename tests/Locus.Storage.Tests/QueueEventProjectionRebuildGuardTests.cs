using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    [Collection("sqlite-pool")]
    public class QueueEventProjectionRebuildGuardTests
    {
        [Fact]
        public async Task RebuildTenantAsync_WhenJournalCompactedAndSnapshotMissing_RejectsWithoutClearingExistingRows()
        {
            await AssertRebuildRejectionLeavesExistingRowsAsync<InvalidOperationException>(
                createSnapshot: _ => null,
                baseOffset: 50);
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenSnapshotAheadOfJournalTail_RejectsWithoutClearingExistingRows()
        {
            await AssertRebuildRejectionLeavesExistingRowsAsync<InvalidDataException>(
                createSnapshot: tenantId => JsonSerializer.Serialize(new
                {
                    tenantId,
                    createdAtUtc = DateTime.UtcNow,
                    cursorOffset = 200L,
                    files = Array.Empty<object>()
                }),
                baseOffset: 0);
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenSnapshotAndJournalMissingWithExistingRows_RejectsWithoutClearingExistingRows()
        {
            using var fixture = new RebuildGuardFixture();
            await fixture.AddExistingFileAsync();
            var journal = new FixedRangeQueueEventJournal(0, 0);
            using var service = fixture.CreateService(journal);

            var exception = await Record.ExceptionAsync(
                () => service.RebuildTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None));

            Assert.IsType<InvalidOperationException>(exception);
            var remaining = await fixture.MetadataRepository.GetAsync(
                RebuildGuardFixture.TenantId,
                RebuildGuardFixture.FileKey,
                CancellationToken.None);
            Assert.NotNull(remaining);
            Assert.Equal(FileProcessingStatus.Pending, remaining!.Status);
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenTenantIsNewAndEmpty_SucceedsWithoutSnapshotOrJournal()
        {
            using var fixture = new RebuildGuardFixture();
            var journal = new FixedRangeQueueEventJournal(0, 0);
            using var service = fixture.CreateService(journal);

            var state = await service.RebuildTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None);

            Assert.Equal(0L, state.CursorOffset);
            Assert.False(state.HasSnapshot);
            Assert.Null(await fixture.MetadataRepository.GetAsync(
                RebuildGuardFixture.TenantId,
                RebuildGuardFixture.FileKey,
                CancellationToken.None));
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenEmptyBatchAdvancesWithoutSnapshot_RejectsWithoutClearingExistingRowsOrCursor()
        {
            using var fixture = new RebuildGuardFixture();
            await fixture.AddExistingFileAsync();
            var cursorJson = fixture.WriteCursor(7L);

            var journal = new Mock<IQueueEventJournal>(MockBehavior.Strict);
            journal
                .Setup(item => item.GetBaseOffsetAsync(RebuildGuardFixture.TenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(0L);
            journal
                .Setup(item => item.GetTailOffsetAsync(RebuildGuardFixture.TenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(10L);
            journal
                .Setup(item => item.ReadBatchAsync(
                    RebuildGuardFixture.TenantId,
                    0L,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()))
                .ReturnsAsync(new QueueEventReadBatch(
                    Array.Empty<QueueEventRecord>(),
                    10L,
                    reachedEndOfFile: true));

            using var service = fixture.CreateService(journal.Object);
            var before = await service.GetTenantStateAsync(RebuildGuardFixture.TenantId, CancellationToken.None);
            Assert.Equal(7L, before.CursorOffset);

            var exception = await Record.ExceptionAsync(
                () => service.RebuildTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None));

            Assert.True(
                exception is InvalidOperationException || exception is InvalidDataException,
                $"Expected InvalidOperationException or InvalidDataException but got {exception?.GetType().Name ?? "no exception"}.");
            var remaining = await fixture.MetadataRepository.GetAsync(
                RebuildGuardFixture.TenantId,
                RebuildGuardFixture.FileKey,
                CancellationToken.None);
            Assert.NotNull(remaining);
            Assert.Equal(FileProcessingStatus.Pending, remaining!.Status);
            Assert.Equal(cursorJson, fixture.FileSystem.File.ReadAllText(fixture.CursorPath));
            var after = await service.GetTenantStateAsync(RebuildGuardFixture.TenantId, CancellationToken.None);
            Assert.Equal(7L, after.CursorOffset);
            journal.Verify(
                item => item.CompactAsync(It.IsAny<string>(), It.IsAny<long>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenJsonLinesJournalIsBlankAndSnapshotMissing_RejectsWithoutClearingExistingRowsOrCursor()
        {
            using var fixture = new RebuildGuardFixture();
            await fixture.AddExistingFileAsync();
            var cursorJson = fixture.WriteCursor(7L);

            var tenantQueueDirectory = fixture.FileSystem.Path.Combine(
                fixture.QueueDirectory,
                RebuildGuardFixture.TenantId);
            fixture.FileSystem.Directory.CreateDirectory(tenantQueueDirectory);
            fixture.FileSystem.File.WriteAllText(
                fixture.FileSystem.Path.Combine(tenantQueueDirectory, "queue.log"),
                "\n");

            using var journal = new FileQueueEventJournal(
                fixture.FileSystem,
                new Mock<ILogger<FileQueueEventJournal>>().Object,
                new QueueEventJournalOptions
                {
                    QueueDirectory = fixture.QueueDirectory,
                    JournalFormat = JournalFormat.JsonLines
                });
            using var service = fixture.CreateService(journal);

            var exception = await Record.ExceptionAsync(
                () => service.RebuildTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None));

            Assert.True(
                exception is InvalidOperationException || exception is InvalidDataException,
                $"Expected InvalidOperationException or InvalidDataException but got {exception?.GetType().Name ?? "no exception"}.");
            var remaining = await fixture.MetadataRepository.GetAsync(
                RebuildGuardFixture.TenantId,
                RebuildGuardFixture.FileKey,
                CancellationToken.None);
            Assert.NotNull(remaining);
            Assert.Equal(FileProcessingStatus.Pending, remaining!.Status);
            Assert.Equal(cursorJson, fixture.FileSystem.File.ReadAllText(fixture.CursorPath));
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenExplicitEmptySnapshotAtValidCursor_ClearsStaleRows()
        {
            using var fixture = new RebuildGuardFixture();
            await fixture.AddExistingFileAsync();
            fixture.WriteSnapshot(SerializeSnapshot(
                RebuildGuardFixture.TenantId,
                cursorOffset: 50L,
                files: Array.Empty<Dictionary<string, object?>>()));
            var journal = new FixedRangeQueueEventJournal(50, 50);
            using var service = fixture.CreateService(journal);

            var state = await service.RebuildTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None);

            Assert.Equal(50L, state.CursorOffset);
            Assert.Null(await fixture.MetadataRepository.GetAsync(
                RebuildGuardFixture.TenantId,
                RebuildGuardFixture.FileKey,
                CancellationToken.None));
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenSnapshotMissingFiles_RejectsWithoutClearingExistingRows()
        {
            await AssertRebuildRejectionLeavesExistingRowsAsync<InvalidDataException>(
                createSnapshot: tenantId => JsonSerializer.Serialize(new
                {
                    tenantId,
                    createdAtUtc = DateTime.UtcNow,
                    cursorOffset = 50L
                }),
                baseOffset: 50);
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenSnapshotMissingCursorOffset_RejectsWithoutClearingExistingRows()
        {
            await AssertRebuildRejectionLeavesExistingRowsAsync<InvalidDataException>(
                createSnapshot: tenantId => JsonSerializer.Serialize(new
                {
                    tenantId,
                    createdAtUtc = DateTime.UtcNow,
                    files = Array.Empty<object>()
                }),
                baseOffset: 0);
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenSnapshotHasNullFiles_RejectsWithoutClearingExistingRows()
        {
            await AssertRebuildRejectionLeavesExistingRowsAsync<InvalidDataException>(
                createSnapshot: tenantId => JsonSerializer.Serialize(new
                {
                    tenantId,
                    createdAtUtc = DateTime.UtcNow,
                    cursorOffset = 50L,
                    files = (object?)null
                }),
                baseOffset: 0);
        }

        [Theory]
        [InlineData("volumeId", 0)]
        [InlineData("physicalPath", 0)]
        [InlineData("directoryPath", 0)]
        [InlineData(null, 999)]
        public async Task RebuildTenantAsync_WhenSnapshotRowHasNullRequiredFieldOrUndefinedStatus_RejectsWithoutClearingExistingRows(
            string? fieldName,
            int status)
        {
            await AssertRebuildRejectionLeavesExistingRowsAsync<InvalidDataException>(
                createSnapshot: tenantId =>
                {
                    var snapshotRow = new Dictionary<string, object?>
                    {
                        ["fileKey"] = "snapshot-invalid-row",
                        ["tenantId"] = tenantId,
                        ["volumeId"] = "vol-001",
                        ["physicalPath"] = "/snapshot/invalid-row.dcm",
                        ["directoryPath"] = "/snapshot",
                        ["fileSize"] = 1L,
                        ["createdAt"] = DateTime.UtcNow,
                        ["status"] = status
                    };
                    if (fieldName != null)
                        snapshotRow[fieldName] = null;

                    return JsonSerializer.Serialize(new
                    {
                        tenantId,
                        createdAtUtc = DateTime.UtcNow,
                        cursorOffset = 50L,
                        files = new[] { snapshotRow }
                    });
                },
                baseOffset: 50);
        }

        [Theory]
        [InlineData("fileKey")]
        [InlineData("tenantId")]
        [InlineData("volumeId")]
        [InlineData("physicalPath")]
        [InlineData("directoryPath")]
        [InlineData("status")]
        [InlineData("createdAt")]
        [InlineData("fileSize")]
        public async Task RebuildTenantAsync_WhenSnapshotRowOmitsRequiredField_RejectsWithoutClearingExistingRows(
            string fieldName)
        {
            await AssertRebuildRejectionLeavesExistingRowsAsync<InvalidDataException>(
                createSnapshot: tenantId =>
                {
                    var snapshotRow = CreateValidSnapshotRow(tenantId);
                    snapshotRow.Remove(fieldName);
                    return SerializeSnapshot(tenantId, 50L, new[] { snapshotRow });
                },
                baseOffset: 50);
        }

        [Theory]
        [InlineData("volumeId", "")]
        [InlineData("volumeId", "   ")]
        [InlineData("physicalPath", "")]
        [InlineData("physicalPath", "   ")]
        [InlineData("directoryPath", "")]
        [InlineData("directoryPath", "   ")]
        public async Task RebuildTenantAsync_WhenSnapshotRowHasBlankRequiredField_RejectsWithoutClearingExistingRows(
            string fieldName,
            string value)
        {
            await AssertRebuildRejectionLeavesExistingRowsAsync<InvalidDataException>(
                createSnapshot: tenantId =>
                {
                    var snapshotRow = CreateValidSnapshotRow(tenantId);
                    snapshotRow[fieldName] = value;
                    return SerializeSnapshot(tenantId, 50L, new[] { snapshotRow });
                },
                baseOffset: 50);
        }

        [Theory]
        [InlineData("createdAt")]
        [InlineData("fileSize")]
        public async Task RebuildTenantAsync_WhenSnapshotRowHasInvalidRequiredValue_RejectsWithoutClearingExistingRows(
            string fieldName)
        {
            await AssertRebuildRejectionLeavesExistingRowsAsync<InvalidDataException>(
                createSnapshot: tenantId =>
                {
                    var snapshotRow = CreateValidSnapshotRow(tenantId);
                    if (fieldName == "createdAt")
                        snapshotRow[fieldName] = default(DateTime);
                    else
                        snapshotRow[fieldName] = -1L;
                    return SerializeSnapshot(tenantId, 50L, new[] { snapshotRow });
                },
                baseOffset: 50);
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenOnlyCustomQuotaReconciliationManagersAvailable_ReconcilesActiveCounts()
        {
            using var fixture = new RebuildGuardFixture();
            fixture.WriteSnapshot(SerializeSnapshot(
                RebuildGuardFixture.TenantId,
                cursorOffset: 0L,
                files: new[] { CreateValidSnapshotRow(RebuildGuardFixture.TenantId) }));

            var tenantQuotaManager = new Mock<ITenantQuotaManager>();
            var tenantReconciliation = tenantQuotaManager.As<ITenantQuotaReconciliationManager>();
            tenantReconciliation
                .Setup(manager => manager.SetFileCountAsync(
                    RebuildGuardFixture.TenantId,
                    1,
                    It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            var directoryReconciliation = directoryQuotaManager.As<IDirectoryQuotaReconciliationManager>();
            directoryReconciliation
                .Setup(manager => manager.SetFileCountAsync(
                    RebuildGuardFixture.TenantId,
                    "/snapshot",
                    1,
                    It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var journal = new FixedRangeQueueEventJournal(0, 0);
            using var service = fixture.CreateService(
                journal,
                tenantQuotaManager.Object,
                directoryQuotaManager.Object);

            var state = await service.RebuildTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None);

            Assert.Equal(0L, state.CursorOffset);
            tenantReconciliation.Verify(
                manager => manager.SetFileCountAsync(
                    RebuildGuardFixture.TenantId,
                    1,
                    It.IsAny<CancellationToken>()),
                Times.Once);
            directoryReconciliation.Verify(
                manager => manager.SetFileCountAsync(
                    RebuildGuardFixture.TenantId,
                    "/snapshot",
                    1,
                    It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenSecondBatchReadFails_RollsBackStagedMetadataAndLeavesCursorQuotaAndCompactionUntouched()
        {
            using var fixture = new RebuildGuardFixture();
            await fixture.AddExistingFileAsync();

            const string stagedKey = "staged-accepted";
            var physicalPath = fixture.FileSystem.Path.Combine(
                fixture.VolumeDirectory,
                RebuildGuardFixture.TenantId,
                "incoming",
                "staged.dcm");
            fixture.FileSystem.Directory.CreateDirectory(
                fixture.FileSystem.Path.GetDirectoryName(physicalPath)!);
            fixture.FileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3 });

            var cursorPath = fixture.FileSystem.Path.Combine(
                fixture.QueueDirectory,
                RebuildGuardFixture.TenantId,
                "projector.cursor.json");
            fixture.FileSystem.Directory.CreateDirectory(
                fixture.FileSystem.Path.GetDirectoryName(cursorPath)!);
            var cursorJson = JsonSerializer.Serialize(new { offset = 7L });
            fixture.FileSystem.File.WriteAllText(cursorPath, cursorJson);

            var accepted = new QueueEventRecord
            {
                TenantId = RebuildGuardFixture.TenantId,
                FileKey = stagedKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = "/incoming",
                FileSize = 3,
                Status = FileProcessingStatus.Pending
            };

            var journal = new Mock<IQueueEventJournal>(MockBehavior.Strict);
            journal
                .Setup(item => item.GetBaseOffsetAsync(RebuildGuardFixture.TenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(0L);
            journal
                .Setup(item => item.GetTailOffsetAsync(RebuildGuardFixture.TenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(20L);
            journal
                .Setup(item => item.ReadBatchAsync(
                    RebuildGuardFixture.TenantId,
                    It.IsAny<long>(),
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()))
                .Returns((string _, long offset, int _, CancellationToken _) => offset == 0
                    ? Task.FromResult(new QueueEventReadBatch(new[] { accepted }, 10, reachedEndOfFile: false))
                    : Task.FromException<QueueEventReadBatch>(new IOException("simulated journal read failure")));

            var tenantQuotaManager = new Mock<ITenantQuotaManager>(MockBehavior.Strict);
            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>(MockBehavior.Strict);
            using var service = fixture.CreateService(
                journal.Object,
                tenantQuotaManager.Object,
                directoryQuotaManager.Object);

            var before = await service.GetTenantStateAsync(RebuildGuardFixture.TenantId, CancellationToken.None);
            Assert.Equal(7L, before.CursorOffset);

            await Assert.ThrowsAsync<IOException>(
                () => service.RebuildTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None));

            var remaining = await fixture.MetadataRepository.GetAsync(
                RebuildGuardFixture.TenantId,
                RebuildGuardFixture.FileKey,
                CancellationToken.None);
            Assert.NotNull(remaining);
            Assert.Equal(FileProcessingStatus.Pending, remaining!.Status);
            Assert.Null(await fixture.MetadataRepository.GetAsync(
                RebuildGuardFixture.TenantId,
                stagedKey,
                CancellationToken.None));
            Assert.Equal(cursorJson, fixture.FileSystem.File.ReadAllText(cursorPath));
            var after = await service.GetTenantStateAsync(RebuildGuardFixture.TenantId, CancellationToken.None);
            Assert.Equal(7L, after.CursorOffset);
            tenantQuotaManager.VerifyNoOtherCalls();
            directoryQuotaManager.VerifyNoOtherCalls();
            journal.Verify(
                item => item.CompactAsync(It.IsAny<string>(), It.IsAny<long>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task RebuildTenantAsync_WhenSnapshotTamperedWithSameLengthAndMtime_StillValidatesRows()
        {
            using var fixture = new RebuildGuardFixture();
            await fixture.AddExistingFileAsync();

            var journal = new Mock<IQueueEventJournal>(MockBehavior.Strict);
            journal
                .Setup(item => item.GetBaseOffsetAsync(RebuildGuardFixture.TenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(0L);
            journal
                .Setup(item => item.GetTailOffsetAsync(RebuildGuardFixture.TenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(0L);

            using var service = fixture.CreateService(journal.Object);
            var snapshotState = await service.SnapshotTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None);
            Assert.True(snapshotState.HasSnapshot);
            Assert.Equal(1, snapshotState.SnapshotFileCount);

            var snapshotPath = fixture.SnapshotPath;
            var snapshotInfo = fixture.FileSystem.FileInfo.New(snapshotPath);
            var originalLength = snapshotInfo.Length;
            var originalMtime = snapshotInfo.LastWriteTimeUtc;
            var originalJson = fixture.FileSystem.File.ReadAllText(snapshotPath);
            var tamperedJson = originalJson.Replace("\"status\":0", "\"status\":9", StringComparison.Ordinal);
            Assert.NotEqual(originalJson, tamperedJson);
            fixture.FileSystem.File.WriteAllText(snapshotPath, tamperedJson);
            fixture.FileSystem.File.SetLastWriteTimeUtc(snapshotPath, originalMtime);
            var tamperedInfo = fixture.FileSystem.FileInfo.New(snapshotPath);
            Assert.Equal(originalLength, tamperedInfo.Length);
            Assert.Equal(originalMtime, tamperedInfo.LastWriteTimeUtc);

            var cachedState = await service.GetTenantStateAsync(RebuildGuardFixture.TenantId, CancellationToken.None);
            Assert.True(cachedState.HasSnapshot);
            Assert.Equal(1, cachedState.SnapshotFileCount);

            await Assert.ThrowsAsync<InvalidDataException>(
                () => service.RebuildTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None));

            var remaining = await fixture.MetadataRepository.GetAsync(
                RebuildGuardFixture.TenantId,
                RebuildGuardFixture.FileKey,
                CancellationToken.None);
            Assert.NotNull(remaining);
            Assert.Equal(FileProcessingStatus.Pending, remaining!.Status);
            journal.Verify(
                item => item.CompactAsync(It.IsAny<string>(), It.IsAny<long>(), It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public async Task SnapshotTenantAsync_WhenProjectedRowIsInvalid_PreservesExistingSnapshotAndRemovesTempFile()
        {
            using var fixture = new RebuildGuardFixture();
            await fixture.AddExistingFileAsync();
            var journal = new FixedRangeQueueEventJournal(0, 0);
            using var service = fixture.CreateService(journal);

            var initialState = await service.SnapshotTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None);
            Assert.True(initialState.HasSnapshot);
            var originalSnapshot = fixture.FileSystem.File.ReadAllText(fixture.SnapshotPath);

            await fixture.MetadataRepository.AddOrUpdateAsync(new FileMetadata
            {
                TenantId = RebuildGuardFixture.TenantId,
                FileKey = "invalid-row",
                VolumeId = "vol-001",
                PhysicalPath = fixture.FileSystem.Path.Combine(
                    fixture.VolumeDirectory,
                    RebuildGuardFixture.TenantId,
                    "incoming",
                    "invalid.dcm"),
                DirectoryPath = "/incoming",
                FileSize = -1,
                CreatedAt = DateTime.UtcNow,
                Status = FileProcessingStatus.Pending
            }, CancellationToken.None);

            await Assert.ThrowsAsync<InvalidDataException>(
                () => service.SnapshotTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None));

            Assert.Equal(originalSnapshot, fixture.FileSystem.File.ReadAllText(fixture.SnapshotPath));
            Assert.False(fixture.FileSystem.File.Exists(fixture.SnapshotPath + ".tmp"));
        }

        private static async Task AssertRebuildRejectionLeavesExistingRowsAsync<TException>(
            Func<string, string?> createSnapshot,
            long baseOffset)
            where TException : Exception
        {
            using var fixture = new RebuildGuardFixture();
            await fixture.AddExistingFileAsync();
            var cursorJson = fixture.WriteCursor(baseOffset);

            var snapshot = createSnapshot(RebuildGuardFixture.TenantId);
            if (snapshot != null)
                fixture.WriteSnapshot(snapshot);

            var journal = new FixedRangeQueueEventJournal(baseOffset, baseOffset + 50);
            using var service = fixture.CreateService(journal);

            var exception = await Record.ExceptionAsync(
                () => service.RebuildTenantAsync(RebuildGuardFixture.TenantId, CancellationToken.None));

            var remaining = await fixture.MetadataRepository.GetAsync(
                RebuildGuardFixture.TenantId,
                RebuildGuardFixture.FileKey,
                CancellationToken.None);
            Assert.NotNull(remaining);
            Assert.Equal(FileProcessingStatus.Pending, remaining!.Status);
            Assert.IsType<TException>(exception);
            Assert.Equal(cursorJson, fixture.FileSystem.File.ReadAllText(fixture.CursorPath));
            if (snapshot != null)
                Assert.Equal(snapshot, fixture.FileSystem.File.ReadAllText(fixture.SnapshotPath));
        }

        private static Dictionary<string, object?> CreateValidSnapshotRow(string tenantId)
        {
            return new Dictionary<string, object?>
            {
                ["fileKey"] = "snapshot-replacement",
                ["tenantId"] = tenantId,
                ["volumeId"] = "vol-001",
                ["physicalPath"] = "/snapshot/replacement.dcm",
                ["directoryPath"] = "/snapshot",
                ["fileSize"] = 1L,
                ["createdAt"] = DateTime.UtcNow,
                ["status"] = (int)FileProcessingStatus.Pending
            };
        }

        private static string SerializeSnapshot(
            string tenantId,
            long cursorOffset,
            IReadOnlyList<Dictionary<string, object?>> files)
        {
            return JsonSerializer.Serialize(new
            {
                tenantId,
                createdAtUtc = DateTime.UtcNow,
                cursorOffset,
                files
            });
        }

        private sealed class RebuildGuardFixture : IDisposable
        {
            public const string TenantId = "tenant-rebuild-guard";
            public const string FileKey = "existing-file";

            public RebuildGuardFixture()
            {
                Root = Path.Combine(Path.GetTempPath(), $"locus-test-rebuild-guard-{Guid.NewGuid():N}");
                MetadataDirectory = Path.Combine(Root, "metadata");
                QueueDirectory = Path.Combine(Root, "queue");
                VolumeDirectory = Path.Combine(Root, "volume");
                FileSystem = new System.IO.Abstractions.FileSystem();
                FileSystem.Directory.CreateDirectory(MetadataDirectory);
                FileSystem.Directory.CreateDirectory(QueueDirectory);
                FileSystem.Directory.CreateDirectory(VolumeDirectory);
                MetadataRepository = new MetadataRepository(
                    FileSystem,
                    new Mock<ILogger<MetadataRepository>>().Object,
                    MetadataDirectory,
                    enableBackgroundPersistence: false);
                Options = new QueueEventJournalOptions
                {
                    QueueDirectory = QueueDirectory,
                    Enabled = true,
                    EnableProjection = true,
                    MaxRecordsPerTenantPerCycle = 16,
                    MaxTenantsPerCycle = 4,
                    BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                    IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                    MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                };
            }

            public string Root { get; }

            public string MetadataDirectory { get; }

            public string QueueDirectory { get; }

            public string VolumeDirectory { get; }

            public IFileSystem FileSystem { get; }

            public MetadataRepository MetadataRepository { get; }

            public QueueEventJournalOptions Options { get; }

            public string SnapshotPath => FileSystem.Path.Combine(QueueDirectory, TenantId, "projection.snapshot.json");

            public string CursorPath => FileSystem.Path.Combine(QueueDirectory, TenantId, "projector.cursor.json");

            public Task AddExistingFileAsync()
            {
                return MetadataRepository.AddOrUpdateAsync(new FileMetadata
                {
                    TenantId = TenantId,
                    FileKey = FileKey,
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(VolumeDirectory, TenantId, "incoming", "existing.dcm"),
                    DirectoryPath = "/incoming",
                    FileSize = 3,
                    CreatedAt = DateTime.UtcNow,
                    Status = FileProcessingStatus.Pending
                }, CancellationToken.None);
            }

            public void WriteSnapshot(string snapshot)
            {
                var snapshotDirectory = FileSystem.Path.Combine(QueueDirectory, TenantId);
                FileSystem.Directory.CreateDirectory(snapshotDirectory);
                FileSystem.File.WriteAllText(SnapshotPath, snapshot);
            }

            public string WriteCursor(long offset)
            {
                var cursorDirectory = FileSystem.Path.Combine(QueueDirectory, TenantId);
                FileSystem.Directory.CreateDirectory(cursorDirectory);
                var cursorJson = JsonSerializer.Serialize(new { offset });
                FileSystem.File.WriteAllText(CursorPath, cursorJson);
                return cursorJson;
            }

            public QueueEventProjectionService CreateService(
                IQueueEventJournal journal,
                ITenantQuotaManager? tenantQuotaManager = null,
                IDirectoryQuotaManager? directoryQuotaManager = null)
            {
                return new QueueEventProjectionService(
                    journal,
                    MetadataRepository,
                    tenantQuotaManager ?? new Mock<ITenantQuotaManager>().Object,
                    directoryQuotaManager ?? new Mock<IDirectoryQuotaManager>().Object,
                    FileSystem,
                    Options,
                    new Mock<ILogger<QueueEventProjectionService>>().Object);
            }

            public void Dispose()
            {
                MetadataRepository.Dispose();
                try
                {
                    if (Directory.Exists(Root))
                        Directory.Delete(Root, recursive: true);
                }
                catch
                {
                }
            }
        }

        private sealed class FixedRangeQueueEventJournal : IQueueEventJournal
        {
            private readonly long _baseOffset;
            private readonly long _tailOffset;

            public FixedRangeQueueEventJournal(long baseOffset, long tailOffset)
            {
                _baseOffset = baseOffset;
                _tailOffset = tailOffset;
            }

            public Task AppendAsync(QueueEventRecord record, CancellationToken ct = default)
                => throw new NotSupportedException();

            public Task AppendBatchAsync(IReadOnlyList<QueueEventRecord> records, CancellationToken ct = default)
                => throw new NotSupportedException();

            public Task<QueueEventReadBatch> ReadBatchAsync(
                string tenantId,
                long offset,
                int maxRecords,
                CancellationToken ct = default)
                => Task.FromResult(new QueueEventReadBatch(Array.Empty<QueueEventRecord>(), offset, reachedEndOfFile: true));

            public Task<long> CompactAsync(string tenantId, long processedOffset, CancellationToken ct = default)
                => throw new NotSupportedException();

            public Task<long> GetTailOffsetAsync(string tenantId, CancellationToken ct = default)
                => Task.FromResult(_tailOffset);

            public Task<long> GetBaseOffsetAsync(string tenantId, CancellationToken ct = default)
                => Task.FromResult(_baseOffset);

            public Task<IReadOnlyList<string>> GetTenantIdsAsync(CancellationToken ct = default)
                => Task.FromResult((IReadOnlyList<string>)Array.Empty<string>());
        }
    }
}
