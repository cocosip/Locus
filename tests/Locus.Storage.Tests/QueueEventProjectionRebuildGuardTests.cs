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

        private static async Task AssertRebuildRejectionLeavesExistingRowsAsync<TException>(
            Func<string, string?> createSnapshot,
            long baseOffset)
            where TException : Exception
        {
            const string tenantId = "tenant-rebuild-guard";
            const string fileKey = "existing-file";
            var root = Path.Combine(Path.GetTempPath(), $"locus-test-rebuild-guard-{Guid.NewGuid():N}");
            var metadataDirectory = Path.Combine(root, "metadata");
            var queueDirectory = Path.Combine(root, "queue");
            var volumeDirectory = Path.Combine(root, "volume");
            var fileSystem = new System.IO.Abstractions.FileSystem();

            try
            {
                fileSystem.Directory.CreateDirectory(metadataDirectory);
                fileSystem.Directory.CreateDirectory(queueDirectory);
                fileSystem.Directory.CreateDirectory(volumeDirectory);

                using var metadataRepository = new MetadataRepository(
                    fileSystem,
                    new Mock<ILogger<MetadataRepository>>().Object,
                    metadataDirectory,
                    enableBackgroundPersistence: false);

                var existing = new FileMetadata
                {
                    TenantId = tenantId,
                    FileKey = fileKey,
                    VolumeId = "vol-001",
                    PhysicalPath = Path.Combine(volumeDirectory, tenantId, "incoming", "existing.dcm"),
                    DirectoryPath = "/incoming",
                    FileSize = 3,
                    CreatedAt = DateTime.UtcNow,
                    Status = FileProcessingStatus.Pending
                };
                await metadataRepository.AddOrUpdateAsync(existing, CancellationToken.None);

                var snapshot = createSnapshot(tenantId);
                if (snapshot != null)
                {
                    var snapshotDirectory = fileSystem.Path.Combine(queueDirectory, tenantId);
                    fileSystem.Directory.CreateDirectory(snapshotDirectory);
                    fileSystem.File.WriteAllText(
                        fileSystem.Path.Combine(snapshotDirectory, "projection.snapshot.json"),
                        snapshot);
                }

                var journal = new FixedRangeQueueEventJournal(baseOffset, baseOffset + 50);
                using var service = new QueueEventProjectionService(
                    journal,
                    metadataRepository,
                    new Mock<ITenantQuotaManager>().Object,
                    new Mock<IDirectoryQuotaManager>().Object,
                    fileSystem,
                    new QueueEventJournalOptions
                    {
                        QueueDirectory = queueDirectory,
                        Enabled = true,
                        EnableProjection = true,
                        MaxRecordsPerTenantPerCycle = 16,
                        MaxTenantsPerCycle = 4,
                        BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                        IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                        MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1)
                    },
                    new Mock<ILogger<QueueEventProjectionService>>().Object);

                await Assert.ThrowsAsync<TException>(
                    () => service.RebuildTenantAsync(tenantId, CancellationToken.None));

                var remaining = await metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None);
                Assert.NotNull(remaining);
                Assert.Equal(FileProcessingStatus.Pending, remaining!.Status);
            }
            finally
            {
                try
                {
                    if (Directory.Exists(root))
                        Directory.Delete(root, recursive: true);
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
