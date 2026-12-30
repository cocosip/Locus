using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Locus.Storage.Tests
{
    public sealed class ProjectionSnapshotSourceTests : IDisposable
    {
        private const string TenantId = "tenant-snapshot";
        private readonly IFileSystem _fileSystem = new System.IO.Abstractions.FileSystem();
        private readonly string _metadataDirectory =
            Path.Combine(Path.GetTempPath(), $"locus-projection-snapshot-{Guid.NewGuid():N}");
        private readonly List<MetadataRepository> _repositories = new List<MetadataRepository>();

        public ProjectionSnapshotSourceTests()
        {
            _fileSystem.Directory.CreateDirectory(_metadataDirectory);
        }

        [Fact]
        public async Task OpenProjectionSnapshot_StreamsPersistedHotAndColdWriteBehindRowsInOrder()
        {
            var repository = CreateRepository();
            var baseTime = new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc);
            var ct = TestContext.Current.CancellationToken;

            await repository.AddOrUpdateAsync(
                CreateMetadata("pending", FileProcessingStatus.Pending, baseTime.AddSeconds(2)), ct);
            await repository.AddOrUpdateAsync(
                CreateMetadata("completed", FileProcessingStatus.Completed, baseTime), ct);
            await repository.AddOrUpdateAsync(
                CreateMetadata("processing", FileProcessingStatus.Processing, baseTime.AddSeconds(1)), ct);
            await repository.AddOrUpdateAsync(
                CreateMetadata("failed", FileProcessingStatus.Failed, baseTime.AddSeconds(1)), ct);

            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            var rows = snapshot.ReadRows(ct).ToList();

            Assert.Equal(
                new[] { "completed", "failed", "processing", "pending" },
                rows.Select(row => row.FileKey));
            Assert.Equal(
                new[]
                {
                    FileProcessingStatus.Completed,
                    FileProcessingStatus.Failed,
                    FileProcessingStatus.Processing,
                    FileProcessingStatus.Pending
                },
                rows.Select(row => row.Status));
            Assert.All(rows, row => Assert.Equal(TenantId, row.TenantId));
        }

        [Fact]
        public async Task OpenProjectionSnapshot_AfterOpen_KeepsWalViewWhileWritesAndDeletesCommit()
        {
            var repository = CreateRepository();
            var baseTime = new DateTime(2025, 2, 1, 0, 0, 0, DateTimeKind.Utc);
            var ct = TestContext.Current.CancellationToken;

            await repository.AddOrUpdateAsync(
                CreateMetadata("kept", FileProcessingStatus.Pending, baseTime.AddSeconds(1)), ct);
            await repository.AddOrUpdateAsync(
                CreateMetadata("removed", FileProcessingStatus.Completed, baseTime.AddSeconds(2)), ct);

            using var original = repository.OpenProjectionSnapshot(TenantId, ct);

            // These changes commit after the original WAL read snapshot is pinned and before
            // any row from that snapshot has been enumerated.
            await repository.AddOrUpdateAsync(
                CreateMetadata("kept", FileProcessingStatus.Completed, baseTime.AddSeconds(1)), ct);
            await repository.AddOrUpdateAsync(
                CreateMetadata("added", FileProcessingStatus.Pending, baseTime.AddSeconds(3)), ct);
            Assert.True(await repository.RemoveAsync(TenantId, "removed", ct));

            using var fresh = repository.OpenProjectionSnapshot(TenantId, ct);

            var originalRows = original.ReadRows(ct).ToList();
            Assert.Equal(new[] { "kept", "removed" }, originalRows.Select(row => row.FileKey));
            Assert.Equal(FileProcessingStatus.Pending, originalRows[0].Status);
            Assert.Equal(FileProcessingStatus.Completed, originalRows[1].Status);

            var freshRows = fresh.ReadRows(ct).ToList();
            Assert.Equal(new[] { "kept", "added" }, freshRows.Select(row => row.FileKey));
            Assert.Equal(FileProcessingStatus.Completed, freshRows[0].Status);
            Assert.Equal(FileProcessingStatus.Pending, freshRows[1].Status);
        }

        [Fact]
        public void OpenProjectionSnapshot_WhenTokenAlreadyCancelled_ThrowsOperationCanceled()
        {
            var repository = CreateRepository();
            using var cts = new CancellationTokenSource();
            cts.Cancel();

            Assert.ThrowsAny<OperationCanceledException>(
                () => repository.OpenProjectionSnapshot(TenantId, cts.Token));
        }

        [Fact]
        public async Task ReadRows_WhenCancelledMidStream_ThrowsAndLaterSnapshotStillWorks()
        {
            var repository = CreateRepository();
            var baseTime = new DateTime(2025, 3, 1, 0, 0, 0, DateTimeKind.Utc);
            var ct = TestContext.Current.CancellationToken;

            await repository.AddOrUpdateAsync(
                CreateMetadata("first", FileProcessingStatus.Pending, baseTime), ct);
            await repository.AddOrUpdateAsync(
                CreateMetadata("second", FileProcessingStatus.Processing, baseTime.AddSeconds(1)), ct);

            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            using var cts = new CancellationTokenSource();
            using (var enumerator = snapshot.ReadRows(cts.Token).GetEnumerator())
            {
                Assert.True(enumerator.MoveNext());
                Assert.Equal("first", enumerator.Current.FileKey);

                cts.Cancel();
                Assert.ThrowsAny<OperationCanceledException>(() => enumerator.MoveNext());
            }

            using var fresh = repository.OpenProjectionSnapshot(TenantId, ct);
            Assert.Equal(
                new[] { "first", "second" },
                fresh.ReadRows(ct).Select(row => row.FileKey));
        }

        [Fact]
        public async Task OpenProjectionSnapshot_WhenTenantHasOutstandingPersistence_FailsSafely()
        {
            var repository = CreateRepository();
            var baseTime = new DateTime(2025, 4, 1, 0, 0, 0, DateTimeKind.Utc);
            var ct = TestContext.Current.CancellationToken;

            await repository.AddOrUpdateAsync(
                CreateMetadata("baseline", FileProcessingStatus.Completed, baseTime), ct);

            var batch = repository.BeginProjectionBatch(TenantId);
            await batch.UpsertProjectedFileAsync(
                CreateMetadata("staged", FileProcessingStatus.Pending, baseTime.AddSeconds(1)), ct);

            var exception = Assert.Throws<InvalidOperationException>(
                () => repository.OpenProjectionSnapshot(TenantId, ct));
            Assert.Contains("outstanding", exception.Message);

            ((IDisposable)batch).Dispose();

            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            var row = Assert.Single(snapshot.ReadRows(ct));
            Assert.Equal("baseline", row.FileKey);
        }

        [Fact]
        public async Task OpenProjectionSnapshot_CountAndActiveQuotas_ArePinnedAndNormalized()
        {
            var repository = CreateRepository();
            var baseTime = new DateTime(2025, 5, 1, 0, 0, 0, DateTimeKind.Utc);
            var ct = TestContext.Current.CancellationToken;

            var rows = new[]
            {
                CreateMetadata("alpha-pending", FileProcessingStatus.Pending, baseTime.AddSeconds(1), "/alpha"),
                CreateMetadata("alpha-processing", FileProcessingStatus.Processing, baseTime.AddSeconds(2), "alpha"),
                CreateMetadata("alpha-completed", FileProcessingStatus.Completed, baseTime.AddSeconds(3), "//alpha/"),
                CreateMetadata("alpha-failed", FileProcessingStatus.Failed, baseTime.AddSeconds(4), "/alpha/sub/.."),
                CreateMetadata("beta-delete-requested", FileProcessingStatus.DeleteRequested, baseTime.AddSeconds(5), "/beta"),
                CreateMetadata("beta-permanently-failed", FileProcessingStatus.PermanentlyFailed, baseTime.AddSeconds(6), @"\beta\"),
                CreateMetadata("excluded-delete-succeeded", FileProcessingStatus.DeleteSucceeded, baseTime.AddSeconds(7), "/alpha"),
                CreateMetadata("excluded-dead-lettered", FileProcessingStatus.DeadLettered, baseTime.AddSeconds(8), "/gamma")
            };
            foreach (var row in rows)
                await repository.AddOrUpdateAsync(row, ct);

            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);

            await repository.AddOrUpdateAsync(
                CreateMetadata("alpha-pending", FileProcessingStatus.DeadLettered, baseTime.AddSeconds(1), "/alpha"), ct);
            await repository.AddOrUpdateAsync(
                CreateMetadata("post-open", FileProcessingStatus.Pending, baseTime.AddSeconds(9), "/gamma"), ct);

            Assert.Equal(rows.Length, snapshot.CountRows(ct));
            var counts = new Dictionary<string, int>(StringComparer.Ordinal);
            Assert.Equal(6, snapshot.AccumulateActiveQuotas(counts, ct));
            Assert.Equal(4, counts["/alpha"]);
            Assert.Equal(2, counts["/beta"]);
            Assert.False(counts.ContainsKey("/gamma"));

            using var fresh = repository.OpenProjectionSnapshot(TenantId, ct);
            Assert.Equal(rows.Length + 1, fresh.CountRows(ct));
            var freshCounts = new Dictionary<string, int>(StringComparer.Ordinal);
            Assert.Equal(6, fresh.AccumulateActiveQuotas(freshCounts, ct));
            Assert.Equal(3, freshCounts["/alpha"]);
            Assert.Equal(2, freshCounts["/beta"]);
            Assert.Equal(1, freshCounts["/gamma"]);
        }

        public void Dispose()
        {
            foreach (var repository in _repositories)
                repository.Dispose();

            try
            {
                if (_fileSystem.Directory.Exists(_metadataDirectory))
                    _fileSystem.Directory.Delete(_metadataDirectory, recursive: true);
            }
            catch
            {
                // Ignore cleanup failures in tests.
            }
        }

        private MetadataRepository CreateRepository()
        {
            var repository = new MetadataRepository(
                _fileSystem,
                NullLogger<MetadataRepository>.Instance,
                _metadataDirectory,
                enableBackgroundPersistence: true,
                persistenceIntervalSeconds: 600);
            _repositories.Add(repository);
            return repository;
        }

        private static FileMetadata CreateMetadata(
            string fileKey,
            FileProcessingStatus status,
            DateTime createdAt,
            string directoryPath = "/")
        {
            return new FileMetadata
            {
                FileKey = fileKey,
                TenantId = TenantId,
                VolumeId = "volume-001",
                PhysicalPath = $"/test/{fileKey}.dat",
                DirectoryPath = directoryPath,
                FileSize = 1024,
                Status = status,
                CreatedAt = createdAt
            };
        }
    }
}
