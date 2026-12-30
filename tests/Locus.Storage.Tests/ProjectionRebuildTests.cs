using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Locus.Storage.Tests;

[Collection("sqlite-pool")]
public sealed class ProjectionRebuildTests : IDisposable
{
    private const string TenantId = "tenant-rebuild";
    private const string OtherTenantId = "tenant-other";
    private const string ExistingKey = "existing";
    private static readonly DateTime BaseTime = new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc);
    private readonly IFileSystem _fileSystem = new System.IO.Abstractions.FileSystem();
    private readonly string _metadataDirectory =
        Path.Combine(Path.GetTempPath(), $"locus-projection-rebuild-{Guid.NewGuid():N}");

    public ProjectionRebuildTests() => _fileSystem.Directory.CreateDirectory(_metadataDirectory);

    [Theory]
    [InlineData("WAL")]
    [InlineData("OFF")]
    public async Task PublishAsync_WhenMainInsertTriggerAborts_RollsBackAndKeepsOriginalRows(string journalMode)
    {
        var ct = TestContext.Current.CancellationToken;
        var options = new SqliteOptions { JournalMode = journalMode };
        using (var repository = CreateRepository(options))
        {
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Pending), ct);
            await CreatePublishFailureTriggerAsync(TenantId, "staged-new", ct);
            using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
            {
                stage.AddSnapshotFile(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Completed));
                stage.AddSnapshotFile(CreateMetadata(TenantId, "staged-new", FileProcessingStatus.Pending));
                await stage.FlushAsync(ct);
                var error = await Assert.ThrowsAsync<SqliteException>(() => stage.PublishAsync(ct));
                Assert.Contains("simulated projection publish failure", error.Message);
            }

            Assert.Equal(FileProcessingStatus.Pending, (await repository.GetAsync(TenantId, ExistingKey, ct))?.Status);
            Assert.Null(await repository.GetAsync(TenantId, "staged-new", ct));
        }
        using var reopened = CreateRepository(options);
        Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, ExistingKey, ct))?.Status);
        Assert.Null(await reopened.GetAsync(TenantId, "staged-new", ct));
        Assert.Single(await reopened.GetByTenantAsync(TenantId, ct));
    }

    [Fact]
    public async Task PublishAsync_WhenCompletedRowUnchanged_DoesNotReinsertOrTriggerInsert()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Completed), ct);
            var unchanged = await repository.GetAsync(TenantId, ExistingKey, ct);
            Assert.NotNull(unchanged);
            await CreatePublishFailureTriggerAsync(TenantId, ExistingKey, ct);
            using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
            {
                stage.AddSnapshotFile(unchanged!);
                await stage.FlushAsync(ct);
                await stage.PublishAsync(ct);
            }

            Assert.Equal(FileProcessingStatus.Completed, (await repository.GetAsync(TenantId, ExistingKey, ct))?.Status);
        }
        using var reopened = CreateRepository();
        Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, ExistingKey, ct))?.Status);
    }

    [Fact]
    public async Task PublishAsync_WhenNullableColumnsChange_UpdatesRowAndReopenSeesChanges()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            var existing = CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Completed);
            existing.LastError = null;
            existing.LastFailedAt = BaseTime.AddSeconds(5);
            await repository.AddOrUpdateAsync(existing, ct);
            var changed = existing.Clone();
            changed.LastError = "changed-error";
            changed.LastFailedAt = null;
            using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
            {
                stage.AddSnapshotFile(changed);
                await stage.FlushAsync(ct);
                await stage.PublishAsync(ct);
            }

            var current = await repository.GetAsync(TenantId, ExistingKey, ct);
            Assert.Equal("changed-error", current?.LastError);
            Assert.Null(current?.LastFailedAt);
        }
        using var reopened = CreateRepository();
        var persisted = await reopened.GetAsync(TenantId, ExistingKey, ct);
        Assert.Equal("changed-error", persisted?.LastError);
        Assert.Null(persisted?.LastFailedAt);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublishAsync_WhenSameTenantWritesDuringStaging_RejectsAndKeepsRows(bool useSecondRepository)
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            MetadataRepository? secondRepository = useSecondRepository ? CreateRepository() : null;
            try
            {
                await repository.AddOrUpdateAsync(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Pending), ct);
                using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
                {
                    stage.AddSnapshotFile(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Completed));
                    stage.AddSnapshotFile(CreateMetadata(TenantId, "staged-only", FileProcessingStatus.Pending));
                    await stage.FlushAsync(ct);
                    await (secondRepository ?? repository).AddOrUpdateAsync(
                        CreateMetadata(TenantId, "concurrent-new", FileProcessingStatus.Pending), ct);
                    await Assert.ThrowsAsync<InvalidOperationException>(() => stage.PublishAsync(ct));
                }

            }
            finally
            {
                secondRepository?.Dispose();
            }
        }
        using var reopened = CreateRepository();
        Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, ExistingKey, ct))?.Status);
        Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, "concurrent-new", ct))?.Status);
        Assert.Null(await reopened.GetAsync(TenantId, "staged-only", ct));
    }

    [Fact]
    public async Task PublishAsync_WhenOtherTenantWritesDuringStaging_SucceedsAndPublishesStagedState()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, "old-pending", FileProcessingStatus.Pending), ct);
            await repository.AddOrUpdateAsync(CreateMetadata(OtherTenantId, "other", FileProcessingStatus.Pending), ct);
            using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
            {
                stage.AddSnapshotFile(CreateMetadata(TenantId, "new-pending", FileProcessingStatus.Pending, 1));
                stage.AddSnapshotFile(CreateMetadata(TenantId, "new-cold", FileProcessingStatus.Completed, 2));
                await stage.FlushAsync(ct);
                await repository.AddOrUpdateAsync(
                    CreateMetadata(OtherTenantId, "other-concurrent", FileProcessingStatus.Pending, 3), ct);
                await stage.PublishAsync(ct);
            }

            Assert.Null(await repository.GetAsync(TenantId, "old-pending", ct));
            Assert.NotNull(await repository.GetAsync(TenantId, "new-pending", ct));
        }
        using var reopened = CreateRepository();
        Assert.Null(await reopened.GetAsync(TenantId, "old-pending", ct));
        Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, "new-pending", ct))?.Status);
        Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, "new-cold", ct))?.Status);
        Assert.NotNull(await reopened.GetAsync(OtherTenantId, "other-concurrent", ct));
        var allocated = await reopened.GetNextPendingFileAsync(TenantId, ct);
        Assert.Equal("new-pending", allocated?.FileKey);
        Assert.Equal(FileProcessingStatus.Processing, allocated?.Status);
    }

    [Fact]
    public async Task PublishAsync_WhenMixedChangesUseDifferentInsertionOrder_PublishesDeltasAndReopenMatches()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            var changed = CreateMetadata(TenantId, "changed-key", FileProcessingStatus.Completed, 1);
            changed.LastError = "old-error";
            changed.LastFailedAt = BaseTime.AddSeconds(5);
            await repository.AddOrUpdateAsync(changed, ct);
            await repository.AddOrUpdateAsync(
                CreateMetadata(TenantId, "unchanged-key", FileProcessingStatus.Completed, 2), ct);
            var unchanged = await repository.GetAsync(TenantId, "unchanged-key", ct);
            Assert.NotNull(unchanged);
            await repository.AddOrUpdateAsync(
                CreateMetadata(TenantId, "deleted-key", FileProcessingStatus.Pending, 3), ct);
            await CreatePublishFailureTriggerAsync(TenantId, "unchanged-key", ct);

            using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
            {
                stage.AddSnapshotFile(CreateMetadata(TenantId, "new-key", FileProcessingStatus.Pending, 4));
                var stagedChanged = changed.Clone();
                stagedChanged.LastError = null;
                stagedChanged.LastFailedAt = null;
                stage.AddSnapshotFile(stagedChanged);
                stage.AddSnapshotFile(unchanged!);
                await stage.FlushAsync(ct);
                await stage.PublishAsync(ct);
            }

            var current = await repository.GetAsync(TenantId, "changed-key", ct);
            Assert.NotNull(current);
            Assert.Null(current?.LastError);
            Assert.Null(current?.LastFailedAt);
            Assert.Equal(FileProcessingStatus.Completed, (await repository.GetAsync(TenantId, "unchanged-key", ct))?.Status);
            Assert.Null(await repository.GetAsync(TenantId, "deleted-key", ct));
            Assert.Equal(FileProcessingStatus.Pending, (await repository.GetAsync(TenantId, "new-key", ct))?.Status);
        }

        using var reopened = CreateRepository();
        var persistedChanged = await reopened.GetAsync(TenantId, "changed-key", ct);
        Assert.NotNull(persistedChanged);
        Assert.Null(persistedChanged?.LastError);
        Assert.Null(persistedChanged?.LastFailedAt);
        Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, "unchanged-key", ct))?.Status);
        Assert.Null(await reopened.GetAsync(TenantId, "deleted-key", ct));
        Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, "new-key", ct))?.Status);
        Assert.Equal(new[] { "changed-key", "new-key", "unchanged-key" }, (await reopened.GetByTenantAsync(TenantId, ct)).Select(x => x.FileKey).OrderBy(key => key, StringComparer.Ordinal));
    }

    [Fact]
    public async Task PublishAsync_WhenEmptyMainConcurrentInsertAfterFlush_RejectsAndKeepsExternalRow()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
            {
                stage.AddSnapshotFile(CreateMetadata(TenantId, "staged-empty", FileProcessingStatus.Pending, 1));
                await stage.FlushAsync(ct);
                await repository.AddOrUpdateAsync(
                    CreateMetadata(TenantId, "external-after-flush", FileProcessingStatus.Pending, 2), ct);
                await Assert.ThrowsAsync<InvalidOperationException>(() => stage.PublishAsync(ct));
            }

            Assert.Equal(FileProcessingStatus.Pending,
                (await repository.GetAsync(TenantId, "external-after-flush", ct))?.Status);
            Assert.Null(await repository.GetAsync(TenantId, "staged-empty", ct));
        }

        using var reopened = CreateRepository();
        Assert.Equal(FileProcessingStatus.Pending,
            (await reopened.GetAsync(TenantId, "external-after-flush", ct))?.Status);
        Assert.Null(await reopened.GetAsync(TenantId, "staged-empty", ct));
        Assert.Single(await reopened.GetByTenantAsync(TenantId, ct));
    }

    [Fact]
    public async Task PublishAsync_WhenSameTenantWritesBeforeFlush_RejectsAndKeepsRows()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Pending), ct);
            using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
            {
                stage.AddSnapshotFile(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Completed));
                stage.AddSnapshotFile(CreateMetadata(TenantId, "staged-before-flush", FileProcessingStatus.Pending, 1));
                await repository.AddOrUpdateAsync(
                    CreateMetadata(TenantId, "external-before-flush", FileProcessingStatus.Pending, 2), ct);
                await stage.FlushAsync(ct);
                await Assert.ThrowsAsync<InvalidOperationException>(() => stage.PublishAsync(ct));
            }

            Assert.Equal(FileProcessingStatus.Pending, (await repository.GetAsync(TenantId, ExistingKey, ct))?.Status);
            Assert.Equal(FileProcessingStatus.Pending,
                (await repository.GetAsync(TenantId, "external-before-flush", ct))?.Status);
            Assert.Null(await repository.GetAsync(TenantId, "staged-before-flush", ct));
        }

        using var reopened = CreateRepository();
        Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, ExistingKey, ct))?.Status);
        Assert.Equal(FileProcessingStatus.Pending,
            (await reopened.GetAsync(TenantId, "external-before-flush", ct))?.Status);
        Assert.Null(await reopened.GetAsync(TenantId, "staged-before-flush", ct));
    }

    [Fact]
    public async Task Staging_RejectsDuplicate_AndCancelledPublishKeepsExistingRows()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Pending), ct);
            using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
            {
                var staged = CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Completed);
                stage.AddSnapshotFile(staged);
                Assert.Throws<InvalidDataException>(() => stage.AddSnapshotFile(staged.Clone()));
                stage.AddSnapshotFile(CreateMetadata(TenantId, "staged-only", FileProcessingStatus.Pending));
                await stage.FlushAsync(ct);
                using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                cts.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stage.PublishAsync(cts.Token));
            }

            Assert.Equal(FileProcessingStatus.Pending, (await repository.GetAsync(TenantId, ExistingKey, ct))?.Status);
            Assert.Null(await repository.GetAsync(TenantId, "staged-only", ct));
        }
        using var reopened = CreateRepository();
        Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, ExistingKey, ct))?.Status);
        Assert.Null(await reopened.GetAsync(TenantId, "staged-only", ct));
    }

    [Fact]
    public async Task Baseline_SparseMixedDeleteChangeAddAndRepeatedRestore_PublishesAndReopenMatches()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            var changed = CreateMetadata(TenantId, "changed-key", FileProcessingStatus.Completed, 1);
            changed.LastError = "old-error";
            changed.LastFailedAt = BaseTime.AddSeconds(5);
            await repository.AddOrUpdateAsync(changed, ct);
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, "unchanged-key", FileProcessingStatus.Completed, 2), ct);
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, "deleted-key", FileProcessingStatus.Pending, 3), ct);
            var restored = CreateMetadata(TenantId, "restored-key", FileProcessingStatus.Completed, 4);
            restored.LastError = "original-error";
            await repository.AddOrUpdateAsync(restored, ct);
            await CreatePublishFailureTriggerAsync(TenantId, "unchanged-key", ct);

            var digest = CreateDigest(0x11);
            using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
            {
                Assert.Equal(4, snapshot.CountRows(ct));
                snapshot.TryRegisterBaseline(digest, 0, 4, new Dictionary<string, int> { ["/"] = 4 });
            }

            var baseChanged = await repository.GetAsync(TenantId, "changed-key", ct);
            var baseRestored = await repository.GetAsync(TenantId, "restored-key", ct);
            Assert.NotNull(baseChanged);
            Assert.NotNull(baseRestored);

            using var stage = repository.BeginProjectionRebuild(TenantId, ct);
            Assert.Equal(digest, stage.GetBaselineDigest(0, 0));
            Assert.True(stage.TryStageBaseline(digest, ct));

            Assert.True(await stage.RemoveProjectedFileAsync("deleted-key", ct));
            var changedStaged = baseChanged!.Clone();
            changedStaged.LastError = null;
            changedStaged.LastFailedAt = null;
            await stage.UpsertProjectedFileAsync(changedStaged, ct);
            var intermediate = baseRestored!.Clone();
            intermediate.LastError = "intermediate-error";
            await stage.UpsertProjectedFileAsync(intermediate, ct);
            await stage.UpsertProjectedFileAsync(baseRestored.Clone(), ct);
            await stage.UpsertProjectedFileAsync(CreateMetadata(TenantId, "new-key", FileProcessingStatus.Pending, 5), ct);

            await stage.FlushAsync(ct);
            Assert.Equal("old-error", (await repository.GetAsync(TenantId, "changed-key", ct))?.LastError);
            Assert.NotNull(await repository.GetAsync(TenantId, "deleted-key", ct));
            Assert.Null(await repository.GetAsync(TenantId, "new-key", ct));
            await stage.PublishAsync(ct);

            var currentChanged = await repository.GetAsync(TenantId, "changed-key", ct);
            Assert.NotNull(currentChanged);
            Assert.Null(currentChanged?.LastError);
            Assert.Null(currentChanged?.LastFailedAt);
            Assert.Equal(FileProcessingStatus.Completed, (await repository.GetAsync(TenantId, "unchanged-key", ct))?.Status);
            Assert.Equal("original-error", (await repository.GetAsync(TenantId, "restored-key", ct))?.LastError);
            Assert.Null(await repository.GetAsync(TenantId, "deleted-key", ct));
            Assert.Equal(FileProcessingStatus.Pending, (await repository.GetAsync(TenantId, "new-key", ct))?.Status);
        }

        using var reopened = CreateRepository();
        var persistedChanged = await reopened.GetAsync(TenantId, "changed-key", ct);
        Assert.NotNull(persistedChanged);
        Assert.Null(persistedChanged?.LastError);
        Assert.Null(persistedChanged?.LastFailedAt);
        Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, "unchanged-key", ct))?.Status);
        Assert.Equal("original-error", (await reopened.GetAsync(TenantId, "restored-key", ct))?.LastError);
        Assert.Null(await reopened.GetAsync(TenantId, "deleted-key", ct));
        Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, "new-key", ct))?.Status);
    }

    [Fact]
    public async Task Baseline_WhenMainChangedAfterRegistration_SparseStagesFirstImageAndPublishesReplay()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            var changedFirst = CreateMetadata(TenantId, "changed-key", FileProcessingStatus.Pending, 1);
            changedFirst.LastError = "first-image";
            await repository.AddOrUpdateAsync(changedFirst, ct);
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, "removed-key", FileProcessingStatus.Completed, 2), ct);
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, "unchanged-key", FileProcessingStatus.Completed, 3), ct);
            await CreatePublishFailureTriggerAsync(TenantId, "unchanged-key", ct);

            var digest = CreateDigest(0x21);
            using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
            {
                Assert.Equal(3, snapshot.CountRows(ct));
                snapshot.TryRegisterBaseline(digest, 0, 3, counts: null);
            }

            var changedSecond = CreateMetadata(TenantId, "changed-key", FileProcessingStatus.Processing, 1);
            changedSecond.LastError = "second-image";
            await repository.AddOrUpdateAsync(changedSecond, ct);
            var changedFinal = CreateMetadata(TenantId, "changed-key", FileProcessingStatus.Completed, 1);
            changedFinal.LastError = "final-image";
            await repository.AddOrUpdateAsync(changedFinal, ct);
            Assert.True(await repository.RemoveAsync(TenantId, "removed-key", ct));
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, "added-key", FileProcessingStatus.Pending, 4), ct);

            var persistedChanged = await repository.GetAsync(TenantId, "changed-key", ct);
            var persistedAdded = await repository.GetAsync(TenantId, "added-key", ct);
            Assert.NotNull(persistedChanged);
            Assert.NotNull(persistedAdded);

            using var stage = repository.BeginProjectionRebuild(TenantId, ct);
            Assert.Equal(digest, stage.GetBaselineDigest(0, 0));
            Assert.True(stage.TryStageBaseline(digest, ct));

            var restoredChanged = await stage.TryGetProjectedFileAsync("changed-key", ct);
            Assert.NotNull(restoredChanged);
            Assert.Equal(FileProcessingStatus.Pending, restoredChanged?.Status);
            Assert.Equal("first-image", restoredChanged?.LastError);
            var restoredRemoved = await stage.TryGetProjectedFileAsync("removed-key", ct);
            Assert.NotNull(restoredRemoved);
            Assert.Equal(FileProcessingStatus.Completed, restoredRemoved?.Status);
            Assert.Null(await stage.TryGetProjectedFileAsync("added-key", ct));

            await stage.UpsertProjectedFileAsync(persistedChanged!, ct);
            Assert.True(await stage.RemoveProjectedFileAsync("removed-key", ct));
            await stage.UpsertProjectedFileAsync(persistedAdded!, ct);
            await stage.FlushAsync(ct);
            await stage.PublishAsync(ct);

            Assert.Equal("final-image", (await repository.GetAsync(TenantId, "changed-key", ct))?.LastError);
            Assert.Null(await repository.GetAsync(TenantId, "removed-key", ct));
            Assert.Equal(FileProcessingStatus.Pending, (await repository.GetAsync(TenantId, "added-key", ct))?.Status);
            Assert.Equal(FileProcessingStatus.Completed, (await repository.GetAsync(TenantId, "unchanged-key", ct))?.Status);
        }

        using var reopened = CreateRepository();
        Assert.Equal("final-image", (await reopened.GetAsync(TenantId, "changed-key", ct))?.LastError);
        Assert.Null(await reopened.GetAsync(TenantId, "removed-key", ct));
        Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, "added-key", ct))?.Status);
        Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, "unchanged-key", ct))?.Status);
    }

    [Fact]
    public async Task Baseline_SparseJournalUntouchedGetUpsertAndRemoveReread_DoesNotResurrect()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, "untouched-upsert", FileProcessingStatus.Pending, 1), ct);
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, "untouched-remove", FileProcessingStatus.Completed, 2), ct);
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, "kept-key", FileProcessingStatus.Completed, 3), ct);

            var digest = CreateDigest(0x31);
            using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
            {
                Assert.Equal(3, snapshot.CountRows(ct));
                snapshot.TryRegisterBaseline(digest, 0, 3, counts: null);
            }

            var originalUpsert = await repository.GetAsync(TenantId, "untouched-upsert", ct);
            Assert.NotNull(originalUpsert);
            using var stage = repository.BeginProjectionRebuild(TenantId, ct);
            Assert.Equal(digest, stage.GetBaselineDigest(0, 0));
            Assert.True(stage.TryStageBaseline(digest, ct));

            var loaded = await stage.TryGetProjectedFileAsync("untouched-upsert", ct);
            Assert.NotNull(loaded);
            Assert.Equal(FileProcessingStatus.Pending, loaded?.Status);
            var updated = originalUpsert!.Clone();
            updated.Status = FileProcessingStatus.Completed;
            updated.LastError = "journal-updated";
            await stage.UpsertProjectedFileAsync(updated, ct);
            Assert.True(await stage.RemoveProjectedFileAsync("untouched-remove", ct));
            Assert.Null(await stage.TryGetProjectedFileAsync("untouched-remove", ct));

            await stage.FlushAsync(ct);
            Assert.Equal(FileProcessingStatus.Pending, (await repository.GetAsync(TenantId, "untouched-upsert", ct))?.Status);
            Assert.NotNull(await repository.GetAsync(TenantId, "untouched-remove", ct));
            await stage.PublishAsync(ct);

            var currentUpsert = await repository.GetAsync(TenantId, "untouched-upsert", ct);
            Assert.NotNull(currentUpsert);
            Assert.Equal(FileProcessingStatus.Completed, currentUpsert?.Status);
            Assert.Equal("journal-updated", currentUpsert?.LastError);
            Assert.Null(await repository.GetAsync(TenantId, "untouched-remove", ct));
            Assert.Equal(FileProcessingStatus.Completed, (await repository.GetAsync(TenantId, "kept-key", ct))?.Status);
        }

        using var reopened = CreateRepository();
        var persistedUpsert = await reopened.GetAsync(TenantId, "untouched-upsert", ct);
        Assert.NotNull(persistedUpsert);
        Assert.Equal(FileProcessingStatus.Completed, persistedUpsert?.Status);
        Assert.Equal("journal-updated", persistedUpsert?.LastError);
        Assert.Null(await reopened.GetAsync(TenantId, "untouched-remove", ct));
        Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, "kept-key", ct))?.Status);
    }

    [Fact]
    public async Task Baseline_WhenSecondRepositoryCommitsAfterRegistration_IsRejectedAndFallbackPublishes()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Pending), ct);
            var digest = CreateDigest(0x41);
            using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
            {
                snapshot.TryRegisterBaseline(digest, 0, 1, new Dictionary<string, int> { ["/"] = 1 });
            }

            using var secondRepository = CreateRepository();
            await secondRepository.AddOrUpdateAsync(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Completed), ct);
            await secondRepository.AddOrUpdateAsync(
                CreateMetadata(TenantId, "external-key", FileProcessingStatus.Completed, 1), ct);

            using var stage = repository.BeginProjectionRebuild(TenantId, ct);
            AssertBaselineRejected(stage, digest, ct);
            using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
            {
                foreach (var row in snapshot.ReadRows(ct))
                    stage.AddSnapshotFile(row);
            }

            await stage.FlushAsync(ct);
            await stage.PublishAsync(ct);
            Assert.Equal(FileProcessingStatus.Completed, (await repository.GetAsync(TenantId, ExistingKey, ct))?.Status);
            Assert.Equal(FileProcessingStatus.Completed, (await repository.GetAsync(TenantId, "external-key", ct))?.Status);
        }

        using var reopened = CreateRepository();
        Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, ExistingKey, ct))?.Status);
        Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, "external-key", ct))?.Status);
    }

    [Fact]
    public async Task Baseline_WhenDigestMismatch_RejectsStagingAndFallsBackToFullSnapshot()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            await repository.AddOrUpdateAsync(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Pending), ct);
            var digest = CreateDigest(0x51);
            using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
            {
                snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
            }

            using var stage = repository.BeginProjectionRebuild(TenantId, ct);
            Assert.Equal(digest, stage.GetBaselineDigest(0, 0));
            Assert.False(stage.TryStageBaseline(CreateDigest(0x52), ct));
            stage.AddSnapshotFile(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Completed));
            await stage.FlushAsync(ct);
            await stage.PublishAsync(ct);
            Assert.Equal(FileProcessingStatus.Completed, (await repository.GetAsync(TenantId, ExistingKey, ct))?.Status);
        }

        using var reopened = CreateRepository();
        Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, ExistingKey, ct))?.Status);
    }

    [Fact]
    public async Task Baseline_WhenWriteOccursDuringSnapshotBeforeRegistration_IsNotRegistered()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = CreateRepository();
        await repository.AddOrUpdateAsync(CreateMetadata(TenantId, ExistingKey, FileProcessingStatus.Pending), ct);
        var digest = CreateDigest(0x61);
        using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
        {
            await repository.AddOrUpdateAsync(
                CreateMetadata(TenantId, "written-during-snapshot", FileProcessingStatus.Completed, 1), ct);
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        using var stage = repository.BeginProjectionRebuild(TenantId, ct);
        AssertBaselineRejected(stage, digest, ct);
    }

    [Fact]
    public async Task Baseline_WhenWatchExceedsBoundedRows_IsRejected()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = new CapturingMetadataRepository(_fileSystem, _metadataDirectory);
        await repository.AddOrUpdateAsync(CreateMetadata(TenantId, "seed", FileProcessingStatus.Pending), ct);
        await repository.GetAsync(TenantId, "seed", ct);
        var connection = repository.Connection!;
        using (var insert = connection.CreateCommand())
        {
            insert.CommandText =
                "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 4096) " +
                "INSERT INTO files (file_key, tenant_id, volume_id, physical_path, directory_path, file_size, created_at, status) " +
                "SELECT 'bulk-' || n, @tenantId, 'volume-001', '/test/bulk-' || n || '.dat', '/', 1024, " +
                "'2025-01-01T00:00:00.0000000Z', 0 FROM seq;";
            insert.Parameters.AddWithValue("@tenantId", TenantId);
            await insert.ExecuteNonQueryAsync(ct);
        }

        var digest = CreateDigest(0x71);
        using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
        {
            Assert.Equal(4097, snapshot.CountRows(ct));
            snapshot.TryRegisterBaseline(digest, 0, 4097, counts: null);
        }

        using (var update = connection.CreateCommand())
        {
            update.CommandText =
                "UPDATE files SET retry_count = retry_count + 1 WHERE tenant_id = @tenantId;";
            update.Parameters.AddWithValue("@tenantId", TenantId);
            await update.ExecuteNonQueryAsync(ct);
        }

        using var stage = repository.BeginProjectionRebuild(TenantId, ct);
        AssertBaselineRejected(stage, digest, ct);
    }

    [Fact]
    public async Task Baseline_WhenWriteReplacesOversizedRow_InvalidatesWatchWithoutRetainingOversizedUndo()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = new CapturingMetadataRepository(_fileSystem, _metadataDirectory);
        const string oversizedKey = "oversized";
        var oversized = CreateMetadata(TenantId, oversizedKey, FileProcessingStatus.Completed);
        oversized.LastError = new string('x', (8 * 1024 * 1024) + 1);
        await repository.AddOrUpdateAsync(oversized, ct);

        var digest = CreateDigest(0x81);
        using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
        {
            Assert.Equal(1, snapshot.CountRows(ct));
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        var updated = oversized.Clone();
        updated.LastError = "updated-error";
        await repository.AddOrUpdateAsync(updated, ct);

        var connection = repository.Connection!;
        using (var watch = connection.CreateCommand())
        {
            watch.CommandText =
                "SELECT (SELECT valid FROM temp.projection_watch), " +
                "(SELECT COUNT(*) FROM temp.projection_undo WHERE file_key = @fileKey), " +
                "(SELECT COUNT(*) FROM temp.projection_undo " +
                " WHERE COALESCE(length(CAST(last_error AS BLOB)), 0) > 8388608);";
            watch.Parameters.AddWithValue("@fileKey", oversizedKey);
            using var reader = watch.ExecuteReader();
            Assert.True(reader.Read());
            Assert.Equal(0L, reader.GetInt64(0));
            Assert.Equal(0L, reader.GetInt64(1));
            Assert.Equal(0L, reader.GetInt64(2));
        }

        using (var persisted = connection.CreateCommand())
        {
            persisted.CommandText = "SELECT last_error FROM main.files WHERE file_key = @fileKey;";
            persisted.Parameters.AddWithValue("@fileKey", oversizedKey);
            Assert.Equal("updated-error", persisted.ExecuteScalar() as string);
        }

        using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
            AssertBaselineRejected(stage, digest, ct);
        Assert.Equal("updated-error", (await repository.GetAsync(TenantId, oversizedKey, ct))?.LastError);
    }

    private static void AssertBaselineRejected(
        MetadataRepository.ProjectionRebuild stage,
        byte[] digest,
        CancellationToken ct)
    {
        var eligible = stage.GetBaselineDigest(0, 0);
        if (eligible == null)
            return;
        Assert.False(stage.TryStageBaseline(digest, ct));
    }

    private static byte[] CreateDigest(byte seed)
    {
        var digest = new byte[32];
        for (var i = 0; i < digest.Length; i++)
            digest[i] = (byte)(seed + i);
        return digest;
    }

    private MetadataRepository CreateRepository(SqliteOptions? sqliteOptions = null)
    {
        return new MetadataRepository(
            _fileSystem,
            NullLogger<MetadataRepository>.Instance,
            _metadataDirectory,
            sqliteOptions,
            enableBackgroundPersistence: false);
    }

    private async Task CreatePublishFailureTriggerAsync(string tenantId, string fileKey, CancellationToken ct)
    {
        var databasePath = Path.Combine(_metadataDirectory, tenantId, "metadata.db");
        using var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadWrite;Pooling=False");
        await connection.OpenAsync(ct);
        using var command = connection.CreateCommand();
        command.CommandText = "CREATE TRIGGER fail_projection_publish BEFORE INSERT ON files " +
            $"WHEN NEW.file_key = '{fileKey}' " +
            "BEGIN SELECT RAISE(ABORT, 'simulated projection publish failure'); END;";
        await command.ExecuteNonQueryAsync(ct);
    }

    private static FileMetadata CreateMetadata(string tenantId, string fileKey, FileProcessingStatus status, int secondsOffset = 0)
    {
        return new FileMetadata
        {
            FileKey = fileKey,
            TenantId = tenantId,
            VolumeId = "volume-001",
            PhysicalPath = $"/test/{tenantId}/{fileKey}.dat",
            DirectoryPath = "/",
            FileSize = 1024,
            Status = status,
            CreatedAt = BaseTime.AddSeconds(secondsOffset)
        };
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try
        {
            if (_fileSystem.Directory.Exists(_metadataDirectory))
                _fileSystem.Directory.Delete(_metadataDirectory, recursive: true);
        }
        catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
        {
            // Best-effort cleanup of the temporary metadata directory.
        }
    }

    private sealed class CapturingMetadataRepository : MetadataRepository
    {
        public CapturingMetadataRepository(IFileSystem fileSystem, string metadataDirectory)
            : base(
                fileSystem,
                NullLogger<MetadataRepository>.Instance,
                metadataDirectory,
                sqliteOptions: null,
                enableBackgroundPersistence: false)
        {
        }

        public SqliteConnection? Connection { get; private set; }

        protected override SqliteConnection OpenAndInitializeConnection(string dbPath)
        {
            var connection = base.OpenAndInitializeConnection(dbPath);
            Connection = connection;
            return connection;
        }
    }
}
