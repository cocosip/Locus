using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Locus.Storage.Tests;

[Collection("sqlite-pool")]
public sealed class DurableBaselineTests : IDisposable
{
    private const string TenantId = "tenant-durable";
    private static readonly DateTime BaseTime = new(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc);
    private readonly IFileSystem _fileSystem = new System.IO.Abstractions.FileSystem();
    private readonly string _metadataDirectory =
        Path.Combine(Path.GetTempPath(), $"locus-durable-baseline-{Guid.NewGuid():N}");

    public DurableBaselineTests() => _fileSystem.Directory.CreateDirectory(_metadataDirectory);

    [Fact]
    public async Task RecoverAfterReopen_StagesPersistedUndoAndPublishes()
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0x11);
        using (var repository = CreateRepository(durableEnabled: true))
        {
            var changed = CreateMetadata("changed-key", FileProcessingStatus.Completed, 1);
            changed.LastError = "first-error";
            await repository.AddOrUpdateAsync(changed, ct);
            await repository.AddOrUpdateAsync(CreateMetadata("removed-key", FileProcessingStatus.Completed, 2), ct);
            await repository.AddOrUpdateAsync(CreateMetadata("unchanged-key", FileProcessingStatus.Completed, 3), ct);

            using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
            {
                Assert.Equal(3, snapshot.CountRows(ct));
                snapshot.TryRegisterBaseline(digest, 0, 3, new Dictionary<string, int> { ["/"] = 3 });
            }

            var updated = changed.Clone();
            updated.Status = FileProcessingStatus.Pending;
            updated.LastError = "second-error";
            await repository.AddOrUpdateAsync(updated, ct);
            Assert.True(await repository.RemoveAsync(TenantId, "removed-key", ct));
            await repository.AddOrUpdateAsync(CreateMetadata("added-key", FileProcessingStatus.Pending, 4), ct);
        }

        using (var reopened = CreateRepository(durableEnabled: true))
        {
            using var stage = reopened.BeginProjectionRebuild(TenantId, ct);
            Assert.Equal(digest, stage.GetBaselineDigest(0, 0));
            Assert.True(stage.TryStageBaseline(digest, ct));

            var stagedChanged = await stage.TryGetProjectedFileAsync("changed-key", ct);
            Assert.NotNull(stagedChanged);
            Assert.Equal(FileProcessingStatus.Completed, stagedChanged!.Status);
            Assert.Equal("first-error", stagedChanged.LastError);
            var stagedRemoved = await stage.TryGetProjectedFileAsync("removed-key", ct);
            Assert.NotNull(stagedRemoved);
            Assert.Null(await stage.TryGetProjectedFileAsync("added-key", ct));

            var finalChanged = await reopened.GetAsync(TenantId, "changed-key", ct);
            var finalAdded = await reopened.GetAsync(TenantId, "added-key", ct);
            Assert.NotNull(finalChanged);
            Assert.NotNull(finalAdded);
            await stage.UpsertProjectedFileAsync(finalChanged!, ct);
            Assert.True(await stage.RemoveProjectedFileAsync("removed-key", ct));
            await stage.UpsertProjectedFileAsync(finalAdded!, ct);
            await stage.FlushAsync(ct);
            await stage.PublishAsync(ct);

            Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, "changed-key", ct))?.Status);
            Assert.Null(await reopened.GetAsync(TenantId, "removed-key", ct));
            Assert.Equal(FileProcessingStatus.Pending, (await reopened.GetAsync(TenantId, "added-key", ct))?.Status);
            Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, "unchanged-key", ct))?.Status);
        }

        using var verified = CreateRepository(durableEnabled: true);
        Assert.Equal(FileProcessingStatus.Pending, (await verified.GetAsync(TenantId, "changed-key", ct))?.Status);
        Assert.Null(await verified.GetAsync(TenantId, "removed-key", ct));
        Assert.Equal(FileProcessingStatus.Pending, (await verified.GetAsync(TenantId, "added-key", ct))?.Status);
        Assert.Equal(FileProcessingStatus.Completed, (await verified.GetAsync(TenantId, "unchanged-key", ct))?.Status);
    }

    [Fact]
    public async Task Recover_WhenSecondConnectionWritesTrackedChanges_Succeeds()
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0x21);
        using var first = CreateRepository(durableEnabled: true);
        await first.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Pending, 1), ct);
        using (var snapshot = first.OpenProjectionSnapshot(TenantId, ct))
        {
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        using (var second = CreateRepository(durableEnabled: false))
        {
            var changed = CreateMetadata("existing", FileProcessingStatus.Completed, 1);
            changed.LastError = "second-connection";
            await second.AddOrUpdateAsync(changed, ct);
            await second.AddOrUpdateAsync(CreateMetadata("added", FileProcessingStatus.Pending, 2), ct);
        }

        using var stage = first.BeginProjectionRebuild(TenantId, ct);
        Assert.Equal(digest, stage.GetBaselineDigest(0, 0));
        Assert.True(stage.TryStageBaseline(digest, ct));
        var restored = await stage.TryGetProjectedFileAsync("existing", ct);
        Assert.NotNull(restored);
        Assert.Equal(FileProcessingStatus.Pending, restored!.Status);
        Assert.Null(await stage.TryGetProjectedFileAsync("added", ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Recover_WhenTriggerLostOrModified_FallsBackToFullSnapshot(bool modifyTrigger)
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0x31);
        using (var repository = CreateRepository(durableEnabled: true))
        {
            await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Pending, 1), ct);
            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        using (var raw = OpenRawConnection())
        using (var command = raw.CreateCommand())
        {
            command.CommandText = "DROP TRIGGER projection_durable_undo_after_insert;";
            command.ExecuteNonQuery();
            if (modifyTrigger)
            {
                command.CommandText =
                    "CREATE TRIGGER projection_durable_undo_after_insert AFTER INSERT ON files " +
                    "BEGIN SELECT 1; END;";
                command.ExecuteNonQuery();
            }
        }

        using (var reopened = CreateRepository(durableEnabled: true))
        {
            await AssertFallsBackAndPublishesAsync(reopened, digest, ct);
        }
    }

    [Theory]
    [InlineData("UPDATE projection_durable_watch SET n = n + 1;")]
    [InlineData("UPDATE projection_durable_state SET file_count = file_count + 1;")]
    [InlineData("UPDATE projection_durable_state SET digest = zeroblob(32);")]
    public async Task Recover_WhenStateCorrupted_FallsBackToFullSnapshot(string corruptionSql)
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0x41);
        using (var repository = CreateRepository(durableEnabled: true))
        {
            await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Completed, 1), ct);
            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            snapshot.TryRegisterBaseline(digest, 0, 1, new Dictionary<string, int> { ["/"] = 1 });
        }

        using (var raw = OpenRawConnection())
        using (var command = raw.CreateCommand())
        {
            command.CommandText = corruptionSql;
            command.ExecuteNonQuery();
        }

        using (var reopened = CreateRepository(durableEnabled: true))
        {
            await AssertFallsBackAndPublishesAsync(reopened, digest, ct);
        }
    }

    [Fact]
    public async Task Recover_WhenExternalWriteBypassesTracking_FallsBackToFullSnapshot()
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0x51);
        using (var repository = CreateRepository(durableEnabled: true))
        {
            await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Completed, 1), ct);
            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        string? savedTrigger;
        using (var raw = OpenRawConnection())
        using (var query = raw.CreateCommand())
        {
            query.CommandText =
                "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = 'projection_durable_undo_after_insert';";
            savedTrigger = query.ExecuteScalar() as string;
        }

        Assert.False(string.IsNullOrWhiteSpace(savedTrigger));
        using (var raw = OpenRawConnection())
        {
            using (var drop = raw.CreateCommand())
            {
                drop.CommandText = "DROP TRIGGER projection_durable_undo_after_insert;";
                drop.ExecuteNonQuery();
            }

            using (var insert = raw.CreateCommand())
            {
                insert.CommandText =
                    "INSERT INTO files (file_key, tenant_id, volume_id, physical_path, directory_path, file_size, created_at, status) " +
                    "VALUES ('bypass-key', @tenantId, 'volume-001', '/test/bypass.dat', '/', 1024, @createdAt, 0);";
                insert.Parameters.AddWithValue("@tenantId", TenantId);
                insert.Parameters.AddWithValue("@createdAt", BaseTime.AddSeconds(2).ToString("O"));
                insert.ExecuteNonQuery();
            }

            using (var restore = raw.CreateCommand())
            {
                restore.CommandText = savedTrigger + ";";
                restore.ExecuteNonQuery();
            }
        }

        using (var reopened = CreateRepository(durableEnabled: true))
        {
            await AssertFallsBackAndPublishesAsync(reopened, digest, ct);
            Assert.NotNull(await reopened.GetAsync(TenantId, "bypass-key", ct));
            Assert.NotNull(await reopened.GetAsync(TenantId, "existing", ct));
        }
    }

    [Fact]
    public async Task Recover_WhenGenerationChanged_FallsBackToFullSnapshot()
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0x61);
        using (var repository = CreateRepository(durableEnabled: true))
        {
            await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Pending, 1), ct);
            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        using (var raw = OpenRawConnection())
        using (var command = raw.CreateCommand())
        {
            command.CommandText =
                "CREATE TABLE IF NOT EXISTS projection_generation (" +
                "slot INTEGER PRIMARY KEY CHECK(slot = 1), " +
                "generation INTEGER NOT NULL CHECK(generation > 0), " +
                "cursor_offset INTEGER NOT NULL CHECK(cursor_offset >= 0), " +
                "completion_id TEXT NOT NULL);" +
                "INSERT OR REPLACE INTO projection_generation (slot, generation, cursor_offset, completion_id) " +
                "VALUES (1, 1, 0, 'generation-changed');";
            command.ExecuteNonQuery();
        }

        using (var reopened = CreateRepository(durableEnabled: true))
        {
            await AssertFallsBackAndPublishesAsync(reopened, digest, ct);
        }
    }

    [Fact]
    public async Task Enabled_SameProcess_SparseRestorationUsesDurableOnlyWithoutTempTracking()
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0xE1);
        using var repository = CreateRepository(durableEnabled: true);
        var changed = CreateMetadata("changed-key", FileProcessingStatus.Completed, 1);
        changed.LastError = "first-error";
        await repository.AddOrUpdateAsync(changed, ct);
        await repository.AddOrUpdateAsync(CreateMetadata("removed-key", FileProcessingStatus.Completed, 2), ct);
        await repository.AddOrUpdateAsync(CreateMetadata("unchanged-key", FileProcessingStatus.Completed, 3), ct);
        using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
        {
            snapshot.TryRegisterBaseline(digest, 0, 3, new Dictionary<string, int> { ["/"] = 3 });
        }

        Assert.False(repository.HasTempProjectionTracking(TenantId));
        Assert.False(repository.HasInMemoryProjectionBaseline(TenantId));
        using (var raw = OpenRawConnection())
        using (var command = raw.CreateCommand())
        {
            command.CommandText =
                "SELECT COUNT(*) FROM main.sqlite_master WHERE type = 'trigger' AND name LIKE 'projection_durable_%';";
            Assert.Equal(4L, (long)command.ExecuteScalar()!);
        }

        var updated = changed.Clone();
        updated.Status = FileProcessingStatus.Pending;
        updated.LastError = "second-error";
        await repository.AddOrUpdateAsync(updated, ct);
        Assert.True(await repository.RemoveAsync(TenantId, "removed-key", ct));
        await repository.AddOrUpdateAsync(CreateMetadata("added-key", FileProcessingStatus.Pending, 4), ct);

        using var stage = repository.BeginProjectionRebuild(TenantId, ct);
        Assert.Equal(digest, stage.GetBaselineDigest(0, 0));
        Assert.True(stage.TryStageBaseline(digest, ct));
        var stagedChanged = await stage.TryGetProjectedFileAsync("changed-key", ct);
        Assert.NotNull(stagedChanged);
        Assert.Equal(FileProcessingStatus.Completed, stagedChanged!.Status);
        Assert.Equal("first-error", stagedChanged.LastError);
        Assert.NotNull(await stage.TryGetProjectedFileAsync("removed-key", ct));
        Assert.Null(await stage.TryGetProjectedFileAsync("added-key", ct));
    }

    [Fact]
    public async Task NormalToDurableSwitch_CleansTempTrackingAndInMemoryBaseline()
    {
        var ct = TestContext.Current.CancellationToken;
        var tempDigest = CreateDigest(0xF1);
        var durableDigest = CreateDigest(0xF2);
        using var repository = CreateRepository(durableEnabled: false);
        await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Completed, 1), ct);
        await repository.AddOrUpdateAsync(CreateMetadata("removed", FileProcessingStatus.Completed, 2), ct);
        using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
        {
            snapshot.TryRegisterBaseline(tempDigest, 0, 2, counts: null);
        }

        Assert.True(repository.HasTempProjectionTracking(TenantId));
        Assert.True(repository.HasInMemoryProjectionBaseline(TenantId));

        repository.DurableProjectionTrackingEnabled = true;
        using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
        {
            snapshot.TryRegisterBaseline(durableDigest, 0, 2, new Dictionary<string, int> { ["/"] = 2 });
        }

        Assert.False(repository.HasTempProjectionTracking(TenantId));
        Assert.False(repository.HasInMemoryProjectionBaseline(TenantId));
        using (var raw = OpenRawConnection())
        using (var command = raw.CreateCommand())
        {
            command.CommandText =
                "SELECT COUNT(*) FROM main.sqlite_master WHERE type = 'trigger' AND name LIKE 'projection_durable_%';";
            Assert.Equal(4L, (long)command.ExecuteScalar()!);
        }

        await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Pending, 1), ct);
        Assert.True(await repository.RemoveAsync(TenantId, "removed", ct));
        await repository.AddOrUpdateAsync(CreateMetadata("added", FileProcessingStatus.Pending, 3), ct);

        using var stage = repository.BeginProjectionRebuild(TenantId, ct);
        Assert.Equal(durableDigest, stage.GetBaselineDigest(0, 0));
        Assert.True(stage.TryStageBaseline(durableDigest, ct));
        var restored = await stage.TryGetProjectedFileAsync("existing", ct);
        Assert.NotNull(restored);
        Assert.Equal(FileProcessingStatus.Completed, restored!.Status);
        Assert.NotNull(await stage.TryGetProjectedFileAsync("removed", ct));
        Assert.Null(await stage.TryGetProjectedFileAsync("added", ct));
    }

    [Fact]
    public async Task Disabled_DoesNotConsumePersistedBaseline()
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0x71);
        using (var repository = CreateRepository(durableEnabled: true))
        {
            await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Completed, 1), ct);
            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        using (var disabled = CreateRepository(durableEnabled: false))
        {
            Assert.False(disabled.DurableProjectionTrackingEnabled);
            using var stage = disabled.BeginProjectionRebuild(TenantId, ct);
            Assert.Null(stage.GetBaselineDigest(0, 0));
            Assert.False(stage.TryStageBaseline(digest, ct));
        }

        using var reopened = CreateRepository(durableEnabled: true);
        using var recovered = reopened.BeginProjectionRebuild(TenantId, ct);
        Assert.Equal(digest, recovered.GetBaselineDigest(0, 0));
        Assert.True(recovered.TryStageBaseline(digest, ct));
    }

    [Fact]
    public async Task Disabled_DoesNotInstallPersistentTrackingAndKeepsInMemoryPath()
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0x81);
        using var repository = CreateRepository(durableEnabled: false);
        await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Pending, 1), ct);
        using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
        {
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        using (var raw = OpenRawConnection())
        using (var command = raw.CreateCommand())
        {
            command.CommandText =
                "SELECT COUNT(*) FROM sqlite_master WHERE name LIKE 'projection_durable_%';";
            Assert.Equal(0L, (long)command.ExecuteScalar()!);
        }

        using var stage = repository.BeginProjectionRebuild(TenantId, ct);
        Assert.Equal(digest, stage.GetBaselineDigest(0, 0));
        Assert.True(stage.TryStageBaseline(digest, ct));
    }

    [Fact]
    public async Task Recover_WhenUndoExceedsMaxRows_FallsBackToFullSnapshot()
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0x91);
        using (var repository = CreateRepository(durableEnabled: true))
        {
            await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Completed, 1), ct);
            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        using (var raw = OpenRawConnection())
        using (var transaction = raw.BeginTransaction())
        using (var insert = raw.CreateCommand())
        {
            insert.Transaction = transaction;
            insert.CommandText =
                "INSERT INTO files (file_key, tenant_id, volume_id, physical_path, directory_path, file_size, created_at, status) " +
                "VALUES (@fileKey, @tenantId, 'volume-001', @physicalPath, '/', 1024, @createdAt, 0);";
            var fileKey = insert.Parameters.Add("@fileKey", SqliteType.Text);
            insert.Parameters.AddWithValue("@tenantId", TenantId);
            var physicalPath = insert.Parameters.Add("@physicalPath", SqliteType.Text);
            var createdAt = insert.Parameters.Add("@createdAt", SqliteType.Text);
            for (var i = 0; i < 4097; i++)
            {
                var key = "overflow-" + i;
                fileKey.Value = key;
                physicalPath.Value = "/test/" + key + ".dat";
                createdAt.Value = BaseTime.AddSeconds(10 + i).ToString("O");
                insert.ExecuteNonQuery();
            }

            transaction.Commit();
        }

        using var reopened = CreateRepository(durableEnabled: true);
        await AssertFallsBackAndPublishesAsync(reopened, digest, ct);
        Assert.NotNull(await reopened.GetAsync(TenantId, "overflow-4096", ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TryStageBaseline_WhenConcurrentDmlAfterGetBaselineDigest_RejectsDurableCandidate(bool externalWriter)
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0xA1);
        using (var repository = CreateRepository(durableEnabled: true))
        {
            await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Completed, 1), ct);
            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        using var reopened = CreateRepository(durableEnabled: true);
        using var stage = reopened.BeginProjectionRebuild(TenantId, ct);
        Assert.Equal(digest, stage.GetBaselineDigest(0, 0, ct));

        if (externalWriter)
        {
            using var raw = OpenRawConnection();
            using var insert = raw.CreateCommand();
            insert.CommandText =
                "INSERT INTO files (file_key, tenant_id, volume_id, physical_path, directory_path, file_size, created_at, status) " +
                "VALUES ('concurrent-key', @tenantId, 'volume-001', '/test/concurrent.dat', '/', 1024, @createdAt, 0);";
            insert.Parameters.AddWithValue("@tenantId", TenantId);
            insert.Parameters.AddWithValue("@createdAt", BaseTime.AddSeconds(2).ToString("O"));
            insert.ExecuteNonQuery();
        }
        else
        {
            await reopened.AddOrUpdateAsync(
                CreateMetadata("concurrent-key", FileProcessingStatus.Completed, 2),
                ct);
        }

        Assert.False(stage.TryStageBaseline(digest, ct));
    }

    [Fact]
    public async Task Cancellation_PropagatesThroughDurableBaselineLoadAndStaging()
    {
        var ct = TestContext.Current.CancellationToken;
        var digest = CreateDigest(0xB1);
        using (var repository = CreateRepository(durableEnabled: true))
        {
            await repository.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Completed, 1), ct);
            using var snapshot = repository.OpenProjectionSnapshot(TenantId, ct);
            snapshot.TryRegisterBaseline(digest, 0, 1, counts: null);
        }

        using var reopened = CreateRepository(durableEnabled: true);
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();
        using (var raw = OpenRawConnection())
        {
            Assert.ThrowsAny<OperationCanceledException>(() =>
            {
                reopened.TryLoadDurableProjectionBaseline(TenantId, raw, null, 0, 0, out _, canceled.Token);
            });
        }

        using var stage = reopened.BeginProjectionRebuild(TenantId, ct);
        Assert.ThrowsAny<OperationCanceledException>(() =>
        {
            stage.GetBaselineDigest(0, 0, canceled.Token);
        });
        Assert.Equal(digest, stage.GetBaselineDigest(0, 0, ct));
        Assert.ThrowsAny<OperationCanceledException>(() =>
        {
            stage.TryStageBaseline(digest, canceled.Token);
        });
        Assert.True(stage.TryStageBaseline(digest, ct));
    }

    [Fact]
    public async Task Disabled_AfterFreshNormalSnapshot_DeactivatesInstalledDurableTriggers()
    {
        var ct = TestContext.Current.CancellationToken;
        var durableDigest = CreateDigest(0xC1);
        var freshDigest = CreateDigest(0xD1);
        using (var durable = CreateRepository(durableEnabled: true))
        {
            await durable.AddOrUpdateAsync(CreateMetadata("existing", FileProcessingStatus.Completed, 1), ct);
            using var snapshot = durable.OpenProjectionSnapshot(TenantId, ct);
            snapshot.TryRegisterBaseline(durableDigest, 0, 1, counts: null);
        }

        using (var raw = OpenRawConnection())
        using (var command = raw.CreateCommand())
        {
            command.CommandText =
                "CREATE TABLE unrelated_probe (value TEXT NOT NULL);" +
                "INSERT INTO unrelated_probe (value) VALUES ('keep');";
            command.ExecuteNonQuery();
        }

        using (var disabled = CreateRepository(durableEnabled: false))
        {
            using (var snapshot = disabled.OpenProjectionSnapshot(TenantId, ct))
            {
                snapshot.TryRegisterBaseline(freshDigest, 0, 1, counts: null);
            }

            using (var raw = OpenRawConnection())
            using (var command = raw.CreateCommand())
            {
                command.CommandText =
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'projection_durable_%';";
                Assert.Equal(0L, (long)command.ExecuteScalar()!);
                command.CommandText = "SELECT value FROM unrelated_probe;";
                Assert.Equal("keep", command.ExecuteScalar() as string);
            }

            using var stage = disabled.BeginProjectionRebuild(TenantId, ct);
            Assert.Equal(freshDigest, stage.GetBaselineDigest(0, 0, ct));
            Assert.True(stage.TryStageBaseline(freshDigest, ct));
        }
    }

    private async Task AssertFallsBackAndPublishesAsync(MetadataRepository repository, byte[] digest, CancellationToken ct)
    {
        using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
        {
            Assert.Null(stage.GetBaselineDigest(0, 0));
            Assert.False(stage.TryStageBaseline(digest, ct));
            using (var snapshot = repository.OpenProjectionSnapshot(TenantId, ct))
            {
                foreach (var row in snapshot.ReadRows(ct))
                    stage.AddSnapshotFile(row);
            }

            await stage.FlushAsync(ct);
            await stage.PublishAsync(ct);
        }

        Assert.NotNull(await repository.GetAsync(TenantId, "existing", ct));
    }

    private MetadataRepository CreateRepository(bool durableEnabled)
    {
        return new MetadataRepository(
            _fileSystem,
            NullLogger<MetadataRepository>.Instance,
            _metadataDirectory,
            sqliteOptions: null,
            enableBackgroundPersistence: false)
        {
            DurableProjectionTrackingEnabled = durableEnabled
        };
    }

    private SqliteConnection OpenRawConnection()
    {
        var databasePath = Path.Combine(_metadataDirectory, TenantId, "metadata.db");
        var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadWrite;Pooling=False");
        connection.Open();
        return connection;
    }

    private static byte[] CreateDigest(byte seed)
    {
        var digest = new byte[32];
        for (var i = 0; i < digest.Length; i++)
            digest[i] = (byte)(seed + i);
        return digest;
    }

    private static FileMetadata CreateMetadata(string fileKey, FileProcessingStatus status, int secondsOffset)
    {
        return new FileMetadata
        {
            FileKey = fileKey,
            TenantId = TenantId,
            VolumeId = "volume-001",
            PhysicalPath = $"/test/{TenantId}/{fileKey}.dat",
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
}
