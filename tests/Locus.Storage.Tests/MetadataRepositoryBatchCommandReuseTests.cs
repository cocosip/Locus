using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;

namespace Locus.Storage.Tests;

[Collection("sqlite-pool")]
public sealed class MetadataRepositoryBatchCommandReuseTests : IDisposable
{
    private const string TenantId = "tenant-batch-command-reuse";
    private readonly string _metadataDirectory =
        Path.Combine(Path.GetTempPath(), $"locus-batch-command-reuse-{Guid.NewGuid():N}");

    public MetadataRepositoryBatchCommandReuseTests() => Directory.CreateDirectory(_metadataDirectory);

    [Fact]
    public async Task ProjectionBatch_MixedUpsertsAndDeletes_PersistsExactValuesAfterDatabaseReopen()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseTime = new DateTime(2026, 2, 3, 4, 5, 6, 789, DateTimeKind.Utc);
        var first = Populated("populated-first", baseTime, "alpha", 9_876_543_210L);
        var sparse = Basic("sparse-null", baseTime.AddSeconds(1));
        sparse.VolumeId = "volume-sparse";
        sparse.PhysicalPath = "/data/sparse.dcm";
        sparse.FileSize = 0;
        sparse.Status = FileProcessingStatus.Completed;
        var afterNull = Populated("populated-after-null", baseTime.AddSeconds(2), "omega", 42L);
        var deleteOne = Basic("delete-one", baseTime.AddSeconds(3));
        var deleteTwo = Basic("delete-two", baseTime.AddSeconds(4));

        using (var writer = CreateRepository())
        {
            await writer.AddOrUpdateAsync(deleteOne, ct);
            await writer.AddOrUpdateAsync(deleteTwo, ct);

            var batch = writer.BeginProjectionBatch(TenantId);
            try
            {
                await batch.UpsertProjectedFileAsync(first, ct);
                await batch.UpsertProjectedFileAsync(sparse, ct);
                await batch.UpsertProjectedFileAsync(afterNull, ct);
                Assert.True(await batch.RemoveProjectedFileAsync(deleteOne.FileKey, ct));
                Assert.True(await batch.RemoveProjectedFileAsync(deleteTwo.FileKey, ct));
                await batch.FlushAsync(ct);
            }
            finally
            {
                ((IDisposable)batch).Dispose();
            }
        }

        SqliteConnection.ClearAllPools();

        using var reader = CreateRepository();
        var files = (await reader.GetByTenantAsync(TenantId, ct)).ToList();
        Assert.Equal(3, files.Count);
        Assert.DoesNotContain(files, file => file.FileKey == deleteOne.FileKey || file.FileKey == deleteTwo.FileKey);
        foreach (var expected in new[] { first, sparse, afterNull })
            Assert.Equivalent(expected, files.Single(file => file.FileKey == expected.FileKey), strict: true);
    }

    [Fact]
    public async Task SeparateTransactions_ReusePreparedCommandsOnSameConnection()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseTime = new DateTime(2026, 3, 4, 5, 6, 7, 890, DateTimeKind.Utc);
        using var repository = new ConnectionCapturingRepository(_metadataDirectory);
        var keep = Basic("tx-keep", baseTime);
        var remove = Basic("tx-remove", baseTime.AddSeconds(1));
        var first = repository.BeginProjectionBatch(TenantId);
        try
        {
            await first.UpsertProjectedFileAsync(keep, ct);
            await first.UpsertProjectedFileAsync(remove, ct);
            await first.FlushAsync(ct);
        }
        finally
        {
            ((IDisposable)first).Dispose();
        }

        var connection = Assert.IsType<SqliteConnection>(repository.Connection);
        var updated = Basic("tx-keep", baseTime.AddSeconds(2));
        updated.Status = FileProcessingStatus.Completed;
        updated.LastError = "second transaction";
        updated.Metadata = new Dictionary<string, string> { ["tx"] = "two" };
        var second = repository.BeginProjectionBatch(TenantId);
        try
        {
            await second.UpsertProjectedFileAsync(updated, ct);
            Assert.True(await second.RemoveProjectedFileAsync(remove.FileKey, ct));
            await second.FlushAsync(ct);
        }
        finally
        {
            ((IDisposable)second).Dispose();
        }

        Assert.Same(connection, repository.Connection);
        using (var select = connection.CreateCommand())
        {
            select.CommandText = "SELECT status, last_error, metadata_json FROM files WHERE file_key = 'tx-keep';";
            using var reader = select.ExecuteReader();
            Assert.True(reader.Read());
            Assert.Equal((long)FileProcessingStatus.Completed, reader.GetInt64(0));
            Assert.Equal("second transaction", reader.GetString(1));
            Assert.Contains("two", reader.GetString(2));
        }

        using (var count = connection.CreateCommand())
        {
            count.CommandText = "SELECT COUNT(*) FROM files WHERE file_key = 'tx-remove';";
            Assert.Equal(0L, (long)count.ExecuteScalar()!);
        }
    }

    [Fact]
    public async Task SeparateTransactions_ClearedNullableColumnsOverwritePreviousValues()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseTime = new DateTime(2026, 3, 4, 5, 6, 7, 891, DateTimeKind.Utc);
        using var repository = new ConnectionCapturingRepository(_metadataDirectory);
        var populated = Populated("nullable-clear", baseTime, "first", 12_345L);
        var first = repository.BeginProjectionBatch(TenantId);
        try
        {
            await first.UpsertProjectedFileAsync(populated, ct);
            await first.FlushAsync(ct);
        }
        finally
        {
            ((IDisposable)first).Dispose();
        }

        var cleared = Basic("nullable-clear", baseTime.AddMinutes(10));
        cleared.Status = FileProcessingStatus.Completed;
        var second = repository.BeginProjectionBatch(TenantId);
        try
        {
            await second.UpsertProjectedFileAsync(cleared, ct);
            await second.FlushAsync(ct);
        }
        finally
        {
            ((IDisposable)second).Dispose();
        }

        var connection = Assert.IsType<SqliteConnection>(repository.Connection);
        using var select = connection.CreateCommand();
        select.CommandText = "SELECT file_size, last_failed_at, last_error, processing_start_time, completed_at, " +
            "delete_succeeded_at, dead_lettered_at, available_for_processing_at, original_file_name, " +
            "file_extension, metadata_json FROM files WHERE file_key = 'nullable-clear';";
        using var reader = select.ExecuteReader();
        Assert.True(reader.Read());
        Assert.Equal(128L, reader.GetInt64(0));
        for (var i = 1; i < reader.FieldCount; i++)
            Assert.True(reader.IsDBNull(i), $"column {i} should be NULL");
    }

    [Fact]
    public async Task RollbackThenRetry_OnSameConnection_DiscardsCachedCommandsAndSucceeds()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseTime = new DateTime(2026, 3, 4, 5, 6, 7, 892, DateTimeKind.Utc);
        using var repository = new ConnectionCapturingRepository(_metadataDirectory);
        var original = Basic("rollback-retry", baseTime);
        var seed = repository.BeginProjectionBatch(TenantId);
        try
        {
            await seed.UpsertProjectedFileAsync(original, ct);
            await seed.FlushAsync(ct);
        }
        finally
        {
            ((IDisposable)seed).Dispose();
        }

        var connection = Assert.IsType<SqliteConnection>(repository.Connection);
        ExecuteSql(connection, "CREATE TEMP TRIGGER fail_batch_update BEFORE UPDATE ON files " +
            "BEGIN SELECT RAISE(FAIL, 'injected batch update failure'); END;");
        var failing = Basic("rollback-retry", baseTime.AddMinutes(1));
        failing.Status = FileProcessingStatus.Completed;
        failing.LastError = "must roll back";
        var failedBatch = repository.BeginProjectionBatch(TenantId);
        try
        {
            await failedBatch.UpsertProjectedFileAsync(failing, ct);
            var ex = await Assert.ThrowsAsync<SqliteException>(() => failedBatch.FlushAsync(ct));
            Assert.Contains("injected batch update failure", ex.Message);
        }
        finally
        {
            ((IDisposable)failedBatch).Dispose();
        }

        Assert.Same(connection, repository.Connection);
        using (var select = connection.CreateCommand())
        {
            select.CommandText = "SELECT status, last_error FROM files WHERE file_key = 'rollback-retry';";
            using var reader = select.ExecuteReader();
            Assert.True(reader.Read());
            Assert.Equal((long)FileProcessingStatus.Pending, reader.GetInt64(0));
            Assert.True(reader.IsDBNull(1));
        }

        ExecuteSql(connection, "DROP TRIGGER fail_batch_update;");
        var retried = Basic("rollback-retry", baseTime.AddMinutes(2));
        retried.Status = FileProcessingStatus.Completed;
        retried.LastError = "retry succeeded";
        var retryBatch = repository.BeginProjectionBatch(TenantId);
        try
        {
            await retryBatch.UpsertProjectedFileAsync(retried, ct);
            await retryBatch.FlushAsync(ct);
        }
        finally
        {
            ((IDisposable)retryBatch).Dispose();
        }

        Assert.Same(connection, repository.Connection);
        using (var select = connection.CreateCommand())
        {
            select.CommandText = "SELECT status, last_error FROM files WHERE file_key = 'rollback-retry';";
            using var reader = select.ExecuteReader();
            Assert.True(reader.Read());
            Assert.Equal((long)FileProcessingStatus.Completed, reader.GetInt64(0));
            Assert.Equal("retry succeeded", reader.GetString(1));
        }
    }

    [Fact]
    public async Task TemporaryTriggersInstalledAfterWarmBatch_AreSeenByCachedCommands()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseTime = new DateTime(2026, 3, 4, 5, 6, 7, 893, DateTimeKind.Utc);
        using var repository = new ConnectionCapturingRepository(_metadataDirectory);
        var warmExisting = Basic("warm-existing", baseTime);
        var warmDelete = Basic("warm-delete", baseTime.AddSeconds(1));
        var triggerDelete = Basic("trigger-delete", baseTime.AddSeconds(2));
        var seed = repository.BeginProjectionBatch(TenantId);
        try
        {
            await seed.UpsertProjectedFileAsync(warmExisting, ct);
            await seed.UpsertProjectedFileAsync(warmDelete, ct);
            await seed.UpsertProjectedFileAsync(triggerDelete, ct);
            await seed.FlushAsync(ct);
        }
        finally
        {
            ((IDisposable)seed).Dispose();
        }

        var connection = Assert.IsType<SqliteConnection>(repository.Connection);
        var warmCommands = repository.BeginProjectionBatch(TenantId);
        try
        {
            var warmUpdate = Basic("warm-existing", baseTime.AddMinutes(1));
            warmUpdate.LastError = "warm update";
            await warmCommands.UpsertProjectedFileAsync(warmUpdate, ct);
            Assert.True(await warmCommands.RemoveProjectedFileAsync(warmDelete.FileKey, ct));
            await warmCommands.FlushAsync(ct);
        }
        finally
        {
            ((IDisposable)warmCommands).Dispose();
        }

        ExecuteSql(connection, "CREATE TEMP TABLE command_reuse_trigger_log (op TEXT);");
        ExecuteSql(connection, "CREATE TEMP TRIGGER command_reuse_insert AFTER INSERT ON files " +
            "BEGIN INSERT INTO command_reuse_trigger_log(op) VALUES ('insert'); END;");
        ExecuteSql(connection, "CREATE TEMP TRIGGER command_reuse_update AFTER UPDATE ON files " +
            "BEGIN INSERT INTO command_reuse_trigger_log(op) VALUES ('update'); END;");
        ExecuteSql(connection, "CREATE TEMP TRIGGER command_reuse_delete AFTER DELETE ON files " +
            "BEGIN INSERT INTO command_reuse_trigger_log(op) VALUES ('delete'); END;");

        var afterTrigger = repository.BeginProjectionBatch(TenantId);
        try
        {
            var inserted = Basic("trigger-insert", baseTime.AddMinutes(2));
            var updated = Basic("warm-existing", baseTime.AddMinutes(3));
            await afterTrigger.UpsertProjectedFileAsync(inserted, ct);
            await afterTrigger.UpsertProjectedFileAsync(updated, ct);
            Assert.True(await afterTrigger.RemoveProjectedFileAsync(triggerDelete.FileKey, ct));
            await afterTrigger.FlushAsync(ct);
        }
        finally
        {
            ((IDisposable)afterTrigger).Dispose();
        }

        Assert.Same(connection, repository.Connection);
        var operations = new List<string>();
        using (var select = connection.CreateCommand())
        {
            select.CommandText = "SELECT op FROM temp.command_reuse_trigger_log ORDER BY rowid;";
            using var reader = select.ExecuteReader();
            while (reader.Read())
                operations.Add(reader.GetString(0));
        }

        Assert.Contains("insert", operations);
        Assert.Contains("update", operations);
        Assert.Contains("delete", operations);
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try
        {
            if (Directory.Exists(_metadataDirectory))
                Directory.Delete(_metadataDirectory, recursive: true);
        }
        catch
        {
            // Ignore cleanup failures in tests.
        }
    }

    private MetadataRepository CreateRepository() =>
        new(new System.IO.Abstractions.FileSystem(), NullLogger<MetadataRepository>.Instance, _metadataDirectory,
            enableBackgroundPersistence: false);

    private static void ExecuteSql(SqliteConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private sealed class ConnectionCapturingRepository : MetadataRepository
    {
        public ConnectionCapturingRepository(string metadataDirectory)
            : base(new System.IO.Abstractions.FileSystem(), NullLogger<MetadataRepository>.Instance,
                metadataDirectory, enableBackgroundPersistence: false)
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

    private static FileMetadata Populated(string fileKey, DateTime createdAt, string metadataTag, long fileSize) =>
        new()
        {
            FileKey = fileKey,
            TenantId = TenantId,
            VolumeId = $"volume-{fileKey}",
            PhysicalPath = $"/data/{fileKey}.dcm",
            DirectoryPath = "/data/input",
            FileSize = fileSize,
            CreatedAt = createdAt,
            Status = FileProcessingStatus.Completed,
            RetryCount = 7,
            LastFailedAt = createdAt.AddMinutes(1),
            LastError = $"error-\"quoted\"-{fileKey}",
            ProcessingStartTime = createdAt.AddMinutes(2),
            CompletedAt = createdAt.AddMinutes(3),
            DeleteSucceededAt = createdAt.AddMinutes(4),
            DeadLetteredAt = createdAt.AddMinutes(5),
            AvailableForProcessingAt = createdAt.AddMinutes(6),
            OriginalFileName = $"{fileKey}.pdf",
            FileExtension = ".pdf",
            Metadata = new Dictionary<string, string>
            {
                ["tag"] = metadataTag,
                ["nested.json"] = "{\"enabled\":true}",
                ["unicode"] = "值"
            }
        };

    private static FileMetadata Basic(string fileKey, DateTime createdAt) =>
        new()
        {
            FileKey = fileKey,
            TenantId = TenantId,
            VolumeId = "volume-delete",
            PhysicalPath = $"/data/{fileKey}.dcm",
            DirectoryPath = "/data",
            FileSize = 128,
            CreatedAt = createdAt,
            Status = FileProcessingStatus.Pending
        };
}
