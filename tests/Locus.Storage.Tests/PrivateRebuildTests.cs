using System;
using System.Collections.Generic;
using System.Globalization;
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
public sealed class PrivateRebuildTests : IDisposable
{
    private const string TenantId = "tenant-private-rebuild";
    private const string CompletionId = "completion-private";
    private const string CompletionPayload = "{\"test\":true}";
    private static readonly DateTime BaseTime = new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc);
    private static readonly string[] ExpectedIndexSignatures =
    {
        "idx_files_status:0:c:0:status",
        "idx_files_created_at:0:c:0:created_at",
        "idx_files_tenant_status_completed_at:0:c:0:tenant_id,status,completed_at,file_key",
        "idx_files_tenant_status_last_failed_at:0:c:0:tenant_id,status,last_failed_at,file_key",
        "idx_files_tenant_status_created_at:0:c:0:tenant_id,status,created_at,file_key",
        "idx_files_tenant_physical_path:0:c:0:tenant_id,physical_path",
        "idx_files_tenant_created_at_file_key:0:c:0:tenant_id,created_at,file_key"
    };
    private readonly IFileSystem _fileSystem = new System.IO.Abstractions.FileSystem();
    private readonly string _metadataDirectory =
        Path.Combine(Path.GetTempPath(), $"locus-private-rebuild-{Guid.NewGuid():N}");

    public PrivateRebuildTests() => _fileSystem.Directory.CreateDirectory(_metadataDirectory);

    [Fact]
    public async Task PrivateRebuild_WhenEmpty_MatchesNormalRowsIndexesAndCompletion()
    {
        var ct = TestContext.Current.CancellationToken;
        var privateMarkers = new List<string>();
        var normalMarkers = new List<string>();
        using (var privateRepository = CreateRepository("parity-private", privateEnabled: true))
        using (var normalRepository = CreateRepository("parity-normal", privateEnabled: false))
        {
            Assert.True(privateRepository.PrivateEmptyRebuildEnabled);
            Assert.False(normalRepository.PrivateEmptyRebuildEnabled);
            await BuildProjectionAsync(privateRepository, privateMarkers, ct);
            await BuildProjectionAsync(normalRepository, normalMarkers, ct);

            AssertPrivateMarkers(privateMarkers);
            Assert.DoesNotContain("before-index", normalMarkers);
            Assert.DoesNotContain("after-index", normalMarkers);
            Assert.DoesNotContain("after-index-validation", normalMarkers);

            var privateRows = (await privateRepository.GetByTenantAsync(TenantId, ct))
                .OrderBy(row => row.FileKey, StringComparer.Ordinal)
                .ToList();
            var normalRows = (await normalRepository.GetByTenantAsync(TenantId, ct))
                .OrderBy(row => row.FileKey, StringComparer.Ordinal)
                .ToList();
            Assert.Equal(new[] { "a", "b", "c" }, privateRows.Select(row => row.FileKey));
            Assert.Equal(normalRows.Count, privateRows.Count);
            for (var i = 0; i < privateRows.Count; i++)
                AssertFileEquals(normalRows[i], privateRows[i]);

            var privateDbPath = GetDatabasePath("parity-private", TenantId);
            var normalDbPath = GetDatabasePath("parity-normal", TenantId);
            Assert.Equal(ReadIndexSignatures(normalDbPath), ReadIndexSignatures(privateDbPath));
            AssertProjectionIndexes(privateDbPath);
            Assert.Equal(ReadCompletionState(normalDbPath), ReadCompletionState(privateDbPath));
            Assert.Equal(
                $"1|42|{CompletionId}##{CompletionId}|{CompletionPayload}",
                ReadCompletionState(privateDbPath));
        }

        using (var reopened = CreateRepository("parity-private", privateEnabled: false))
        {
            var rows = await reopened.GetByTenantAsync(TenantId, ct);
            Assert.Equal(3, rows.Count());
            Assert.Equal(FileProcessingStatus.Completed, (await reopened.GetAsync(TenantId, "a", ct))?.Status);
            Assert.Equal("replayed", (await reopened.GetAsync(TenantId, "a", ct))?.LastError);
            Assert.Null(await reopened.GetAsync(TenantId, "removed", ct));
        }
    }

    [Fact]
    public async Task PrivateRebuild_DuplicateSnapshot_RollsBackRowsAndRestoresIndexes()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = CreateRepository("duplicate", privateEnabled: true);
        var dbPath = GetDatabasePath("duplicate", TenantId);
        using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
        {
            var row = CreateMetadata(TenantId, "dup", FileProcessingStatus.Pending, 1);
            stage.AddSnapshotFile(row);
            Assert.Throws<InvalidDataException>(() => stage.AddSnapshotFile(row.Clone()));
            await stage.FlushAsync(ct);
        }

        Assert.Empty(await repository.GetByTenantAsync(TenantId, ct));
        AssertProjectionIndexes(dbPath);
        AssertNoProjectionState(dbPath);
    }

    [Fact]
    public async Task PrivateRebuild_PublishFailure_RollsBackRowsAndRestoresIndexes()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = CreateRepository("failure", privateEnabled: true);
        var dbPath = GetDatabasePath("failure", TenantId);
        using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
        {
            stage.AddSnapshotFile(CreateMetadata(TenantId, "row", FileProcessingStatus.Pending, 1));
            await stage.FlushAsync(ct);
            stage.SetCompletion(CompletionId, CompletionPayload, generation: 2, cursorOffset: 1);
            await Assert.ThrowsAsync<InvalidDataException>(() => stage.PublishAsync(ct));
        }

        Assert.Empty(await repository.GetByTenantAsync(TenantId, ct));
        AssertProjectionIndexes(dbPath);
        AssertNoProjectionState(dbPath);
    }

    [Fact]
    public async Task PrivateRebuild_CancelledPublish_RollsBackRowsAndRestoresIndexes()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = CreateRepository("cancel", privateEnabled: true);
        var dbPath = GetDatabasePath("cancel", TenantId);
        using var cts = new CancellationTokenSource();
        repository.ProjectionProbe = marker =>
        {
            if (marker == "before-index")
                cts.Cancel();
        };
        using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
        {
            stage.AddSnapshotFile(CreateMetadata(TenantId, "row", FileProcessingStatus.Pending, 1));
            await stage.FlushAsync(ct);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stage.PublishAsync(cts.Token));
        }

        Assert.Empty(await repository.GetByTenantAsync(TenantId, ct));
        AssertProjectionIndexes(dbPath);
        AssertNoProjectionState(dbPath);
    }

    [Fact]
    public async Task PrivateRebuild_WhenNonEmpty_FallsBackToNormalWithoutIndexMarkers()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = CreateRepository("nonempty", privateEnabled: true);
        await repository.AddOrUpdateAsync(
            CreateMetadata(TenantId, "existing", FileProcessingStatus.Pending, 1), ct);
        var markers = new List<string>();
        repository.ProjectionProbe = markers.Add;

        using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
        {
            stage.AddSnapshotFile(CreateMetadata(TenantId, "existing", FileProcessingStatus.Completed, 1));
            stage.AddSnapshotFile(CreateMetadata(TenantId, "new", FileProcessingStatus.Pending, 2));
            await stage.FlushAsync(ct);
            await stage.PublishAsync(ct);
        }

        Assert.DoesNotContain("before-index", markers);
        Assert.DoesNotContain("after-index", markers);
        Assert.DoesNotContain("after-index-validation", markers);
        Assert.Contains("before-commit", markers);
        Assert.Equal(FileProcessingStatus.Completed, (await repository.GetAsync(TenantId, "existing", ct))?.Status);
        Assert.Equal(FileProcessingStatus.Pending, (await repository.GetAsync(TenantId, "new", ct))?.Status);
        AssertProjectionIndexes(GetDatabasePath("nonempty", TenantId));
    }

    [Theory]
    [InlineData("trigger")]
    [InlineData("index")]
    [InlineData("pending")]
    [InlineData("generation")]
    public async Task PrivateRebuild_WhenIneligible_FallsBackToNormalAndPreservesSchema(string state)
    {
        var ct = TestContext.Current.CancellationToken;
        var subdirectory = "fallback-" + state;
        using var repository = CreateRepository(subdirectory, privateEnabled: true);
        await repository.GetByTenantAsync(TenantId, ct);
        var dbPath = GetDatabasePath(subdirectory, TenantId);
        switch (state)
        {
            case "trigger":
                ExecuteSql(dbPath,
                    "CREATE TRIGGER user_files_trigger AFTER INSERT ON files BEGIN SELECT 1; END;");
                break;
            case "index":
                ExecuteSql(dbPath,
                    "CREATE UNIQUE INDEX ux_files_custom ON files(tenant_id, physical_path);");
                break;
            case "pending":
                ExecuteSql(dbPath,
                    "CREATE TABLE projection_pending (" +
                    "slot INTEGER PRIMARY KEY CHECK(slot = 1), " +
                    "id TEXT NOT NULL, payload TEXT NOT NULL);" +
                    "INSERT INTO projection_pending (slot, id, payload) VALUES (1, 'pending-id', 'pending-payload');");
                break;
            case "generation":
                ExecuteSql(dbPath,
                    "CREATE TABLE projection_generation (" +
                    "slot INTEGER PRIMARY KEY CHECK(slot = 1), " +
                    "generation INTEGER NOT NULL CHECK(generation > 0), " +
                    "cursor_offset INTEGER NOT NULL CHECK(cursor_offset >= 0), " +
                    "completion_id TEXT NOT NULL);" +
                    "INSERT INTO projection_generation (slot, generation, cursor_offset, completion_id) " +
                    "VALUES (1, 1, 0, 'gen-id');");
                break;
        }

        var markers = new List<string>();
        repository.ProjectionProbe = markers.Add;
        using (var stage = repository.BeginProjectionRebuild(TenantId, ct))
        {
            stage.AddSnapshotFile(CreateMetadata(TenantId, "row", FileProcessingStatus.Pending, 1));
            await stage.FlushAsync(ct);
            if (state == "generation")
                stage.SetCompletion(CompletionId, CompletionPayload, generation: 2, cursorOffset: 5);
            await stage.PublishAsync(ct);
        }

        Assert.DoesNotContain("before-index", markers);
        Assert.DoesNotContain("after-index-validation", markers);
        Assert.Contains("before-commit", markers);
        Assert.NotNull(await repository.GetAsync(TenantId, "row", ct));
        AssertProjectionIndexes(dbPath);
        switch (state)
        {
            case "trigger":
                Assert.Equal("1", ReadScalar(dbPath,
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND name = 'user_files_trigger';"));
                break;
            case "index":
                Assert.Contains(
                    "ux_files_custom:1:c:0:tenant_id,physical_path",
                    ReadIndexSignatures(dbPath));
                break;
            case "pending":
                Assert.Equal("pending-id", ReadScalar(dbPath,
                    "SELECT id FROM projection_pending WHERE slot = 1;"));
                break;
            case "generation":
                Assert.Equal("2", ReadScalar(dbPath,
                    "SELECT generation FROM projection_generation WHERE slot = 1;"));
                break;
        }
    }

    private async Task BuildProjectionAsync(
        MetadataRepository repository,
        List<string> markers,
        CancellationToken ct)
    {
        repository.ProjectionProbe = markers.Add;
        using var stage = repository.BeginProjectionRebuild(TenantId, ct);
        stage.AddSnapshotFile(CreateMetadata(TenantId, "a", FileProcessingStatus.Pending, 1));
        stage.AddSnapshotFile(CreateMetadata(TenantId, "b", FileProcessingStatus.Completed, 2));
        stage.AddSnapshotFile(CreateMetadata(TenantId, "removed", FileProcessingStatus.Pending, 3));
        Assert.Equal(FileProcessingStatus.Pending, (await stage.TryGetProjectedFileAsync("a", ct))?.Status);
        var updated = CreateMetadata(TenantId, "a", FileProcessingStatus.Completed, 1);
        updated.LastError = "replayed";
        await stage.UpsertProjectedFileAsync(updated, ct);
        Assert.True(await stage.RemoveProjectedFileAsync("removed", ct));
        Assert.Null(await stage.TryGetProjectedFileAsync("removed", ct));
        await stage.UpsertProjectedFileAsync(
            CreateMetadata(TenantId, "c", FileProcessingStatus.Pending, 4), ct);
        await stage.FlushAsync(ct);
        Assert.Equal(0L, stage.ReadDurableProjectionGeneration());
        stage.SetCompletion(CompletionId, CompletionPayload, generation: 1, cursorOffset: 42);
        await stage.PublishAsync(ct);
    }

    private static void AssertPrivateMarkers(List<string> markers)
    {
        var beforeIndex = markers.IndexOf("before-index");
        var afterIndex = markers.IndexOf("after-index");
        var afterValidation = markers.IndexOf("after-index-validation");
        Assert.True(beforeIndex >= 0);
        Assert.True(afterIndex > beforeIndex);
        Assert.True(afterValidation > afterIndex);
        Assert.Contains("before-commit", markers);
        Assert.Contains("after-commit", markers);
    }

    private static void AssertProjectionIndexes(string dbPath)
    {
        var signatures = ReadIndexSignatures(dbPath);
        foreach (var expected in ExpectedIndexSignatures)
            Assert.Contains(expected, signatures);
        Assert.Contains(signatures, signature =>
            signature.StartsWith("sqlite_autoindex_files_", StringComparison.Ordinal)
            && signature.EndsWith(":1:pk:0:file_key", StringComparison.Ordinal));
    }

    private static void AssertNoProjectionState(string dbPath)
    {
        Assert.Equal("0", ReadScalar(dbPath,
            "SELECT COUNT(*) FROM sqlite_master WHERE type IN ('table', 'index') " +
            "AND name IN ('projection_pending', 'projection_generation');"));
    }

    private static void AssertFileEquals(FileMetadata expected, FileMetadata actual)
    {
        Assert.Equal(expected.FileKey, actual.FileKey);
        Assert.Equal(expected.TenantId, actual.TenantId);
        Assert.Equal(expected.VolumeId, actual.VolumeId);
        Assert.Equal(expected.PhysicalPath, actual.PhysicalPath);
        Assert.Equal(expected.DirectoryPath, actual.DirectoryPath);
        Assert.Equal(expected.FileSize, actual.FileSize);
        Assert.Equal(expected.CreatedAt, actual.CreatedAt);
        Assert.Equal(expected.Status, actual.Status);
        Assert.Equal(expected.RetryCount, actual.RetryCount);
        Assert.Equal(expected.LastFailedAt, actual.LastFailedAt);
        Assert.Equal(expected.LastError, actual.LastError);
    }

    private static List<string> ReadIndexSignatures(string dbPath)
    {
        using var connection = OpenDirect(dbPath, readOnly: true);
        var indexes = new List<(string Name, bool Unique, string Origin, bool Partial)>();
        using (var command = connection.CreateCommand())
        {
            command.CommandText = "PRAGMA index_list('files');";
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                indexes.Add((
                    reader.GetString(1),
                    reader.GetInt64(2) != 0,
                    reader.GetString(3),
                    reader.GetInt64(4) != 0));
            }
        }

        var signatures = new List<string>();
        foreach (var index in indexes)
        {
            var columns = new List<string>();
            using (var command = connection.CreateCommand())
            {
                command.CommandText = "PRAGMA index_info('" + index.Name + "');";
                using var reader = command.ExecuteReader();
                while (reader.Read())
                    columns.Add(reader.IsDBNull(2) ? "<expr>" : reader.GetString(2));
            }
            signatures.Add(
                $"{index.Name}:{(index.Unique ? 1 : 0)}:{index.Origin}:{(index.Partial ? 1 : 0)}:" +
                string.Join(",", columns));
        }

        signatures.Sort(StringComparer.Ordinal);
        return signatures;
    }

    private static string ReadCompletionState(string dbPath)
    {
        var generation = ReadScalar(dbPath,
            "SELECT generation || '|' || cursor_offset || '|' || completion_id " +
            "FROM projection_generation WHERE slot = 1;");
        var pending = ReadScalar(dbPath,
            "SELECT id || '|' || payload FROM projection_pending WHERE slot = 1;");
        return generation + "##" + pending;
    }

    private static string ReadScalar(string dbPath, string sql)
    {
        using var connection = OpenDirect(dbPath, readOnly: true);
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        var value = command.ExecuteScalar();
        return value == null || value == DBNull.Value
            ? string.Empty
            : Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty;
    }

    private static void ExecuteSql(string dbPath, string sql)
    {
        using var connection = OpenDirect(dbPath, readOnly: false);
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static SqliteConnection OpenDirect(string dbPath, bool readOnly)
    {
        var connection = new SqliteConnection(
            $"Data Source={dbPath};Mode={(readOnly ? "ReadOnly" : "ReadWrite")};Pooling=False");
        connection.Open();
        return connection;
    }

    private MetadataRepository CreateRepository(string subdirectory, bool privateEnabled)
    {
        var directory = Path.Combine(_metadataDirectory, subdirectory);
        _fileSystem.Directory.CreateDirectory(directory);
        return new MetadataRepository(
            _fileSystem,
            NullLogger<MetadataRepository>.Instance,
            directory,
            sqliteOptions: null,
            enableBackgroundPersistence: false)
        {
            PrivateEmptyRebuildEnabled = privateEnabled
        };
    }

    private string GetDatabasePath(string subdirectory, string tenantId)
    {
        return Path.Combine(_metadataDirectory, subdirectory, tenantId, "metadata.db");
    }

    private static FileMetadata CreateMetadata(
        string tenantId,
        string fileKey,
        FileProcessingStatus status,
        int secondsOffset = 0)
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
        }
    }
}
