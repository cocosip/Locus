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
