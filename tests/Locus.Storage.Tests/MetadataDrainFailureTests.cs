using System.IO.Abstractions;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;

namespace Locus.Storage.Tests;

[Collection("sqlite-pool")]
public sealed class MetadataDrainFailureTests
{
    [Fact]
    public async Task SnapshotAndImportLookup_WhenTargetedTenantDrainFails_ThrowInvalidOperationException()
    {
        var fileSystem = new System.IO.Abstractions.FileSystem();
        var rootDirectory = Path.Combine(Path.GetTempPath(), $"locus-drain-failure-{Guid.NewGuid():N}");
        var tenantId = "tenant-drain-failure";
        var ct = TestContext.Current.CancellationToken;

        fileSystem.Directory.CreateDirectory(rootDirectory);

        var repository = new MetadataRepository(
            fileSystem,
            NullLogger<MetadataRepository>.Instance,
            rootDirectory,
            enableBackgroundPersistence: true,
            persistenceIntervalSeconds: 600);

        try
        {
            var tenantDirectory = Path.Combine(rootDirectory, tenantId);
            fileSystem.Directory.CreateDirectory(tenantDirectory);
            fileSystem.Directory.CreateDirectory(Path.Combine(tenantDirectory, "metadata.db"));

            await repository.AddOrUpdateAsync(
                new FileMetadata
                {
                    FileKey = "pending-drain-failure",
                    TenantId = tenantId,
                    VolumeId = "volume",
                    PhysicalPath = "/test/pending-drain-failure.dat",
                    DirectoryPath = "/",
                    FileSize = 1024,
                    Status = FileProcessingStatus.Pending,
                    CreatedAt = DateTime.UtcNow
                },
                ct);

            var snapshotException = Assert.Throws<InvalidOperationException>(
                () => repository.CaptureTenantSnapshot(tenantId, ct));
            Assert.Contains("Failed to drain pending metadata persistence", snapshotException.Message);

            var lookupException = await Assert.ThrowsAsync<InvalidOperationException>(
                () => repository.GetImportOperationFileKeyAsync(tenantId, "operation-drain-failure", ct));
            Assert.Contains("Failed to drain pending metadata persistence", lookupException.Message);
        }
        finally
        {
            repository.Dispose();
            SqliteConnection.ClearAllPools();

            try
            {
                if (fileSystem.Directory.Exists(rootDirectory))
                    fileSystem.Directory.Delete(rootDirectory, recursive: true);
            }
            catch
            {
                // Ignore cleanup failures in tests.
            }
        }
    }
}
