using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Locus.Storage.Tests
{
    [Collection("sqlite-pool")]
    public sealed class MetadataStartupHydrationTests : IDisposable
    {
        private const string TenantId = "tenant-startup-hydration";
        private readonly System.IO.Abstractions.FileSystem _fileSystem = new();
        private readonly string _metadataDirectory =
            Path.Combine(Path.GetTempPath(), $"locus-startup-hydration-{Guid.NewGuid():N}");

        public MetadataStartupHydrationTests()
        {
            _fileSystem.Directory.CreateDirectory(_metadataDirectory);
        }

        [Fact]
        public async Task StartupLoad_DefersMetadataExpansion_AndPreservesCloneIsolationAndSerialization()
        {
            var createdAt = DateTime.UtcNow.AddMinutes(-10);
            var pendingKey = "lazy-pending";
            var processingKey = "lazy-processing";

            using (var writer = CreateRepository(startupLoadBatchSize: 2))
            {
                var pending = CreateMetadata(pendingKey, FileProcessingStatus.Pending, createdAt);
                pending.Metadata = new Dictionary<string, string>
                {
                    ["queue.accepted_projection_applied"] = "true",
                    ["locus.import_operation_id"] = "op-1"
                };
                await writer.AddOrUpdateAsync(pending, TestContext.Current.CancellationToken);

                var processing = CreateMetadata(processingKey, FileProcessingStatus.Processing, createdAt.AddSeconds(1));
                processing.ProcessingStartTime = createdAt.AddMinutes(-5);
                processing.Metadata = new Dictionary<string, string>
                {
                    ["queue.released_lease_start_utc"] = "2026-01-01T00:00:00.0000000Z"
                };
                await writer.AddOrUpdateAsync(processing, TestContext.Current.CancellationToken);
            }

            using var reader = CreateRepository(startupLoadBatchSize: 2);
            var clone = await reader.GetAsync(TenantId, pendingKey, TestContext.Current.CancellationToken);
            Assert.NotNull(clone);

            var activeFiles = GetActiveFiles(reader);
            Assert.True(activeFiles.TryGetValue(TenantId, out var cache));
            Assert.True(cache!.TryGetValue(pendingKey, out var cachedPending));
            Assert.True(cache.TryGetValue(processingKey, out var cachedProcessing));

            var metadataField = typeof(FileMetadata).GetField(
                "_metadata",
                BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(metadataField);

            // Hydration and cloning keep metadata_json lazy instead of materializing dictionaries.
            Assert.IsType<string>(metadataField!.GetValue(cachedPending));
            Assert.IsType<string>(metadataField.GetValue(cachedProcessing));
            Assert.IsType<string>(metadataField.GetValue(clone));

            // Reading the clone expands only the clone; the cached source stays lazy and isolated.
            Assert.NotNull(clone!.Metadata);
            Assert.Equal("true", clone.Metadata!["queue.accepted_projection_applied"]);
            Assert.IsType<Dictionary<string, string>>(metadataField.GetValue(clone));
            Assert.IsType<string>(metadataField.GetValue(cachedPending));

            clone.Metadata["queue.accepted_projection_applied"] = "false";
            clone.Metadata["extra"] = "value";

            var original = cachedPending!.Metadata;
            Assert.NotNull(original);
            Assert.Equal("true", original!["queue.accepted_projection_applied"]);
            Assert.Equal("op-1", original["locus.import_operation_id"]);
            Assert.False(original.ContainsKey("extra"));

            var serialized = JsonSerializer.Serialize(clone);
            Assert.Contains("queue.accepted_projection_applied", serialized, StringComparison.Ordinal);
            Assert.Contains("extra", serialized, StringComparison.Ordinal);

            // Concurrent readers materialize and observe one consistent dictionary instance.
            var observed = new ConcurrentBag<Dictionary<string, string>>();
            Parallel.For(0, 64, _ =>
            {
                var metadata = cachedProcessing!.Metadata;
                Assert.NotNull(metadata);
                Assert.Equal("2026-01-01T00:00:00.0000000Z", metadata!["queue.released_lease_start_utc"]);
                observed.Add(metadata);
            });

            Assert.Single(observed.Distinct());
        }

        [Fact]
        public async Task StartupLoad_PreservesCreatedAtThenFileKeyFifoOrderAcrossBatches()
        {
            var baseTime = new DateTime(2026, 1, 1, 0, 10, 0, DateTimeKind.Utc);
            var delayedKey = "pending-delayed";
            var readyKeys = new[]
            {
                ("pending-b", baseTime.AddSeconds(2)),
                ("pending-c", baseTime.AddSeconds(1)),
                ("pending-a", baseTime.AddSeconds(1)),
                ("pending-e", baseTime.AddSeconds(3)),
                ("pending-d", baseTime.AddSeconds(2))
            };

            using (var writer = CreateRepository(startupLoadBatchSize: 1))
            {
                // Insert ready pending rows out of CreatedAt order.
                foreach (var (key, createdAt) in new[] { readyKeys[4], readyKeys[0], readyKeys[3], readyKeys[2], readyKeys[1] })
                    await writer.AddOrUpdateAsync(CreateMetadata(key, FileProcessingStatus.Pending, createdAt), TestContext.Current.CancellationToken);

                var delayed = CreateMetadata(delayedKey, FileProcessingStatus.Pending, baseTime);
                delayed.AvailableForProcessingAt = DateTime.UtcNow.AddHours(1);
                await writer.AddOrUpdateAsync(delayed, TestContext.Current.CancellationToken);

                var processing = CreateMetadata("hot-processing", FileProcessingStatus.Processing, baseTime);
                processing.ProcessingStartTime = baseTime;
                await writer.AddOrUpdateAsync(processing, TestContext.Current.CancellationToken);

                await writer.AddOrUpdateAsync(CreateMetadata("hot-failed", FileProcessingStatus.Failed, baseTime), TestContext.Current.CancellationToken);
                await writer.AddOrUpdateAsync(CreateMetadata("cold-completed", FileProcessingStatus.Completed, baseTime), TestContext.Current.CancellationToken);
            }

            using var reader = CreateRepository(startupLoadBatchSize: 1);
            Assert.Equal(FileProcessingStatus.Pending, (await reader.GetAsync(TenantId, "pending-a", TestContext.Current.CancellationToken))!.Status);

            var activeFiles = GetActiveFiles(reader);
            Assert.True(activeFiles.TryGetValue(TenantId, out var cache));
            Assert.Contains("hot-processing", cache!.Keys);
            Assert.Contains("hot-failed", cache.Keys);
            Assert.DoesNotContain("cold-completed", cache.Keys);
            Assert.Equal(6, GetPendingCount(reader, TenantId));

            var allocated = new List<string>();
            while (true)
            {
                var next = await reader.GetNextPendingFileAsync(TenantId, TestContext.Current.CancellationToken);
                if (next == null)
                    break;
                allocated.Add(next.FileKey);
            }

            var expected = readyKeys
                .OrderBy(x => x.Item2)
                .ThenBy(x => x.Item1, StringComparer.Ordinal)
                .Select(x => x.Item1)
                .ToArray();
            Assert.Equal(expected, allocated);
            Assert.DoesNotContain(delayedKey, allocated);
            Assert.Equal(1, GetPendingCount(reader, TenantId));
        }

        public void Dispose()
        {
            SqliteConnection.ClearAllPools();
            try
            {
                if (_fileSystem.Directory.Exists(_metadataDirectory))
                    _fileSystem.Directory.Delete(_metadataDirectory, recursive: true);
            }
            catch
            {
                // Best-effort cleanup.
            }
        }

        private MetadataRepository CreateRepository(int startupLoadBatchSize) =>
            new(
                _fileSystem,
                NullLogger<MetadataRepository>.Instance,
                _metadataDirectory,
                enableBackgroundPersistence: false,
                startupLoadBatchSize: startupLoadBatchSize);

        private FileMetadata CreateMetadata(
            string fileKey,
            FileProcessingStatus status,
            DateTime createdAt) =>
            new()
            {
                FileKey = fileKey,
                TenantId = TenantId,
                VolumeId = "vol-001",
                PhysicalPath = $"/test/{fileKey}.dat",
                DirectoryPath = "/test",
                FileSize = 1024,
                Status = status,
                CreatedAt = createdAt
            };

        private static ConcurrentDictionary<string, ConcurrentDictionary<string, FileMetadata>> GetActiveFiles(
            MetadataRepository repository)
        {
            var field = typeof(MetadataRepository).GetField(
                "_activeFiles",
                BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(field);
            return (ConcurrentDictionary<string, ConcurrentDictionary<string, FileMetadata>>)field!.GetValue(repository)!;
        }

        private static int GetPendingCount(MetadataRepository repository, string tenantId)
        {
            var field = typeof(MetadataRepository).GetField(
                "_pendingFileCounts",
                BindingFlags.NonPublic | BindingFlags.Instance);
            Assert.NotNull(field);
            var counters = (ConcurrentDictionary<string, int>)field!.GetValue(repository)!;
            return counters.TryGetValue(tenantId, out var count) ? count : 0;
        }
    }
}
