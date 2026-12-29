using System;
using System.Collections.Concurrent;
using System.IO;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using System.IO.Abstractions.TestingHelpers;
using Xunit;

namespace Locus.Storage.Tests
{
    public class FileWatcherPruningTests
    {
        private const int MaxImportedFilesCacheSize = 10_000;

        private static readonly FieldInfo ImportedFilesField =
            typeof(FileWatcher).GetField("_importedFiles", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("_importedFiles field not found.");

        private static readonly FieldInfo ImportedFilesCountField =
            typeof(FileWatcher).GetField("_importedFilesCount", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("_importedFilesCount field not found.");

        private static readonly FieldInfo ImportedPruneCursorField =
            typeof(FileWatcher).GetField("_importedPruneCursor", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("_importedPruneCursor field not found.");

        [Fact]
        public async Task ScanNowAsync_PrunesStaleEntriesAcrossBudgetedSweeps()
        {
            var fileSystem = new MockFileSystem();
            var watchPath = Path.Combine(Path.GetTempPath(), "watch-prune-stale");
            var staleRoot = Path.Combine(Path.GetTempPath(), "stale-prune");
            fileSystem.Directory.CreateDirectory(watchPath);
            var (fileWatcher, configuration) = CreateWatcher(fileSystem, watchPath, "watcher-prune-stale");
            var importedFiles = (ConcurrentDictionary<string, string>)ImportedFilesField.GetValue(fileWatcher)!;
            for (var i = 0; i < MaxImportedFilesCacheSize; i++)
            {
                var stalePath = fileSystem.Path.Combine(
                    staleRoot,
                    $"stale-{i:D6}.dcm");
                importedFiles.TryAdd(stalePath, $"stale-key-{i:D6}");
            }
            ImportedFilesCountField.SetValue(fileWatcher, MaxImportedFilesCacheSize);

            await fileWatcher.ScanNowAsync(configuration, CancellationToken.None);
            Assert.Equal(MaxImportedFilesCacheSize - 500, importedFiles.Count);

            await fileWatcher.ScanNowAsync(configuration, CancellationToken.None);
            Assert.Equal(MaxImportedFilesCacheSize - 1_000, importedFiles.Count);
        }

        [Fact]
        public async Task ScanNowAsync_PruneCursorResumesAcrossSweepsAndRestartsAtEnd()
        {
            var fileSystem = new MockFileSystem();
            var watchPath = Path.Combine(Path.GetTempPath(), "watch-prune-cursor");
            var livePath = Path.Combine(Path.GetTempPath(), "live-prune");
            fileSystem.Directory.CreateDirectory(watchPath);
            fileSystem.Directory.CreateDirectory(livePath);
            var (fileWatcher, configuration) = CreateWatcher(fileSystem, watchPath, "watcher-prune-cursor");
            var importedFiles = (ConcurrentDictionary<string, string>)ImportedFilesField.GetValue(fileWatcher)!;
            for (var i = 0; i < 600; i++)
            {
                var liveFile = fileSystem.Path.Combine(livePath, $"live-{i:D4}.dcm");
                fileSystem.File.WriteAllText(liveFile, "content");
                importedFiles.TryAdd(liveFile, $"live-key-{i:D4}");
            }
            ImportedFilesCountField.SetValue(fileWatcher, MaxImportedFilesCacheSize);

            await fileWatcher.ScanNowAsync(configuration, CancellationToken.None);
            Assert.NotNull(ImportedPruneCursorField.GetValue(fileWatcher));

            await fileWatcher.ScanNowAsync(configuration, CancellationToken.None);
            Assert.Null(ImportedPruneCursorField.GetValue(fileWatcher));
            Assert.Equal(600, importedFiles.Count);
        }

        private static (FileWatcher Watcher, FileWatcherConfiguration Configuration) CreateWatcher(
            MockFileSystem fileSystem,
            string watchPath,
            string watcherId)
        {
            var tenantId = "tenant-prune";
            var tenantManager = new Mock<ITenantManager>();
            var tenant = new Mock<ITenantContext>();
            tenant.Setup(t => t.TenantId).Returns(tenantId);
            tenant.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            tenantManager
                .Setup(m => m.GetTenantAsync(tenantId, It.IsAny<CancellationToken>()))
                .ReturnsAsync(tenant.Object);
            var storagePool = new Mock<IStoragePool>();

            var watcher = new FileWatcher(
                fileSystem,
                storagePool.Object,
                tenantManager.Object,
                NullLogger<FileWatcher>.Instance,
                Path.Combine(Path.GetTempPath(), "watch-prune-config"));
            var configuration = new FileWatcherConfiguration
            {
                WatcherId = watcherId,
                TenantId = tenantId,
                WatchPath = watchPath,
                Enabled = true,
                MultiTenantMode = false,
                IncludeSubdirectories = true,
                FilePatterns = new System.Collections.Generic.List<string> { "*.dcm" },
                MinFileAge = TimeSpan.Zero,
                MaxConcurrentImports = 1,
                PostImportAction = PostImportAction.Keep,
                FileStabilityCheckDelay = TimeSpan.Zero,
                EnableImportedFilesPruneThrottle = false,
                ImportedFilesPruneInterval = TimeSpan.Zero
            };
            return (watcher, configuration);
        }
    }
}
