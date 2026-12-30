using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests;

[Collection("sqlite-pool")]
public sealed class ProjectionShadowTests : IDisposable
{
    private static readonly JsonSerializerOptions SnapshotJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false,
    };

    private readonly IFileSystem _fileSystem = new System.IO.Abstractions.FileSystem();
    private readonly List<IDisposable> _disposables = new();
    private readonly string _rootDirectory;
    private readonly string _metadataDirectory;
    private readonly string _quotaDirectory;
    private readonly string _queueDirectory;
    private readonly string _volumeDirectory;
    private readonly MetadataRepository _metadataRepository;
    private readonly DirectoryQuotaRepository _quotaRepository;

    public ProjectionShadowTests()
    {
        _rootDirectory = Path.Combine(Path.GetTempPath(), $"locus-test-projection-shadow-{Guid.NewGuid():N}");
        _metadataDirectory = Path.Combine(_rootDirectory, "metadata");
        _quotaDirectory = Path.Combine(_rootDirectory, "quota");
        _queueDirectory = Path.Combine(_rootDirectory, "queue");
        _volumeDirectory = Path.Combine(_rootDirectory, "volume");
        Directory.CreateDirectory(_metadataDirectory);
        Directory.CreateDirectory(_quotaDirectory);
        Directory.CreateDirectory(_queueDirectory);
        Directory.CreateDirectory(_volumeDirectory);

        _metadataRepository = new MetadataRepository(
            _fileSystem,
            new Mock<ILogger<MetadataRepository>>().Object,
            _metadataDirectory,
            enableBackgroundPersistence: false);
        _quotaRepository = new DirectoryQuotaRepository(
            _fileSystem,
            new Mock<ILogger<DirectoryQuotaRepository>>().Object,
            _quotaDirectory,
            enableBackgroundFlush: false);
        _disposables.Add(_metadataRepository);
        _disposables.Add(_quotaRepository);
    }

    public void Dispose()
    {
        for (var index = _disposables.Count - 1; index >= 0; index--)
        {
            try
            {
                _disposables[index].Dispose();
            }
            catch
            {
                // Best-effort test cleanup.
            }
        }

        try
        {
            if (Directory.Exists(_rootDirectory))
                Directory.Delete(_rootDirectory, recursive: true);
        }
        catch
        {
            // Best-effort test cleanup.
        }
    }

    [Fact]
    public void Options_Validate_RejectsUnsupportedShadowMode()
    {
        var options = new QueueEventJournalOptions
        {
            QueueDirectory = _queueDirectory,
            SnapshotBlockShadowMode = "gzip",
        };

        Assert.Throws<InvalidOperationException>(() => options.Validate());
    }

    [Fact]
    public async Task Snapshot_WithShadowDisabled_WritesLegacyJsonOnlyAndRemainsReadable()
    {
        const string tenantId = "tenant-shadow-off";
        const string fileKey = "file-shadow-off";
        var journal = CreateJournal();
        await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);
        var service = CreateService(journal, shadowMode: null);

        await service.ReplayTenantAsync(tenantId, CancellationToken.None);
        await service.SnapshotTenantAsync(tenantId, CancellationToken.None);

        var snapshotPath = GetSnapshotPath(tenantId);
        var sidecarPath = snapshotPath + ".v2";
        Assert.True(File.Exists(snapshotPath));
        Assert.False(File.Exists(sidecarPath));

        var summary = await ReadJsonSnapshotSummaryAsync(snapshotPath, CancellationToken.None);
        Assert.Equal(tenantId, summary.TenantId);
        Assert.Equal(1, summary.FileCount);
        Assert.Equal(await journal.GetTailOffsetAsync(tenantId, CancellationToken.None), summary.CursorOffset);

        await _metadataRepository.RemoveAsync(tenantId, fileKey, CancellationToken.None);
        await _quotaRepository.SetCurrentCountAsync(tenantId, tenantId, 0, CancellationToken.None);
        await _quotaRepository.SetCurrentCountAsync(tenantId, "/incoming", 0, CancellationToken.None);

        var rebuiltState = await service.RebuildTenantAsync(tenantId, CancellationToken.None);
        Assert.True(rebuiltState.HasSnapshot);
        Assert.NotNull(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
    }

    [Theory]
    [InlineData("raw")]
    [InlineData("deflate")]
    public async Task Snapshot_WithShadowMode_MatchesJsonAndDecodes(string mode)
    {
        const string tenantId = "tenant-shadow-on";
        var journal = CreateJournal();
        await journal.AppendAsync(CreateAcceptedEvent(tenantId, "file-shadow-a"), CancellationToken.None);
        await journal.AppendAsync(CreateAcceptedEvent(tenantId, "file-shadow-b"), CancellationToken.None);
        var service = CreateService(journal, shadowMode: mode);

        await service.ReplayTenantAsync(tenantId, CancellationToken.None);
        await service.SnapshotTenantAsync(tenantId, CancellationToken.None);

        var snapshotPath = GetSnapshotPath(tenantId);
        var sidecarPath = snapshotPath + ".v2";
        Assert.True(File.Exists(snapshotPath));
        Assert.True(File.Exists(sidecarPath));

        var jsonBytes = File.ReadAllBytes(snapshotPath);
        using (var sidecar = File.OpenRead(sidecarPath))
        using (var decoded = new MemoryStream())
        {
            ProjectionSnapshotBlocks.Decode(sidecar, decoded, tenantId, CancellationToken.None);
            Assert.Equal(jsonBytes, decoded.ToArray());
        }

        var summary = await ReadJsonSnapshotSummaryAsync(snapshotPath, CancellationToken.None);
        Assert.Equal(2, summary.FileCount);
        Assert.Equal(await journal.GetTailOffsetAsync(tenantId, CancellationToken.None), summary.CursorOffset);
        AssertNoTempFiles(Path.Combine(_queueDirectory, tenantId));
    }

    [Fact]
    public async Task Rebuild_WithCorruptSidecar_UsesJsonRecoverySource()
    {
        const string tenantId = "tenant-shadow-corrupt";
        const string fileKey = "file-shadow-corrupt";
        var journal = CreateJournal();
        await journal.AppendAsync(CreateAcceptedEvent(tenantId, fileKey), CancellationToken.None);
        var service = CreateService(journal, shadowMode: "raw");

        await service.ReplayTenantAsync(tenantId, CancellationToken.None);
        await service.SnapshotTenantAsync(tenantId, CancellationToken.None);
        var snapshotPath = GetSnapshotPath(tenantId);
        var sidecarPath = snapshotPath + ".v2";
        File.WriteAllBytes(sidecarPath, new byte[] { 0xDE, 0xAD, 0xBE, 0xEF });

        await _metadataRepository.RemoveAsync(tenantId, fileKey, CancellationToken.None);
        await _quotaRepository.SetCurrentCountAsync(tenantId, tenantId, 0, CancellationToken.None);
        await _quotaRepository.SetCurrentCountAsync(tenantId, "/incoming", 0, CancellationToken.None);

        var rebuiltState = await service.RebuildTenantAsync(tenantId, CancellationToken.None);
        Assert.True(rebuiltState.HasSnapshot);
        Assert.NotNull(await _metadataRepository.GetAsync(tenantId, fileKey, CancellationToken.None));
    }

    [Fact]
    public async Task Snapshot_WhenShadowPreparationFails_PreservesPreviousJsonAndCleansTemps()
    {
        const string tenantId = "tenant-shadow-interrupted";
        var journal = CreateJournal();
        await journal.AppendAsync(CreateAcceptedEvent(tenantId, "file-shadow-1"), CancellationToken.None);
        var options = CreateOptions(shadowMode: "raw");
        var service = CreateService(journal, options);

        await service.ReplayTenantAsync(tenantId, CancellationToken.None);
        await service.SnapshotTenantAsync(tenantId, CancellationToken.None);
        var snapshotPath = GetSnapshotPath(tenantId);
        var sidecarPath = snapshotPath + ".v2";
        var previousJson = File.ReadAllBytes(snapshotPath);
        var previousSidecar = File.ReadAllBytes(sidecarPath);

        await journal.AppendAsync(CreateAcceptedEvent(tenantId, "file-shadow-2"), CancellationToken.None);
        await service.ReplayTenantAsync(tenantId, CancellationToken.None);
        options.SnapshotBlockShadowMode = "invalid";

        await Assert.ThrowsAsync<InvalidOperationException>(() => service.SnapshotTenantAsync(tenantId, CancellationToken.None));

        Assert.Equal(previousJson, File.ReadAllBytes(snapshotPath));
        Assert.Equal(previousSidecar, File.ReadAllBytes(sidecarPath));
        AssertNoTempFiles(Path.Combine(_queueDirectory, tenantId));
    }

    [Fact]
    public async Task Snapshot_WhenSidecarPublishIsInterrupted_CleansTempAndKeepsJsonValid()
    {
        const string tenantId = "tenant-shadow-sidecar-failure";
        var journal = CreateJournal();
        await journal.AppendAsync(CreateAcceptedEvent(tenantId, "file-shadow-interrupt-1"), CancellationToken.None);
        var service = CreateService(journal, shadowMode: "deflate");

        await service.ReplayTenantAsync(tenantId, CancellationToken.None);
        await service.SnapshotTenantAsync(tenantId, CancellationToken.None);
        var snapshotPath = GetSnapshotPath(tenantId);
        var sidecarPath = snapshotPath + ".v2";
        File.Delete(sidecarPath);
        Directory.CreateDirectory(sidecarPath);

        await journal.AppendAsync(CreateAcceptedEvent(tenantId, "file-shadow-interrupt-2"), CancellationToken.None);
        await service.ReplayTenantAsync(tenantId, CancellationToken.None);

        await Assert.ThrowsAsync<IOException>(() => service.SnapshotTenantAsync(tenantId, CancellationToken.None));

        var summary = await ReadJsonSnapshotSummaryAsync(snapshotPath, CancellationToken.None);
        Assert.Equal(2, summary.FileCount);
        AssertNoTempFiles(Path.Combine(_queueDirectory, tenantId));
    }

    [Fact]
    public async Task Replay_WithShadowMode_SuppressesCompactionAndKeepsJournalSuffix()
    {
        const string tenantId = "tenant-shadow-compaction";
        var journal = CreateJournal();
        await journal.AppendAsync(CreateAcceptedEvent(tenantId, "file-shadow-compact"), CancellationToken.None);
        var baseBefore = await journal.GetBaseOffsetAsync(tenantId, CancellationToken.None);
        var tailBefore = await journal.GetTailOffsetAsync(tenantId, CancellationToken.None);
        Assert.True(tailBefore > baseBefore);
        var service = CreateService(
            journal,
            shadowMode: "raw",
            enableCompaction: true,
            minBytesBeforeCompaction: 1);

        var state = await service.ReplayTenantAsync(tenantId, CancellationToken.None);

        Assert.True(state.HasSnapshot);
        Assert.Equal(baseBefore, await journal.GetBaseOffsetAsync(tenantId, CancellationToken.None));
        Assert.Equal(tailBefore, await journal.GetTailOffsetAsync(tenantId, CancellationToken.None));
        var snapshotPath = GetSnapshotPath(tenantId);
        Assert.True(File.Exists(snapshotPath));
        Assert.True(File.Exists(snapshotPath + ".v2"));
        var tenantFiles = Directory.GetFiles(Path.Combine(_queueDirectory, tenantId));
        Assert.Single(tenantFiles, path => path.EndsWith("projection.snapshot.json", StringComparison.Ordinal));
        Assert.Single(tenantFiles, path => path.EndsWith("projection.snapshot.json.v2", StringComparison.Ordinal));
        AssertNoTempFiles(Path.Combine(_queueDirectory, tenantId));
    }

    private QueueEventJournalOptions CreateOptions(
        string? shadowMode,
        bool enableCompaction = false,
        long minBytesBeforeCompaction = 1)
    {
        var options = new QueueEventJournalOptions
        {
            QueueDirectory = _queueDirectory,
            Enabled = true,
            EnableProjection = true,
            EnableCompaction = enableCompaction,
            MinBytesBeforeCompaction = minBytesBeforeCompaction,
            AutomaticSnapshotInterval = TimeSpan.FromHours(1),
            MinBytesBeforeAutomaticSnapshot = long.MaxValue,
            MaxRecordsPerTenantPerCycle = 16,
            MaxTenantsPerCycle = 4,
            BusyCycleDelay = TimeSpan.FromMilliseconds(10),
            IdleCycleDelay = TimeSpan.FromMilliseconds(10),
            MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1),
        };
        options.SnapshotBlockShadowMode = shadowMode;
        options.Validate();
        return options;
    }

    private FileQueueEventJournal CreateJournal()
    {
        var journal = new FileQueueEventJournal(
            _fileSystem,
            new Mock<ILogger<FileQueueEventJournal>>().Object,
            new QueueEventJournalOptions
            {
                QueueDirectory = _queueDirectory,
                JournalFormat = JournalFormat.BinaryV1,
            });
        _disposables.Add(journal);
        return journal;
    }

    private QueueEventProjectionService CreateService(
        FileQueueEventJournal journal,
        string? shadowMode,
        bool enableCompaction = false,
        long minBytesBeforeCompaction = 1)
    {
        return CreateService(journal, CreateOptions(shadowMode, enableCompaction, minBytesBeforeCompaction));
    }

    private QueueEventProjectionService CreateService(FileQueueEventJournal journal, QueueEventJournalOptions options)
    {
        var tenantQuotaManager = new TenantQuotaManager(
            _quotaRepository,
            new Mock<ILogger<TenantQuotaManager>>().Object);
        var directoryQuotaManager = new DirectoryQuotaManager(
            _quotaRepository,
            new Mock<ILogger<DirectoryQuotaManager>>().Object);
        var service = new QueueEventProjectionService(
            journal,
            _metadataRepository,
            tenantQuotaManager,
            directoryQuotaManager,
            _fileSystem,
            options,
            new Mock<ILogger<QueueEventProjectionService>>().Object,
            quotaMaintenanceStore: new DirectoryQuotaRepositoryProjectionMaintenanceStore(_quotaRepository));
        _disposables.Add(service);
        return service;
    }

    private QueueEventRecord CreateAcceptedEvent(string tenantId, string fileKey)
    {
        const string directoryPath = "/incoming";
        var physicalPath = Path.Combine(_volumeDirectory, tenantId, "incoming", fileKey + ".dcm");
        Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
        File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3, 4 });
        return new QueueEventRecord
        {
            TenantId = tenantId,
            FileKey = fileKey,
            EventType = QueueEventType.Accepted,
            OccurredAtUtc = DateTime.UtcNow,
            VolumeId = "vol-001",
            PhysicalPath = physicalPath,
            DirectoryPath = directoryPath,
            FileSize = 4,
            Status = FileProcessingStatus.Pending,
            RetryCount = 0,
            OriginalFileName = fileKey + ".dcm",
            FileExtension = ".dcm",
        };
    }

    private string GetSnapshotPath(string tenantId)
    {
        return Path.Combine(_queueDirectory, tenantId, "projection.snapshot.json");
    }

    private async Task<ProjectionSnapshotSummary> ReadJsonSnapshotSummaryAsync(string path, CancellationToken ct)
    {
        using var stream = File.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        return await ProjectionSnapshotReader.ReadAsync(stream, SnapshotJsonOptions, null, ct);
    }

    private static void AssertNoTempFiles(string directory)
    {
        var tempFiles = Directory.GetFiles(directory, "*.tmp", SearchOption.TopDirectoryOnly);
        Assert.Empty(tempFiles);
    }
}
