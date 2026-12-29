using System.Collections;
using System.Reflection;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;

namespace Locus.Storage.Tests;

public sealed class MetadataPersistenceCapacityTests : IDisposable
{
    private const string Tenant = "tenant";
    private readonly string _directory = Path.Combine(Path.GetTempPath(), $"locus-capacity-{Guid.NewGuid():N}");

    [Fact]
    public void DrainPersistenceQueueForTenant_FlushesOnlySpecifiedTenant_AndReleasesQueueState()
    {
        const string otherTenant = "other-tenant";
        using var repository = new MetadataRepository(new System.IO.Abstractions.FileSystem(),
            NullLogger<MetadataRepository>.Instance, _directory, enableBackgroundPersistence: false,
            maxDrainBatchSize: 1, maxPersistenceQueueSize: 4);

        foreach (var tenant in new[] { Tenant, otherTenant })
        {
            var operation = Invoke(repository, "CreatePersistenceUpsert", Metadata(tenant, "file"))!;
            Assert.True((bool)Invoke(repository, "TryWritePersistenceOperation", operation)!);
        }
        Assert.Equal(2, Depth(repository, "_persistenceChannelDepth"));

        Invoke(repository, "DrainPersistenceQueueForTenant", Tenant);

        Assert.Equal((long)FileProcessingStatus.Pending, ReadStatus(Tenant, "file"));
        Assert.False(File.Exists(Path.Combine(_directory, otherTenant, "metadata.db")));
        Assert.Equal(1, Depth(repository, "_persistenceChannelDepth"));
        Assert.Single(OrderTracking(repository));

        while (Drain(repository)) { }

        Assert.Equal((long)FileProcessingStatus.Pending, ReadStatus(otherTenant, "file"));
        Assert.Equal(0, Depth(repository, "_persistenceChannelDepth"));
        Assert.Equal(0, Depth(repository, "_coalescedDepth"));
        AssertTrackingReleased(repository);
    }

    [Fact]
    public async Task Saturation_BoundsCoalescedDepth_PrefersLatestSameKey_AndReleasesDepthAndTracking()
    {
        const int capacity = 3;
        using var repository = new MetadataRepository(new System.IO.Abstractions.FileSystem(),
            NullLogger<MetadataRepository>.Instance, _directory, enableBackgroundPersistence: true,
            maxDrainBatchSize: 1, maxPersistenceQueueSize: capacity, persistenceIntervalSeconds: 600);
        var state = CreatePersistenceState(repository, Tenant);
        var commitLock = state.GetType()
            .GetField("CommitLock", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)!
            .GetValue(state)!;
        using var cancellation = new CancellationTokenSource();
        Task? backpressured = null;

        // Hold the per-tenant commit lock so the background worker cannot drain while we saturate.
        Monitor.Enter(commitLock);
        try
        {
            for (var index = 0; index < capacity; index++)
            {
                var operation = Invoke(repository, "CreatePersistenceUpsert", Metadata(Tenant, $"queued-{index}"))!;
                Assert.True((bool)Invoke(repository, "TryWritePersistenceOperation", operation)!);
            }
            Assert.Equal(capacity, Depth(repository, "_persistenceChannelDepth"));
            Assert.Equal(0, Depth(repository, "_coalescedDepth"));

            for (var index = 0; index < capacity; index++)
                CompleteSynchronously(repository.AddOrUpdateAsync(Metadata(Tenant, $"coalesced-{index}")));
            Assert.Equal(capacity, Depth(repository, "_coalescedDepth"));

            CompleteSynchronously(repository.AddOrUpdateAsync(
                Metadata(Tenant, "coalesced-0", FileProcessingStatus.Failed)));
            Assert.Equal(capacity, Depth(repository, "_coalescedDepth"));

            backpressured = repository.AddOrUpdateAsync(Metadata(Tenant, "backpressured"), cancellation.Token);
            Assert.False(backpressured.IsCompleted);
            Assert.Equal(capacity, Depth(repository, "_persistenceChannelDepth"));
            Assert.Equal(capacity, Depth(repository, "_coalescedDepth"));

            cancellation.Cancel();
            var deadline = DateTime.UtcNow.AddSeconds(5);
            while (!backpressured.IsCompleted && DateTime.UtcNow < deadline)
                Thread.Sleep(10);
            Assert.True(backpressured.IsCompleted);
        }
        finally
        {
            cancellation.Cancel();
            Monitor.Exit(commitLock);
        }

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => backpressured!);
        Invoke(repository, "DrainPersistenceQueueForTenant", Tenant);
        while (Drain(repository)) { }

        for (var index = 0; index < capacity; index++)
            Assert.Equal((long)FileProcessingStatus.Pending, ReadStatus(Tenant, $"queued-{index}"));
        Assert.Equal((long)FileProcessingStatus.Failed, ReadStatus(Tenant, "coalesced-0"));
        for (var index = 1; index < capacity; index++)
            Assert.Equal((long)FileProcessingStatus.Pending, ReadStatus(Tenant, $"coalesced-{index}"));
        Assert.Null(ReadStatus(Tenant, "backpressured"));
        Assert.Null(await repository.GetAsync(Tenant, "backpressured", TestContext.Current.CancellationToken));
        Assert.Equal(capacity - 1, PendingCount(repository, Tenant));
        Assert.Equal(0, Depth(repository, "_persistenceChannelDepth"));
        Assert.Equal(0, Depth(repository, "_coalescedDepth"));
        AssertTrackingReleased(repository);
    }

    [Fact]
    public async Task AddOrUpdateAsync_WhenTokenAlreadyCanceled_ThrowsAndLeavesNoPendingEntryOrPersistence()
    {
        using var repository = new MetadataRepository(new System.IO.Abstractions.FileSystem(),
            NullLogger<MetadataRepository>.Instance, _directory, enableBackgroundPersistence: false,
            maxDrainBatchSize: 1, maxPersistenceQueueSize: 4);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => repository.AddOrUpdateAsync(Metadata(Tenant, "canceled"), cancellation.Token));

        Assert.False(File.Exists(Path.Combine(_directory, Tenant, "metadata.db")));
        Assert.Null(await repository.GetAsync(Tenant, "canceled", TestContext.Current.CancellationToken));
        Assert.Null(ReadStatus(Tenant, "canceled"));
        Assert.Null(await repository.GetNextPendingFileAsync(Tenant, TestContext.Current.CancellationToken));
        Assert.Equal(0, PendingCount(repository, Tenant));
        Assert.Equal(0, Depth(repository, "_persistenceChannelDepth"));
        Assert.Equal(0, Depth(repository, "_coalescedDepth"));
        AssertTrackingReleased(repository);
    }

    [Fact]
    public async Task GetNextPendingFileAsync_WhenTokenAlreadyCanceled_ThrowsAndLeavesPendingEntryUnchanged()
    {
        using var repository = new MetadataRepository(new System.IO.Abstractions.FileSystem(),
            NullLogger<MetadataRepository>.Instance, _directory, enableBackgroundPersistence: false,
            maxDrainBatchSize: 1, maxPersistenceQueueSize: 4);
        await repository.AddOrUpdateAsync(Metadata(Tenant, "pending"), TestContext.Current.CancellationToken);
        Assert.Equal(1, PendingCount(repository, Tenant));

        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => repository.GetNextPendingFileAsync(Tenant, cancellation.Token));

        var stored = await repository.GetAsync(Tenant, "pending", TestContext.Current.CancellationToken);
        Assert.NotNull(stored);
        Assert.Equal(FileProcessingStatus.Pending, stored.Status);
        Assert.Equal(1, PendingCount(repository, Tenant));
        Assert.Equal((long)FileProcessingStatus.Pending, ReadStatus(Tenant, "pending"));
        AssertTrackingReleased(repository);
    }

    private FileMetadata Metadata(string tenantId, string key, FileProcessingStatus status = FileProcessingStatus.Pending) => new()
    {
        TenantId = tenantId, FileKey = key, VolumeId = "volume",
        PhysicalPath = Path.Combine(_directory, tenantId, key), DirectoryPath = "/",
        CreatedAt = DateTime.UtcNow, Status = status
    };

    private long? ReadStatus(string tenantId, string key)
    {
        using var connection = new SqliteConnection($"Data Source={Path.Combine(_directory, tenantId, "metadata.db")};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT status FROM files WHERE file_key = $key";
        command.Parameters.AddWithValue("$key", key);
        return command.ExecuteScalar() as long?;
    }

    private static int PendingCount(MetadataRepository repository, string tenantId)
    {
        var field = typeof(MetadataRepository)
            .GetField("_pendingFileCounts", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var counts = (IDictionary)field.GetValue(repository)!;
        return counts.Contains(tenantId) ? (int)counts[tenantId]! : 0;
    }

    private static object CreatePersistenceState(MetadataRepository repository, string tenantId)
    {
        var field = typeof(MetadataRepository)
            .GetField("_persistenceTenants", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var tenants = (IDictionary)field.GetValue(repository)!;
        var queueType = field.FieldType.GetGenericArguments()[1];
        var state = Activator.CreateInstance(queueType,
            BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
            null, new object[] { tenantId }, null)!;
        tenants[tenantId] = state;
        return state;
    }

    private static bool Drain(MetadataRepository repository) => (bool)Invoke(repository, "DrainPersistenceBatch")!;

    private static int Depth(MetadataRepository repository, string field) =>
        (int)typeof(MetadataRepository).GetField(field, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(repository)!;

    private static IDictionary OrderTracking(MetadataRepository repository) =>
        (IDictionary)typeof(MetadataRepository)
            .GetField("_persistenceOrder", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(repository)!;

    private static void AssertTrackingReleased(MetadataRepository repository) => Assert.Empty(OrderTracking(repository));

    private static void CompleteSynchronously(Task task)
    {
        Assert.True(task.IsCompleted);
        task.GetAwaiter().GetResult();
    }

    private static object? Invoke(MetadataRepository repository, string name, params object[] args) =>
        typeof(MetadataRepository).GetMethod(name, BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(repository, args);

    public void Dispose()
    {
        if (Directory.Exists(_directory))
            Directory.Delete(_directory, true);
    }
}
