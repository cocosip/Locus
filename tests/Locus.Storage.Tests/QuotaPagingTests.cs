using System.Collections.Concurrent;
using System.IO.Abstractions;
using System.Reflection;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;

namespace Locus.Storage.Tests;

public sealed class QuotaPagingTests : IDisposable
{
    private const string TenantId = "paging-tenant";
    private static readonly TimeSpan WriteTimeout = TimeSpan.FromSeconds(5);

    private readonly IFileSystem _fileSystem = new System.IO.Abstractions.FileSystem();
    private readonly string _directory = Path.Combine(Path.GetTempPath(), $"locus-quota-paging-{Guid.NewGuid():N}");

    [Fact]
    public async Task OpenPageReaderAsync_FlushesDirtyCountersIntoSnapshot()
    {
        using var repository = CreateRepository();
        await repository.GetOrCreateAsync(TenantId, "a");
        await repository.GetOrCreateAsync(TenantId, "b");
        Assert.True(await repository.TryIncrementAsync(TenantId, "a"));
        Assert.True(await repository.TryIncrementAsync(TenantId, "a"));
        Assert.True(await repository.TryIncrementAsync(TenantId, "b"));

        using var reader = await repository.OpenPageReaderAsync(TenantId);
        var page = await reader.ReadNextAsync(10);

        Assert.Equal(new[] { "a", "b" }, page.Select(q => q.DirectoryPath).ToArray());
        Assert.Equal(2, page[0].CurrentCount);
        Assert.Equal(1, page[1].CurrentCount);
        Assert.Empty(await reader.ReadNextAsync(10));
    }

    [Fact]
    public async Task ReadNextAsync_MutationsBetweenPages_KeepOpenSnapshotAndDoNotBlockWriters()
    {
        using var repository = CreateRepository();
        for (var i = 0; i < 5; i++)
            await repository.GetOrCreateAsync(TenantId, $"dir-{i}");
        Assert.True(await repository.TryIncrementAsync(TenantId, "dir-1"));
        Assert.True(await repository.TryIncrementAsync(TenantId, "dir-3"));
        Assert.True(await repository.TryIncrementAsync(TenantId, "dir-3"));

        using var reader = await repository.OpenPageReaderAsync(TenantId);
        var page1 = await reader.ReadNextAsync(2);
        Assert.Equal(new[] { "dir-0", "dir-1" }, page1.Select(q => q.DirectoryPath).ToArray());
        Assert.Equal(1, page1[1].CurrentCount);

        Assert.True(await repository.TryIncrementAsync(TenantId, "dir-1").WaitAsync(WriteTimeout));
        var added = await repository.GetOrCreateAsync(TenantId, "dir-9").WaitAsync(WriteTimeout);
        Assert.NotNull(added);
        Assert.True(await repository.RemoveAsync(TenantId, "dir-3").WaitAsync(WriteTimeout));
        await repository.UpdateAsync(
            TenantId,
            new DirectoryQuota { DirectoryPath = "dir-4", MaxCount = 7, Enabled = false }).WaitAsync(WriteTimeout);

        var page2 = await reader.ReadNextAsync(2);
        var page3 = await reader.ReadNextAsync(2);
        var remaining = page2.Concat(page3).ToArray();

        Assert.Equal(new[] { "dir-2", "dir-3", "dir-4" }, remaining.Select(q => q.DirectoryPath).ToArray());
        Assert.Equal(new[] { 0, 2, 0 }, remaining.Select(q => q.CurrentCount).ToArray());
        Assert.Equal(0, remaining[2].MaxCount);
        Assert.True(remaining[2].Enabled);
        Assert.Empty(await reader.ReadNextAsync(2));
    }

    [Fact]
    public async Task ReadNextAsync_OrdersByBinaryDirectoryPathAcrossPages()
    {
        using var repository = CreateRepository();
        var paths = new[] { "b", "B", "a", "A", "aa", "a/b", "a-b", "Z", "z" };
        foreach (var path in paths)
            await repository.GetOrCreateAsync(TenantId, path);

        var expected = paths.OrderBy(p => p, StringComparer.Ordinal).ToArray();
        var actual = new List<string>();
        using var reader = await repository.OpenPageReaderAsync(TenantId);

        while (true)
        {
            var page = await reader.ReadNextAsync(2);
            if (page.Count == 0)
                break;
            Assert.InRange(page.Count, 1, 2);
            actual.AddRange(page.Select(q => q.DirectoryPath));
        }

        Assert.Equal(expected, actual.ToArray());
        Assert.Equal(expected.Length, actual.Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public async Task ReadNextAsync_InvalidPageSize_ThrowsAndKeepsReaderUsable()
    {
        using var repository = CreateRepository();
        await repository.GetOrCreateAsync(TenantId, "a");
        using var reader = await repository.OpenPageReaderAsync(TenantId);

        foreach (var invalid in new[] { 0, -1, DirectoryQuotaRepository.MaxPageSize + 1, int.MaxValue })
        {
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => reader.ReadNextAsync(invalid));
        }

        var page = await reader.ReadNextAsync(1);
        Assert.Single(page);
        Assert.Equal("a", page[0].DirectoryPath);
    }

    [Fact]
    public async Task OpenAndRead_WhenCancelled_ThrowsOperationCanceledAndKeepsStateUsable()
    {
        using var repository = CreateRepository();
        await repository.GetOrCreateAsync(TenantId, "a");

        using (var cancelledOpen = new CancellationTokenSource())
        {
            cancelledOpen.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => repository.OpenPageReaderAsync(TenantId, cancelledOpen.Token));
        }

        using var reader = await repository.OpenPageReaderAsync(TenantId).WaitAsync(WriteTimeout);
        using (var cancelledRead = new CancellationTokenSource())
        {
            cancelledRead.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => reader.ReadNextAsync(1, cancelledRead.Token));
        }

        var page = await reader.ReadNextAsync(1);
        Assert.Single(page);
        Assert.Equal("a", page[0].DirectoryPath);
    }

    [Fact]
    public async Task QuotaPageReader_Dispose_IsIdempotentAndRejectsFurtherReads()
    {
        using var repository = CreateRepository();
        await repository.GetOrCreateAsync(TenantId, "a");
        var reader = await repository.OpenPageReaderAsync(TenantId);
        Assert.Single(await reader.ReadNextAsync(1));

        reader.Dispose();
        reader.Dispose();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => reader.ReadNextAsync(1));

        await repository.GetOrCreateAsync(TenantId, "b");
        using var nextReader = await repository.OpenPageReaderAsync(TenantId);
        var page = await nextReader.ReadNextAsync(10);
        Assert.Equal(new[] { "a", "b" }, page.Select(q => q.DirectoryPath).ToArray());
    }

    [Fact]
    public async Task OpenPageReaderAsync_WhenFlushFails_KeepsDirtyStateAndRetries()
    {
        using var repository = CreateRepository(new SqliteOptions { BusyTimeoutMs = 10 });
        await repository.GetOrCreateAsync(TenantId, "a");
        var initial = await repository.GetAsync(TenantId, "a");
        Assert.NotNull(initial);
        Assert.True(await repository.TryIncrementAsync(TenantId, "a"));

        var dbPath = Path.Combine(_directory, TenantId, "quotas.db");
        using (var blocker = OpenExclusiveLock(dbPath))
        {
            await Assert.ThrowsAsync<SqliteException>(
                () => repository.OpenPageReaderAsync(TenantId));

            AssertDirtyStateRetained(repository, "a");
            var cached = await repository.GetAsync(TenantId, "a");
            Assert.NotNull(cached);
            Assert.Equal(1, cached!.CurrentCount);
            Assert.Equal(initial!.LastUpdated, cached.LastUpdated);
            Assert.Equal(initial.CreatedAt, cached.CreatedAt);
        }

        using var reader = await repository.OpenPageReaderAsync(TenantId).WaitAsync(WriteTimeout);
        var page = await reader.ReadNextAsync(10);
        Assert.Single(page);
        Assert.Equal("a", page[0].DirectoryPath);
        Assert.Equal(1, page[0].CurrentCount);
        Assert.Equal(initial.CreatedAt, page[0].CreatedAt);
        Assert.True(page[0].LastUpdated >= initial.LastUpdated);
    }

    [Fact]
    public async Task OpenPageReaderAsync_WhenFlushCancelledBeforeCommit_KeepsDirtyStateAndRetries()
    {
        using var repository = CreateRepository();
        await repository.GetOrCreateAsync(TenantId, "a");
        var initial = await repository.GetAsync(TenantId, "a");
        Assert.NotNull(initial);
        Assert.True(await repository.TryIncrementAsync(TenantId, "a"));

        var dbPath = Path.Combine(_directory, TenantId, "quotas.db");
        using var blocker = OpenExclusiveLock(dbPath);
        using var cts = new CancellationTokenSource();
        var openTask = Task.Run(() => repository.OpenPageReaderAsync(TenantId, cts.Token));

        await Task.Delay(100);
        cts.Cancel();
        Rollback(blocker);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => openTask.WaitAsync(WriteTimeout));
        AssertDirtyStateRetained(repository, "a");
        var cached = await repository.GetAsync(TenantId, "a");
        Assert.NotNull(cached);
        Assert.Equal(1, cached!.CurrentCount);
        Assert.Equal(initial!.LastUpdated, cached.LastUpdated);
        Assert.Equal(initial.CreatedAt, cached.CreatedAt);

        using var reader = await repository.OpenPageReaderAsync(TenantId).WaitAsync(WriteTimeout);
        var page = await reader.ReadNextAsync(10);
        Assert.Single(page);
        Assert.Equal(1, page[0].CurrentCount);
        Assert.Equal(initial.CreatedAt, page[0].CreatedAt);
        Assert.True(page[0].LastUpdated >= initial.LastUpdated);
    }

    private DirectoryQuotaRepository CreateRepository(SqliteOptions? sqliteOptions = null)
    {
        return new DirectoryQuotaRepository(
            _fileSystem,
            NullLogger<DirectoryQuotaRepository>.Instance,
            _directory,
            sqliteOptions,
            enableBackgroundFlush: false);
    }

    private static SqliteConnection OpenExclusiveLock(string dbPath)
    {
        var connection = new SqliteConnection($"Data Source={dbPath};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "BEGIN EXCLUSIVE;";
        command.ExecuteNonQuery();
        return connection;
    }

    private static void Rollback(SqliteConnection connection)
    {
        using var command = connection.CreateCommand();
        command.CommandText = "ROLLBACK;";
        command.ExecuteNonQuery();
    }

    private static void AssertDirtyStateRetained(DirectoryQuotaRepository repository, string directoryPath)
    {
        var dirtyByTenant = GetPrivateField<ConcurrentDictionary<string, ConcurrentDictionary<string, byte>>>(
            repository, "_dirtyDirectoryKeysByTenant");
        Assert.True(dirtyByTenant.TryGetValue(TenantId, out var dirtyDirectories));
        Assert.True(dirtyDirectories!.ContainsKey(directoryPath));
        Assert.True(GetPrivateField<ConcurrentDictionary<string, byte>>(repository, "_dirtyTenants").ContainsKey(TenantId));

        var countersByTenant = (System.Collections.IDictionary)GetPrivateField<object>(repository, "_atomicCounters");
        var counters = countersByTenant[TenantId];
        Assert.NotNull(counters);
        var tryGetValue = counters!.GetType().GetMethod("TryGetValue");
        Assert.NotNull(tryGetValue);
        var arguments = new object?[] { directoryPath, null };
        Assert.True((bool)tryGetValue!.Invoke(counters, arguments)!);
        var state = arguments[1]!;
        var dirtyField = state.GetType().GetField("Dirty", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
        Assert.NotNull(dirtyField);
        Assert.True((bool)dirtyField!.GetValue(state)!);
    }

    private static T GetPrivateField<T>(object target, string fieldName)
    {
        var field = target.GetType().GetField(fieldName, BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        return (T)field!.GetValue(target)!;
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_directory))
                Directory.Delete(_directory, recursive: true);
        }
        catch (IOException)
        {
            // Best-effort cleanup of the temporary quota directory.
        }
    }
}
