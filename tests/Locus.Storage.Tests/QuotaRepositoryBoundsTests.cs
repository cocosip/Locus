using System.Collections.Concurrent;
using System.IO.Abstractions;
using System.Reflection;
using Locus.Core.Models;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Locus.Storage.Tests;

[Collection("sqlite-pool")]
public sealed class QuotaRepositoryBoundsTests : IDisposable
{
    private readonly IFileSystem _fileSystem = new System.IO.Abstractions.FileSystem();
    private readonly string _directory = Path.Combine(
        Path.GetTempPath(),
        $"locus-quota-bounds-{Guid.NewGuid():N}");

    [Fact]
    public async Task GetAsync_HighCardinalityReads_KeepQuotaCacheBoundedAndReloadEvictedRows()
    {
        const string tenant = "bounds-read-tenant";
        const int rowCount = 4500;
        var dbPath = Path.Combine(_directory, tenant, "quotas.db");

        using (var init = CreateRepository())
        {
            await init.GetOrCreateAsync(tenant, "/seed");
        }

        var now = DateTime.UtcNow.ToString("O");
        using (var connection = new SqliteConnection($"Data Source={dbPath};Pooling=False"))
        {
            connection.Open();
            using var transaction = connection.BeginTransaction();
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                "INSERT INTO quotas (directory_path, current_count, max_count, enabled, last_updated, created_at) " +
                "VALUES (@dir, @cur, 0, 1, @now, @now);";
            var dirParameter = command.Parameters.Add("@dir", SqliteType.Text);
            var curParameter = command.Parameters.Add("@cur", SqliteType.Integer);
            command.Parameters.Add("@now", SqliteType.Text).Value = now;
            command.Prepare();
            for (var i = 0; i < rowCount; i++)
            {
                dirParameter.Value = $"/dir/{i:D4}";
                curParameter.Value = i + 1;
                command.ExecuteNonQuery();
            }
            transaction.Commit();
        }

        using var repository = CreateRepository();
        for (var i = 0; i < rowCount; i++)
        {
            var quota = await repository.GetAsync(tenant, $"/dir/{i:D4}");
            Assert.NotNull(quota);
            Assert.Equal(i + 1, quota!.CurrentCount);
        }

        var quotaCache = GetPrivateField<
            ConcurrentDictionary<string, ConcurrentDictionary<string, DirectoryQuota>>>(repository, "_quotaCache");
        Assert.True(quotaCache.TryGetValue(tenant, out var tenantCache));
        Assert.InRange(tenantCache!.Count, 3072, 4096);

        var evicted = await repository.GetAsync(tenant, "/dir/0000");
        Assert.NotNull(evicted);
        Assert.Equal(1, evicted!.CurrentCount);
        Assert.InRange(tenantCache.Count, 3072, 4096);
    }

    [Fact]
    public async Task TryIncrementAsync_HighCardinality_FlushesDirtyCountersBeforeEvicting()
    {
        const string tenant = "bounds-counter-tenant";
        const int total = 4300;
        using var repository = CreateRepository();

        for (var i = 0; i < total; i++)
            Assert.True(await repository.TryIncrementAsync(tenant, $"/dir/{i:D4}"));

        var quotaCache = GetPrivateField<
            ConcurrentDictionary<string, ConcurrentDictionary<string, DirectoryQuota>>>(repository, "_quotaCache");
        var atomicCounters = GetPrivateField<object>(repository, "_atomicCounters");
        Assert.True(quotaCache.TryGetValue(tenant, out var tenantCache));
        Assert.True(tenantCache!.Count <= 4096);
        Assert.True(GetTenantDictionaryCount(atomicCounters, tenant) <= 4096);

        var evicted = await repository.GetAsync(tenant, "/dir/0000");
        Assert.NotNull(evicted);
        Assert.Equal(1, evicted!.CurrentCount);

        FlushAll(repository);
        var all = (await repository.GetAllAsync(tenant)).ToList();
        Assert.Equal(total, all.Count);
        Assert.Equal(1, all.Single(quota => quota.DirectoryPath == "/dir/0000").CurrentCount);
        Assert.Equal(1, all.Single(quota => quota.DirectoryPath == $"/dir/{total - 1:D4}").CurrentCount);
    }

    [Fact]
    public async Task Counters_ConcurrentFlushAndReconcile_PreserveDirtyCounts()
    {
        const string tenant = "bounds-concurrent-tenant";
        const int writerCount = 4;
        const int iterations = 40;
        const int pathCount = 8;
        using var repository = CreateRepository();
        var paths = Enumerable.Range(0, pathCount).Select(i => $"/concurrent/{i}").ToArray();

        using var stopFlushing = new CancellationTokenSource();
        var flusher = Task.Run(() =>
        {
            while (!stopFlushing.IsCancellationRequested)
            {
                FlushAll(repository);
                Thread.Yield();
            }
        });

        try
        {
            var writers = Enumerable.Range(0, writerCount).Select(_ => Task.Run(async () =>
            {
                for (var iteration = 0; iteration < iterations; iteration++)
                {
                    foreach (var path in paths)
                        Assert.True(await repository.TryIncrementAsync(tenant, path));
                }
            })).ToArray();
            await Task.WhenAll(writers);
        }
        finally
        {
            stopFlushing.Cancel();
            await flusher;
        }

        FlushAll(repository);
        var expected = writerCount * iterations;
        foreach (var path in paths)
            Assert.Equal(expected, (await repository.GetAsync(tenant, path))!.CurrentCount);

        using (await repository.BeginCountReconciliationAsync(tenant, CancellationToken.None))
        {
            var projected = paths
                .Select((path, index) => new KeyValuePair<string, int>(path, index + 1))
                .ToArray();
            repository.ReplaceProjectedCounts(tenant, projected, CancellationToken.None);
        }

        FlushAll(repository);
        foreach (var path in paths)
        {
            var expectedCount = Array.IndexOf(paths, path) + 1;
            Assert.Equal(expectedCount, (await repository.GetAsync(tenant, path))!.CurrentCount);
        }
    }

    [Fact]
    public async Task UpdateQuotaAsync_StaleSnapshot_PreservesNewerCountsAcrossFlushAndColdReopen()
    {
        const string tenant = "bounds-config-stale-tenant";
        const string dirtyPath = "/stale-dirty";
        const string flushedPath = "/stale-flushed";
        DateTime dirtyCreatedAt;
        DateTime flushedCreatedAt;

        using (var repository = CreateRepository())
        {
            var dirtySeed = await repository.GetOrCreateAsync(tenant, dirtyPath);
            dirtyCreatedAt = dirtySeed.CreatedAt;
            var dirtyStale = RequireQuota(await repository.GetAsync(tenant, dirtyPath));
            var flushedSeed = await repository.GetOrCreateAsync(tenant, flushedPath);
            flushedCreatedAt = flushedSeed.CreatedAt;
            var flushedStale = RequireQuota(await repository.GetAsync(tenant, flushedPath));
            Assert.Equal(0, dirtyStale.CurrentCount);
            Assert.Equal(0, flushedStale.CurrentCount);

            // Flushed path: newer count is already durable and atomic state is clean.
            Assert.True(await repository.TryIncrementAsync(tenant, flushedPath));
            Assert.True(await repository.TryIncrementAsync(tenant, flushedPath));
            Assert.True(await repository.TryIncrementAsync(tenant, flushedPath));
            FlushAll(repository);

            var store = new DirectoryQuotaRepositoryProjectionStore(repository);
            await store.UpdateQuotaAsync(tenant, new DirectoryQuota
            {
                DirectoryPath = flushedPath,
                CurrentCount = flushedStale.CurrentCount,
                MaxCount = 6,
                Enabled = true,
                CreatedAt = flushedStale.CreatedAt,
                LastUpdated = flushedStale.LastUpdated
            });

            // Dirty path: newer count exists only in dirty atomic state.
            Assert.True(await repository.TryIncrementAsync(tenant, dirtyPath));
            Assert.True(await repository.TryIncrementAsync(tenant, dirtyPath));

            var dirtyConfig = new DirectoryQuota
            {
                DirectoryPath = dirtyPath,
                CurrentCount = dirtyStale.CurrentCount,
                MaxCount = 4,
                Enabled = true,
                CreatedAt = dirtyStale.CreatedAt.AddYears(3),
                LastUpdated = dirtyStale.LastUpdated
            };
            await store.UpdateQuotaAsync(tenant, dirtyConfig);
            Assert.Equal(0, dirtyConfig.CurrentCount);
            Assert.Equal(dirtyStale.CreatedAt.AddYears(3), dirtyConfig.CreatedAt);

            var dirtyLive = RequireQuota(await repository.GetAsync(tenant, dirtyPath));
            Assert.Equal(2, dirtyLive.CurrentCount);
            Assert.Equal(4, dirtyLive.MaxCount);
            Assert.Equal(dirtyCreatedAt, dirtyLive.CreatedAt);

            var flushedLive = RequireQuota(await repository.GetAsync(tenant, flushedPath));
            Assert.Equal(3, flushedLive.CurrentCount);
            Assert.Equal(6, flushedLive.MaxCount);
            Assert.Equal(flushedCreatedAt, flushedLive.CreatedAt);

            FlushAll(repository);
        }

        using (var reopened = CreateRepository())
        {
            var dirtyReloaded = RequireQuota(await reopened.GetAsync(tenant, dirtyPath));
            Assert.Equal(2, dirtyReloaded.CurrentCount);
            Assert.Equal(4, dirtyReloaded.MaxCount);
            Assert.True(dirtyReloaded.Enabled);
            Assert.Equal(dirtyCreatedAt, dirtyReloaded.CreatedAt);

            var flushedReloaded = RequireQuota(await reopened.GetAsync(tenant, flushedPath));
            Assert.Equal(3, flushedReloaded.CurrentCount);
            Assert.Equal(6, flushedReloaded.MaxCount);
            Assert.True(flushedReloaded.Enabled);
            Assert.Equal(flushedCreatedAt, flushedReloaded.CreatedAt);
        }
    }

    [Fact]
    public async Task QuotaReadsAndUpdates_ReturnAndPersistDetachedSnapshots()
    {
        const string tenant = "bounds-detached-tenant";
        const string path = "/detached";
        const string atomicPath = "/detached-atomic";
        var inputLastUpdated = new DateTime(2024, 1, 2, 3, 4, 6, DateTimeKind.Utc);
        using var repository = CreateRepository();

        var created = await repository.GetOrCreateAsync(tenant, path);
        var seededCreatedAt = created.CreatedAt;
        created.CurrentCount = 42;
        created.MaxCount = 42;
        created.Enabled = false;
        created.DirectoryPath = "/mutated";

        var reloaded = RequireQuota(await repository.GetAsync(tenant, path));
        Assert.Equal(path, reloaded.DirectoryPath);
        Assert.Equal(0, reloaded.CurrentCount);
        Assert.Equal(0, reloaded.MaxCount);
        Assert.True(reloaded.Enabled);

        var input = new DirectoryQuota
        {
            DirectoryPath = path,
            CurrentCount = 3,
            MaxCount = 9,
            Enabled = true,
            CreatedAt = seededCreatedAt,
            LastUpdated = inputLastUpdated
        };
        await repository.UpdateAsync(tenant, input);
        Assert.Equal(inputLastUpdated, input.LastUpdated);
        Assert.Equal(seededCreatedAt, input.CreatedAt);

        input.CurrentCount = 100;
        input.MaxCount = 70;
        input.Enabled = false;
        input.CreatedAt = seededCreatedAt.AddYears(5);

        var afterUpdate = RequireQuota(await repository.GetAsync(tenant, path));
        Assert.Equal(3, afterUpdate.CurrentCount);
        Assert.Equal(9, afterUpdate.MaxCount);
        Assert.True(afterUpdate.Enabled);
        Assert.Equal(seededCreatedAt, afterUpdate.CreatedAt);

        afterUpdate.CurrentCount = 55;
        afterUpdate.MaxCount = 55;
        afterUpdate.Enabled = false;
        afterUpdate.DirectoryPath = "/mutated-again";
        afterUpdate.CreatedAt = seededCreatedAt.AddYears(5);

        var list = (await repository.GetAllAsync(tenant)).ToList();
        Assert.Single(list);
        Assert.Equal(path, list[0].DirectoryPath);
        Assert.Equal(3, list[0].CurrentCount);
        Assert.Equal(9, list[0].MaxCount);
        Assert.True(list[0].Enabled);
        Assert.Equal(seededCreatedAt, list[0].CreatedAt);

        list[0].CurrentCount = 77;
        list[0].MaxCount = 77;
        list[0].Enabled = false;
        list[0].CreatedAt = seededCreatedAt.AddYears(5);

        var final = RequireQuota(await repository.GetAsync(tenant, path));
        Assert.Equal(3, final.CurrentCount);
        Assert.Equal(9, final.MaxCount);
        Assert.True(final.Enabled);
        Assert.Equal(seededCreatedAt, final.CreatedAt);

        await repository.GetOrCreateAsync(tenant, atomicPath);
        Assert.True(await repository.TryIncrementAsync(tenant, atomicPath));

        var atomicRead = RequireQuota(await repository.GetAsync(tenant, atomicPath));
        atomicRead.CurrentCount = 99;
        atomicRead.MaxCount = 99;
        atomicRead.Enabled = false;

        var atomicAgain = RequireQuota(await repository.GetAsync(tenant, atomicPath));
        Assert.Equal(1, atomicAgain.CurrentCount);
        Assert.Equal(0, atomicAgain.MaxCount);
        Assert.True(atomicAgain.Enabled);

        var allWithAtomic = (await repository.GetAllAsync(tenant)).ToList();
        var atomicRow = allWithAtomic.Single(quota => quota.DirectoryPath == atomicPath);
        Assert.Equal(1, atomicRow.CurrentCount);
        atomicRow.CurrentCount = 88;
        atomicRow.MaxCount = 88;
        atomicRow.Enabled = false;

        var atomicAfterListMutation = RequireQuota(await repository.GetAsync(tenant, atomicPath));
        Assert.Equal(1, atomicAfterListMutation.CurrentCount);
        Assert.Equal(0, atomicAfterListMutation.MaxCount);
        Assert.True(atomicAfterListMutation.Enabled);
    }

    [Fact]
    public async Task UpdateQuotaAsync_AfterPressure_PersistsConfigAcrossEvictionAndColdReopen()
    {
        const string tenant = "bounds-config-pressure-tenant";
        const string path = "/dir/0000";
        const int total = 4300;

        using (var repository = CreateRepository())
        {
            await repository.GetOrCreateAsync(tenant, path);
            var stale = RequireQuota(await repository.GetAsync(tenant, path));
            Assert.True(await repository.TryIncrementAsync(tenant, path));
            FlushAll(repository);

            for (var i = 1; i < total; i++)
                Assert.True(await repository.TryIncrementAsync(tenant, $"/dir/{i:D4}"));

            var store = new DirectoryQuotaRepositoryProjectionStore(repository);
            await store.UpdateQuotaAsync(tenant, new DirectoryQuota
            {
                DirectoryPath = path,
                CurrentCount = stale.CurrentCount,
                MaxCount = 7,
                Enabled = true,
                CreatedAt = stale.CreatedAt,
                LastUpdated = stale.LastUpdated
            });

            for (var i = total; i < total + 1024; i++)
                Assert.True(await repository.TryIncrementAsync(tenant, $"/dir/{i:D4}"));

            FlushAll(repository);
            var live = RequireQuota(await repository.GetAsync(tenant, path));
            Assert.Equal(1, live.CurrentCount);
            Assert.Equal(7, live.MaxCount);
            Assert.True(live.Enabled);

            var row = (await repository.GetAllAsync(tenant)).Single(quota => quota.DirectoryPath == path);
            Assert.Equal(1, row.CurrentCount);
            Assert.Equal(7, row.MaxCount);
            Assert.True(row.Enabled);
        }

        using (var reopened = CreateRepository())
        {
            var reloaded = RequireQuota(await reopened.GetAsync(tenant, path));
            Assert.Equal(1, reloaded.CurrentCount);
            Assert.Equal(7, reloaded.MaxCount);
            Assert.True(reloaded.Enabled);
        }
    }

    private DirectoryQuotaRepository CreateRepository()
    {
        return new DirectoryQuotaRepository(
            _fileSystem,
            NullLogger<DirectoryQuotaRepository>.Instance,
            _directory,
            enableBackgroundFlush: false);
    }

    private static DirectoryQuota RequireQuota(DirectoryQuota? quota)
    {
        Assert.NotNull(quota);
        return quota!;
    }

    private static void FlushAll(DirectoryQuotaRepository repository)
    {
        var method = typeof(DirectoryQuotaRepository).GetMethod(
            "DoFlushAllDirtyCounters",
            BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(method);
        method!.Invoke(repository, null);
    }

    private static T GetPrivateField<T>(DirectoryQuotaRepository repository, string fieldName)
    {
        var field = typeof(DirectoryQuotaRepository).GetField(
            fieldName,
            BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        return (T)field!.GetValue(repository)!;
    }

    private static int GetTenantDictionaryCount(object outerDictionary, string tenantId)
    {
        var tryGetValue = outerDictionary.GetType().GetMethod("TryGetValue");
        Assert.NotNull(tryGetValue);
        var arguments = new object?[] { tenantId, null };
        Assert.True((bool)tryGetValue!.Invoke(outerDictionary, arguments)!);
        var countProperty = arguments[1]!.GetType().GetProperty("Count");
        Assert.NotNull(countProperty);
        return (int)countProperty!.GetValue(arguments[1])!;
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try
        {
            if (Directory.Exists(_directory))
                Directory.Delete(_directory, recursive: true);
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }
}
