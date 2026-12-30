using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Locus.Storage.Tests;

[Collection("sqlite-pool")]
public sealed class ProjectionQuotaCountsTests : IDisposable
{
    private const string StreamingTenantId = "streaming-quota-tenant";
    private const string PreservedTenantId = "preserved-quota-tenant";
    private const string LazyCacheTenantId = "lazy-cache-tenant";
    private const string ColdRemoveTenantId = "cold-remove-tenant";
    private const string WarmManagerTenantId = "warm-manager-tenant";
    private const string DirtyReconcileTenantId = "dirty-reconcile-tenant";
    private const string CancelRollbackTenantId = "cancel-rollback-tenant";
    private const string OverflowRollbackTenantId = "overflow-rollback-tenant";
    private const string TriggerRollbackTenantId = "trigger-rollback-tenant";
    private const string OffTriggerRollbackTenantId = "off-trigger-rollback-tenant";

    private readonly IFileSystem _fileSystem = new System.IO.Abstractions.FileSystem();
    private readonly string _directory = Path.Combine(
        Path.GetTempPath(),
        $"locus-projection-quota-{Guid.NewGuid():N}");

    public ProjectionQuotaCountsTests()
    {
        _fileSystem.Directory.CreateDirectory(_directory);
    }

    [Fact]
    public async Task ReplaceProjectedCounts_StreamsThousandsOfDirectories_MergesNormalizedAliasesAndWritesTotal()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = CreateRepository();
        var yielded = 0;

        IEnumerable<KeyValuePair<string, int>> StreamedCounts()
        {
            for (var i = 0; i < 3000; i++)
            {
                yielded++;
                yield return new KeyValuePair<string, int>($"/stream/dir-{i:D4}", 1);
            }

            yielded++;
            yield return new KeyValuePair<string, int>("/stream//dir-0000/", 2);
            yielded++;
            yield return new KeyValuePair<string, int>("/stream/dir-0001/.", 4);
        }

        var rowCount = 0;
        using (await repository.BeginCountReconciliationAsync(StreamingTenantId, ct))
        {
            rowCount = repository.ReplaceProjectedCounts(StreamingTenantId, StreamedCounts(), ct);
        }

        Assert.Equal(3002, yielded);
        Assert.Equal(3001, rowCount);

        var stored = (await repository.GetAllAsync(StreamingTenantId, ct)).ToList();
        Assert.Equal(3001, stored.Count);
        Assert.Equal(3, stored.Single(quota => quota.DirectoryPath == "/stream/dir-0000").CurrentCount);
        Assert.Equal(5, stored.Single(quota => quota.DirectoryPath == "/stream/dir-0001").CurrentCount);
        Assert.Equal(1, stored.Single(quota => quota.DirectoryPath == "/stream/dir-2999").CurrentCount);
        Assert.Equal(3006, stored.Single(quota => quota.DirectoryPath == StreamingTenantId).CurrentCount);
        Assert.DoesNotContain(stored, quota =>
            quota.DirectoryPath == "/stream//dir-0000"
            || quota.DirectoryPath == "/stream/dir-0000/"
            || quota.DirectoryPath == "/stream/dir-0001/.");
    }

    [Fact]
    public async Task ReplaceProjectedCounts_PreservesDisabledAndLimitedQuotas_RemovesStaleDefaultAndWritesTotal()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            await SeedQuotaAsync(repository, PreservedTenantId, "/limited", 9, 5, true, ct);
            await SeedQuotaAsync(repository, PreservedTenantId, "/limited-unmatched", 8, 7, true, ct);
            await SeedQuotaAsync(repository, PreservedTenantId, "/disabled", 6, 0, false, ct);
            await SeedQuotaAsync(repository, PreservedTenantId, "/disabled-unmatched", 7, 0, false, ct);
            await SeedQuotaAsync(repository, PreservedTenantId, "/stale-default", 4, 0, true, ct);

            var counts = new[]
            {
                new KeyValuePair<string, int>("/limited/", 2),
                new KeyValuePair<string, int>("/disabled", 3),
                new KeyValuePair<string, int>("/fresh", 4),
            };

            var rowCount = 0;
            using (await repository.BeginCountReconciliationAsync(PreservedTenantId, ct))
            {
                rowCount = repository.ReplaceProjectedCounts(PreservedTenantId, counts, ct);
            }

            Assert.Equal(6, rowCount);
        }

        using var reopened = CreateRepository();
        var stored = (await reopened.GetAllAsync(PreservedTenantId, ct))
            .ToDictionary(quota => quota.DirectoryPath);

        Assert.Equal(6, stored.Count);
        Assert.DoesNotContain("/limited/", stored.Keys);
        Assert.DoesNotContain("/stale-default", stored.Keys);

        Assert.Equal(2, stored["/limited"].CurrentCount);
        Assert.Equal(5, stored["/limited"].MaxCount);
        Assert.True(stored["/limited"].Enabled);

        Assert.Equal(0, stored["/limited-unmatched"].CurrentCount);
        Assert.Equal(7, stored["/limited-unmatched"].MaxCount);
        Assert.True(stored["/limited-unmatched"].Enabled);

        Assert.Equal(3, stored["/disabled"].CurrentCount);
        Assert.Equal(0, stored["/disabled"].MaxCount);
        Assert.False(stored["/disabled"].Enabled);

        Assert.Equal(0, stored["/disabled-unmatched"].CurrentCount);
        Assert.False(stored["/disabled-unmatched"].Enabled);

        Assert.Equal(4, stored["/fresh"].CurrentCount);
        Assert.True(stored["/fresh"].Enabled);

        Assert.Equal(9, stored[PreservedTenantId].CurrentCount);
    }

    [Fact]
    public async Task RepositoryReopen_DoesNotEagerlyLoadQuotaCache_AndPointGetLoadsOnlyRequestedDirectory()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var writer = CreateRepository())
        {
            await writer.SetCurrentCountAsync(LazyCacheTenantId, "/docs", 11, ct);
            await writer.SetCurrentCountAsync(LazyCacheTenantId, "/media", 22, ct);
            await writer.SetCurrentCountAsync(LazyCacheTenantId, "/other", 33, ct);
        }

        using var reopened = CreateRepository();
        var quotaCache = GetPrivateField<ConcurrentDictionary<string, ConcurrentDictionary<string, DirectoryQuota>>>(
            reopened,
            "_quotaCache");
        Assert.Empty(quotaCache);

        var listed = (await reopened.GetAllAsync(LazyCacheTenantId, ct)).ToList();
        Assert.Equal(3, listed.Count);
        Assert.Empty(quotaCache);

        var point = await reopened.GetAsync(LazyCacheTenantId, "/media", ct);
        Assert.NotNull(point);
        Assert.Equal(22, point!.CurrentCount);
        Assert.True(quotaCache.TryGetValue(LazyCacheTenantId, out var tenantCache));
        Assert.Single(tenantCache!);
        Assert.True(tenantCache!.ContainsKey("/media"));
        Assert.False(tenantCache!.ContainsKey("/docs"));
        Assert.False(tenantCache!.ContainsKey("/other"));
    }

    [Fact]
    public async Task RemoveAsync_WhenRepositoryReopenedAndCold_DeletesPersistedRowWithoutHydratingCache()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var writer = CreateRepository())
        {
            await writer.SetCurrentCountAsync(ColdRemoveTenantId, "/remove", 4, ct);
            await writer.SetCurrentCountAsync(ColdRemoveTenantId, "/keep", 5, ct);
        }

        using var reopened = CreateRepository();
        var quotaCache = GetPrivateField<ConcurrentDictionary<string, ConcurrentDictionary<string, DirectoryQuota>>>(
            reopened,
            "_quotaCache");
        Assert.Empty(quotaCache);

        Assert.True(await reopened.RemoveAsync(ColdRemoveTenantId, "/remove", ct));
        Assert.True(
            !quotaCache.TryGetValue(ColdRemoveTenantId, out var afterRemove)
            || afterRemove!.IsEmpty);

        Assert.Null(await reopened.GetAsync(ColdRemoveTenantId, "/remove", ct));
        var kept = await reopened.GetAsync(ColdRemoveTenantId, "/keep", ct);
        Assert.NotNull(kept);
        Assert.Equal(5, kept!.CurrentCount);
        Assert.True(quotaCache.TryGetValue(ColdRemoveTenantId, out var tenantCache));
        Assert.Single(tenantCache!);
        Assert.True(tenantCache!.ContainsKey("/keep"));
        Assert.False(tenantCache!.ContainsKey("/remove"));
    }

    [Fact]
    public async Task ReplaceProjectedCounts_RefreshesWarmTenantAndDirectoryManagers()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = CreateRepository();
        var tenantManager = new TenantQuotaManager(repository, NullLogger<TenantQuotaManager>.Instance);
        var directoryManager = new DirectoryQuotaManager(repository, NullLogger<DirectoryQuotaManager>.Instance);
        const string activeDirectory = "/warm/docs";
        const string removedDirectory = "/warm/removed";

        await tenantManager.SetFileCountAsync(WarmManagerTenantId, 5, ct);
        await directoryManager.SetFileCountAsync(WarmManagerTenantId, activeDirectory, 5, ct);
        await directoryManager.SetFileCountAsync(WarmManagerTenantId, removedDirectory, 4, ct);

        Assert.Equal(5, await tenantManager.GetFileCountAsync(WarmManagerTenantId, ct));
        Assert.Equal(5, await directoryManager.GetFileCountAsync(WarmManagerTenantId, activeDirectory, ct));
        Assert.Equal(4, await directoryManager.GetFileCountAsync(WarmManagerTenantId, removedDirectory, ct));

        using (await repository.BeginCountReconciliationAsync(WarmManagerTenantId, ct))
        {
            repository.ReplaceProjectedCounts(
                WarmManagerTenantId,
                new[] { new KeyValuePair<string, int>(activeDirectory, 2) },
                ct);
        }

        Assert.Equal(2, await tenantManager.GetFileCountAsync(WarmManagerTenantId, ct));
        Assert.Equal(2, await directoryManager.GetFileCountAsync(WarmManagerTenantId, activeDirectory, ct));
        Assert.Equal(0, await directoryManager.GetFileCountAsync(WarmManagerTenantId, removedDirectory, ct));
    }

    [Fact]
    public async Task ReplaceProjectedCounts_ClearsPreexistingDirtyAtomicState_SoFlushDoesNotRestoreStaleCounts()
    {
        var ct = TestContext.Current.CancellationToken;
        using (var repository = CreateRepository())
        {
            await repository.SetCurrentCountAsync(DirtyReconcileTenantId, "/dirty", 5, ct);
            await repository.GetOrCreateAsync(DirtyReconcileTenantId, "/stale-dirty", ct);

            Assert.True(await repository.TryIncrementAsync(DirtyReconcileTenantId, "/dirty", ct));
            Assert.True(await repository.TryIncrementAsync(DirtyReconcileTenantId, "/dirty", ct));
            Assert.True(await repository.TryIncrementAsync(DirtyReconcileTenantId, "/stale-dirty", ct));

            using (await repository.BeginCountReconciliationAsync(DirtyReconcileTenantId, ct))
            {
                repository.ReplaceProjectedCounts(
                    DirtyReconcileTenantId,
                    new[] { new KeyValuePair<string, int>("/dirty", 1) },
                    ct);
            }

            FlushDirtyCounters(repository);

            Assert.Equal(1, (await repository.GetAsync(DirtyReconcileTenantId, "/dirty", ct))!.CurrentCount);
            Assert.Null(await repository.GetAsync(DirtyReconcileTenantId, "/stale-dirty", ct));
            Assert.Equal(
                1,
                (await repository.GetAsync(DirtyReconcileTenantId, DirtyReconcileTenantId, ct))!.CurrentCount);
        }

        using var reopened = CreateRepository();
        Assert.Equal(1, (await reopened.GetAsync(DirtyReconcileTenantId, "/dirty", ct))!.CurrentCount);
        Assert.Null(await reopened.GetAsync(DirtyReconcileTenantId, "/stale-dirty", ct));
        Assert.Equal(
            1,
            (await reopened.GetAsync(DirtyReconcileTenantId, DirtyReconcileTenantId, ct))!.CurrentCount);
    }

    [Fact]
    public async Task ReplaceProjectedCounts_WhenCancelledMidStream_RollsBackAndRetrySameRepositorySucceeds()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = CreateRepository();
        await repository.SetCurrentCountAsync(CancelRollbackTenantId, "/existing", 5, ct);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var yielded = 0;

        IEnumerable<KeyValuePair<string, int>> StreamedCounts()
        {
            for (var i = 1; i <= 5; i++)
            {
                if (i == 4)
                    cts.Cancel();

                yielded++;
                yield return new KeyValuePair<string, int>($"/new/{i}", i);
            }
        }

        using (await repository.BeginCountReconciliationAsync(CancelRollbackTenantId, cts.Token))
        {
            Assert.ThrowsAny<OperationCanceledException>(() =>
            {
                repository.ReplaceProjectedCounts(CancelRollbackTenantId, StreamedCounts(), cts.Token);
            });
        }

        Assert.True(yielded >= 3);

        Assert.Equal(5, (await repository.GetAsync(CancelRollbackTenantId, "/existing", ct))!.CurrentCount);
        Assert.Null(await repository.GetAsync(CancelRollbackTenantId, "/new/1", ct));
        Assert.Null(await repository.GetAsync(CancelRollbackTenantId, CancelRollbackTenantId, ct));

        var retriedRows = 0;
        var retryCounts = new[]
        {
            new KeyValuePair<string, int>("/existing", 2),
            new KeyValuePair<string, int>("/new/1", 1),
        };
        using (await repository.BeginCountReconciliationAsync(CancelRollbackTenantId, ct))
        {
            retriedRows = repository.ReplaceProjectedCounts(CancelRollbackTenantId, retryCounts, ct);
        }

        Assert.Equal(3, retriedRows);
        Assert.Equal(2, (await repository.GetAsync(CancelRollbackTenantId, "/existing", ct))!.CurrentCount);
        Assert.Equal(1, (await repository.GetAsync(CancelRollbackTenantId, "/new/1", ct))!.CurrentCount);
        Assert.Equal(
            3,
            (await repository.GetAsync(CancelRollbackTenantId, CancelRollbackTenantId, ct))!.CurrentCount);
    }

    [Fact]
    public async Task ReplaceProjectedCounts_WhenCheckedTotalOverflows_RollsBackAndRetrySameRepositorySucceeds()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = CreateRepository();
        await repository.SetCurrentCountAsync(OverflowRollbackTenantId, "/existing", 5, ct);

        var counts = new[]
        {
            new KeyValuePair<string, int>("/first", int.MaxValue),
            new KeyValuePair<string, int>("/second", 1),
        };

        using (await repository.BeginCountReconciliationAsync(OverflowRollbackTenantId, ct))
        {
            Assert.Throws<OverflowException>(() =>
            {
                repository.ReplaceProjectedCounts(OverflowRollbackTenantId, counts, ct);
            });
        }

        Assert.Equal(5, (await repository.GetAsync(OverflowRollbackTenantId, "/existing", ct))!.CurrentCount);
        Assert.Null(await repository.GetAsync(OverflowRollbackTenantId, "/first", ct));
        Assert.Null(await repository.GetAsync(OverflowRollbackTenantId, "/second", ct));
        Assert.Null(await repository.GetAsync(OverflowRollbackTenantId, OverflowRollbackTenantId, ct));

        var retriedRows = 0;
        using (await repository.BeginCountReconciliationAsync(OverflowRollbackTenantId, ct))
        {
            retriedRows = repository.ReplaceProjectedCounts(
                OverflowRollbackTenantId,
                new[] { new KeyValuePair<string, int>("/existing", 1) },
                ct);
        }

        Assert.Equal(2, retriedRows);
        Assert.Equal(1, (await repository.GetAsync(OverflowRollbackTenantId, "/existing", ct))!.CurrentCount);
        Assert.Equal(
            1,
            (await repository.GetAsync(OverflowRollbackTenantId, OverflowRollbackTenantId, ct))!.CurrentCount);
    }

    [Fact]
    public async Task ReplaceProjectedCounts_WhenTriggerAborts_RollsBackAndRetrySameRepositorySucceeds()
    {
        var ct = TestContext.Current.CancellationToken;
        using var repository = CreateRepository();
        await repository.SetCurrentCountAsync(TriggerRollbackTenantId, "/existing", 5, ct);
        await repository.SetCurrentCountAsync(TriggerRollbackTenantId, "/stale", 4, ct);

        var counts = new[]
        {
            new KeyValuePair<string, int>("/existing", 2),
            new KeyValuePair<string, int>("/fail", 3),
        };

        await CreateQuotaFailureTriggerAsync(TriggerRollbackTenantId, "/fail", ct);
        using (await repository.BeginCountReconciliationAsync(TriggerRollbackTenantId, ct))
        {
            var error = Assert.ThrowsAny<SqliteException>(() =>
            {
                repository.ReplaceProjectedCounts(TriggerRollbackTenantId, counts, ct);
            });
            Assert.Contains("simulated projection count failure", error.Message);
        }

        Assert.Equal(5, (await repository.GetAsync(TriggerRollbackTenantId, "/existing", ct))!.CurrentCount);
        Assert.Null(await repository.GetAsync(TriggerRollbackTenantId, "/fail", ct));
        Assert.Equal(4, (await repository.GetAsync(TriggerRollbackTenantId, "/stale", ct))!.CurrentCount);
        Assert.Null(await repository.GetAsync(TriggerRollbackTenantId, TriggerRollbackTenantId, ct));

        await DropQuotaFailureTriggerAsync(TriggerRollbackTenantId, "fail_projection_counts", ct);

        var retriedRows = 0;
        using (await repository.BeginCountReconciliationAsync(TriggerRollbackTenantId, ct))
        {
            retriedRows = repository.ReplaceProjectedCounts(TriggerRollbackTenantId, counts, ct);
        }

        Assert.Equal(3, retriedRows);
        Assert.Equal(2, (await repository.GetAsync(TriggerRollbackTenantId, "/existing", ct))!.CurrentCount);
        Assert.Equal(3, (await repository.GetAsync(TriggerRollbackTenantId, "/fail", ct))!.CurrentCount);
        Assert.Null(await repository.GetAsync(TriggerRollbackTenantId, "/stale", ct));
        Assert.Equal(
            5,
            (await repository.GetAsync(TriggerRollbackTenantId, TriggerRollbackTenantId, ct))!.CurrentCount);
    }

    [Fact]
    public async Task ReplaceProjectedCounts_WhenOffJournalTriggerAbortsAfterMergeDuringStaleDeletion_RollsBackAndRetrySucceeds()
    {
        var ct = TestContext.Current.CancellationToken;
        var options = new SqliteOptions { JournalMode = "OFF" };
        using (var repository = CreateRepository(options))
        {
            await repository.SetCurrentCountAsync(OffTriggerRollbackTenantId, "/existing", 5, ct);
            await repository.SetCurrentCountAsync(OffTriggerRollbackTenantId, "/stale", 4, ct);
            await SeedQuotaAsync(repository, OffTriggerRollbackTenantId, "/limited-stale", 4, 5, true, ct);

            var counts = new[]
            {
                new KeyValuePair<string, int>("/existing", 2),
                new KeyValuePair<string, int>("/fail", 3),
            };

            await CreateQuotaDeleteFailureTriggerAsync(OffTriggerRollbackTenantId, "/stale", ct);
            using (await repository.BeginCountReconciliationAsync(OffTriggerRollbackTenantId, ct))
            {
                var error = Assert.ThrowsAny<SqliteException>(() =>
                {
                    repository.ReplaceProjectedCounts(OffTriggerRollbackTenantId, counts, ct);
                });
                Assert.Contains("simulated stale delete failure", error.Message);
            }

            Assert.Equal("OFF", options.JournalMode);

            var rolledBack = await ReadQuotaCountsFromSqliteAsync(OffTriggerRollbackTenantId, ct);
            Assert.Equal(5, rolledBack["/existing"]);
            Assert.Equal(4, rolledBack["/limited-stale"]);
            Assert.Equal(4, rolledBack["/stale"]);
            Assert.False(rolledBack.ContainsKey("/fail"));
            Assert.False(rolledBack.ContainsKey(OffTriggerRollbackTenantId));

            await DropQuotaFailureTriggerAsync(OffTriggerRollbackTenantId, "fail_projection_stale_delete", ct);

            var retriedRows = 0;
            using (await repository.BeginCountReconciliationAsync(OffTriggerRollbackTenantId, ct))
            {
                retriedRows = repository.ReplaceProjectedCounts(OffTriggerRollbackTenantId, counts, ct);
            }

            Assert.Equal(4, retriedRows);

            var committed = await ReadQuotaCountsFromSqliteAsync(OffTriggerRollbackTenantId, ct);
            Assert.Equal(2, committed["/existing"]);
            Assert.Equal(3, committed["/fail"]);
            Assert.Equal(0, committed["/limited-stale"]);
            Assert.Equal(5, committed[OffTriggerRollbackTenantId]);
            Assert.False(committed.ContainsKey("/stale"));
        }
    }

    [Fact]
    public async Task PruneDefaultZeroCountsAsync_RemovesStaleZeroRows_AndKeepsDisabledLimitedAndLiveDirtyRows()
    {
        var ct = TestContext.Current.CancellationToken;
        const string tenantId = "prune-default-zero-tenant";
        using (var repository = CreateRepository())
        {
            for (var i = 0; i < 300; i++)
                await SeedQuotaAsync(repository, tenantId, $"/stale/{i:D4}", 0, 0, true, ct);
            await SeedQuotaAsync(repository, tenantId, "/disabled", 0, 0, false, ct);
            await SeedQuotaAsync(repository, tenantId, "/limited", 0, 5, true, ct);
            await SeedQuotaAsync(repository, tenantId, "/live-dirty", 0, 0, true, ct);
            await repository.ForceIncrementAsync(tenantId, "/live-dirty", ct);

            await repository.PruneDefaultZeroCountsAsync(tenantId, ct);

            var remaining = (await repository.GetAllAsync(tenantId, ct))
                .ToDictionary(quota => quota.DirectoryPath);
            Assert.Equal(3, remaining.Count);
            Assert.False(remaining["/disabled"].Enabled);
            Assert.Equal(5, remaining["/limited"].MaxCount);
            Assert.Equal(1, remaining["/live-dirty"].CurrentCount);
            Assert.DoesNotContain(remaining.Keys, path => path.StartsWith("/stale/", StringComparison.Ordinal));

            FlushDirtyCounters(repository);
        }

        using var reopened = CreateRepository();
        var persisted = (await reopened.GetAllAsync(tenantId, ct))
            .ToDictionary(quota => quota.DirectoryPath);
        Assert.Equal(3, persisted.Count);
        Assert.False(persisted["/disabled"].Enabled);
        Assert.Equal(5, persisted["/limited"].MaxCount);
        Assert.Equal(1, persisted["/live-dirty"].CurrentCount);
        Assert.DoesNotContain(persisted.Keys, path => path.StartsWith("/stale/", StringComparison.Ordinal));
    }

    private DirectoryQuotaRepository CreateRepository()
    {
        return CreateRepository(null);
    }

    private DirectoryQuotaRepository CreateRepository(SqliteOptions? sqliteOptions)
    {
        return new DirectoryQuotaRepository(
            _fileSystem,
            NullLogger<DirectoryQuotaRepository>.Instance,
            _directory,
            sqliteOptions,
            enableBackgroundFlush: false);
    }

    private static async Task SeedQuotaAsync(
        DirectoryQuotaRepository repository,
        string tenantId,
        string directoryPath,
        int currentCount,
        int maxCount,
        bool enabled,
        CancellationToken ct)
    {
        var quota = await repository.GetOrCreateAsync(tenantId, directoryPath, ct);
        quota.CurrentCount = currentCount;
        quota.MaxCount = maxCount;
        quota.Enabled = enabled;
        await repository.UpdateAsync(tenantId, quota, ct);
    }

    private static void FlushDirtyCounters(DirectoryQuotaRepository repository)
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

    private async Task CreateQuotaFailureTriggerAsync(
        string tenantId,
        string directoryPath,
        CancellationToken ct)
    {
        var databasePath = Path.Combine(_directory, tenantId, "quotas.db");
        using var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadWrite;Pooling=False");
        await connection.OpenAsync(ct);
        using var command = connection.CreateCommand();
        command.CommandText =
            "CREATE TRIGGER fail_projection_counts BEFORE INSERT ON quotas " +
            $"WHEN NEW.directory_path = '{directoryPath}' " +
            "BEGIN SELECT RAISE(ABORT, 'simulated projection count failure'); END;";
        await command.ExecuteNonQueryAsync(ct);
    }

    private async Task DropQuotaFailureTriggerAsync(
        string tenantId,
        string triggerName,
        CancellationToken ct)
    {
        var databasePath = Path.Combine(_directory, tenantId, "quotas.db");
        using var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadWrite;Pooling=False");
        await connection.OpenAsync(ct);
        using var command = connection.CreateCommand();
        command.CommandText = $"DROP TRIGGER IF EXISTS {triggerName};";
        await command.ExecuteNonQueryAsync(ct);
    }

    private async Task CreateQuotaDeleteFailureTriggerAsync(
        string tenantId,
        string directoryPath,
        CancellationToken ct)
    {
        var databasePath = Path.Combine(_directory, tenantId, "quotas.db");
        using var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadWrite;Pooling=False");
        await connection.OpenAsync(ct);
        using var command = connection.CreateCommand();
        command.CommandText =
            "CREATE TRIGGER fail_projection_stale_delete BEFORE DELETE ON quotas " +
            $"WHEN OLD.directory_path = '{directoryPath}' " +
            "BEGIN SELECT RAISE(ABORT, 'simulated stale delete failure'); END;";
        await command.ExecuteNonQueryAsync(ct);
    }

    private async Task<Dictionary<string, int>> ReadQuotaCountsFromSqliteAsync(
        string tenantId,
        CancellationToken ct)
    {
        var databasePath = Path.Combine(_directory, tenantId, "quotas.db");
        using var connection = new SqliteConnection($"Data Source={databasePath};Mode=ReadOnly;Pooling=False");
        await connection.OpenAsync(ct);
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT directory_path, current_count FROM quotas;";
        var rows = new Dictionary<string, int>();
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            rows.Add(reader.GetString(0), reader.GetInt32(1));
        return rows;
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
            // Best-effort cleanup of the temporary quota directory.
        }
        catch (UnauthorizedAccessException)
        {
            // Best-effort cleanup of the temporary quota directory.
        }
    }
}
