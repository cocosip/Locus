#nullable enable
using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Exceptions;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;

namespace Locus.Benchmarks
{
    internal static class QuotaScaleCommand
    {
        private const string ScenarioName = "quota-scale";
        private const string RootPrefix = "locus-bench-quota-scale-";
        private const string TenantId = "quota-scale-tenant";
        private const string DataPrefix = "/scale/dir-";
        private const string HotDirectory = "/scale/hot";
        private const int DefaultDirectories = 10_000;
        private const int MaxDirectories = 1_000_000;
        private const int Rounds = 3;
        private const int CacheBound = 4096;
        private const int ExtraWorkingSet = 512;
        private const int PrewarmKeys = 256;
        private const int HotLimit = 10;
        private const int PageSize = 1000;

        internal static bool ShouldRun(string[] args)
        {
            if (args.Length == 0)
                return false;

            if (string.Equals(args[0], ScenarioName, StringComparison.OrdinalIgnoreCase))
                return true;

            return args.Length >= 2
                && string.Equals(args[0], "--scenario", StringComparison.OrdinalIgnoreCase)
                && string.Equals(args[1], ScenarioName, StringComparison.OrdinalIgnoreCase);
        }

        internal static async Task<int> RunAsync(string[] args)
        {
            if (!TryParseOptions(args, out var directories, out var showHelp, out var parseError))
            {
                if (showHelp)
                {
                    PrintUsage();
                    return 0;
                }

                Console.Error.WriteLine($"Error: {parseError}");
                PrintUsage();
                return 1;
            }

            var workingSet = Math.Min(directories, CacheBound + ExtraWorkingSet);
            var root = Path.Combine(Path.GetTempPath(), RootPrefix + Guid.NewGuid().ToString("N"));
            DirectoryQuotaRepository? repository = null;
            try
            {
                if (Directory.Exists(root) || File.Exists(root))
                    throw new InvalidOperationException($"Generated temp root already exists: {root}");

                Directory.CreateDirectory(root);
                var quotaDirectory = Path.Combine(root, "quota");
                var fileSystem = new System.IO.Abstractions.FileSystem();
                repository = new DirectoryQuotaRepository(
                    fileSystem,
                    NullLogger<DirectoryQuotaRepository>.Instance,
                    quotaDirectory,
                    enableBackgroundFlush: false);
                var maintenanceStore = new DirectoryQuotaRepositoryProjectionMaintenanceStore(repository);
                var manager = new DirectoryQuotaManager(repository, NullLogger<DirectoryQuotaManager>.Instance);

                Console.WriteLine($"Running {ScenarioName} directories={directories} workingSet={workingSet} rounds={Rounds}");
                if (directories <= CacheBound)
                    Console.WriteLine($"Note: directories <= {CacheBound}; manager eviction requires a working set above {CacheBound}.");

                long lastRows = 0;
                for (var round = 0; round < Rounds; round++)
                {
                    var roundNumber = round + 1;
                    var stopwatch = Stopwatch.StartNew();
                    var result = await RunRoundAsync(
                        repository,
                        maintenanceStore,
                        manager,
                        directories,
                        workingSet,
                        round,
                        CancellationToken.None).ConfigureAwait(false);
                    stopwatch.Stop();

                    var managerStates = GetManagerStateCount(manager, TenantId);
                    var managerWaiters = GetManagerWaiterCount(manager, TenantId);
                    var repositoryCache = GetRepositoryCacheCount(repository, TenantId);
                    var repositoryAtomicCounters = GetRepositoryAtomicCounterCount(repository, TenantId);
                    if (managerStates > CacheBound)
                        throw new InvalidOperationException($"Manager state cache exceeded bound: {managerStates} > {CacheBound}.");
                    if (managerWaiters != 0)
                        throw new InvalidOperationException($"Manager left {managerWaiters} capacity waiter(s) after quiescence.");
                    if (repositoryCache > CacheBound)
                        throw new InvalidOperationException($"Repository cache exceeded bound: {repositoryCache} > {CacheBound}.");
                    if (repositoryAtomicCounters > CacheBound)
                        throw new InvalidOperationException($"Repository atomic counters exceeded bound: {repositoryAtomicCounters} > {CacheBound}.");

                    lastRows = result.Rows;
                    Console.WriteLine(
                        $"PASS round={roundNumber} rows={result.Rows} total={result.Total} elapsed={stopwatch.Elapsed.TotalSeconds:F2}s managerStates={managerStates} repoCache={repositoryCache} repoAtomic={repositoryAtomicCounters}");
                }

                Console.WriteLine($"PASS {ScenarioName} directories={directories} rows={lastRows} rounds={Rounds}");
                return 0;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"FAILED: {ex.GetType().Name}: {ex.Message}");
                return 2;
            }
            finally
            {
                repository?.Dispose();
                SqliteConnection.ClearAllPools();
                CleanupRoot(root);
            }
        }

        private static async Task<RoundResult> RunRoundAsync(
            DirectoryQuotaRepository repository,
            DirectoryQuotaRepositoryProjectionMaintenanceStore maintenanceStore,
            DirectoryQuotaManager manager,
            int directories,
            int workingSet,
            int round,
            CancellationToken ct)
        {
            var hotExpected = ExpectedHotCount(round);
            await manager.SetLimitAsync(TenantId, HotDirectory, HotLimit, ct).ConfigureAwait(false);
            await manager.IncrementFileCountAsync(TenantId, HotDirectory, ct).ConfigureAwait(false);

            var prewarm = Math.Min(workingSet, PrewarmKeys);
            for (var i = 0; i < prewarm; i++)
                _ = await manager.GetFileCountAsync(TenantId, DataDirectory(i), ct).ConfigureAwait(false);

            var dirtyPath = DataDirectory(0);
            await MarkDirtyNetZeroAsync(repository, dirtyPath, ct).ConfigureAwait(false);

            var reconcileTask = Task.Run(
                () => maintenanceStore.ReconcileSnapshotCountsAsync(TenantId, StreamCounts(directories, round), ct),
                ct);
            var flushTask = Task.Run(() => FlushSnapshotsAsync(repository, ct), ct);
            var churnTask = Task.Run(() => ChurnManagerAsync(manager, workingSet, ct), ct);
            await Task.WhenAll(new Task[] { reconcileTask, flushTask, churnTask }).ConfigureAwait(false);

            var rowCount = await reconcileTask.ConfigureAwait(false);
            if (rowCount != directories + 2)
                throw new InvalidOperationException($"Reconcile row count mismatch: expected {directories + 2}, actual {rowCount}.");

            var withReservation = await manager.GetFileCountAsync(TenantId, HotDirectory, ct).ConfigureAwait(false);
            if (withReservation != hotExpected + 1)
                throw new InvalidOperationException($"Hot key count mismatch with outstanding reservation: expected {hotExpected + 1}, actual {withReservation}.");
            var limit = await manager.GetLimitAsync(TenantId, HotDirectory, ct).ConfigureAwait(false);
            if (limit != HotLimit)
                throw new InvalidOperationException($"Hot key limit mismatch: expected {HotLimit}, actual {limit}.");

            var saturatedLimit = hotExpected + 1;
            await manager.SetLimitAsync(TenantId, HotDirectory, saturatedLimit, ct).ConfigureAwait(false);
            if (await manager.CanAddFileAsync(TenantId, HotDirectory, ct).ConfigureAwait(false))
                throw new InvalidOperationException("Hot key admitted a file at limit with an outstanding reservation.");

            var rejected = false;
            try
            {
                await manager.IncrementFileCountAsync(TenantId, HotDirectory, ct).ConfigureAwait(false);
            }
            catch (DirectoryQuotaExceededException)
            {
                rejected = true;
            }
            if (!rejected)
                throw new InvalidOperationException("Hot key increment did not enforce the limit with an outstanding reservation.");

            await manager.DecrementFileCountAsync(TenantId, HotDirectory, ct).ConfigureAwait(false);
            var afterRelease = await manager.GetFileCountAsync(TenantId, HotDirectory, ct).ConfigureAwait(false);
            if (afterRelease != hotExpected)
                throw new InvalidOperationException($"Hot key count drift after reservation release: expected {hotExpected}, actual {afterRelease}.");
            if (!await manager.CanAddFileAsync(TenantId, HotDirectory, ct).ConfigureAwait(false))
                throw new InvalidOperationException("Hot key stayed blocked after releasing its reservation.");

            await manager.SetLimitAsync(TenantId, HotDirectory, HotLimit, ct).ConfigureAwait(false);
            var restoredLimit = await manager.GetLimitAsync(TenantId, HotDirectory, ct).ConfigureAwait(false);
            if (restoredLimit != HotLimit)
                throw new InvalidOperationException($"Hot key limit restore mismatch: expected {HotLimit}, actual {restoredLimit}.");

            foreach (var index in SampleIndices(directories, workingSet))
            {
                var expected = ExpectedDataCount(index, round);
                var actual = await manager.GetFileCountAsync(TenantId, DataDirectory(index), ct).ConfigureAwait(false);
                if (actual != expected)
                    throw new InvalidOperationException($"Manager count drift at index {index}: expected {expected}, actual {actual}.");
            }

            await MarkDirtyNetZeroAsync(repository, dirtyPath, ct).ConfigureAwait(false);
            var validation = await ValidatePagesAsync(repository, directories, round, ct).ConfigureAwait(false);
            if (validation.Rows != rowCount)
                throw new InvalidOperationException($"Reconcile and paged row counts differ: reconcile={rowCount}, paged={validation.Rows}.");
            return new RoundResult(validation.Rows, validation.Total);
        }

        private static async Task MarkDirtyNetZeroAsync(
            DirectoryQuotaRepository repository,
            string directoryPath,
            CancellationToken ct)
        {
            if (!await repository.TryIncrementAsync(TenantId, directoryPath, ct).ConfigureAwait(false))
                throw new InvalidOperationException($"Failed to increment flush marker for '{directoryPath}'.");
            await repository.DecrementAsync(TenantId, directoryPath, ct).ConfigureAwait(false);
        }

        private static async Task FlushSnapshotsAsync(DirectoryQuotaRepository repository, CancellationToken ct)
        {
            for (var i = 0; i < 4; i++)
            {
                using var reader = await repository.OpenPageReaderAsync(TenantId, ct).ConfigureAwait(false);
                var page = await reader.ReadNextAsync(PageSize, ct).ConfigureAwait(false);
                if (page.Count > PageSize)
                    throw new InvalidOperationException($"Page size exceeded: {page.Count} > {PageSize}.");
            }
        }

        private static async Task ChurnManagerAsync(
            DirectoryQuotaManager manager,
            int workingSet,
            CancellationToken ct)
        {
            for (var i = 0; i < workingSet; i++)
            {
                var path = DataDirectory(i);
                await manager.IncrementFileCountAsync(TenantId, path, ct).ConfigureAwait(false);
                if (!await manager.CanAddFileAsync(TenantId, path, ct).ConfigureAwait(false))
                    throw new InvalidOperationException($"Data directory '{path}' unexpectedly rejected admission.");
                await manager.DecrementFileCountAsync(TenantId, path, ct).ConfigureAwait(false);
            }
        }

        private static IEnumerable<KeyValuePair<string, int>> StreamCounts(int directories, int round)
        {
            for (var i = 0; i < directories; i++)
                yield return new KeyValuePair<string, int>(DataDirectory(i), ExpectedDataCount(i, round));

            yield return new KeyValuePair<string, int>(HotDirectory, ExpectedHotCount(round));
        }

        private static async Task<PageValidation> ValidatePagesAsync(
            DirectoryQuotaRepository repository,
            int directories,
            int round,
            CancellationToken ct)
        {
            using var reader = await repository.OpenPageReaderAsync(TenantId, ct).ConfigureAwait(false);
            long rows = 0;
            long total = 0;
            long? tenantAggregate = null;
            var nextIndex = 0;
            var hotSeen = false;
            string? previousPath = null;

            while (true)
            {
                var page = await reader.ReadNextAsync(PageSize, ct).ConfigureAwait(false);
                if (page.Count == 0)
                    break;
                if (page.Count > DirectoryQuotaRepository.MaxPageSize)
                    throw new InvalidOperationException($"Quota page exceeded maximum size: {page.Count}.");

                for (var p = 0; p < page.Count; p++)
                {
                    var quota = page[p];
                    if (previousPath != null && string.CompareOrdinal(previousPath, quota.DirectoryPath) >= 0)
                        throw new InvalidOperationException($"Quota page ordering or duplicate violation at '{quota.DirectoryPath}'.");
                    previousPath = quota.DirectoryPath;
                    rows++;

                    if (string.Equals(quota.DirectoryPath, TenantId, StringComparison.Ordinal))
                    {
                        if (tenantAggregate != null)
                            throw new InvalidOperationException("Tenant aggregate directory was returned more than once.");
                        if (nextIndex != directories)
                            throw new InvalidOperationException("Tenant aggregate directory was returned before all data directories.");
                        if (!hotSeen)
                            throw new InvalidOperationException("Tenant aggregate directory was returned before the hot directory.");
                        tenantAggregate = quota.CurrentCount;
                    }
                    else if (string.Equals(quota.DirectoryPath, HotDirectory, StringComparison.Ordinal))
                    {
                        total += quota.CurrentCount;
                        if (hotSeen)
                            throw new InvalidOperationException("Hot directory was returned more than once.");
                        if (nextIndex != directories)
                            throw new InvalidOperationException("Hot directory was returned before all data directories.");
                        hotSeen = true;
                        if (quota.CurrentCount != ExpectedHotCount(round))
                            throw new InvalidOperationException($"Hot directory count drift: expected {ExpectedHotCount(round)}, actual {quota.CurrentCount}.");
                        if (quota.MaxCount != HotLimit || !quota.Enabled)
                            throw new InvalidOperationException($"Hot directory configuration drift: max={quota.MaxCount}, enabled={quota.Enabled}.");
                    }
                    else
                    {
                        total += quota.CurrentCount;
                        if (!TryParseDataIndex(quota.DirectoryPath, out var index) || index != nextIndex)
                            throw new InvalidOperationException($"Unexpected directory '{quota.DirectoryPath}' at index {nextIndex}.");
                        var expected = ExpectedDataCount(index, round);
                        if (quota.CurrentCount != expected)
                            throw new InvalidOperationException($"Count drift at '{quota.DirectoryPath}': expected {expected}, actual {quota.CurrentCount}.");
                        nextIndex++;
                    }
                }
            }

            if (nextIndex != directories)
                throw new InvalidOperationException($"Missing data directories: read {nextIndex} of {directories}.");
            if (!hotSeen)
                throw new InvalidOperationException("Hot directory row is missing.");
            if (tenantAggregate == null)
                throw new InvalidOperationException("Tenant aggregate directory row is missing.");
            if (rows != directories + 2)
                throw new InvalidOperationException($"Row count mismatch: expected {directories + 2}, actual {rows}.");
            if (tenantAggregate.Value != total)
                throw new InvalidOperationException($"Tenant aggregate count mismatch: expected {total}, actual {tenantAggregate.Value}.");

            return new PageValidation(rows, total);
        }

        private static IEnumerable<int> SampleIndices(int directories, int workingSet)
        {
            if (directories <= 0)
                yield break;

            var mid = Math.Min(directories - 1, Math.Max(1, workingSet / 2));
            var lastWorking = Math.Min(directories - 1, workingSet - 1);
            var last = directories - 1;
            yield return 0;
            if (mid != 0) yield return mid;
            if (lastWorking != 0 && lastWorking != mid) yield return lastWorking;
            if (last != 0 && last != mid && last != lastWorking) yield return last;
        }

        private static string DataDirectory(int index)
            => DataPrefix + index.ToString("D8", CultureInfo.InvariantCulture);

        private static int ExpectedDataCount(int index, int round)
            => 1 + ((index + round) % 23);

        private static int ExpectedHotCount(int round) => round + 1;

        private static bool TryParseDataIndex(string path, out int index)
        {
            index = -1;
            if (path.Length != DataPrefix.Length + 8
                || !path.StartsWith(DataPrefix, StringComparison.Ordinal))
            {
                return false;
            }

            var value = 0;
            for (var i = DataPrefix.Length; i < path.Length; i++)
            {
                var c = path[i];
                if (c < '0' || c > '9')
                    return false;
                value = value * 10 + (c - '0');
            }

            index = value;
            return true;
        }

        private static int GetManagerStateCount(DirectoryQuotaManager manager, string tenantId)
        {
            var statesField = typeof(DirectoryQuotaManager).GetField(
                "_states",
                BindingFlags.Instance | BindingFlags.NonPublic)
                ?? throw new InvalidOperationException("DirectoryQuotaManager._states field was not found.");
            var states = statesField.GetValue(manager);
            if (states is not IDictionary tenants)
                throw new InvalidOperationException("DirectoryQuotaManager._states is not a dictionary.");
            if (!tenants.Contains(tenantId))
                return 0;

            var tenant = tenants[tenantId]
                ?? throw new InvalidOperationException("DirectoryQuotaManager tenant state is null.");
            var statesProperty = tenant.GetType().GetProperty(
                "States",
                BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)
                ?? throw new InvalidOperationException("DirectoryQuotaManager tenant States property was not found.");
            return GetCountOf(statesProperty.GetValue(tenant));
        }

        private static int GetManagerWaiterCount(DirectoryQuotaManager manager, string tenantId)
        {
            var statesField = typeof(DirectoryQuotaManager).GetField(
                "_states",
                BindingFlags.Instance | BindingFlags.NonPublic)
                ?? throw new InvalidOperationException("DirectoryQuotaManager._states field was not found.");
            var states = statesField.GetValue(manager);
            if (states is not IDictionary tenants || !tenants.Contains(tenantId))
                return 0;

            var tenant = tenants[tenantId];
            if (tenant == null)
                return 0;
            var waitersProperty = tenant.GetType().GetProperty(
                "CapacityWaiters",
                BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)
                ?? throw new InvalidOperationException("DirectoryQuotaManager tenant CapacityWaiters property was not found.");
            return GetCountOf(waitersProperty.GetValue(tenant));
        }

        private static int GetRepositoryCacheCount(DirectoryQuotaRepository repository, string tenantId)
        {
            var cacheField = typeof(DirectoryQuotaRepository).GetField(
                "_quotaCache",
                BindingFlags.Instance | BindingFlags.NonPublic)
                ?? throw new InvalidOperationException("DirectoryQuotaRepository._quotaCache field was not found.");
            var cache = cacheField.GetValue(repository);
            if (cache is not IDictionary tenants)
                throw new InvalidOperationException("DirectoryQuotaRepository._quotaCache is not a dictionary.");
            if (!tenants.Contains(tenantId))
                return 0;

            return GetCountOf(tenants[tenantId]);
        }

        private static int GetRepositoryAtomicCounterCount(DirectoryQuotaRepository repository, string tenantId)
        {
            var countersField = typeof(DirectoryQuotaRepository).GetField(
                "_atomicCounters",
                BindingFlags.Instance | BindingFlags.NonPublic)
                ?? throw new InvalidOperationException("DirectoryQuotaRepository._atomicCounters field was not found.");
            var counters = countersField.GetValue(repository);
            if (counters is not IDictionary tenants)
                throw new InvalidOperationException("DirectoryQuotaRepository._atomicCounters is not a dictionary.");
            if (!tenants.Contains(tenantId))
                return 0;

            return GetCountOf(tenants[tenantId]);
        }

        private static int GetCountOf(object? collection)
        {
            if (collection == null)
                return 0;
            if (collection is ICollection items)
                return items.Count;
            if (collection is IDictionary dictionary)
                return dictionary.Count;

            var countProperty = collection.GetType().GetProperty("Count", BindingFlags.Instance | BindingFlags.Public)
                ?? throw new InvalidOperationException($"Collection type '{collection.GetType().FullName}' has no Count member.");
            return Convert.ToInt32(countProperty.GetValue(collection), CultureInfo.InvariantCulture);
        }

        private static bool TryParseOptions(
            string[] args,
            out int directories,
            out bool showHelp,
            out string? error)
        {
            directories = DefaultDirectories;
            showHelp = false;
            error = null;

            var index = 0;
            if (args.Length == 0)
            {
                error = $"Expected the '{ScenarioName}' command.";
                return false;
            }

            if (string.Equals(args[0], ScenarioName, StringComparison.OrdinalIgnoreCase))
            {
                index = 1;
            }
            else if (args.Length >= 2
                && string.Equals(args[0], "--scenario", StringComparison.OrdinalIgnoreCase)
                && string.Equals(args[1], ScenarioName, StringComparison.OrdinalIgnoreCase))
            {
                index = 2;
            }
            else
            {
                error = $"Expected the '{ScenarioName}' command.";
                return false;
            }

            for (var i = index; i < args.Length; i++)
            {
                var arg = args[i];
                if (arg == "--help" || arg == "-h" || arg == "?")
                {
                    showHelp = true;
                    return false;
                }

                if (string.Equals(arg, "--directories", StringComparison.OrdinalIgnoreCase))
                {
                    if (i + 1 >= args.Length
                        || !int.TryParse(args[++i], NumberStyles.Integer, CultureInfo.InvariantCulture, out directories)
                        || directories < 1
                        || directories > MaxDirectories)
                    {
                        error = $"--directories must be an integer between 1 and {MaxDirectories}.";
                        return false;
                    }

                    continue;
                }

                const string directoriesPrefix = "--directories=";
                if (arg.StartsWith(directoriesPrefix, StringComparison.OrdinalIgnoreCase))
                {
                    if (!int.TryParse(arg.Substring(directoriesPrefix.Length), NumberStyles.Integer, CultureInfo.InvariantCulture, out directories)
                        || directories < 1
                        || directories > MaxDirectories)
                    {
                        error = $"--directories must be an integer between 1 and {MaxDirectories}.";
                        return false;
                    }

                    continue;
                }

                error = $"Unknown argument: {arg}";
                return false;
            }

            return true;
        }

        private static void PrintUsage()
        {
            Console.WriteLine("Usage:");
            Console.WriteLine($"  dotnet run -c Release --project tests/Locus.Benchmarks -- {ScenarioName} [--directories N]");
            Console.WriteLine($"  --directories N  Distinct directories per round (default {DefaultDirectories}, max {MaxDirectories}).");
        }

        private static void CleanupRoot(string root)
        {
            for (var attempt = 0; attempt < 5; attempt++)
            {
                try
                {
                    if (!Directory.Exists(root))
                        return;
                    Directory.Delete(root, recursive: true);
                    if (!Directory.Exists(root))
                        return;
                }
                catch (IOException)
                {
                }
                catch (UnauthorizedAccessException)
                {
                }

                Thread.Sleep(100);
            }

            if (Directory.Exists(root))
                Console.Error.WriteLine($"Warning: failed to remove temp root: {root}");
        }

        private readonly struct RoundResult
        {
            public RoundResult(long rows, long total)
            {
                Rows = rows;
                Total = total;
            }

            public long Rows { get; }
            public long Total { get; }
        }

        private readonly struct PageValidation
        {
            public PageValidation(long rows, long total)
            {
                Rows = rows;
                Total = total;
            }

            public long Rows { get; }
            public long Total { get; }
        }
    }
}
