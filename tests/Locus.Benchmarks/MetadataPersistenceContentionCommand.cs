#nullable enable
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging.Abstractions;

namespace Locus.Benchmarks
{
    internal static class MetadataPersistenceContentionCommand
    {
        private const string ScenarioName = "metadata-mixed-tenant-contention";
        private const string FileKeyPrefix = "mixed-";

        public static bool ShouldRun(string[] args)
        {
            if (args.Length == 0)
                return false;

            if (string.Equals(args[0], ScenarioName, StringComparison.OrdinalIgnoreCase))
                return true;

            for (var i = 0; i < args.Length - 1; i++)
            {
                if (string.Equals(args[i], "--scenario", StringComparison.OrdinalIgnoreCase)
                    && string.Equals(args[i + 1], ScenarioName, StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }
            }

            return false;
        }

        public static async Task<int> RunAsync(string[] args)
        {
            if (!TryParseOptions(args, out var options, out var error))
            {
                if (!string.IsNullOrWhiteSpace(error))
                    Console.Error.WriteLine(error);

                PrintUsage();
                return 1;
            }

            var fileSystem = new System.IO.Abstractions.FileSystem();
            var rootParent = string.IsNullOrWhiteSpace(options.RootDirectory)
                ? Path.GetTempPath()
                : Path.GetFullPath(options.RootDirectory!);
            var root = Path.Combine(rootParent, $"locus-bench-metadata-mixed-{Guid.NewGuid():N}");
            var metadataDirectory = Path.Combine(root, "metadata");
            var tenantIds = Enumerable.Range(0, options.Tenants).Select(FormatTenantId).ToArray();
            var expectedPerTenant = new long[options.Tenants];
            for (var index = 0; index < options.Records; index++)
                expectedPerTenant[index % options.Tenants]++;
            var coldWrites = 0;
            for (var index = 0; index < options.Records; index++)
            {
                if (ResolveStatus(index, options.Tenants, options.ColdEvery) == FileProcessingStatus.Completed)
                    coldWrites++;
            }

            Console.WriteLine(
                $"Running {ScenarioName}: records={options.Records}, tenants={options.Tenants}, concurrency={options.Concurrency}, drainEvery={options.DrainEvery}, coldEvery={options.ColdEvery}");
            Console.WriteLine($"Root={root}");

            MetadataRepository? repository = null;
            try
            {
                Directory.CreateDirectory(metadataDirectory);

                repository = new MetadataRepository(
                    fileSystem,
                    NullLogger<MetadataRepository>.Instance,
                    metadataDirectory,
                    enableBackgroundPersistence: true);

                // Warm each tenant database/schema before timing so per-call latency measures the
                // persistence contention path rather than first-open schema creation.
                for (var tenantIndex = 0; tenantIndex < tenantIds.Length; tenantIndex++)
                {
                    await repository.GetByTenantAsync(
                        tenantIds[tenantIndex],
                        skip: 0,
                        take: 1,
                        ct: CancellationToken.None).ConfigureAwait(false);
                }

                var workloadStopwatch = Stopwatch.StartNew();
                var workerResults = await RunWorkloadAsync(repository, options, tenantIds).ConfigureAwait(false);
                workloadStopwatch.Stop();
                var workloadElapsed = workloadStopwatch.Elapsed;

                var disposeStopwatch = Stopwatch.StartNew();
                repository.Dispose();
                disposeStopwatch.Stop();
                repository = null;
                var drainElapsed = disposeStopwatch.Elapsed;

                var writeLatencies = workerResults.SelectMany(result => result.WriteTicks).ToArray();
                var drainLatencies = workerResults.SelectMany(result => result.DrainTicks).ToArray();
                var writeStats = SummarizeLatencies(writeLatencies);
                var drainStats = SummarizeLatencies(drainLatencies);
                var combinedOperations = options.Records + drainLatencies.Length;

                Console.WriteLine();
                Console.WriteLine("=== Metadata Mixed-Tenant Persistence Contention Result ===");
                Console.WriteLine($"WorkloadElapsed={workloadElapsed.TotalSeconds:F3}s");
                Console.WriteLine(
                    $"MetadataWrites={options.Records} (cold={coldWrites}), WriteThroughput={FormatRate(options.Records, workloadElapsed)} ops/s, WriteLatency: {FormatLatency(writeStats)}");
                Console.WriteLine(
                    $"TargetedDrains={drainLatencies.Length}, TargetedDrainThroughput={FormatRate(drainLatencies.Length, workloadElapsed)} ops/s, TargetedDrainLatency: {FormatLatency(drainStats)}");
                Console.WriteLine(
                    $"CombinedThroughput={FormatRate(combinedOperations, workloadElapsed)} ops/s, CombinedOperations={combinedOperations}");
                Console.WriteLine(
                    $"DurableDrainElapsed(Dispose)={drainElapsed.TotalSeconds:F3}s, EndToEndElapsed={(workloadElapsed + drainElapsed).TotalSeconds:F3}s, EndToEndPersistThroughput={FormatRate(options.Records, workloadElapsed + drainElapsed)} rows/s");

                var validationErrors = new List<string>();
                var readbackStopwatch = Stopwatch.StartNew();
                long observedRows;
                using (var reader = new MetadataRepository(
                    fileSystem,
                    NullLogger<MetadataRepository>.Instance,
                    metadataDirectory,
                    enableBackgroundPersistence: false))
                {
                    observedRows = await ValidatePersistedRowsAsync(
                        reader,
                        options,
                        tenantIds,
                        expectedPerTenant,
                        validationErrors).ConfigureAwait(false);
                }
                readbackStopwatch.Stop();
                Console.WriteLine(
                    $"ReadbackElapsed={readbackStopwatch.Elapsed.TotalSeconds:F3}s, PersistedRows={observedRows}, ExpectedRows={options.Records}");

                if (validationErrors.Count > 0)
                {
                    Console.Error.WriteLine($"FAILED: {validationErrors.Count} validation error(s):");
                    foreach (var validationError in validationErrors)
                        Console.Error.WriteLine($"  - {validationError}");
                    return 2;
                }

                Console.WriteLine("PASS: all metadata rows were durably persisted and validated via readback.");
                return 0;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"FAILED: {ex.Message}");
                return 2;
            }
            finally
            {
                repository?.Dispose();
                CleanupRoot(root, options.KeepDirectory);
            }
        }

        private static async Task<WorkerResult[]> RunWorkloadAsync(
            MetadataRepository repository,
            Options options,
            IReadOnlyList<string> tenantIds)
        {
            var workerCount = Math.Min(options.Concurrency, options.Records);
            var perWorker = options.Records / workerCount;
            var remainder = options.Records % workerCount;
            var tasks = new Task<WorkerResult>[workerCount];
            var baseTime = DateTime.UtcNow;

            for (var worker = 0; worker < workerCount; worker++)
            {
                var count = perWorker + (worker < remainder ? 1 : 0);
                var start = worker * perWorker + Math.Min(worker, remainder);
                tasks[worker] = Task.Run(() => RunWorkerAsync(repository, options, tenantIds, start, count, baseTime));
            }

            return await Task.WhenAll(tasks).ConfigureAwait(false);
        }

        private static async Task<WorkerResult> RunWorkerAsync(
            MetadataRepository repository,
            Options options,
            IReadOnlyList<string> tenantIds,
            int startIndex,
            int count,
            DateTime baseTime)
        {
            var writeTicks = new long[count];
            var drainCount = options.DrainEvery > 0 ? count / options.DrainEvery : 0;
            var drainTicks = new long[drainCount];
            var drainOffset = 0;

            for (var offset = 0; offset < count; offset++)
            {
                var index = startIndex + offset;
                var tenantIndex = index % tenantIds.Count;
                var tenantId = tenantIds[tenantIndex];
                var status = ResolveStatus(index, tenantIds.Count, options.ColdEvery);
                var metadata = CreateMetadata(index, tenantId, status, baseTime);

                var writeStarted = Stopwatch.GetTimestamp();
                await repository.AddOrUpdateAsync(metadata, CancellationToken.None).ConfigureAwait(false);
                writeTicks[offset] = Stopwatch.GetTimestamp() - writeStarted;

                if (options.DrainEvery > 0 && (offset + 1) % options.DrainEvery == 0)
                {
                    var drainStarted = Stopwatch.GetTimestamp();
                    var page = await repository.GetByTenantAsync(
                        tenantId,
                        skip: 0,
                        take: 1,
                        ct: CancellationToken.None).ConfigureAwait(false);
                    drainTicks[drainOffset++] = Stopwatch.GetTimestamp() - drainStarted;
                    if (page.Count == 0)
                    {
                        throw new InvalidOperationException(
                            $"Targeted drain probe returned an empty page for tenant '{tenantId}'.");
                    }
                }
            }

            return new WorkerResult(writeTicks, drainTicks);
        }

        private static async Task<long> ValidatePersistedRowsAsync(
            MetadataRepository reader,
            Options options,
            IReadOnlyList<string> tenantIds,
            long[] expectedPerTenant,
            List<string> errors)
        {
            var seen = new bool[options.Records];
            long observedTotal = 0;

            for (var tenantIndex = 0; tenantIndex < tenantIds.Count; tenantIndex++)
            {
                var tenantId = tenantIds[tenantIndex];
                var rows = await reader.GetByTenantAsync(tenantId, CancellationToken.None).ConfigureAwait(false);
                long tenantCount = 0;

                foreach (var row in rows)
                {
                    tenantCount++;
                    observedTotal++;

                    if (!string.Equals(row.TenantId, tenantId, StringComparison.Ordinal))
                    {
                        AddValidationError(
                            errors,
                            $"Row {row.FileKey} belongs to tenant '{row.TenantId}', expected '{tenantId}'.");
                        continue;
                    }

                    if (!TryParseRecordIndex(row.FileKey, out var index)
                        || index < 0
                        || index >= options.Records)
                    {
                        AddValidationError(
                            errors,
                            $"Unexpected persisted file key '{row.FileKey}' for tenant '{tenantId}'.");
                        continue;
                    }

                    if (index % options.Tenants != tenantIndex)
                    {
                        AddValidationError(
                            errors,
                            $"Row {row.FileKey} is stored under tenant '{tenantId}' but expected tenant index {index % options.Tenants}.");
                        continue;
                    }

                    if (seen[index])
                    {
                        AddValidationError(errors, $"Duplicate persisted file key '{row.FileKey}'.");
                        continue;
                    }

                    seen[index] = true;

                    var expectedStatus = ResolveStatus(index, options.Tenants, options.ColdEvery);
                    if (row.Status != expectedStatus)
                    {
                        AddValidationError(
                            errors,
                            $"Row {row.FileKey} has status {row.Status}, expected {expectedStatus}.");
                    }
                }

                if (tenantCount != expectedPerTenant[tenantIndex])
                {
                    AddValidationError(
                        errors,
                        $"Tenant '{tenantId}' readback count mismatch: expected={expectedPerTenant[tenantIndex]}, actual={tenantCount}.");
                }
            }

            if (observedTotal != options.Records)
            {
                AddValidationError(
                    errors,
                    $"Total readback count mismatch: expected={options.Records}, actual={observedTotal}.");
            }

            var missing = 0;
            for (var index = 0; index < seen.Length; index++)
            {
                if (!seen[index])
                    missing++;
            }

            if (missing > 0)
                AddValidationError(errors, $"Readback is missing {missing} expected record(s).");

            return observedTotal;
        }

        private static FileMetadata CreateMetadata(
            int index,
            string tenantId,
            FileProcessingStatus status,
            DateTime baseTime)
        {
            var fileKey = FileKeyPrefix + index.ToString("D8", CultureInfo.InvariantCulture);
            var createdAt = baseTime.AddTicks(index);
            return new FileMetadata
            {
                FileKey = fileKey,
                TenantId = tenantId,
                VolumeId = "vol-001",
                PhysicalPath = $"/bench/{tenantId}/{fileKey}.dat",
                DirectoryPath = "/bench",
                FileSize = 1024,
                CreatedAt = createdAt,
                Status = status,
                CompletedAt = status == FileProcessingStatus.Completed ? createdAt : (DateTime?)null,
            };
        }

        private static FileProcessingStatus ResolveStatus(int index, int tenants, int coldEvery)
        {
            if (coldEvery <= 0)
                return FileProcessingStatus.Pending;

            // Per-tenant sequence number: the first record of every tenant and every coldEvery-th
            // record after it are persisted as a cold Completed status, which triggers the
            // production per-tenant targeted drain inside AddOrUpdateAsync.
            return ((index / tenants) % coldEvery == 0)
                ? FileProcessingStatus.Completed
                : FileProcessingStatus.Pending;
        }

        private static string FormatTenantId(int index)
        {
            return "mixed-tenant-" + index.ToString("D2", CultureInfo.InvariantCulture);
        }

        private static bool TryParseRecordIndex(string? fileKey, out int index)
        {
            index = -1;
            if (string.IsNullOrEmpty(fileKey)
                || !fileKey.StartsWith(FileKeyPrefix, StringComparison.Ordinal))
            {
                return false;
            }

            return int.TryParse(
                fileKey.Substring(FileKeyPrefix.Length),
                NumberStyles.None,
                CultureInfo.InvariantCulture,
                out index);
        }

        private static LatencySummary SummarizeLatencies(long[] samples)
        {
            if (samples.Length == 0)
                return new LatencySummary(0, 0, 0, 0, 0, 0);

            Array.Sort(samples);
            double totalTicks = 0;
            for (var i = 0; i < samples.Length; i++)
                totalTicks += samples[i];

            return new LatencySummary(
                samples.Length,
                totalTicks / samples.Length,
                SelectPercentile(samples, 0.50),
                SelectPercentile(samples, 0.95),
                SelectPercentile(samples, 0.99),
                samples[samples.Length - 1]);
        }

        private static double SelectPercentile(long[] sortedSamples, double percentile)
        {
            var rank = (int)Math.Ceiling(percentile * sortedSamples.Length) - 1;
            if (rank < 0)
                rank = 0;
            if (rank >= sortedSamples.Length)
                rank = sortedSamples.Length - 1;

            return sortedSamples[rank];
        }

        private static string FormatLatency(LatencySummary summary)
        {
            if (summary.Count == 0)
                return "count=0";

            return $"count={summary.Count}, mean={FormatDuration(summary.MeanTicks)}, p50={FormatDuration(summary.P50Ticks)}, p95={FormatDuration(summary.P95Ticks)}, p99={FormatDuration(summary.P99Ticks)}, max={FormatDuration(summary.MaxTicks)}";
        }

        private static string FormatDuration(double stopwatchTicks)
        {
            var microseconds = stopwatchTicks * 1_000_000.0 / Stopwatch.Frequency;
            if (microseconds >= 1000.0)
                return (microseconds / 1000.0).ToString("F3", CultureInfo.InvariantCulture) + " ms";

            return microseconds.ToString("F1", CultureInfo.InvariantCulture) + " us";
        }

        private static string FormatRate(long operations, TimeSpan elapsed)
        {
            if (operations <= 0 || elapsed <= TimeSpan.Zero)
                return "0";

            return (operations / elapsed.TotalSeconds).ToString("F1", CultureInfo.InvariantCulture);
        }

        private static void AddValidationError(List<string> errors, string message)
        {
            if (errors.Count < 50)
                errors.Add(message);
        }

        private static void CleanupRoot(string root, bool keepDirectory)
        {
            if (keepDirectory)
            {
                Console.WriteLine($"Kept benchmark root: {root}");
                return;
            }

            try
            {
                if (Directory.Exists(root))
                    Directory.Delete(root, recursive: true);
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"Warning: failed to delete benchmark root {root}: {ex.Message}");
            }
        }

        private static bool TryParseOptions(string[] args, out Options options, out string? error)
        {
            options = new Options();
            error = null;

            for (var i = 0; i < args.Length; i++)
            {
                var arg = args[i];
                var optionName = arg;
                if (string.Equals(arg, ScenarioName, StringComparison.OrdinalIgnoreCase))
                    continue;
                if (string.Equals(arg, "--scenario", StringComparison.OrdinalIgnoreCase))
                {
                    i++;
                    continue;
                }

                if (!TryReadValue(args, ref i, out optionName, out var value))
                {
                    error = $"Missing value for argument '{arg}'.";
                    return false;
                }

                switch (optionName.ToLowerInvariant())
                {
                    case "--records":
                        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out options.Records)
                            || options.Records <= 0)
                        {
                            error = "--records must be a positive integer.";
                            return false;
                        }
                        break;

                    case "--tenants":
                    case "--tenant-count":
                        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out options.Tenants)
                            || options.Tenants <= 0)
                        {
                            error = "--tenants must be a positive integer.";
                            return false;
                        }
                        break;

                    case "--concurrency":
                        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out options.Concurrency)
                            || options.Concurrency <= 0)
                        {
                            error = "--concurrency must be a positive integer.";
                            return false;
                        }
                        break;

                    case "--drain-every":
                        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out options.DrainEvery)
                            || options.DrainEvery < 0)
                        {
                            error = "--drain-every must be a non-negative integer (0 disables targeted drain probes).";
                            return false;
                        }
                        break;

                    case "--cold-every":
                        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out options.ColdEvery)
                            || options.ColdEvery < 0)
                        {
                            error = "--cold-every must be a non-negative integer (0 disables cold-status writes).";
                            return false;
                        }
                        break;

                    case "--root":
                        options.RootDirectory = value;
                        break;

                    case "--keep":
                        if (!bool.TryParse(value, out options.KeepDirectory))
                        {
                            error = "--keep must be true or false.";
                            return false;
                        }
                        break;

                    default:
                        error = $"Unknown argument '{optionName}'.";
                        return false;
                }
            }

            return true;
        }

        private static bool TryReadValue(string[] args, ref int index, out string optionName, out string value)
        {
            var arg = args[index];
            var equalsIndex = arg.IndexOf('=');
            if (equalsIndex >= 0)
            {
                optionName = arg.Substring(0, equalsIndex);
                value = arg.Substring(equalsIndex + 1);
                return true;
            }

            optionName = arg;
            if (string.Equals(arg, "--keep", StringComparison.OrdinalIgnoreCase))
            {
                value = "true";
                return true;
            }

            if (index + 1 >= args.Length)
            {
                value = string.Empty;
                return false;
            }

            value = args[++index];
            return true;
        }

        private static void PrintUsage()
        {
            Console.WriteLine("Usage:");
            Console.WriteLine("  dotnet run -c Release --project tests/Locus.Benchmarks -- metadata-mixed-tenant-contention [options]");
            Console.WriteLine();
            Console.WriteLine("Options:");
            Console.WriteLine("  --records <count>     Total synthetic metadata records/upserts (default: 20000)");
            Console.WriteLine("  --tenants <count>     Number of mixed tenants (default: 4)");
            Console.WriteLine("  --concurrency <count> Concurrent writer/drain workers (default: 8)");
            Console.WriteLine("  --drain-every <n>     Per-worker write stride for a targeted tenant drain probe; 0 disables (default: 16)");
            Console.WriteLine("  --cold-every <n>      Per-tenant record stride persisted as cold Completed status; 0 disables (default: 10)");
            Console.WriteLine("  --root <path>         Optional parent directory for a new unique run directory (default: temp directory)");
            Console.WriteLine("  --keep[=true|false]   Keep generated metadata files after the run (default: false)");
        }

        private sealed class Options
        {
            public int Records = 20_000;
            public int Tenants = 4;
            public int Concurrency = 8;
            public int DrainEvery = 16;
            public int ColdEvery = 10;
            public string? RootDirectory;
            public bool KeepDirectory;
        }

        private sealed class WorkerResult
        {
            public WorkerResult(long[] writeTicks, long[] drainTicks)
            {
                WriteTicks = writeTicks;
                DrainTicks = drainTicks;
            }

            public long[] WriteTicks { get; }

            public long[] DrainTicks { get; }
        }

        private readonly struct LatencySummary
        {
            public LatencySummary(
                long count,
                double meanTicks,
                double p50Ticks,
                double p95Ticks,
                double p99Ticks,
                double maxTicks)
            {
                Count = count;
                MeanTicks = meanTicks;
                P50Ticks = p50Ticks;
                P95Ticks = p95Ticks;
                P99Ticks = p99Ticks;
                MaxTicks = maxTicks;
            }

            public long Count { get; }
            public double MeanTicks { get; }
            public double P50Ticks { get; }
            public double P95Ticks { get; }
            public double P99Ticks { get; }
            public double MaxTicks { get; }
        }
    }
}
