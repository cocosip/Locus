#nullable enable
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Abstractions;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
namespace Locus.Benchmarks
{
    internal static partial class MetadataColdStartMemoryCommand
    {
        private const int WriteLatencyCount = 512;
        private const int WriteLatencyWarmupCount = 32;
        private const int WriteLatencyPairs = 3;
        private const int WriteLatencyDurableWatchWrites = WriteLatencyCount + WriteLatencyWarmupCount;
        private static async Task<int> RunProjectionWriteLatencyAsync(IFileSystem fileSystem, string tenantId, bool durableTracking)
        {
            Console.WriteLine();
            Console.WriteLine("=== Projection Write Latency Probe (synchronous metadata-only, not storage end-to-end) ===");
            var armALabel = durableTracking ? "A (in-memory TEMP baseline)" : "A (no baseline)";
            var armBLabel = durableTracking ? "B (durable-only baseline)" : "B (in-memory TEMP baseline)";
            Console.WriteLine($"Arms: {armALabel}, {armBLabel}");
            var samplesA = new double[WriteLatencyPairs];
            var samplesB = new double[WriteLatencyPairs];
            try
            {
                for (var pair = 0; pair < WriteLatencyPairs; pair++)
                {
                    var aFirst = pair % 2 == 0;
                    var firstWithBaseline = aFirst ? durableTracking : true;
                    var firstDurableTracking = aFirst ? false : durableTracking;
                    var secondWithBaseline = aFirst ? true : durableTracking;
                    var secondDurableTracking = aFirst ? durableTracking : false;
                    var first = await RunWriteLatencyArmAsync(
                        fileSystem,
                        tenantId,
                        withBaseline: firstWithBaseline,
                        durableTracking: firstDurableTracking).ConfigureAwait(false);
                    var second = await RunWriteLatencyArmAsync(
                        fileSystem,
                        tenantId,
                        withBaseline: secondWithBaseline,
                        durableTracking: secondDurableTracking).ConfigureAwait(false);
                    var resultA = aFirst ? first : second;
                    var resultB = aFirst ? second : first;
                    samplesA[pair] = resultA;
                    samplesB[pair] = resultB;
                    Console.WriteLine($"Pair {pair + 1} (order {(aFirst ? "A,B" : "B,A")}): {armALabel} p95={resultA:F3} ms, {armBLabel} p95={resultB:F3} ms, delta={PercentDelta(resultB, resultA):F2}%");
                }
                var medianA = Median(samplesA);
                var medianB = Median(samplesB);
                Console.WriteLine($"Median p95: {armALabel}={medianA:F3} ms, {armBLabel}={medianB:F3} ms, delta={PercentDelta(medianB, medianA):F2}%");
                Console.WriteLine("Note: synchronous metadata-only probe; not storage end-to-end.");
                return 0;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"FAILED: projection write latency probe failed: {ex}");
                return 2;
            }
        }
        private static async Task<double> RunWriteLatencyArmAsync(IFileSystem fileSystem, string tenantId, bool withBaseline, bool durableTracking)
        {
            var root = Path.Combine(Path.GetTempPath(), "locus-metadata-write-latency-" + Guid.NewGuid().ToString("N"));
            var metadataDirectory = Path.Combine(root, "metadata");
            var dbPath = Path.Combine(metadataDirectory, tenantId, "metadata.db");
            var ct = CancellationToken.None;
            try
            {
                Directory.CreateDirectory(metadataDirectory);
                using var repository = new MetadataRepository(
                    fileSystem, NullLogger<MetadataRepository>.Instance, metadataDirectory,
                    enableBackgroundPersistence: false, startupLoadBatchSize: 2048);
                if (durableTracking)
                    repository.DurableProjectionTrackingEnabled = true;
                var now = new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc);
                var metadata = new List<FileMetadata>(WriteLatencyCount + WriteLatencyWarmupCount);
                for (var i = 0; i < WriteLatencyCount + WriteLatencyWarmupCount; i++)
                {
                    var key = i >= WriteLatencyCount ? $"warmup-{i - WriteLatencyCount:D2}" : $"latency-{i:D3}";
                    var item = new FileMetadata
                    {
                        FileKey = key, TenantId = tenantId, VolumeId = "vol-001", PhysicalPath = "/bench/" + key + ".dat",
                        DirectoryPath = "/bench", FileSize = 256 + i, CreatedAt = now.AddSeconds(i),
                        Status = FileProcessingStatus.Completed, RetryCount = 0, CompletedAt = now.AddSeconds(i)
                    };
                    metadata.Add(item);
                    await repository.AddOrUpdateAsync(item, ct).ConfigureAwait(false);
                }
                byte[]? baselineDigest = null;
                if (withBaseline)
                {
                    using var snapshot = repository.OpenProjectionSnapshot(tenantId, ct);
                    using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
                    var snapshotCount = 0;
                    foreach (var row in snapshot.ReadRows(ct))
                    {
                        hash.AppendData(Encoding.UTF8.GetBytes($"{row.FileKey}|{row.TenantId}|{row.Status}|{row.RetryCount}|{row.LastError}\n"));
                        snapshotCount++;
                    }
                    baselineDigest = hash.GetHashAndReset();
                    snapshot.TryRegisterBaseline(baselineDigest, 0, snapshotCount, counts: null);
                }
                for (var i = WriteLatencyCount; i < metadata.Count; i++)
                {
                    var update = metadata[i].Clone();
                    update.RetryCount = 1;
                    update.LastError = "warmup-" + update.FileKey;
                    await repository.AddOrUpdateAsync(update, ct).ConfigureAwait(false);
                }
                var elapsedMs = new double[WriteLatencyCount];
                for (var i = 0; i < WriteLatencyCount; i++)
                {
                    var update = metadata[i].Clone();
                    update.RetryCount = 1;
                    update.LastError = "latency-" + update.FileKey;
                    var started = Stopwatch.GetTimestamp();
                    await repository.AddOrUpdateAsync(update, ct).ConfigureAwait(false);
                    elapsedMs[i] = (Stopwatch.GetTimestamp() - started) * 1000.0 / Stopwatch.Frequency;
                }
                if (withBaseline)
                {
                    using var stage = repository.BeginProjectionRebuild(tenantId, ct);
                    var eligible = stage.GetBaselineDigest(0, 0);
                    if (eligible == null || baselineDigest == null || !eligible.AsSpan().SequenceEqual(baselineDigest))
                        throw new InvalidOperationException("Baseline is not eligible after timed writes.");
                }
                if (durableTracking)
                    ValidateDurableBaselineEligibility(repository, dbPath, tenantId, baselineDigest);
                if (durableTracking
                    && (repository.HasTempProjectionTracking(tenantId)
                        || repository.HasInMemoryProjectionBaseline(tenantId)))
                {
                    throw new InvalidOperationException(
                        "Durable-only tracking must not leave TEMP projection tracking or an in-memory baseline.");
                }
                ValidatePersistedWriteLatency(dbPath, tenantId, durableTracking);
                Array.Sort(elapsedMs);
                var index = Math.Min(elapsedMs.Length - 1, (int)Math.Ceiling(elapsedMs.Length * 0.95) - 1);
                return elapsedMs[index];
            }
            finally
            {
                try
                {
                    if (Directory.Exists(root))
                        Directory.Delete(root, recursive: true);
                }
                catch (Exception ex)
                {
                    Console.Error.WriteLine($"Warning: failed to delete write latency root {root}: {ex.Message}");
                }
            }
        }
        private static void ValidatePersistedWriteLatency(string dbPath, string tenantId, bool verifyDurableWatch)
        {
            using var connection = new SqliteConnection($"Data Source={dbPath};Pooling=False");
            connection.Open();
            long Query(string sql)
            {
                using var command = connection.CreateCommand();
                command.CommandText = sql;
                command.Parameters.AddWithValue("@tenant", tenantId);
                command.Parameters.AddWithValue("@completed", (int)FileProcessingStatus.Completed);
                return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
            }
            var total = Query("SELECT COUNT(1) FROM files WHERE tenant_id=@tenant AND status=@completed;");
            var target = Query("SELECT COUNT(1) FROM files WHERE tenant_id=@tenant AND status=@completed AND retry_count=1 AND last_error='latency-' || file_key;");
            var warmup = Query("SELECT COUNT(1) FROM files WHERE tenant_id=@tenant AND status=@completed AND retry_count=1 AND last_error='warmup-' || file_key;");
            if (total != WriteLatencyCount + WriteLatencyWarmupCount || target != WriteLatencyCount || warmup != WriteLatencyWarmupCount)
                throw new InvalidOperationException($"Persisted metadata mismatch: total={total}, targetUpdated={target}, warmupUpdated={warmup}.");
            if (verifyDurableWatch)
            {
                long watchValid = 0;
                long watchRows = 0;
                using (var watchCommand = connection.CreateCommand())
                {
                    watchCommand.CommandText = "SELECT valid, n FROM main.projection_durable_watch WHERE slot = 1;";
                    using var reader = watchCommand.ExecuteReader();
                    if (reader.Read())
                    {
                        watchValid = reader.GetInt64(0);
                        watchRows = reader.GetInt64(1);
                    }
                }
                long undoRows = 0;
                long undoDistinctKeys = 0;
                using (var undoCommand = connection.CreateCommand())
                {
                    undoCommand.CommandText = "SELECT COUNT(1), COUNT(DISTINCT file_key) FROM main.projection_durable_undo;";
                    using var reader = undoCommand.ExecuteReader();
                    if (reader.Read())
                    {
                        undoRows = reader.GetInt64(0);
                        undoDistinctKeys = reader.GetInt64(1);
                    }
                }
                if (watchValid != 1
                    || watchRows != WriteLatencyDurableWatchWrites
                    || undoRows != WriteLatencyDurableWatchWrites
                    || undoDistinctKeys != WriteLatencyDurableWatchWrites)
                {
                    throw new InvalidOperationException(
                        $"Durable projection watch mismatch: valid={watchValid}, n={watchRows}, undoRows={undoRows}, undoDistinctKeys={undoDistinctKeys}, expected={WriteLatencyDurableWatchWrites}.");
                }
            }
        }
        private static void ValidateDurableBaselineEligibility(MetadataRepository repository, string dbPath, string tenantId, byte[]? baselineDigest)
        {
            if (baselineDigest == null)
                throw new InvalidOperationException("Durable baseline digest is missing.");
            using var connection = new SqliteConnection($"Data Source={dbPath};Pooling=False");
            connection.Open();
            var eligible = repository.TryLoadDurableProjectionBaseline(
                tenantId,
                connection,
                transaction: null,
                baseOffset: 0,
                tailOffset: 0,
                out var durableBaseline,
                CancellationToken.None);
            if (!eligible
                || durableBaseline == null
                || !durableBaseline.Digest.AsSpan().SequenceEqual(baselineDigest))
            {
                throw new InvalidOperationException("Durable baseline is not eligible after timed writes.");
            }
        }
        private static double Median(double[] values)
        {
            var sorted = (double[])values.Clone();
            Array.Sort(sorted);
            var middle = sorted.Length / 2;
            return sorted.Length % 2 == 1 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2.0;
        }
        private static double PercentDelta(double value, double baseline)
            => baseline == 0 ? 0 : (value - baseline) / baseline * 100.0;
    }
}
