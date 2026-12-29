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
using Locus.Storage;
using Microsoft.Extensions.Logging.Abstractions;

namespace Locus.Benchmarks
{
    internal static class AsyncJournalDrainCommand
    {
        private const string ScenarioName = "async-journal-drain";
        private const string FileKeyPrefix = "async-drain-";
        private const int ReadBatchSize = 1024;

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
            var root = Path.Combine(rootParent, $"locus-bench-async-journal-drain-{Guid.NewGuid():N}");
            var queueDirectory = Path.Combine(root, "queue");
            var activeTenants = Math.Min(options.Tenants, options.Records);
            var tenantIds = Enumerable.Range(0, activeTenants).Select(FormatTenantId).ToArray();
            var expectedPerTenant = new long[activeTenants];
            for (var index = 0; index < options.Records; index++)
                expectedPerTenant[index % activeTenants]++;

            Console.WriteLine(
                $"Running {ScenarioName}: records={options.Records}, concurrency={options.Concurrency}, tenants={options.Tenants} (active={activeTenants}), format={options.JournalFormat}, lingerMs={options.LingerMs}");
            Console.WriteLine($"Root={root}");

            FileQueueEventJournal? journal = null;
            FileQueueEventJournal? reader = null;
            try
            {
                Directory.CreateDirectory(root);

                journal = new FileQueueEventJournal(
                    fileSystem,
                    NullLogger<FileQueueEventJournal>.Instance,
                    CreateJournalOptions(options, queueDirectory));

                var enqueueStopwatch = Stopwatch.StartNew();
                await EnqueueRecordsAsync(journal, options.Records, options.Concurrency, activeTenants).ConfigureAwait(false);
                enqueueStopwatch.Stop();
                var enqueueElapsed = enqueueStopwatch.Elapsed;
                var statsAtEnqueueEnd = journal.GetWritePathStatisticsSnapshot();

                var disposedJournal = journal;
                var drainStopwatch = Stopwatch.StartNew();
                disposedJournal.Dispose();
                drainStopwatch.Stop();
                journal = null;
                var drainElapsed = drainStopwatch.Elapsed;
                var statsAfterDrain = disposedJournal.GetWritePathStatisticsSnapshot();

                Console.WriteLine();
                Console.WriteLine("=== Async Journal Drain Result ===");
                PrintThroughput("Async enqueue", options.Records, enqueueElapsed);
                Console.WriteLine(
                    $"Background written during enqueue: records={statsAtEnqueueEnd.AppendedRecordCount}, bytes={statsAtEnqueueEnd.AppendedBytes}, batches={statsAtEnqueueEnd.AppendBatchCount}, writtenThroughput={FormatRate(statsAtEnqueueEnd.AppendedRecordCount, enqueueElapsed)} rec/s, appendMs={ToMilliseconds(statsAtEnqueueEnd.AppendTicks):F3}");
                var drainRemaining = Math.Max(0L, options.Records - statsAtEnqueueEnd.AppendedRecordCount);
                Console.WriteLine(
                    $"Durable drain (Dispose): elapsed={drainElapsed.TotalSeconds:F3}s, remainingAtEnqueueEnd={drainRemaining}, remainingThroughput={FormatRate(drainRemaining, drainElapsed)} rec/s");
                var endToEndElapsed = enqueueElapsed + drainElapsed;
                PrintThroughput("Durable end-to-end", options.Records, endToEndElapsed);
                Console.WriteLine(
                    $"Write-path totals after drain: records={statsAfterDrain.AppendedRecordCount}, bytes={statsAfterDrain.AppendedBytes}, batches={statsAfterDrain.AppendBatchCount} (single={statsAfterDrain.SingleRecordAppendBatchCount}, multi={statsAfterDrain.MultiRecordAppendBatchCount}), flushes={statsAfterDrain.FlushCount}, appendMs={ToMilliseconds(statsAfterDrain.AppendTicks):F3}, flushMs={ToMilliseconds(statsAfterDrain.FlushTicks):F3}");

                var validationErrors = new List<string>();
                if (statsAfterDrain.AppendedRecordCount != options.Records)
                {
                    AddValidationError(
                        validationErrors,
                        $"Write-path record count mismatch after drain: expected={options.Records}, actual={statsAfterDrain.AppendedRecordCount}.");
                }

                reader = new FileQueueEventJournal(
                    fileSystem,
                    NullLogger<FileQueueEventJournal>.Instance,
                    CreateJournalOptions(options, queueDirectory));

                var readbackStopwatch = Stopwatch.StartNew();
                await ReadbackAndValidateAsync(
                    reader,
                    tenantIds,
                    expectedPerTenant,
                    options.Records,
                    validationErrors).ConfigureAwait(false);
                readbackStopwatch.Stop();
                PrintThroughput("Readback validation", options.Records, readbackStopwatch.Elapsed);

                reader.Dispose();
                reader = null;

                if (validationErrors.Count > 0)
                {
                    Console.Error.WriteLine($"FAILED: {validationErrors.Count} validation error(s):");
                    foreach (var validationError in validationErrors)
                        Console.Error.WriteLine($"  - {validationError}");
                    return 2;
                }

                Console.WriteLine("PASS: all records were durably drained and validated via readback.");
                return 0;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"FAILED: {ex.Message}");
                return 2;
            }
            finally
            {
                journal?.Dispose();
                reader?.Dispose();
                CleanupRoot(root, options.KeepDirectory);
            }
        }

        private static Task EnqueueRecordsAsync(
            FileQueueEventJournal journal,
            int records,
            int concurrency,
            int activeTenants)
        {
            var workerCount = Math.Min(concurrency, records);
            var perWorker = records / workerCount;
            var remainder = records % workerCount;
            var tasks = new Task[workerCount];

            for (var worker = 0; worker < workerCount; worker++)
            {
                var count = perWorker + (worker < remainder ? 1 : 0);
                var start = worker * perWorker + Math.Min(worker, remainder);
                tasks[worker] = Task.Run(async () =>
                {
                    for (var index = start; index < start + count; index++)
                    {
                        var tenantId = FormatTenantId(index % activeTenants);
                        await journal.AppendAsync(CreateRecord(tenantId, index), CancellationToken.None).ConfigureAwait(false);
                    }
                });
            }

            return Task.WhenAll(tasks);
        }

        private static async Task ReadbackAndValidateAsync(
            FileQueueEventJournal reader,
            IReadOnlyList<string> tenantIds,
            long[] expectedPerTenant,
            int totalRecords,
            List<string> errors)
        {
            var seen = new bool[totalRecords];
            long observedTotal = 0;

            var actualTenantIds = await reader.GetTenantIdsAsync(CancellationToken.None).ConfigureAwait(false);
            var expectedIds = new HashSet<string>(tenantIds, StringComparer.Ordinal);
            var actualIds = new HashSet<string>(actualTenantIds, StringComparer.Ordinal);
            if (!expectedIds.SetEquals(actualIds))
            {
                AddValidationError(
                    errors,
                    $"Tenant journal directories mismatch: expected=[{string.Join(",", expectedIds.OrderBy(id => id, StringComparer.Ordinal))}], actual=[{string.Join(",", actualIds.OrderBy(id => id, StringComparer.Ordinal))}].");
            }

            for (var tenantIndex = 0; tenantIndex < tenantIds.Count; tenantIndex++)
            {
                var tenantId = tenantIds[tenantIndex];
                long offset = 0;
                long expectedSequence = 0;
                long tenantCount = 0;

                while (true)
                {
                    var batch = await reader.ReadBatchAsync(
                        tenantId,
                        offset,
                        ReadBatchSize,
                        CancellationToken.None).ConfigureAwait(false);

                    foreach (var record in batch.Records)
                    {
                        tenantCount++;
                        observedTotal++;
                        expectedSequence++;

                        if (!string.Equals(record.TenantId, tenantId, StringComparison.Ordinal))
                        {
                            AddValidationError(
                                errors,
                                $"Record {record.FileKey} belongs to tenant '{record.TenantId}', expected '{tenantId}'.");
                        }

                        if (record.EventType != QueueEventType.Accepted)
                        {
                            AddValidationError(
                                errors,
                                $"Record {record.FileKey} has event type {record.EventType}, expected Accepted.");
                        }

                        if (!record.SequenceNumber.HasValue || record.SequenceNumber.Value != expectedSequence)
                        {
                            AddValidationError(
                                errors,
                                $"Record {record.FileKey} for tenant '{tenantId}' has sequence {record.SequenceNumber?.ToString(CultureInfo.InvariantCulture) ?? "null"}, expected {expectedSequence}.");
                        }

                        if (!TryParseRecordIndex(record.FileKey, out var recordIndex)
                            || recordIndex < 0
                            || recordIndex >= totalRecords)
                        {
                            AddValidationError(errors, $"Unexpected record file key '{record.FileKey}'.");
                        }
                        else if (recordIndex % tenantIds.Count != tenantIndex)
                        {
                            AddValidationError(
                                errors,
                                $"Record {record.FileKey} was read from tenant '{tenantId}' but belongs to tenant index {recordIndex % tenantIds.Count}.");
                        }
                        else if (seen[recordIndex])
                        {
                            AddValidationError(errors, $"Duplicate record file key '{record.FileKey}' observed during readback.");
                        }
                        else
                        {
                            seen[recordIndex] = true;
                        }
                    }

                    if (batch.Records.Count == 0)
                    {
                        if (batch.NextOffset > offset && !batch.ReachedEndOfFile)
                        {
                            offset = batch.NextOffset;
                            continue;
                        }

                        if (!batch.ReachedEndOfFile)
                        {
                            AddValidationError(
                                errors,
                                $"Readback for tenant '{tenantId}' stalled at offset {offset} before reaching end of file.");
                        }

                        break;
                    }

                    if (batch.NextOffset <= offset)
                    {
                        AddValidationError(
                            errors,
                            $"Readback for tenant '{tenantId}' did not advance past offset {offset}.");
                        break;
                    }

                    offset = batch.NextOffset;
                    if (batch.ReachedEndOfFile)
                        break;
                }

                if (tenantCount != expectedPerTenant[tenantIndex])
                {
                    AddValidationError(
                        errors,
                        $"Tenant '{tenantId}' readback count mismatch: expected={expectedPerTenant[tenantIndex]}, actual={tenantCount}.");
                }
            }

            if (observedTotal != totalRecords)
            {
                AddValidationError(
                    errors,
                    $"Total readback count mismatch: expected={totalRecords}, actual={observedTotal}.");
            }

            var missing = 0;
            for (var index = 0; index < seen.Length; index++)
            {
                if (!seen[index])
                    missing++;
            }

            if (missing > 0)
                AddValidationError(errors, $"Readback is missing {missing} expected record(s).");
        }

        private static QueueEventRecord CreateRecord(string tenantId, int index)
        {
            var id = index.ToString("D8", CultureInfo.InvariantCulture);
            return new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = FileKeyPrefix + id,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = $"/bench/{tenantId}/incoming/{FileKeyPrefix}{id}.dat",
                DirectoryPath = "/incoming",
                FileSize = 1024,
                Status = FileProcessingStatus.Pending,
                OriginalFileName = $"{FileKeyPrefix}{id}.dat",
                FileExtension = ".dat",
            };
        }

        private static QueueEventJournalOptions CreateJournalOptions(Options options, string queueDirectory)
        {
            return new QueueEventJournalOptions
            {
                QueueDirectory = queueDirectory,
                JournalFormat = options.JournalFormat,
                AckMode = QueueEventJournalAckMode.Async,
                EnableProjection = false,
                Linger = TimeSpan.FromMilliseconds(options.LingerMs),
            };
        }

        private static string FormatTenantId(int index)
        {
            return "tenant-" + index.ToString("D2", CultureInfo.InvariantCulture);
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

        private static void AddValidationError(List<string> errors, string message)
        {
            if (errors.Count < 50)
                errors.Add(message);
        }

        private static void PrintThroughput(string label, long records, TimeSpan elapsed)
        {
            Console.WriteLine(
                $"{label}: records={records}, elapsed={elapsed.TotalSeconds:F3}s, throughput={FormatRate(records, elapsed)} rec/s");
        }

        private static string FormatRate(long records, TimeSpan elapsed)
        {
            if (records <= 0 || elapsed <= TimeSpan.Zero)
                return "0";

            return (records / elapsed.TotalSeconds).ToString("F1", CultureInfo.InvariantCulture);
        }

        private static double ToMilliseconds(long stopwatchTicks)
        {
            return stopwatchTicks * 1000.0 / Stopwatch.Frequency;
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

                    case "--concurrency":
                        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out options.Concurrency)
                            || options.Concurrency <= 0)
                        {
                            error = "--concurrency must be a positive integer.";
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

                    case "--linger-ms":
                        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out options.LingerMs)
                            || options.LingerMs < 0)
                        {
                            error = "--linger-ms must be a non-negative integer.";
                            return false;
                        }
                        break;

                    case "--format":
                        if (!Enum.TryParse<JournalFormat>(value, ignoreCase: true, out options.JournalFormat)
                            || !Enum.IsDefined(typeof(JournalFormat), options.JournalFormat))
                        {
                            error = "--format must be BinaryV1 or JsonLines.";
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
            Console.WriteLine("  dotnet run -c Release --project tests/Locus.Benchmarks -- async-journal-drain [options]");
            Console.WriteLine();
            Console.WriteLine("Options:");
            Console.WriteLine("  --records <count>        Total synthetic records to append (default: 50000)");
            Console.WriteLine("  --concurrency <count>    Concurrent append workers (default: 16)");
            Console.WriteLine("  --tenants <count>        Tenant count; 1 = single tenant, >1 = multi-tenant fan-out (default: 1)");
            Console.WriteLine("  --format <format>        JournalFormat: BinaryV1 or JsonLines (default: BinaryV1)");
            Console.WriteLine("  --linger-ms <ms>         Writer linger window in milliseconds (default: 1)");
            Console.WriteLine("  --root <path>            Optional parent directory for a new unique run directory (default: temp directory)");
            Console.WriteLine("  --keep[=true|false]      Keep generated queue files after the run (default: false)");
        }

        private sealed class Options
        {
            public int Records = 50_000;
            public int Concurrency = 16;
            public int Tenants = 1;
            public int LingerMs = 1;
            public JournalFormat JournalFormat = JournalFormat.BinaryV1;
            public string? RootDirectory;
            public bool KeepDirectory;
        }
    }
}
