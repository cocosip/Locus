#nullable enable
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Abstractions;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Locus.Benchmarks
{
    internal static partial class MetadataColdStartMemoryCommand
    {
        private const int ProjectionStateQueryCount = 20;
        private const int MaxProjectionErrors = 50;

        private static async Task<int> RunProjectionRoundtripAsync(
            IFileSystem fileSystem,
            MetadataRepository repository,
            string dbPath,
            Options options,
            DatasetCounts counts)
        {
            var projectionRoot = Path.Combine(
                Path.GetTempPath(),
                "locus-metadata-projection-" + Guid.NewGuid().ToString("N"));
            var queueDirectory = Path.Combine(projectionRoot, "queue");
            var quotaDirectory = Path.Combine(projectionRoot, "quota");
            var snapshotPath = Path.Combine(queueDirectory, options.TenantId, "projection.snapshot.json");
            var errors = new List<string>();

            Console.WriteLine();
            Console.WriteLine("=== Projection Roundtrip Result ===");
            Console.WriteLine($"ProjectionQueueDirectory={queueDirectory}");

            try
            {
                Directory.CreateDirectory(projectionRoot);
                using var realQuotaRepository = new DirectoryQuotaRepository(
                    fileSystem,
                    NullLogger<DirectoryQuotaRepository>.Instance,
                    quotaDirectory,
                    enableBackgroundFlush: false);
                var journalOptions = new QueueEventJournalOptions
                {
                    QueueDirectory = queueDirectory,
                };

                using var journal = new FileQueueEventJournal(
                    fileSystem,
                    NullLogger<FileQueueEventJournal>.Instance,
                    journalOptions);
                using var projectionService = new QueueEventProjectionService(
                    journal,
                    repository,
                    Mock.Of<ITenantQuotaManager>(),
                    Mock.Of<IDirectoryQuotaManager>(),
                    fileSystem,
                    journalOptions,
                    NullLogger<QueueEventProjectionService>.Instance,
                    quotaMaintenanceStore: new DirectoryQuotaRepositoryProjectionMaintenanceStore(realQuotaRepository));

                var initialJournalBaseOffset = await journal
                    .GetBaseOffsetAsync(options.TenantId, CancellationToken.None)
                    .ConfigureAwait(false);
                var initialJournalTailOffset = await journal
                    .GetTailOffsetAsync(options.TenantId, CancellationToken.None)
                    .ConfigureAwait(false);
                if (initialJournalBaseOffset != 0 || initialJournalTailOffset != 0)
                {
                    AddProjectionError(
                        errors,
                        $"Journal is not empty: base={initialJournalBaseOffset}, tail={initialJournalTailOffset}.");
                }

                var snapshotWatch = Stopwatch.StartNew();
                var snapshotAllocatedBefore = GetAllocatedBytes();
                var snapshotState = await projectionService
                    .SnapshotTenantAsync(options.TenantId, CancellationToken.None)
                    .ConfigureAwait(false);
                var snapshotAllocatedBytes = GetAllocatedBytes() - snapshotAllocatedBefore;
                snapshotWatch.Stop();

                var snapshotBytes = File.Exists(snapshotPath) ? new System.IO.FileInfo(snapshotPath).Length : 0L;
                if (snapshotBytes <= 0)
                    AddProjectionError(errors, $"Projection snapshot file is missing or empty: {snapshotPath}.");
                ValidateProjectionState("snapshot", snapshotState, options.TenantId, counts.Total, errors);

                var coldFileKey = options.ColdCount > 0 ? "cold-00000000" : null;
                var coldFileRemoved = false;
                var removeWatch = new Stopwatch();
                long removeAllocatedBytes = 0;
                if (coldFileKey != null)
                {
                    removeWatch.Start();
                    var removeAllocatedBefore = GetAllocatedBytes();
                    coldFileRemoved = await repository
                        .RemoveAsync(options.TenantId, coldFileKey, CancellationToken.None)
                        .ConfigureAwait(false);
                    removeAllocatedBytes = GetAllocatedBytes() - removeAllocatedBefore;
                    removeWatch.Stop();

                    if (!coldFileRemoved)
                        AddProjectionError(errors, $"Failed to remove cold file '{coldFileKey}' before rebuild.");

                    var countsAfterRemove = ReadCounts(dbPath);
                    if (countsAfterRemove.Total != counts.Total - 1
                        || countsAfterRemove.Hot != counts.Hot
                        || countsAfterRemove.Cold != counts.Cold - 1)
                    {
                        AddProjectionError(
                            errors,
                            $"SQL counts after removing cold file mismatch: expected total={counts.Total - 1}, hot={counts.Hot}, cold={counts.Cold - 1}; actual total={countsAfterRemove.Total}, hot={countsAfterRemove.Hot}, cold={countsAfterRemove.Cold}.");
                    }

                    var removedMetadata = await repository
                        .GetAsync(options.TenantId, coldFileKey, CancellationToken.None)
                        .ConfigureAwait(false);
                    if (removedMetadata != null)
                        AddProjectionError(errors, $"Cold file '{coldFileKey}' is still readable after removal.");
                }

                var rebuildWatch = Stopwatch.StartNew();
                var rebuildAllocatedBefore = GetAllocatedBytes();
                var rebuildState = await projectionService
                    .RebuildTenantAsync(options.TenantId, CancellationToken.None)
                    .ConfigureAwait(false);
                var rebuildAllocatedBytes = GetAllocatedBytes() - rebuildAllocatedBefore;
                rebuildWatch.Stop();

                var expectedQuotaFiles = CountExpectedQuotaFiles(options);
                var (tenantQuotaCount, directoryQuotaCount) = await ValidateProjectionQuotasAsync(
                    realQuotaRepository,
                    options.TenantId,
                    expectedQuotaFiles,
                    "rebuild",
                    errors).ConfigureAwait(false);

                ValidateProjectionState("rebuild", rebuildState, options.TenantId, counts.Total, errors);
                await ValidateProjectionRepositoryAsync(
                    repository,
                    dbPath,
                    options.TenantId,
                    counts,
                    coldFileKey,
                    "rebuild",
                    errors).ConfigureAwait(false);

                var stateQueryMs = new double[ProjectionStateQueryCount];
                QueueProjectionTenantState? lastState = null;
                var stateQueryAllocatedBefore = GetAllocatedBytes();
                var stateQueryWatch = Stopwatch.StartNew();
                for (var i = 0; i < ProjectionStateQueryCount; i++)
                {
                    var callWatch = Stopwatch.StartNew();
                    var state = await projectionService
                        .GetTenantStateAsync(options.TenantId, CancellationToken.None)
                        .ConfigureAwait(false);
                    callWatch.Stop();
                    stateQueryMs[i] = callWatch.Elapsed.TotalMilliseconds;
                    lastState = state;
                    ValidateProjectionState($"state-{i + 1}", state, options.TenantId, counts.Total, errors);
                }
                var stateQueryAllocatedBytes = GetAllocatedBytes() - stateQueryAllocatedBefore;
                stateQueryWatch.Stop();

                var finalValidation = await ValidateProjectionRepositoryAsync(
                    repository,
                    dbPath,
                    options.TenantId,
                    counts,
                    coldFileKey,
                    "after-state-queries",
                    errors).ConfigureAwait(false);

                var stateQueryTotalMs = stateQueryWatch.Elapsed.TotalMilliseconds;
                var stateQuerySumMs = 0.0;
                var stateQueryMinMs = double.MaxValue;
                var stateQueryMaxMs = 0.0;
                for (var i = 0; i < stateQueryMs.Length; i++)
                {
                    var ms = stateQueryMs[i];
                    stateQuerySumMs += ms;
                    if (ms < stateQueryMinMs)
                        stateQueryMinMs = ms;
                    if (ms > stateQueryMaxMs)
                        stateQueryMaxMs = ms;
                }
                var stateQueryAvgMs = stateQuerySumMs / ProjectionStateQueryCount;
                var stateQueryCallMs = string.Join(
                    ",",
                    Array.ConvertAll(stateQueryMs, ms => ms.ToString("F3", CultureInfo.InvariantCulture)));

                var freshMetadataDirectory = Path.Combine(projectionRoot, "fresh-metadata");
                var freshDbPath = Path.Combine(freshMetadataDirectory, options.TenantId, "metadata.db");
                var freshQuotaDirectory = Path.Combine(projectionRoot, "fresh-quota");
                using var freshQuotaRepository = new DirectoryQuotaRepository(
                    fileSystem,
                    NullLogger<DirectoryQuotaRepository>.Instance,
                    freshQuotaDirectory,
                    enableBackgroundFlush: false);
                using var freshRepository = new MetadataRepository(
                    fileSystem,
                    NullLogger<MetadataRepository>.Instance,
                    freshMetadataDirectory,
                    enableBackgroundPersistence: false,
                    startupLoadBatchSize: options.StartupLoadBatchSize);
                using var freshProjectionService = new QueueEventProjectionService(
                    journal,
                    freshRepository,
                    Mock.Of<ITenantQuotaManager>(),
                    Mock.Of<IDirectoryQuotaManager>(),
                    fileSystem,
                    journalOptions,
                    NullLogger<QueueEventProjectionService>.Instance,
                    quotaMaintenanceStore: new DirectoryQuotaRepositoryProjectionMaintenanceStore(freshQuotaRepository));

                var freshRebuildWatch = Stopwatch.StartNew();
                var freshRebuildAllocatedBefore = GetAllocatedBytes();
                var freshRebuildState = await freshProjectionService
                    .RebuildTenantAsync(options.TenantId, CancellationToken.None)
                    .ConfigureAwait(false);
                var freshRebuildAllocatedBytes = GetAllocatedBytes() - freshRebuildAllocatedBefore;
                freshRebuildWatch.Stop();

                ValidateProjectionState("fresh-rebuild", freshRebuildState, options.TenantId, counts.Total, errors);
                var freshValidation = await ValidateProjectionRepositoryAsync(
                    freshRepository,
                    freshDbPath,
                    options.TenantId,
                    counts,
                    coldFileKey,
                    "fresh-rebuild",
                    errors).ConfigureAwait(false);
                var (freshTenantQuotaCount, freshDirectoryQuotaCount) = await ValidateProjectionQuotasAsync(
                    freshQuotaRepository,
                    options.TenantId,
                    expectedQuotaFiles,
                    "fresh-rebuild",
                    errors).ConfigureAwait(false);

                var peakWorkingSet64 = GetProcessPeakWorkingSet64();
                var finalCounts = finalValidation.SqlCounts;
                var hotCachedCount = finalValidation.HotCacheEntries;
                Console.WriteLine($"InitialJournalBaseOffset={initialJournalBaseOffset} InitialJournalTailOffset={initialJournalTailOffset}");
                Console.WriteLine($"SnapshotElapsedMs={snapshotWatch.Elapsed.TotalMilliseconds:F3} SnapshotAllocatedBytes={snapshotAllocatedBytes} SnapshotBytes={snapshotBytes} SnapshotStateFileCount={snapshotState.SnapshotFileCount}");
                Console.WriteLine($"RemoveColdFileKey={coldFileKey ?? "none"} ColdFileRemoved={coldFileRemoved} RemoveElapsedMs={removeWatch.Elapsed.TotalMilliseconds:F3} RemoveAllocatedBytes={removeAllocatedBytes}");
                Console.WriteLine($"RebuildElapsedMs={rebuildWatch.Elapsed.TotalMilliseconds:F3} RebuildAllocatedBytes={rebuildAllocatedBytes} RebuildStateFileCount={rebuildState.SnapshotFileCount}");
                Console.WriteLine($"StateQueries={ProjectionStateQueryCount} StateQueryTotalMs={stateQueryTotalMs:F3} StateQueryAvgMs={stateQueryAvgMs:F3} StateQueryMinMs={stateQueryMinMs:F3} StateQueryMaxMs={stateQueryMaxMs:F3} StateQueryAllocatedBytes={stateQueryAllocatedBytes}");
                Console.WriteLine($"StateQueryCallMs={stateQueryCallMs}");
                Console.WriteLine($"FinalSqlTotal={finalCounts.Total} FinalSqlHot={finalCounts.Hot} FinalSqlCold={finalCounts.Cold} FinalSqlCompleted={finalCounts.Completed}");
                Console.WriteLine($"LastStateSnapshotFileCount={lastState?.SnapshotFileCount ?? 0} LastStateHasSnapshot={lastState?.HasSnapshot ?? false} LastStateCursorOffset={lastState?.CursorOffset ?? 0} LastStateLagBytes={lastState?.LagBytes ?? 0}");
                Console.WriteLine($"HotCacheEntries={hotCachedCount} ExpectedHotRows={counts.Hot}");
                Console.WriteLine($"QuotaExpectedActiveFiles={expectedQuotaFiles} QuotaTenantCurrentCount={tenantQuotaCount} QuotaDirectoryCurrentCount={directoryQuotaCount}");
                Console.WriteLine($"RestoredFileKey={coldFileKey ?? "none (cold=0)"} ExpectedRestoredStatus={(coldFileKey == null ? "n/a" : ResolveColdStatus(0).ToString())}");
                Console.WriteLine($"FreshRebuildElapsedMs={freshRebuildWatch.Elapsed.TotalMilliseconds:F3} FreshRebuildAllocatedBytes={freshRebuildAllocatedBytes} FreshRebuildStateFileCount={freshRebuildState.SnapshotFileCount}");
                Console.WriteLine($"FreshSqlTotal={freshValidation.SqlCounts.Total} FreshSqlHot={freshValidation.SqlCounts.Hot} FreshSqlCold={freshValidation.SqlCounts.Cold} FreshSqlCompleted={freshValidation.SqlCounts.Completed} FreshHotCacheEntries={freshValidation.HotCacheEntries} FreshQuotaTenantCurrentCount={freshTenantQuotaCount} FreshQuotaDirectoryCurrentCount={freshDirectoryQuotaCount}");
                Console.WriteLine($"ProcessPeakWorkingSet64={peakWorkingSet64} ({FormatBytes(peakWorkingSet64)}; process-wide, includes seeding and projection roundtrip)");

                if (errors.Count > 0)
                {
                    Console.Error.WriteLine($"FAILED: {errors.Count} projection roundtrip validation error(s):");
                    foreach (var error in errors)
                        Console.Error.WriteLine($"  - {error}");
                    return 2;
                }

                Console.WriteLine("PASS: projection snapshot, cold-file removal/restore, rebuild, fresh rebuild, and repeated state queries validated.");
                return 0;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"FAILED: projection roundtrip failed: {ex}");
                return 2;
            }
            finally
            {
                CleanupProjectionRoot(projectionRoot, options.KeepDirectory && !options.ReuseSeeded);
            }
        }

        private static void ValidateProjectionState(
            string phase,
            QueueProjectionTenantState state,
            string tenantId,
            long expectedFileCount,
            List<string> errors)
        {
            if (!string.Equals(state.TenantId, tenantId, StringComparison.Ordinal))
                AddProjectionError(errors, $"{phase}: TenantId mismatch: expected={tenantId}, actual={state.TenantId}.");
            if (!state.HasSnapshot)
                AddProjectionError(errors, $"{phase}: expected HasSnapshot=true.");
            if (state.SnapshotFileCount != expectedFileCount)
            {
                AddProjectionError(
                    errors,
                    $"{phase}: SnapshotFileCount mismatch: expected={expectedFileCount}, actual={state.SnapshotFileCount}.");
            }
            if (state.CursorOffset != 0 || state.SnapshotCursorOffset != 0)
            {
                AddProjectionError(
                    errors,
                    $"{phase}: cursor mismatch on empty journal: cursor={state.CursorOffset}, snapshotCursor={state.SnapshotCursorOffset}.");
            }
            if (state.JournalSizeBytes != 0 || state.LagBytes != 0)
            {
                AddProjectionError(
                    errors,
                    $"{phase}: journal not empty: size={state.JournalSizeBytes}, lag={state.LagBytes}.");
            }
            if (state.GapDetected || state.LastProjectedSequenceNumber != 0)
            {
                AddProjectionError(
                    errors,
                    $"{phase}: unexpected journal progress: gapDetected={state.GapDetected}, lastSequence={state.LastProjectedSequenceNumber}.");
            }
        }

        private static long CountExpectedQuotaFiles(Options options)
        {
            long expected = options.HotCount;
            for (var i = 0; i < options.ColdCount; i++)
            {
                switch (ResolveColdStatus(i))
                {
                    case FileProcessingStatus.Completed:
                    case FileProcessingStatus.DeleteRequested:
                    case FileProcessingStatus.PermanentlyFailed:
                        expected++;
                        break;
                }
            }

            return expected;
        }

        private static async Task<(long TenantQuotaCount, long DirectoryQuotaCount)> ValidateProjectionQuotasAsync(
            DirectoryQuotaRepository quotaRepository,
            string tenantId,
            long expectedQuotaFiles,
            string phase,
            List<string> errors)
        {
            var tenantQuota = await quotaRepository
                .GetAsync(tenantId, tenantId, CancellationToken.None)
                .ConfigureAwait(false);
            var directoryQuota = await quotaRepository
                .GetAsync(tenantId, "/bench", CancellationToken.None)
                .ConfigureAwait(false);
            var tenantQuotaCount = tenantQuota?.CurrentCount ?? 0;
            var directoryQuotaCount = directoryQuota?.CurrentCount ?? 0;
            if (tenantQuotaCount != expectedQuotaFiles)
            {
                AddProjectionError(
                    errors,
                    $"{phase}: tenant quota CurrentCount mismatch: expected={expectedQuotaFiles}, actual={tenantQuotaCount}.");
            }
            if (directoryQuotaCount != expectedQuotaFiles)
            {
                AddProjectionError(
                    errors,
                    $"{phase}: directory '/bench' quota CurrentCount mismatch: expected={expectedQuotaFiles}, actual={directoryQuotaCount}.");
            }

            return (tenantQuotaCount, directoryQuotaCount);
        }

        private static async Task<(DatasetCounts SqlCounts, long HotCacheEntries)> ValidateProjectionRepositoryAsync(
            MetadataRepository repository,
            string dbPath,
            string tenantId,
            DatasetCounts expectedCounts,
            string? restoredFileKey,
            string phase,
            List<string> errors)
        {
            var sqlCounts = ReadCounts(dbPath);
            if (sqlCounts.Total != expectedCounts.Total
                || sqlCounts.Hot != expectedCounts.Hot
                || sqlCounts.Cold != expectedCounts.Cold
                || sqlCounts.Completed != expectedCounts.Completed)
            {
                AddProjectionError(
                    errors,
                    $"{phase}: SQL counts mismatch: expected total={expectedCounts.Total}, hot={expectedCounts.Hot}, cold={expectedCounts.Cold}, completed={expectedCounts.Completed}; actual total={sqlCounts.Total}, hot={sqlCounts.Hot}, cold={sqlCounts.Cold}, completed={sqlCounts.Completed}.");
            }

            if (restoredFileKey != null)
            {
                var restored = await repository
                    .GetAsync(tenantId, restoredFileKey, CancellationToken.None)
                    .ConfigureAwait(false);
                var expectedStatus = ResolveColdStatus(0);
                if (restored == null)
                {
                    AddProjectionError(errors, $"{phase}: restored cold file '{restoredFileKey}' is missing.");
                }
                else if (!string.Equals(restored.TenantId, tenantId, StringComparison.Ordinal)
                         || restored.Status != expectedStatus)
                {
                    AddProjectionError(
                        errors,
                        $"{phase}: restored cold file '{restoredFileKey}' mismatch: tenant={restored.TenantId}, status={restored.Status}, expectedTenant={tenantId}, expectedStatus={expectedStatus}.");
                }
            }

            var hotCacheEntries = CountHotCacheEntries(repository, tenantId);
            if (hotCacheEntries != expectedCounts.Hot)
            {
                AddProjectionError(
                    errors,
                    $"{phase}: hot cache count mismatch: expected={expectedCounts.Hot}, actual={hotCacheEntries}.");
            }

            return (sqlCounts, hotCacheEntries);
        }

        private static void AddProjectionError(List<string> errors, string message)
        {
            if (errors.Count < MaxProjectionErrors)
                errors.Add(message);
        }

        private static long GetAllocatedBytes()
        {
            return GC.GetTotalAllocatedBytes(precise: true);
        }

        private static long GetProcessPeakWorkingSet64()
        {
            using var process = Process.GetCurrentProcess();
            process.Refresh();
            return process.PeakWorkingSet64;
        }

        private static void CleanupProjectionRoot(string projectionRoot, bool keepDirectory)
        {
            if (keepDirectory)
            {
                Console.WriteLine($"Kept projection directory: {projectionRoot}");
                return;
            }

            try
            {
                if (Directory.Exists(projectionRoot))
                    Directory.Delete(projectionRoot, recursive: true);
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"Warning: failed to delete projection directory {projectionRoot}: {ex.Message}");
            }
        }
    }
}
