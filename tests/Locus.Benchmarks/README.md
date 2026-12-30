# Locus performance benchmarks

This project uses [BenchmarkDotNet](https://benchmarkdotnet.org/) for performance benchmarking.

## Running the benchmarks

### Running all benchmarks

Run from the repository root:

```bash
dotnet run -c Release --project tests/Locus.Benchmarks
```

### Running a specific benchmark class

```bash
# Metadata repository benchmarks
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.MetadataRepositoryBenchmarks*"

# Concurrent operations benchmarks
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.ConcurrentOperationsBenchmarks*"

# Directory quota benchmarks
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.DirectoryQuotaBenchmarks*"

# Tenant management benchmarks
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.TenantManagerBenchmarks*"

# StoragePool write throughput benchmarks
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.StoragePoolWriteThroughputBenchmarks*"

# StoragePool concurrent write benchmarks
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.StoragePoolConcurrencyBenchmarks*"

# Volume health check benchmarks
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.VolumeHealthCheckBenchmarks*"

# Pending file allocation lock contention (point 7) benchmarks
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.PendingAllocationContentionBenchmarks*"

# Point 5/6 benchmarks (dirty-key flush + known-dir trim)
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.DirectoryQuotaDirtyFlushBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.KnownDirectoryTrimBenchmarks*"

# Point 1-4 benchmarks (FileWatcher main path)
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.FileWatcherLargeDirectoryBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.FileWatcherConfigurationDispatchBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.FileWatcherMultiTenantStatusBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.FileWatcherPrunePressureBenchmarks*"

# Metadata cold-start memory validation (SQLite cold state never enters memory)
dotnet run -c Release --project tests/Locus.Benchmarks -- metadata-cold-start-memory --cold 900000 --hot 100 --cold-query-limit 100

# 10M cold-row validation with the default generated root (no --root)
dotnet run -c Release --project tests/Locus.Benchmarks -- metadata-cold-start-memory --cold 10000000 --hot 100 --cold-query-limit 100 --projection-roundtrip

# Same harness with opt-in projection snapshot/rebuild/state roundtrip
dotnet run -c Release --project tests/Locus.Benchmarks -- metadata-cold-start-memory --cold 100000 --hot 100 --projection-roundtrip

# Queue journal format benchmarks (JSONL vs. binary)
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.QueueLogSingleRecordBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.QueueLogBurstBenchmarks*"

# Async queue journal enqueue vs. background write/drain benchmark
dotnet run -c Release --project tests/Locus.Benchmarks -- async-journal-drain --records 50000 --concurrency 16 --tenants 1
dotnet run -c Release --project tests/Locus.Benchmarks -- async-journal-drain --records 50000 --concurrency 16 --tenants 8 --format BinaryV1

# Mixed-tenant metadata persistence contention harness (targeted drains, p95/p99, throughput)
dotnet run -c Release --project tests/Locus.Benchmarks -- metadata-mixed-tenant-contention --records 20000 --tenants 4 --concurrency 8 --drain-every 16 --cold-every 10

# Phase A/B architecture benchmarks
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.WriteBurstEnqueueBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.StalePendingQueueBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.OrphanRebuildMemoryBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.CompletionGuardContentionBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.OrphanRebuildBudgetBenchmarks*"

# Generate the point 5/6 parameter matrix comparison panel (runs the benchmarks and emits Markdown)
pwsh ./tests/Locus.Benchmarks/build-phase56-matrix-panel.ps1

# Generate the point 1-4 benchmark comparison panel (runs the benchmarks and emits Markdown)
pwsh ./tests/Locus.Benchmarks/build-phase14-benchmark-panel.ps1
```

> **Note**: BenchmarkDotNet filters use the fully qualified name `namespace.typeName.methodName` and do not support `|` OR syntax. Only one class can be filtered at a time.

The 10M cold-row command omits `--root`, so it creates a unique root under the system temp path and deletes it in `finally` unless `--keep` is set. Reserve temporary disk headroom there for the metadata and quota databases, WAL growth, snapshot files, and rebuild staging temp files. Run the command from the repository root in Windows PowerShell as written above.

### Running a specific benchmark method

```bash
# Run only the concurrent write tests
dotnet run -c Release --project tests/Locus.Benchmarks --filter "*ConcurrentWrites*"

# Run only the metadata add tests
dotnet run -c Release --project tests/Locus.Benchmarks --filter "*AddOrUpdateAsync_Single*"

# Run only the paged tenant listing
dotnet run -c Release --project tests/Locus.Benchmarks --filter "*GetByTenantAsync_Page*"
```

## Benchmark classes

### 1. MetadataRepositoryBenchmarks
Measures the performance of the file metadata repository (Write-Behind + `_pendingKeys` index architecture):
- **AddOrUpdate single file metadata**: add/update performance for a single file's metadata (memory first, O(1))
- **Get file metadata (cache hit)**: metadata lookup latency on a cache hit (pure ConcurrentDictionary lookup)
- **Get non-existent file (returns null)**: latency for querying a non-existent key (no storage fallback, returns null directly)
- **Batch insert 100 files**: performance of batch inserting 100 files
- **Get next pending file (100-file pool, stable state)**: getting the next pending file from a fixed 100-file pool (`_pendingKeys` O(n_pending) scan)
- **Get tenant page (skip 0, take 50)**: paged tenant listing served by SQL `LIMIT`/`OFFSET` (cost stays flat as the tenant grows)

### 2. DirectoryQuotaBenchmarks
Measures directory quota management performance:
- **Check can add file (no limit)**: checking whether a file can be added when no quota limit applies
- **Check can add file (with limit)**: checking whether a file can be added when a quota limit applies
- **Increment file count**: atomic increment of the file count
- **Decrement file count**: atomic decrement of the file count
- **Set directory limit**: setting a directory limit
- **Get file count**: reading the file count

### 3. TenantManagerBenchmarks
Measures tenant management performance:
- **Create tenant**: performance of creating a tenant
- **Get tenant (cache hit)**: getting a tenant on a cache hit
- **Get tenant (cache miss)**: getting a tenant on a cache miss (tenant JSON read from disk)
- **Get tenant with auto-create**: performance of auto-creating a tenant
- **Check tenant enabled**: checking whether a tenant is enabled
- **Enable tenant**: enabling a tenant
- **Disable tenant**: disabling a tenant

### 4. ConcurrentOperationsBenchmarks
Measures concurrent end-to-end scenarios through `StoragePool`:
- **10/50/100 concurrent writes**: 10/50/100 concurrent write operations
- **10 concurrent reads (pure read)**: concurrent reads only over pre-seeded files (no pre-write cost)
- **10 concurrent reads (write+read)**: each benchmark writes first and then reads concurrently (end-to-end prepare + read)
- **Mixed read/write operations**: mixed read/write operations (10 writes + 10 reads)

### 5. VolumeHealthCheckBenchmarks
Measures Volume health checks and disk space queries (TTL cache path):
- **IsHealthy**: health check latency on a cache hit
- **AvailableSpace**: available space query latency on a cache hit
- **TotalCapacity**: total capacity query latency on a cache hit

### 6. StoragePoolWriteThroughputBenchmarks
Measures `StoragePool.WriteFileAsync` end-to-end single-threaded write throughput:
- **Single-threaded write (100 KB)**: sequential writes of 100 KB files
- **Single-threaded write (1 MB)**: sequential writes of 1 MB files
- **Single-threaded write (10 MB)**: sequential writes of 10 MB files

### 7. StoragePoolConcurrencyBenchmarks
Measures `StoragePool.WriteFileAsync` concurrent write scaling:
- **1 writer (baseline)**: single-threaded baseline
- **10 concurrent writers**: 10 threads writing concurrently
- **50 concurrent writers**: 50 threads writing concurrently
- **100 concurrent writers**: 100 threads writing concurrently

### 8. PendingAllocationContentionBenchmarks
Measures `MetadataRepository` pending-file allocation contention under high single-tenant concurrency:
- **pending allocation contention (single-file API)**: concurrent `GetNextPendingFileAsync` + backfilling Pending
- **pending allocation contention (batch API)**: concurrent `GetNextPendingBatchAsync` + backfilling Pending

### 9. DirectoryQuotaDirtyFlushBenchmarks
Measures the "dirty-key index" flush path of `DirectoryQuotaRepository` with large directory totals:
- **directory quota flush (indexed sparse dirty set)**: background flush that only flushes dirty directories
- Parameter matrix: `TotalDirectories = [20000, 100000]` × `DirtyDirectories = [32, 128, 512]`

### 10. KnownDirectoryTrimBenchmarks
Measures the trim path of the `LocalFileSystemVolume` known-directory cache under high churn:
- **known-directory cache trim under churn**: high-frequency directory additions triggering cache trims
- Parameter matrix: `CacheMaxEntries = [256, 512, 2048]` × `DirectoryAddsPerOperation = [2048, 4096, 8192]`

### 11. Phase56 Matrix Panel (comparison panel)
Aggregates the point 5/6 matrix results into one comparable Markdown panel:
- Output file: `BenchmarkDotNet.Artifacts/results/Locus.Benchmarks.Phase56-Matrix-Panel.md`
- Source data: `Locus.Benchmarks.DirectoryQuotaDirtyFlushBenchmarks-report.csv` + `Locus.Benchmarks.KnownDirectoryTrimBenchmarks-report.csv`
- The detail table includes `RatioVsBaseline` (ratio versus baseline, x)

### 12. FileWatcherLargeDirectoryBenchmarks
Measures point 1 (streamed scan + small queue) scan performance on a large directory:
- **point1 large-directory streamed scan**: single-tenant large-directory scan and import
- Parameter matrix: `FileCount = [2000, 10000]` × `MaxConcurrentImports = [1, 8]`

### 13. FileWatcherConfigurationDispatchBenchmarks
Measures the point 2 (scan by configuration object) dispatch path:
- **point2 scan dispatch by watcher id (forced config load)**: force a configuration reload by watcherId
- **point2 scan dispatch by configuration snapshot**: scan directly by configuration object

### 14. FileWatcherMultiTenantStatusBenchmarks
Measures how point 3 (reusing GetTenantAsync status) behaves under multi-tenant scans:
- **point3 multi-tenant scan with status reuse**
- Parameter matrix: `TenantDirectoryCount = [40, 160]` × `DisabledRatioPercent = [0, 50]`

### 15. FileWatcherPrunePressureBenchmarks
Measures how point 4 (prune off the hot path) behaves under history pressure:
- **point4 scan under imported-history prune pressure**
- Parameter matrix: `ExistingImportedEntries = [60000, 120000]` × `NewFiles = [256, 1024]`

### 16. Phase14 Benchmark Panel (comparison panel)
Aggregates the point 1-4 benchmark results into one comparable Markdown panel:
- Output file: `BenchmarkDotNet.Artifacts/results/Locus.Benchmarks.Phase14-Benchmark-Panel.md`
- The detail table includes `RatioVsBaseline` (ratio versus baseline, x)

### 17. QueueLogSingleRecordBenchmarks
Measures single-record `queue.log` append latency for every journal format:
- **queue.log single record append** (baseline): one `FileQueueEventJournal.AppendAsync` call per invocation
- Parameter matrix: `Format = [JsonLines, BinaryV1]` × `AckMode = [Durable, Balanced, Async]` × `LingerMs = [1, 2]`

### 18. QueueLogBurstBenchmarks
Measures `queue.log` append throughput under burst concurrency:
- **queue.log burst append (single tenant contention)** (baseline): 512 appends split across workers that all target one tenant
- **queue.log burst append (multi-tenant fan-out)**: the same 512 appends spread over up to eight tenants
- Parameter matrix: `Format = [JsonLines, BinaryV1]` × `AckMode = [Durable, Balanced]` × `LingerMs = [1, 2]` × `Concurrency = [8, 32]`

### 19. WriteBurstEnqueueBenchmarks
Measures `MetadataRepository` write-behind enqueue overhead under a write burst:
- **write-burst enqueue overhead**: 2048 `AddOrUpdateAsync` calls across 32 workers against a bounded persistence queue

### 20. StalePendingQueueBenchmarks
Measures how stale pending-queue generations affect dequeue cost:
- **stale-pending-queue dequeue**: `GetNextPendingFileAsync` after 1024 repeated Pending updates of the same record

### 21. OrphanRebuildMemoryBenchmarks
Measures the allocation profile of orphan-rebuild path lookups:
- **orphan-rebuild baseline full HashSet** (baseline): materializes a full path set over 8000 metadata rows
- **orphan-rebuild current on-demand lookup**: looks each path up on demand without materializing the full set

### 22. CompletionGuardContentionBenchmarks
Measures completion-guard striping under high-cardinality concurrent completions:
- **completion contention by stripe count**: 256 workers completing 8192 files
- Parameter matrix: `CompletionGuardStripeCount = [64, 256]`

### 23. OrphanRebuildBudgetBenchmarks
Compares one unbudgeted orphan-rebuild pass with budgeted resume passes:
- **orphan-rebuild single-pass full budget** (baseline): a single pass with an unlimited orphan budget
- **orphan-rebuild budgeted resume until complete**: repeated 128-file passes until the rebuild completes

## Metric reference

BenchmarkDotNet reports the following key metrics:

- **Mean**: average execution time
- **Error**: error margin (half of the 99.9% confidence interval)
- **StdDev**: standard deviation
- **Median**: median execution time
- **Gen0/Gen1/Gen2**: GC collection counts (per 1000 operations)
- **Allocated**: memory allocated per operation

## Recording results

Results depend on the machine, the .NET SDK and the exact commit, and several benchmark bodies changed
after the earlier tables were captured (the decrement benchmark no longer measures a compensating
increment, `MixedOperations` seeds its dataset outside the measured body, the tenant cache-miss case no
longer measures an exception path, queue log benchmarks cover both `JsonLines` and `BinaryV1`, and the
watcher prune/trim benchmarks arm their counters). Keeping a second copy of those numbers here made them
drift, so this file deliberately stores none.

To record a run:

```bash
dotnet run -c Release --project tests/Locus.Benchmarks --filter "<class or method filter>" --exporters markdown csv
```

Commit or attach the generated `BenchmarkDotNet.Artifacts/results/*-report-github.md` file together with:

- the commit hash and whether the worktree was clean,
- `dotnet --info` (SDK/runtime) and the OS build,
- CPU model, core count, storage type (SSD/HDD) and whether the run was inside a container or sandbox.

When adding results to a pull request, use one table per benchmark class and keep the BenchmarkDotNet
column names (`Mean`, `Error`, `StdDev`, `Allocated`). Do not paste numbers from a different commit as if
they described the current one.

## Optimization recommendations

Record a baseline first, then use the directions below when a scenario regresses against that baseline.
The parenthesised numbers are order-of-magnitude hints from earlier runs, not acceptance thresholds.

1. **If metadata queries are slow** (cache hit > 100 ns, or GetNextPendingFileAsync > 10 μs):
   - Check that the `_pendingKeys` index is working correctly (it should scan only Pending files, not all active files)
   - If the number of active files is huge (>100k), consider running the cleanup service more frequently so PermanentlyFailed files are purged in time
   - Check whether many Completed files are not cleaned up in time, making the SQLite database too large

2. **If concurrent writes are slow** (> 250 ms / 100 writes):
   - First check disk I/O throughput (sequential 100 KB file writes of < 1.1 ms is a normal level)
   - Consider mounting multiple storage Volumes to spread I/O pressure
   - Consider using SSD storage

3. **If Volume health/space queries are slow** (> 100 ns):
   - Check that the `LocalFileSystemVolume` TTL cache is in effect (30 seconds by default)
   - If a file write/delete test is triggered every time, the cache is expiring too fast

4. **If quota checks are slow** (> 200 ns):
   - Check that `AtomicQuotaState` is initialized correctly (GlobalSetup should warm the hot path)
   - If a new path has to be created every time, that triggers a Write-Behind flush

5. **If tenant operations are slow** (cache hit > 200 ns):
   - Increase the tenant cache duration (5 minutes by default)
   - Check whether `EnableTenantAsync`/`DisableTenantAsync` is called frequently, invalidating the cache

## Continuous integration

Benchmarks can be integrated into your CI pipeline to track performance changes:

```bash
# Generate a Markdown performance report
dotnet run -c Release --project tests/Locus.Benchmarks --exporters markdown

# Generate JSON + Markdown reports
dotnet run -c Release --project tests/Locus.Benchmarks --exporters json markdown

# Export results to the specified directory
dotnet run -c Release --project tests/Locus.Benchmarks --exporters markdown --artifacts ./benchmark-results
```

Result files are stored in the `BenchmarkDotNet.Artifacts/results/` directory, with the following file name formats:
- `Locus.Benchmarks.<ClassName>-report-github.md` — GitHub Flavored Markdown tables
- `Locus.Benchmarks.<ClassName>-report.csv` — CSV format (suited to automated comparison)
- `Locus.Benchmarks.<ClassName>-report.html` — HTML visualization report

## Related documentation

- [BenchmarkDotNet documentation](https://benchmarkdotnet.org/)

## P0-2 Peak Memory Validation (100k+ files)

To validate the **peak managed memory** target for orphan-rebuild (not only BDN `Allocated`), run:

```powershell
dotnet run -c Release --project tests/Locus.Benchmarks -- `
  --scenario orphan-rebuild-peak `
  --mode both `
  --file-count 120000 `
  --metadata-ratio 0.90 `
  --attach-delay-sec 15 `
  --post-run-delay-sec 5
```

During attach delay, use `dotnet-counters` (if installed) for external EventPipe verification:

```powershell
dotnet-counters monitor -p <pid> --counters System.Runtime[gc-heap-size]
```

The scenario prints:
- `baseline`: legacy full-HashSet style path check
- `current`: current on-demand orphan rebuild path
- peak values and `Delta(current-vs-baseline)`

If `dotnet-counters` is unavailable, the command falls back to an in-process heap sampler and still reports a peak-bytes estimate for comparison.

## Phase D Cold-Start Benchmark

Run cold-start active-index loading benchmark:

```powershell
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.MetadataRepositoryColdStartBenchmarks*"
```

## Benchmark adjustments after the dead-letter lifecycle change

The benchmark suite was updated when the queue/cleanup lifecycle changed:

- `CleanupLargeTenantBenchmarks` seeds real permanently failed files on a mounted volume instead of
  benchmarking the already-missing-file fallback path.
- The cleanup benchmark compares the default `MoveToDeadLetter` disposition with the optional `Delete`
  disposition, so the extra cost of preserving dead-letter artifacts is visible.
- `MetadataRepositoryColdStartBenchmarks` includes `DeadLettered` rows in the startup dataset and probes a
  dead-lettered record after load, keeping the new state in the measured path.

Record the resulting numbers with the run, as described in [Recording results](#recording-results).

Every run writes its own reports under `BenchmarkDotNet.Artifacts/results/`; attach the ones for the
scenario you changed instead of copying values into this file.

## Async queue journal drain command

`async-journal-drain` exercises the production `FileQueueEventJournal` in
`QueueEventJournalAckMode.Async` mode on a temporary directory and generates synthetic records
in-process (no external data is copied). Both `async-journal-drain ...` and
`--scenario async-journal-drain ...` are accepted.

It reports:

- **Async enqueue**: wall-clock time and records/s for all `AppendAsync` calls to return.
- **Actual background written throughput**: production write-path diagnostics captured when the
  enqueue phase ends (`AppendedRecordCount`, `AppendedBytes`, batch counts and append time).
- **Durable drain**: time for `Dispose()` to stop the writers and flush all journal streams, plus
  the remaining records and their drain-only throughput.
- **Durable end-to-end**: total enqueue + durable drain time and records/s.
- **Readback validation**: a fresh production journal instance reads every tenant journal from
  byte offset 0 in batches and verifies the total and per-tenant record counts, unique file keys,
  tenant/event fields, and contiguous per-tenant sequence numbers.

Options:

- `--records <count>` (default `50000`)
- `--concurrency <count>` (default `16`)
- `--tenants <count>` (default `1`; use values > 1 for multi-tenant fan-out)
- `--format BinaryV1|JsonLines` (default `BinaryV1`)
- `--linger-ms <ms>` (default `1`)
- `--root <path>` (parent directory for a new unique run directory) and `--keep[=true|false]` to retain it

By default the temporary root (including queue logs and state files) is deleted in `finally`.
The command exits `0` on PASS and `2` on validation/runtime failure. Projection
(`EnableProjection = false`) is disabled so the measurement isolates the journal append, writer
and flush path; it is not a simulation of slow or remote storage.

## Mixed-tenant metadata persistence contention command

`metadata-mixed-tenant-contention` exercises the production `MetadataRepository` write-behind
path with background persistence enabled (`enableBackgroundPersistence: true`) across multiple
tenants on a temporary SQLite metadata directory. It generates synthetic metadata in-process
(no external data is copied). Both `metadata-mixed-tenant-contention ...` and
`--scenario metadata-mixed-tenant-contention ...` are accepted.

The workload mixes:

- **Hot writes**: `AddOrUpdateAsync` with `Pending` status (queued write-behind persistence).
- **Cold writes**: every `--cold-every`-th per-tenant record is written with `Completed` status,
  which invokes the production per-tenant targeted drain inside `AddOrUpdateAsync`.
- **Targeted drains**: every `--drain-every`-th write per worker calls the production paged
  `GetByTenantAsync(tenant, skip: 0, take: 1)` path, which triggers `DrainPersistenceQueueForTenant`
  for that tenant concurrently with other tenants' background and targeted drains.

It reports wall-clock throughput (writes/s, targeted drains/s, combined ops/s), durable
dispose-drain time and end-to-end persist throughput (rows/s), and per-call latency summaries
(mean, p50, p95, p99, max) separately for metadata writes and targeted drains. After dispose it
reopens the repository with background persistence disabled and validates every expected row
(count per tenant, file key uniqueness/tenant mapping, and status) via `GetByTenantAsync`.
Each tenant database/schema is opened before timing starts so first-open schema creation does not
skew p95/p99.

Options:

- `--records <count>` (default `20000` total metadata upserts)
- `--tenants <count>` (default `4`)
- `--concurrency <count>` (default `8`)
- `--drain-every <n>` (default `16`; `0` disables explicit targeted drain probes)
- `--cold-every <n>` (default `10`; `0` disables cold-status writes)
- `--root <path>` (parent directory for a new unique run directory) and `--keep[=true|false]` to retain it

By default the temporary metadata root is deleted in `finally`. The command exits `0` on PASS
and `2` on validation/runtime failure. It measures a single repository instance on the local
temporary filesystem without BenchmarkDotNet statistical warmup, and does not simulate
cross-process contention or custom statistics stores.

### Metadata projection roundtrip (`--projection-roundtrip`)

`metadata-cold-start-memory --projection-roundtrip` is opt-in; without the flag the command keeps
its existing default behavior. After the existing cold-start checks pass, it exercises the built-in
`QueueEventProjectionService` maintenance APIs with a real `FileQueueEventJournal` in a new unique
directory under the system temp path:

1. `SnapshotTenantAsync` writes a projection snapshot of the seeded tenant.
2. When `--cold > 0`, the known cold row `cold-00000000` is removed through `MetadataRepository`
   and checked to be gone from SQLite.
3. `RebuildTenantAsync` restores the tenant projection from the snapshot and reconciles quotas
   through a real `DirectoryQuotaRepositoryProjectionMaintenanceStore` (SQLite under
   `<projectionRoot>/quota`, background flush disabled).
4. `GetTenantStateAsync` is called 20 times.
5. A fresh empty `MetadataRepository` (`<projectionRoot>/fresh-metadata`) and fresh empty
   `DirectoryQuotaRepository` (`<projectionRoot>/fresh-quota`, background flush disabled) are created
   with a new `QueueEventProjectionService` sharing the same journal and snapshot directory. Its
   `RebuildTenantAsync` restores the same snapshot into the fresh repository and reconciles the fresh
   quota store.

It validates `QueueProjectionTenantState` fields (snapshot presence, snapshot file count, zero
cursor/lag/sequence on the empty journal), SQLite total/hot/cold/completed counts, the restored
cold file and its status, the repository hot-cache entry count, and the live `CurrentCount` of both
the tenant row (`tenantId`) and the `/bench` directory row, repeating those repository, state, and
quota validations for the fresh rebuild. The expected quota count is the hot
dataset (`Pending`, `Processing`, `Failed`) plus cold rows in `Completed`, `DeleteRequested`,
`PermanentlyFailed` (cold statuses cycle `ResolveColdStatus` 0..4, excluding `DeleteSucceeded` and
`DeadLettered`); a missing quota row counts as zero. It prints per-phase elapsed times,
`GC.GetTotalAllocatedBytes` deltas (including `FreshRebuildElapsedMs` and
`FreshRebuildAllocatedBytes` around the fresh `RebuildTenantAsync`), snapshot file bytes, quota
counts, repeated state-query timings, final counts, and process `PeakWorkingSet64`. The command
exits `0` on PASS and `2` on failure.

`--reuse-seeded` reuses an existing `--root` dataset instead of seeding again. It requires
`--root`, `--keep`, and `--projection-roundtrip`, and it validates that the reused dataset still
matches the requested `--cold` and `--hot` counts. The roundtrip mutates the trusted test database,
so point `--root` only at an isolated generated benchmark directory, never at user data or another
shared database. In this mode only the source `--root` directory is kept; the separate roundtrip
temporary directory is removed even when `--keep` is set.

Limitations:

- Metadata-only: `ITenantQuotaManager` / `IDirectoryQuotaManager` remain loose mocks; only rebuild
  quota reconciliation is exercised through the real quota maintenance store, so queue-driven
  quota projection deltas and limit enforcement are not covered.
- No physical data files are created or read: metadata paths are synthetic and the journal is
  empty (no records are appended). Journal/snapshot/cursor/state files, the quota SQLite
  databases, and the fresh metadata SQLite database (`<projectionRoot>/fresh-metadata`) are
  written under the unique projection temp directory, which is removed in `finally` unless
  `--keep` is set (and always removed under `--reuse-seeded`).
- The background `QueueEventProjectionService.ExecuteAsync` loop is not started; maintenance is
  invoked directly, so journal replay, compaction, automatic snapshots, and concurrency with the
  projector cycle are out of scope.
- The snapshot contains every tenant metadata row (hot and cold), so snapshot size and rebuild
  cost grow with the total dataset; repeated `GetTenantStateAsync` calls reuse a cached snapshot
  summary validated by file length and modification time instead of reading the whole file each
  time, while a cold miss scans the snapshot tokens.
- `GC.GetTotalAllocatedBytes` deltas and elapsed times include JSON serialization, SQLite and
  async/runtime overhead for a single non-statistical run; `PeakWorkingSet64` is process-wide
  and includes seeding, all earlier harness phases, and the still-open source repository during
  the fresh rebuild.
