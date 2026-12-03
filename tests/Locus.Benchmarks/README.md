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

# Generate the point 5/6 parameter matrix comparison panel (runs the benchmarks and emits Markdown)
pwsh ./tests/Locus.Benchmarks/build-phase56-matrix-panel.ps1

# Generate the point 1-4 benchmark comparison panel (runs the benchmarks and emits Markdown)
pwsh ./tests/Locus.Benchmarks/build-phase14-benchmark-panel.ps1
```

> **Note**: BenchmarkDotNet filters use the fully qualified name `namespace.typeName.methodName` and do not support `|` OR syntax. Only one class can be filtered at a time.

### Running a specific benchmark method

```bash
# Run only the concurrent write tests
dotnet run -c Release --project tests/Locus.Benchmarks --filter "*ConcurrentWrites*"

# Run only the metadata add tests
dotnet run -c Release --project tests/Locus.Benchmarks --filter "*AddOrUpdateAsync_Single*"
```

## Benchmark classes

### 1. MetadataRepositoryBenchmarks
Measures the performance of the file metadata repository (Write-Behind + `_pendingKeys` index architecture):
- **AddOrUpdate single file metadata**: add/update performance for a single file's metadata (memory first, O(1))
- **Get file metadata (cache hit)**: metadata lookup latency on a cache hit (pure ConcurrentDictionary lookup)
- **Get non-existent file (returns null)**: latency for querying a non-existent key (no LiteDB fallback, returns null directly)
- **Batch insert 100 files**: performance of batch inserting 100 files
- **Get next pending file (100-file pool, stable state)**: getting the next pending file from a fixed 100-file pool (`_pendingKeys` O(n_pending) scan)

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
- **Get tenant (cache miss)**: getting a tenant on a cache miss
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

## Metric reference

BenchmarkDotNet reports the following key metrics:

- **Mean**: average execution time
- **Error**: error margin (half of the 99.9% confidence interval)
- **StdDev**: standard deviation
- **Median**: median execution time
- **Gen0/Gen1/Gen2**: GC collection counts (per 1000 operations)
- **Allocated**: memory allocated per operation

## Actual benchmark results

> Test environment: Intel Core i5-9400 CPU 2.90GHz (Coffee Lake), 6 cores, .NET 10.0.0, Windows 11 24H2

### StoragePool write throughput (single-threaded)

| FileSize | Mean | StdDev | Allocated |
|----------|------|--------|-----------|
| 100 KB | 1.074 ms | 0.086 ms | 7.34 KB |
| 1 MB | 1.296 ms | 0.023 ms | 7.34 KB |
| 10 MB | 4.736 ms | 0.400 ms | 12.55 KB |

### StoragePool concurrent write scaling (1 MB/file, iterationCount=10)

| Concurrency | Mean | StdDev | Allocated |
|-------------|------|--------|-----------|
| 1 writer (baseline) | 2.839 ms | 0.350 ms | 77.04 KB |
| 10 concurrent writers | 26.368 ms | 6.849 ms | 273.52 KB |
| 50 concurrent writers | 113.463 ms | 10.608 ms | 701.02 KB |
| 100 concurrent writers | 228.952 ms | 11.859 ms | 1163.76 KB |

### End-to-end concurrency scenarios (iterationCount=10)

| Method | threadCount | Mean | StdDev | Allocated |
|--------|-------------|------|--------|-----------|
| 10 concurrent reads (write+read) | — | 14.413 ms | 4.913 ms | 1520.69 KB |
| Mixed read/write (20 ops) | — | 8.312 ms | 0.469 ms | 1157.40 KB |
| Concurrent writes | 10 | 3.076 ms | 0.174 ms | 380.72 KB |
| Concurrent writes | 50 | 14.249 ms | 1.270 ms | 1644.43 KB |
| Concurrent writes | 100 | 25.319 ms | 1.970 ms | 2781.31 KB |

> `ConcurrentReads_PureRead` was added to measure pure read latency on its own; run the latest benchmarks to get separate numbers.

### Directory quota operations (lock-free CAS)

| Method | Mean | StdDev | Allocated |
|--------|------|--------|-----------|
| Check can add file (no limit) | 141.25 ns | 2.966 ns | 176 B |
| Check can add file (with limit) | 139.07 ns | 1.272 ns | 176 B |
| **Increment file count** | **94.80 ns** | **0.906 ns** | **72 B** |
| Decrement file count | 231.05 ns | 0.968 ns | 248 B |
| Set directory limit | 2.916 ms | 11.215 μs | 142.2 KB |
| Get file count | 145.41 ns | 0.194 ns | 232 B |

### Volume health checks (30s TTL cache)

| Method | Mean | StdDev | Allocated |
|--------|------|--------|-----------|
| IsHealthy (cached) | 17.88 ns | 0.065 ns | 0 B |
| AvailableSpace (cached) | 22.33 ns | 0.029 ns | 0 B |
| TotalCapacity (cached) | 22.32 ns | 0.022 ns | 0 B |

### Metadata operations (Write-Behind + `_pendingKeys` index)

| Method | Mean | StdDev | Allocated |
|--------|------|--------|-----------|
| AddOrUpdate single file | 1.878 μs | 121.9 ns | 2.4 KB |
| Get file (cache hit) | 40.91 ns | 0.062 ns | 72 B |
| Get non-existent file (returns null) | 34.87 ns | 0.017 ns | 0 B |
| Batch insert 100 files | 237.9 μs | 17.73 μs | 63.4 KB |
| Get next pending file (100-file pool) | 2.975 μs | 316.1 ns | 1.4 KB |

### Tenant management (5-minute cache)

| Method | Mean | StdDev | Allocated |
|--------|------|--------|-----------|
| Create tenant | 2.589 ms | 1.854 ms | 7.0 KB |
| Get tenant (cache hit) | 81.95 ns | 0.230 ns | 104 B |
| Get tenant (cache miss) | 24.23 μs | 105.8 ns | 1.28 KB |
| Get tenant (auto-create) | 2.116 ms | 1.177 ms | 9.3 KB |
| Check tenant enabled (cache hit) | 89.86 ns | 2.417 ns | 104 B |
| Enable tenant | 3.060 ms | 1.267 ms | 21.1 KB |
| Disable tenant | 1.864 ms | 274.2 μs | 14.3 KB |

### Key takeaways

- ⚡ **Directory quota CAS lock-free**: 94.80 ns per count increment (vs. the old SemaphoreSlim + LiteDB synchronous write at ~200 μs, roughly **2000x** faster)
- ⚡ **Volume health/space caching**: 17–22 ns, eliminating the extra disk I/O on every write (the old version created and deleted a temp file on every write)
- ⚡ **Metadata cache hit**: 40.91 ns (pure ConcurrentDictionary lookup; the old 317.7 ns measurement was inflated because AddOrUpdateAsync was mistakenly included in the measured scope)
- ⚡ **Metadata Write-Behind**: 1.878 μs per file (memory first, LiteDB persisted asynchronously in the background)
- ⚡ **`_pendingKeys` index**: GetNextPendingFileAsync drops from an O(n_active) full scan to an O(n_pending) linear scan; the old 5.886 ms measurement was badly distorted by accumulated state — the real value is 2.975 μs (100-file pool)
- ⚡ **Tenant cache**: 82–90 ns (5-minute cache, far below the old JSON file read at ~24 μs)
- ✅ **100 KB file write**: ~1.1 ms end to end (quota check + disk write + metadata)
- ✅ **100 concurrent writes (1 MB/file)**: 229 ms, StdDev 5.2% (iterationCount=10, more reliable statistics)

> **Note**: Concurrent write StdDev is affected by system scheduling jitter. Actual performance depends on the hardware configuration (CPU, disk type: HDD vs SSD).
> The "10 concurrent reads" StdDev in `ConcurrentOperationsBenchmarks` is relatively large (4.9 ms)
> because read scenarios involve disk I/O and are heavily influenced by OS caching and scheduling; the absolute error is still within an acceptable range.

## Optimization recommendations

Based on the benchmark results, consider the following directions if you run into performance problems:

1. **If metadata queries are slow** (cache hit > 100 ns, or GetNextPendingFileAsync > 10 μs):
   - Check that the `_pendingKeys` index is working correctly (it should scan only Pending files, not all active files)
   - If the number of active files is huge (>100k), consider running the cleanup service more frequently so PermanentlyFailed files are purged in time
   - Check whether many Completed files are not cleaned up in time, making the LiteDB database too large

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
- [LiteDB performance documentation](https://www.litedb.org/docs/performance/)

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

## Architecture-Sensitive Benchmark Update (2026-04-09)

The benchmark suite was refreshed after the queue/cleanup architecture changes introduced dead-letter
disposition and made `DeadLettered` part of the active metadata lifecycle.

### Benchmark adjustments

- `CleanupLargeTenantBenchmarks` now seeds real permanently failed files on a mounted volume instead of
  benchmarking the already-missing-file fallback path.
- The cleanup benchmark now compares the current default `MoveToDeadLetter` path with the optional
  `Delete` disposition so we can track the extra cost of preserving dead-letter artifacts.
- `MetadataRepositoryColdStartBenchmarks` now includes `DeadLettered` rows in the 20,000-file startup
  dataset and probes a dead-lettered record after load to keep the new state in the measured path.

### Latest results

Environment:
- Ran on 2026-04-09 outside the sandbox.
- BenchmarkDotNet v0.15.8, .NET 10.0.5, Windows 11 25H2.
- Intel Core Ultra 9 185H, 22 logical cores / 16 physical cores.

#### Cleanup Status Path

| Scenario | Processing | PermanentlyFailed | Mean | StdDev | Allocated |
|----------|-----------:|------------------:|-----:|-------:|----------:|
| Move to dead letter | 1200 | 800 | 848.0 ms | 21.56 ms | 19.28 MB |
| Delete permanently failed files | 1200 | 800 | 559.8 ms | 76.37 ms | 13.97 MB |

Notes:
- The current default `MoveToDeadLetter` path is about 51.5% slower than `Delete` in this synthetic run.
- The additional cost comes from moving physical files and preserving metadata in `DeadLettered` state.

#### Metadata Cold Start (includes `DeadLettered`)

| Active files | Startup batch size | Mean | StdDev | Allocated |
|-------------:|-------------------:|-----:|-------:|----------:|
| 20000 | 512 | 114.6 ms | 22.38 ms | 29.94 MB |
| 20000 | 2000 | 111.9 ms | 14.62 ms | 29.55 MB |

Notes:
- Including `DeadLettered` rows did not materially change the cold-start profile between the two tested
  batch sizes.
- `StartupLoadBatchSize=2000` was slightly faster and allocated slightly less memory in this run.

### Raw reports

- `BenchmarkDotNet.Artifacts/results/Locus.Benchmarks.CleanupLargeTenantBenchmarks-report-github.md`
- `BenchmarkDotNet.Artifacts/results/Locus.Benchmarks.MetadataRepositoryColdStartBenchmarks-report-github.md`
