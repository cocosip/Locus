# Locus Large-Scale File Storage Optimization Charter

> Status. Release v2.3.0 is limited to the tested paths recorded in Stage F. Stage 0 measurement and failure baseline is implemented. Stage 1 reliability paths are implemented for built-in paths under the single-writer boundary. Stages 2, 3, and 4 are reviewed candidates that remain experimental and disabled by default because promotion gates were not met. The 24-run load-conditioned followup tested Stage 2 and Stage 4 only and did not test Stage 3. It did not establish a stable pass for any tested path. Stage Q is implemented and passed 3 rounds at 1M directories on Windows and openEuler. Stage F passed Windows and openEuler coverage through 1M. Windows 10M sharded real zero-byte files passed with 10,000,000 files created, 10,000,000 unique names verified, all deleted, and zero remaining. A separate small replay and crash suite passed. Windows 10M flat was stopped to limit disk IO and has no result, so do not claim all cases were cleaned up. Linux 10M preflight was refused, including on openEuler. No further large runs are scheduled or needed for the default path.
>
> Scope limits and known limitations. Stage 1 assumes a single writer and guarantees eventual consistency with deferred in-flight owner processing, generations, and pending admission. It provides no multi-database atomicity or downgrade guarantees. In-place downgrade is forbidden. Stop writes, drain or reconcile pending, and restore a compatible backup or replay. Stage breakdown records index time only for private-rebuild runs. Implicit checkpoint bytes are observed within commit and are not separately timed. Write amplification uses traced file-syscall write bytes including hidden TEMP and WAL over a logical denominator, not hardware I/O. File peak sampling remains limited. Offline bulk physical runs and repeated large runs are opt-in and can cause significant disk wear from sustained file creation and deletion. Run them only with explicit intent, verified disk and inode headroom, and a cleanup plan. No figure is an SLA.

## Scope and Roles

- Codex owns design, verification, and independent review. dsh (zhc-opencode/deepseek-v4.1-flash high) implements.
- Scope is limited to metadata projection, quota, snapshot, and rebuild paths. Code must build with C# from .NET Standard 2.0 through net10 with nullable enabled.
- Codex reviews each stage before merge. Measurements do not replace correctness. This roadmap makes no time commitments.

## Sample Observations (Not Target Values)

| Source | Observation | Implication |
|---|---|---|
| Windows | Two runs with 10M cold data plus 100 hot records. Snapshot generation 92.84/197.94s, differential recovery after one delete 4.92/6.17s, empty-database rebuild 251.76/390.57s. Peak process memory is about 93MiB. Snapshot generation reaches 4.82GB, the journal is empty, and paths are synthetic. | Snapshot generation and empty-database rebuild are expensive, and the two runs differ markedly. |
| openEuler | 1M plus 100 hot records. Differential recovery after one delete 1.60s. Empty-database rebuild 35.48s. | Single-machine sample for comparison only. |
| Windows | Independent 1M distinct directories all have count=1. Tenant 1M reconciliation takes 5.03s/4.60s. | Does not cover frequent cache thrashing and is not evidence of cache churn. |

The table contains environment sample observations, not target values or SLAs. Target values are listed separately as proposed values for each stage and require review. Hardware and workloads differ, so no SLA can be set from these figures. Fix the environment first, then compare optimization results.

The core invariant is no loss and no duplicate effects (retries allowed). Keep the old state before commit. After commit, keep pending. Pending exists only until quota and cursor application complete, then the completion marker clears it. Repeated restarts must converge without stale markers. The default semantics are eventual consistency. Do not change persistence defaults or skip validation for speed.

## Reviewed Evidence

Evidence uses the offline synthetic seed of 100,000 cold plus 100 hot records (100,100 logical rows). Unless noted, results are medians [min,max] over three runs per arm. The initial four arms all used `--restart-projection` with `--projection-roundtrip`. Arm A added no further options. Arm B added `--durable-tracking --private-rebuild --projection-write-latency`. Arm R added `--snapshot-blocks raw`. Arm D added `--snapshot-blocks deflate`. The separate private-rebuild-only fresh and strace write-amplification pairs did not use `--restart-projection`. Figures are review evidence, not targets or an SLA.

Cross-target verification. The Windows Release build completed with 0 warnings and 0 errors. Windows and openEuler each passed 3090 tests across 12 test suites (4 test projects across net8.0, net9.0, net10.0) with 0 errors, 0 failed, 0 skipped, and 0 not run. openEuler ran the uploaded assemblies. On openEuler, 3 quota-scale rounds at 1M directories passed with 1,000,002 rows, the five projection crash markers passed with two fresh recovery child processes each, and 10k physical-scale flat and sharded runs passed with replay and permission/disk-full/cancellation faults.

### Stage 0

| Baseline arm A metric | Median [min,max] |
|---|---|
| Source snapshot | 2069.161 [1996.145, 2082.404] ms |
| Source restart | 185.606 [167.116, 205.476] ms |
| Source rebuild | 2236.969 [2223.950, 2514.410] ms |
| Fresh rebuild | 2565.381 [2561.404, 2581.800] ms |
| Source CPU / fresh CPU | 2835.281 [2823.302, 3103.926] / 2431.431 [2412.060, 2449.235] ms |
| Peak working set (RSS) | 109.17 [108.79, 109.37] MiB |
| Fresh TEMP bytes | 18,956,288 [18,956,288, 18,956,288] |

The same seed reproduced on every run: all four initial arms exited 0, the seed checksum matched after every run, and all four initial arms shared logical SHA-256 `F717FB1E4A7F499397E7DB666F9DE1B95340B77A7C65A80E82C6BFE5CC059936`, logical rows 100100, tenant/directory quota counts 60100, hot 100, cold 100000, and completed 20000. Index time is available only for private-rebuild arm B runs (533.196 [524.422, 535.070] ms, index validation 668.714 [658.701, 671.214] ms) and is unavailable for A. Implicit checkpoint bytes are observed within commit, not separately timed. Earlier synchronous metadata-only p95 was 0.137 [0.134, 0.141] ms for A and 0.150 [0.145, 0.161] ms for B, a +6.170% median of three per-run summary p95 values (range 5.900% to 20.210%). Windows validation confirmed snapshot, cold-file removal/restore, rebuild, fresh rebuild, and repeated queries, keeping 100000 cold rows in SQLite and 100 hot cache entries.

| Traced fresh rebuild bytes | No private rebuild | Private rebuild | Change |
|---|---:|---:|---:|
| File-syscall write bytes | 140,680,348 | 111,207,536 | -20.95% |
| Ratio vs 14,073,436 logical bytes | 9.996 | 7.902 | -20.95% |
| DB / WAL | 60,317,696 / 61,359,936 | 51,802,112 / 52,175,776 | -14.12% / -14.97% |
| SQLite TEMP | 18,976,768 | 7,203,700 | -62.04% |
| Quota / cursor / other / journal | 25,260 / 164 / 524 / 0 | 25,260 / 164 / 524 / 0 | 0 |
| TEMP per-file high-water sum | 18,956,288 (1 file) | 6,601,000 (1 file) | -65.18% |

Strace counts file-syscall write bytes including hidden TEMP and WAL. The denominator is logical encoded bytes and is not hardware I/O. The TEMP high-water is a per-file sum, not a simultaneous disk peak. Marker-point regular-file peaks exclude SQLite TEMP and `-shm`. WAL implicit-checkpoint proxy bytes were 60,313,600 (no private rebuild) and 51,798,016 (private rebuild) within commit, not separately timed.

### Stage 1

Built-in single-writer eventual consistency uses deferred in-flight owner processing, generations, and pending admission. No multi-database atomicity or downgrade guarantees are provided. Windows crash checks passed five markers (before-commit, after-commit, after-quota, after-cursor, after-ack) with two fresh recovery child processes each. Non-empty journal, hard-kill/replay, and injected-failure checks are separate small-scale evidence, not bulk runs. On openEuler, a real permission denial rerun exited 2 with an explicit UnauthorizedAccessException and left the target root absent with the root-owned 0555 parent unchanged. A real ENOSPC rerun in a private process-only 1 MiB tmpfs mount namespace exited 2 with SQLite Error 13 `database or disk is full`, created a partial 40960-byte metadata database, left the canary file unchanged, and left no residual mount in the host namespace. The existing seed checksum matched after both reruns.

### Stage 2

Separate fresh-only isolated pair did not use `--restart-projection`. The labels here are descriptive and are not the initial four-arm labels. Three alternating runs per group:

| Fresh-only metric | No private rebuild | Private rebuild |
|---|---|---|
| Elapsed | 3246.203 [3144.112, 3264.228] ms | 3591.880 [3567.212, 3697.336] ms |
| CPU | 3595.472 [3520.402, 3619.797] ms | 4012.385 [3971.946, 4123.649] ms |
| Validation | 929.651 [907.836, 929.807] ms | 925.710 [917.864, 951.662] ms |
| Index / index validation | unavailable | 533.196 [524.422, 535.070] / 668.714 [658.701, 671.214] ms |
| Peak working set | 113.40 [112.69, 113.41] MiB | 142.04 [139.47, 142.71] MiB |

The private-rebuild arm requests a 32 MiB private index cache hint versus the 4 MiB default. The paired strace write-bytes ratio changed by -20.95%, but the fresh-only median rebuild is 10.65% slower. Promotion declined. The default is retained. No shadow database was added. This path remains experimental and disabled by default under the single-writer boundary.

### Stage 3

| Metric | A | R (raw) | D (deflate) |
|---|---|---|---|
| Source snapshot | 2069.161 [1996.145, 2082.404] ms | 2901.660 [2892.084, 2911.460] ms | 2795.073 [2773.988, 2812.406] ms |
| Source restart | 185.606 [167.116, 205.476] ms | 181.112 [180.199, 191.623] ms | 179.393 [176.235, 187.194] ms |
| Source rebuild | 2236.969 [2223.950, 2514.410] ms | 2253.379 [2199.663, 2345.729] ms | 2254.629 [2221.491, 2257.768] ms |
| Fresh rebuild | 2565.381 [2561.404, 2581.800] ms | 2647.880 [2624.217, 2723.690] ms | 2700.805 [2566.415, 2717.494] ms |
| Source CPU / fresh CPU | 2835.281 [2823.302, 3103.926] / 2431.431 [2412.060, 2449.235] ms | 2822.714 [2787.417, 2921.696] / 2491.491 [2454.073, 2560.636] ms | 2841.783 [2815.669, 2855.985] / 2530.116 [2434.782, 2553.976] ms |
| Peak working set | 109.17 MiB | 114.70 MiB | 116.27 MiB |
| v2 sidecar bytes | none | 48,360,026 | 1,357,033 |

Shadow overhead raises snapshot latency by +40.23% for R and +35.08% for D versus A. D's sidecar is 97.19% smaller than R's. The shadow path is canonical JSON only, validates the sidecar only on creation, suppresses journal compaction, and has no v2 authoritative recovery or rollback chain. Promotion declined. The default JSON format is retained. This path remains experimental and disabled by default under the single-writer boundary.

### Stage 4

| Metric | A | B | Delta |
|---|---:|---:|---:|
| Source snapshot | 2069.161 ms | 2918.551 ms | +41.05% |
| Source restart | 185.606 ms | 169.265 ms | -8.80% |
| Source rebuild | 2236.969 ms | 1594.381 ms | -28.73% |
| Source CPU | 2835.281 ms | 1854.355 ms | -34.60% |
| Synchronous metadata-only p95 | 0.137 ms | 0.150 ms | +6.170% median of 3 run summaries [5.900, 20.210] |

Stage 4 measured one changed key with durable tracking enabled. The durable watch supports up to 4096 keys or about 8 MiB of text before invalidation and fallback to the full validated rebuild. Accepting the baseline performs the whole database witness scan, with no shortcut. Restart, rebuild, and source CPU benefits exist, but the paired p95 regression exceeds the 5% gate. Not enabled. This path remains experimental and disabled by default under the single-writer boundary. B also ran write-latency probes and private rebuild, so overall process wall time is not compared with A here.

### LOAD-CONDITIONED RETEST

Protocol. The retest reused the synthetic seed with 100,100 logical rows (100,000 cold and 100 hot). All runs used `--reuse-seeded --projection-roundtrip` and a non-root user. Descriptive names replace the initial A/B/R/D labels. Roundtrip baseline had no maintenance flag. Private rebuild used `--private-rebuild`. Restart baseline used `--restart-projection`. Restart durable used `--restart-projection --durable-tracking --projection-write-latency`. Four warm-ups were excluded. Six balanced blocks ran sequentially on one worker in orders roundtrip-private-restart-durable, durable-restart-private-roundtrip, private-roundtrip-durable-restart, restart-durable-roundtrip-private, then the first two orders repeated (24 measured runs). Stage 3 was not tested in this followup.

Load gate. Before each run, a 2-second idle sample required CPU busy <=20% and disk busy <=30%, waiting up to 30 seconds otherwise. Two runs used one 2-second wait for disk busy. Initial pre-run samples were CPU 10.96-19.41% and disk 7.19-39.12%. Final pre-run samples were CPU 10.57-19.41% and disk 7.19-24.23%. During measured runs, CPU busy was 39.76-45.03%, iowait 3.12-5.41%, steal 0.00%, disk busy 15.12-23.34%, and estimated background CPU 12.40-17.01%. No run was flagged for interference (0/24). The host was not dedicated or exclusive, and these results do not attribute differences to a single factor.

Integrity. All 28 runs (4 warm-ups and 24 measured) exited 0 with both PASS lines. All runs shared logical hash `F717FB1E4A7F499397E7DB666F9DE1B95340B77A7C65A80E82C6BFE5CC059936` and logical rows 100100. The seed checksum matched before and after every run and at the final check. SourceObservedStageRows was 1 for roundtrip baseline, private rebuild, and restart durable, and 100100 for restart baseline. Durable tracking was enabled in 6/6 restart durable runs and disabled in 6/6 restart baseline runs. Minimum free disk during measured runs was about 2.81 GiB and no ENOSPC occurred.

| Measurement | First arm median [min,max] | Second arm median [min,max] | Median paired change |
|---|---:|---:|---:|
| Fresh rebuild | Private rebuild 3721.18 [3593.86, 3893.08] ms | Roundtrip baseline 3344.92 [3181.52, 3404.55] ms | +12.11% (blocks +8.57% to +14.98%) |
| Restart source rebuild | Restart durable 1601.93 [1568.33, 1664.10] ms | Restart baseline 2306.50 [2283.96, 2383.16] ms | -30.54% (blocks -34.19% to -28.12%) |
| Source restart | Restart durable 165.63 [140.74, 194.46] ms | Restart baseline 174.02 [136.10, 190.41] ms | -10.15% (blocks -16.25% to +33.73%) |

Full-run process wall time is not compared between restart durable and restart baseline because restart durable also runs write-latency probes.

Write-latency statistic. Each of the six restart durable runs contained three synchronous metadata-only probe pairs, 18 nested pairs total. Median paired p95 change was +2.55%, 6/18 pairs exceeded +5%, and paired changes ranged -23.35% to +20.53%. Raw p95 was 0.131-0.171 ms (median 0.154) for the in-memory TEMP baseline and 0.121-0.184 ms (median 0.162) for the durable-only baseline. This is a different statistic from the earlier +6.17% median of three per-run summary p95 values (range 5.90% to 20.21%). The two numbers must not be compared as the same measure.

Outcome. The retest did not establish a stable pass and no disabled path is promoted. Stage 3 was not tested in this followup. Stages 2, 3, and 4 remain experimental and disabled by default with no promotion gate met. These paths assume the single-writer boundary.

### Stage Q

Public reader and bounded caches. Windows 1M-directory quota-scale passed 3 rounds with 1,000,002 rows, bounded cache counts (manager states 4096, repository cache 3385-3971, repository atomic 1), elapsed 10.23 / 10.20 / 9.80 s, and no drift. openEuler passed 3 rounds with 1,000,002 rows, manager states 4096, repository cache 3844 / 3385 / 3818, repository atomic 1, elapsed 8.30 / 8.14 / 8.08 s, and no drift.

### Stage F

Windows and openEuler passed the 10k, 100k, and 1M matrix in both flat and sharded layouts. On Windows, 10M sharded real zero-byte files passed with 10,000,000 files created, 10,000,000 unique names verified, all deleted, and zero remaining. A separate small replay and crash suite passed. Windows 10M flat was stopped to limit disk IO and has no result, so do not claim all cases were cleaned up. Linux 10M preflight was refused, including on openEuler. No further large runs are scheduled or needed for the default path. Windows bulk results are correctness evidence only, not clean performance evidence. Failure checks remain separate small-scale evidence and do not substitute for bulk scale results. Offline bulk physical runs and repeated large runs are opt-in and can cause significant disk wear. Run them only with explicit intent and verified disk, inode, and cleanup headroom.

## Stages and Dependencies

| Stage | Topic | Dependencies |
|---|---|---|
| 0 | Measurement and failure baseline | Starting point |
| 1 | Reliability and recovery | Stage 0 |
| 2 | Low-risk full rebuild | Stage 1 |
| 3 | Snapshot format decision | Stage 2 |
| 4 | Restart incremental | Stage 3 |
| Q | Pagination and cache bounds | Stage 1, in parallel with Stages 2 through 4 |
| F | File-system scale validation | Parallel preparation after Stage 0, final gate after all stages complete |

### Stage 0 Measurement and Failure Baseline

**Deliverables**

1. Extend `metadata-cold-start-memory --projection-roundtrip` to split and record parse, stage, diff, publish, index, checkpoint, quota, and validation phases.
2. Run at least 3 independent paired runs on identical hardware, the same code version, and the same data set. Baseline and candidate use the same data set in each pair. Report median and range, and also record CPU, peak memory, and write-path p95.
3. Add full logical validation covering ordered keys and fields after streaming normalization, counts by tenant and dir, cursor lag, and replay on empty and non-empty databases.
4. Define write amplification as the sum of all file-level write bytes (including TEMP, WAL, and checkpoint) divided by recovered uncompressed logical bytes, distinct from simultaneous peak disk usage. Also record peak disk usage for db, TEMP, WAL, and snapshot.
5. Add fault injection points covering before commit, after metadata write, after quota write, after cursor write, and before acknowledgment. Stop real child processes, perform two restarts, and verify recovery convergence, no residual pending, and no duplicate effects (retries allowed).
6. The first batch of changes only adds measurement and reference validation, with no behavior changes.
7. Preserve the reproduction command for the 100k synthetic path without passing `--root`.

```powershell
dotnet run -c Release --project tests/Locus.Benchmarks -- metadata-cold-start-memory --cold 100000 --hot 100 --projection-roundtrip
```

**Acceptance Gates** The same environment reproduces the runs. Baseline and candidate are measured in pairs on the same data set. The failure matrix shows no loss and no duplicate effects (retries allowed). Before commit, restore the old state. After commit, pending remains only until quota and cursor application complete and is cleared by the completion marker. Repeated restarts converge without residual pending. Stage 0 records reproducible failures. Any required fix must be completed and verified in Stage 1 before any performance path is enabled. The default temporary path can generate and clean up. Target numbers are proposed values. Results are baseline evidence only and do not establish an SLA.

**Failure and Rollback** Fix measurement scripts and reference validation only. If product behavior changes are introduced, revert that change and do not merge.

### Stage 1 Reliability and Recovery

**Deliverables**

1. Preserve existing completion marker and pending semantics. Harden `projection_pending` with idempotent completion markers and a monotonic generation. Reject stale cursors and prevent duplicate completion and stale cursor advancement. Keep pending only until both quota and cursor are applied, then clear it by completion marker. Repeated restarts must converge, leave no stale markers, and not reapply effects (retries allowed).
2. Startup recovery must complete before externally visible quota enforcement and compaction. Gate unresolved pending per tenant without blocking unrelated tenants.
3. Quota reservations belong to their owner. Only the owner can create, release, or confirm them, and other paths must not complete them on the owner's behalf. Transient reservations are valid only for the same owner.
4. Keep eventual consistency as the default. If the business requires strict atomicity, make a separate decision to put authoritative metadata, quota, and cursor in the same SQLite transaction covering all write paths. JSON cursors and `quotas.db` are derived data only and must include migration and reconciliation as well as a downgrade gate. Do not claim that multi-database ATTACH transactions under WAL are atomic.
5. Do not change persistence defaults for speed. When JournalMode=OFF, the quota database uses SQLite DELETE journal mode to ensure transaction rollback. Other connections must not infer power-loss safety from this.

**Acceptance Gates** Idempotency, concurrent write, fault restart, stale cursor, and owner isolation tests pass. There is no loss and no duplicate effects (retries allowed). Keep the old state before commit. After commit, pending remains only until quota and cursor application complete and is cleared by the completion marker. Repeated restarts converge without residual pending. Gate unresolved pending per tenant without blocking unrelated tenants. Do not promise that the current on-disk format will never change, and keep old snapshots readable. Format changes require an explicit decision and retained migration and read-back. Reproducible failures recorded in Stage 0 must be fixed and verified in Stage 1 before any performance path is enabled.

**Failure and Rollback** When rolling back, stop writers first, then drain or reconcile pending. Do not downgrade to an older version until pending is empty or reconciliation is complete. If old writers are still running, do not switch back to an older version.

### Stage 2 Low-Risk Full Rebuild

**Deliverables**

1. Profile the empty-target rebuild path first. `_insertAll` already skips diff, but still goes through TEMP and main database inserts. Confirm where time and writes are concentrated.
2. Reuse the existing `FileUpsertCommand` without adding a new write command. Focus on type conversion, serialization, and parameter binding while keeping other semantics unchanged.
3. Trial deferred creation of non-unique secondary indexes only in a private new database, then run full validation including indexes after completion.
4. Evaluate shadow publishing only when a clear bottleneck is measured. Put the shadow database in a private path on the same file system. Complete a WAL checkpoint including sidecar files, drain writes, and close old file handles. Complete full validation before switching. Switch old and new generations through a crash-safe manifest with pending handoff, and retain the old generation until validation passes. If the new database receives newer writes, do not blindly switch back to the old database. Rollback requires replay. If validation fails before newer writes exist, switch back to the current staging and clean up incomplete new files.

**Acceptance Gates** Relative to the Stage 0 baseline, the median empty-database rebuild time must decrease by at least 25%, write amplification must decrease by at least 20%, TEMP peak must not get worse, and write-path p95 regression must not exceed 5%. All of these are proposed targets and require review. Validation must not take shortcuts, and indexes must also be validated. If a threshold is not met, stop at the verified options and do not force progress.

**Failure and Rollback** Revert regular optimizations individually. Shadow publishing retains the old generation. If validation fails, switch back to the current staging and clean up incomplete new files. If the new database already has newer writes, do not blindly switch back to the old database. Rollback requires replay. Do not trade away validation or persistence guarantees for numbers.

### Stage 3 Snapshot Format Decision

**Deliverables**

1. Provide snapshot v2 as an explicit option with dual reads for old and new formats and keep old JSON readable. Compare results in the shadow path at the same time.
2. The prototype uses a chunked manifest containing schema, tenant, generation, cursor, counts, lengths, and a hash per chunk.
3. Parsing and decompression must be bounded, and publish the manifest last as an atomic step. Reject corruption. Both compression and rollback must retain the baseline plus journal safety baseline.
4. Journal compaction must retain older usable snapshots and the full replay suffix within the rollback window. Fall back to an older snapshot only when the range is complete. Otherwise use a full fallback.
5. Compare plain text chunks with compressed chunks. Enable compression only when end-to-end benefit is clear. The default format remains unchanged before enablement, with no silent migration.
6. Strict integrity mode still keeps whole-file hashes. A manifest alone cannot eliminate a full scan and must not claim that read cost will necessarily decrease.

**Acceptance Gates** Old snapshots remain readable, including old JSON. Shadow comparison matches. Truncation, corruption, out-of-bounds, and atomic publish interruption tests pass. v2 can be explicitly enabled only after end-to-end time, memory, disk, and write amplification are reviewed and accepted. Disabled by default.

**Failure and Rollback** On failure, stay on or switch back to the old JSON path. Retain baseline and journal, clean up incomplete manifests, and do not read partially published files.

### Stage 4 Restart Incremental

**Deliverables**

1. Add persistent change-key tracking. Each writer records the original image (pre-change content for UPDATE/DELETE) or an absent tombstone (for newly inserted keys) in the same metadata transaction so restarts can splice increments by cursor.
2. Design limits and invalidation paths. On external writes that bypass tracking, gaps, generation changes, overflow, or changes not covered by validation, invalidate the increment and fall back to the full path.
3. Current triggers hold 4096 keys and 8MiB per connection and are visible only within that connection. Persistent increments cannot build on this boundary and must define visibility across connections and restarts.
4. Distinguish database diff comparison from full snapshot validation. Do not mix their conclusions.
5. If partial validation is proposed, first define a trusted and immutable storage design decision. The default mode still rejects files with the same size and timestamp but corrupted content.
6. Add tests for restart benefit and write overhead and use the Stage 0 baseline to judge whether enablement is worthwhile.

**Acceptance Gates** Increment splicing must not miss keys or produce duplicate effects (retries allowed) under restarts, gaps, overflow, and external writes. Corrupted files are still rejected. An example proposed gate is that median single-change restart is faster than the full fallback path and write p95 is no worse than +5%. Any change not covered by validation falls back to the full path. Report write overhead and reload benefit as a pair and review them. Keep increments disabled if gates are not met.

**Failure and Rollback** Disable the increment path and fall back to full snapshot or full rebuild. Tracking data may be retained or cleaned, but a partial increment must not participate in validation.

### Stage Q Pagination and Cache Bounds

Stage Q starts after Stage 1 and runs in parallel with Stages 2 through 4.

**Deliverables**

1. Provide a stable keyset cursor for the quota directory row pagination API, support cancellation, and return consistent results from the same snapshot view. Preserve the explicit materialization semantics of `GetAllAsync` and do not silently change it to streaming.
2. Bound the caches for clean `DirectoryQuotaManager._states` entries and repository state.
3. Do not evict dirty data, reserved entries, pinned entries, or waiters. Prevent duplicate state for the same key and apply backpressure under pressure.
4. With 1M distinct directories plus hot keys, run 3 rounds of concurrent flush and rebuild to verify bounds and no drift.

**Acceptance Gates** Cursors are stable, cancellation is timely, results are consistent, and caches are bounded. After 3 rounds, counts show no drift, with no duplicate state or lost writes. `GetAllAsync` behavior is unchanged.

**Failure and Rollback** Fall back to the bounded direct-read path or disable the added cache layer, preserving the old full materialization behavior. Do not trade evicting dirty state for memory numbers.

### Stage F File-System Scale Validation

Stage F prepares in parallel after Stage 0 and serves as the final gate after all stages complete.

**Deliverables**

1. Prepare physical-file scale tests covering 10k, 100k, 1M, and 10M. Run 10M only with explicit opt-in intent, when capacity and inode headroom are sufficient, directories are isolated, sentinel files exist, and a cleanup plan is ready. Offline bulk physical runs and repeated large runs can cause significant disk wear. No further large runs are scheduled or needed for the default path.
2. Cover flat and sharded layouts, scanning, deletion, failure handling, non-empty journal, mid-run interruption, insufficient permissions, and disk exhaustion isolation tests.
3. Run the matrix on Windows and openEuler. On Linux, do not claim 10M results when space is insufficient.

**Acceptance Gates** All included scale tests clean up repeatably. Journal and metadata are consistent after failures. Permission and space errors are isolated and do not corrupt existing data. Codex reviews design and independent review findings before each merge, verifies builds and net8, net9, and net10 tests, and retains evidence. Release v2.3.0 publishes only tested paths. Excluded paths are Windows 10M flat with no result and Linux 10M refused at preflight, so do not claim all cases were cleaned up. Stages 2, 3, and 4 remain experimental and disabled by default with promotion gates not met under the single-writer boundary.

**Failure and Rollback** Do not run the 10M case when resources are insufficient or the environment is not isolated. Record only the capacity limitation. Revert the corresponding implementation on test failure without deleting retained evidence or relaxing assertions.

## Main File Map

Except for repository-root paths starting with `tests/`, all paths in the table are relative to `src/Locus.Storage`.

| Stage | Main Files |
|---|---|
| 0 | `tests/Locus.Benchmarks/MetadataColdStartMemoryCommand.cs`, `tests/Locus.Benchmarks/MetadataColdStartMemoryCommand.ProjectionRoundtrip.cs`, `tests/Locus.Benchmarks/MetadataColdStartMemoryCommand.ProjectionMetrics.cs`, `tests/Locus.Benchmarks/MetadataColdStartMemoryCommand.WriteLatency.cs`, `tests/Locus.Benchmarks/ProjectionCrashCheckCommand.cs`, and `tests/Locus.Benchmarks/analyze-projection-io.py` |
| 1 | `Data/MetadataRepository.ProjectionCompletion.cs`, `Data/MetadataRepository.ProjectionGeneration.cs`, `QueueEventProjectionService.Completion.cs`, `QueueEventProjectionService.Admission.cs`, `QueueProjectionMetadataState.cs`, `Data/DirectoryQuotaRepository.ProjectionCounts.cs`, `StoragePool.cs`, `TenantQuotaManager.cs`, recovery and write-store implementations. Tests `tests/Locus.Storage.Tests/QueueEventProjectionServiceTests.cs`, `StoragePoolQuotaReservationTests.cs`, `TenantQuotaManagerTests.cs`, and `tests/Locus.IntegrationTests/ProjectionAdmissionTests.cs` |
| 2 | `Data/MetadataRepository.ProjectionRebuild.cs`, `Data/MetadataRepository.PrivateRebuild.cs`, `Data/MetadataRepository.ProjectionSparse.cs`, `Data/MetadataRepository.cs`. Tests `tests/Locus.Storage.Tests/MetadataRepositoryBatchCommandReuseTests.cs` and `PrivateRebuildTests.cs` |
| 3 | `ProjectionSnapshotReader.cs`, `ProjectionSnapshotBlocks.cs`, `IProjectionSnapshotSource.cs`, `Data/MetadataRepository.ProjectionSnapshot.cs`, `QueueEventProjectionService.Blocks.cs`, `QueueEventProjectionService.SnapshotDigest.cs`. Tests `tests/Locus.Storage.Tests/ProjectionSnapshotBlocksTests.cs` and `ProjectionShadowTests.cs` |
| 4 | `Data/MetadataRepository.ProjectionBaseline.cs`, `Data/MetadataRepository.DurableBaseline.cs`, `Data/MetadataRepository.ProjectionSparse.cs`, `QueueEventProjectionService.cs`, `FileQueueEventJournal.cs`, `QueueEventJournalOptions.cs`. Test `tests/Locus.Storage.Tests/DurableBaselineTests.cs` |
| Q | `DirectoryQuotaManager.cs`, `Data/DirectoryQuotaRepository.cs`, `Data/DirectoryQuotaRepository.Paging.cs`, `Data/DirectoryQuotaRepository.Bounds.cs`, `Data/DirectoryQuotaRepository.ProjectionCounts.cs`, `DirectoryQuotaRepositoryProjectionStore.cs`, `IQuotaProjectionMaintenanceStore.cs` (excluding metadata pagination). Tests `tests/Locus.Storage.Tests/QuotaPagingTests.cs`, `QuotaRepositoryBoundsTests.cs`, `DirectoryQuotaCacheBoundTests.cs`. Benchmark `tests/Locus.Benchmarks/QuotaScaleCommand.cs` |
| F | Offline stress cases in `tests/Locus.Benchmarks/PhysicalScaleCommand.cs`. `tests/Locus.Storage.Tests` and `tests/Locus.FileSystem.Tests` keep small regression cases only. |
