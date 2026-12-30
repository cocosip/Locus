# Upgrading from v2.2.3 to v2.3.0

This checklist covers upgrading an existing Locus v2.2.3 deployment to v2.3.0. No new or changed JSON configuration is required. The main upgrade risk is legacy projection snapshot completeness. See [appsettings-sample-reference.md](appsettings-sample-reference.md) for configuration keys and defaults.

## Critical legacy snapshot limitation

In v2.2.3, `QueueEventProjectionService` captures snapshots through `IProjectionSnapshotSource.CaptureProjectedFilesSnapshot`, and the built-in `MetadataRepositoryQueueProjectionStore` delegates to `MetadataRepository.SnapshotTenantMetadataRaw`. That method returns only `GetCache(tenantId).Values`, which covers hot entries such as Pending, Processing, and Failed. Cold rows persisted only in `metadata.db` can be missing even when `projection.snapshot.json` is structurally valid and passes JSON validation.

v2.2.3 also enables journal compaction by default. An old compacted journal combined with an old hot-only snapshot cannot guarantee recovery of cold rows. Treat an old snapshot as incomplete and keep it until a verified v2.3.0 snapshot exists. Do not delete or rebuild from the old snapshot.

## Pre-upgrade checklist

- [ ] Preflight: call `AddLocus` once per `IServiceCollection` across all modules. Both v2.2.3 and v2.3.0 throw on duplicate registrations.
- [ ] Plan for a controlled interruption during the single-writer switch; do not assume zero downtime. Preserve service by buffering or retrying at upstream systems while the single-writer service switches. Quiesce inputs and drain in-flight operations, ensure graceful shutdown especially Async ACK, and check backlog before stopping. A healthy upgrade requires no historical data deletion or routine rebuild. Keep tenant IDs, paths, volume IDs, mount points, and sharding unchanged.
- [ ] Stop accepting new work, let traffic drain, and stop every v2.2.3 writer before upgrading. Never run v2.2.3 and v2.3.0 writers together, and never point two versions at the same storage.
- [ ] Verify the deployment state is healthy and consistent at the stop point. Record and keep this recovery set together: each tenant's `metadata.db` and metadata directory, matching quota databases, the queue directory with journal segments and `queue.state.json`, cursor files, projection snapshots, volume file data, and the backups used for restore.
- [ ] Confirm `metadata.db` is healthy and readable, then keep an untouched read-only copy of the verified v2.2.3 state until verification completes. If any required data is missing, unhealthy, or inconsistent, restore a compatible verified backup before replacing the current state. Do not assume the old snapshot or compacted journal can regenerate missing rows.
- [ ] Make the metadata directory writable before starting v2.3.0. The built-in metadata store may add SQLite indexes or schema objects on first use, and a read-only `metadata.db` fails that initialization.
- [ ] Audit stored watcher configurations and effective `FileWatchers[].FilePatterns` before enabling watchers, especially watchers with `PostImportAction=Delete` or `PostImportAction=Move`. In v2.2.3, configuration binding could prepend an unintended wildcard `*` to configured filters. The v2.3.0 default list is empty and still matches all files when omitted or empty. Explicit image patterns restrict scanning unless `*` is supplied. An intentional explicit `*` still matches everything. This binding fix requires no schema changes.
- [ ] Start v2.3.0 as the single writer for each tenant. The generation and pending-completion protocol assumes one active writer per tenant, and its per-tenant gates exist only in-process.

## Post-upgrade verification

Use the built-in public `IQueueProjectionMaintenanceService` methods and inspect the returned `QueueProjectionTenantState` values.

- [ ] For each tenant, call `GetTenantStateAsync` and confirm baseline health before relying on the projection. Check `CursorOffset`, `JournalSizeBytes`, `LagBytes`, `GapDetected`, `JournalCorruptTailDetected`, `HasSnapshot`, `SnapshotCreatedAtUtc`, `SnapshotCursorOffset`, and `SnapshotFileCount`.
- [ ] Call `ReplayTenantAsync` for each tenant to project any remaining journal backlog through the v2.3.0 path. Repeat replay only while it keeps making progress, until `LagBytes` is zero. `GapDetected` and `JournalCorruptTailDetected` can be historical sticky signals, so do not require them to clear by repeating replay: investigate any raised flag using the reported timestamps and offsets, validate integrity, and stop if an unresolved gap or corruption remains or replay makes no progress.
- [ ] Quiesce ingestion and projection workers for the tenant, then call `SnapshotTenantAsync` only when the v2.3.0 tenant state is healthy. The new snapshot captures both hot and cold metadata.
- [ ] Compare projected metadata rows across hot cache and cold persisted rows with the verified v2.2.3 baseline, and validate the refreshed snapshot count and cursor position. For each tenant and directory, compare the stored quota count with the number of metadata rows excluding DeadLettered and DeleteSucceeded. Raw row totals can give misleading results. Validate the new snapshot and any controlled rebuild result before relying on it or removing old backups.

Do not use `RebuildTenantAsync` as a routine upgrade or snapshot-refresh step, and do not use it to replace the legacy hot-only snapshot with a compacted journal. The v2.3.0 snapshot and rebuild guard does not replace the verified `metadata.db` and matching recovery set.

## Generation, cursor, and recovery behavior

v2.3.0 stores durable generation metadata in the tenant `metadata.db` and records the generation in the built-in cursor file.

- Missing durable generation metadata and a missing cursor generation both map to legacy generation `0`. This covers clean legacy state where neither side has generation information.
- A malformed, empty, unreadable, or otherwise invalid durable generation row fails closed. An explicit `RebuildTenantAsync` cannot repair unreadable or damaged generation metadata. Restore or repair `metadata.db` first.
- Generation mismatch, a cursor missing while durable generation exists, a cursor behind the durable cursor floor, or invalid cursor JSON fails closed with `InvalidDataException`. Invalid cursor state leaves quota deltas unapplied and does not overwrite the cursor.
- An explicit repair through `RebuildTenantAsync` applies only to stale cursor or invalid derived state on a healthy v2.3.0 state with a trusted complete snapshot and matching journal. Controlled writers, explicit rebuild, and revalidation can recover that narrow case. If the trusted snapshot or journal is missing, restore the compatible verified backup.

## Rollback and mixed-version rules

The generation and pending-completion protocol is eventually consistent across separate resources. The metadata transaction updates projected rows, generation, and the pending row together. Quota counts, the cursor file, the pending acknowledgment, and reservations update separately. After a crash or partial post-commit failure, expect cooperative repair on startup or during the next projection or maintenance operation. Never assume cross-resource atomicity.

Do not mix v2.2.3 and v2.3.0 processes, and do not downgrade in place after v2.3.0 writes a new generation. Older writers do not preserve generation metadata and can invalidate the new state.

To roll back, preserve writes made since the backup. Quiesce all writers, then reconcile pending completions and derived state with the running v2.3.0 process before stopping it when possible. Stop all writers, prepare a compatible v2.2.3 restoration, and restore all v2.2.3 resources as a set. Include each tenant's `metadata.db` and metadata directory, quota databases, the queue directory with journal segments and `queue.state.json`, cursor files, projection snapshots, and volume file data. Replay or import the preserved post-backup writes after the restored set is consistent.

## Options and operational notes

- `QueueEventJournal.MaxConcurrentTenantProjections` defaults to `1`, which preserves sequential tenant projection. Values greater than `1` enable bounded cross-tenant concurrency while each tenant remains serialized by its own projection lock. `MaxTenantsPerCycle` and `MaxProjectionTimePerCycle` still bound each cycle, and non-positive values are rejected.
- For quota repository connections and metadata projection rebuild staging, SQLite maps a configured `JournalMode=OFF` to `DELETE` journal mode to preserve transaction rollback behavior. Only `OFF` maps to `DELETE`. Other journal modes pass through unchanged, and the caller's `SqliteOptions` object is not mutated. `SynchronousMode=OFF` and memory journal modes still weaken crash durability where used.
- For large quota tenants, use `DirectoryQuotaRepository.OpenPageReaderAsync` to read entries in pages. `GetAllAsync` loads the full set. The paged reader accepts page sizes from 1 to 1000, observes a stable point-in-time snapshot, and must be disposed promptly because an open reader can retain WAL frames and delay checkpoint truncation.
- Built-in quota caches and manager state are bounded. Repository per-tenant caches trim from high watermark 4096 toward low watermark 3072. `DirectoryQuotaManager` caps normal in-memory states at 4096 per tenant and applies temporary capacity backpressure when eviction or flushing cannot free space. Allow for this backpressure during large tenant operations.
