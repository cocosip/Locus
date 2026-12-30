# Locus Storage Full Lifecycle Overview

## Document Purpose

This document describes the complete file lifecycle in Locus 2.3.0 after the durable queue refactor.

It covers the following:

- How files enter the system and are written to storage
- How files are read directly or consumed by scheduled processing
- How files flow after successful processing, failure, or timeout
- When files enter the deletion stage, and how deletion completes
- What `queue.log`, SQLite, the in-memory cache, and physical files are each responsible for
- How the system recovers when SQLite is corrupted, a projection is lost, or the process is abnormally interrupted

## Core State Layers

Locus today can be understood as four layers of state working together:

1. Physical file layer
   - The real file content is stored on the mounted storage volumes.
   - This is the ultimate carrier of the file's byte content.

2. Durable queue journal layer
   - Each tenant has its own `queue.log`.
   - It records queue state transition events in append-only fashion.
   - This is the durable source of truth for the queue state machine.

3. SQLite projection layer
   - `metadata.db`: stores the current projected file state
   - `quotas.db`: stores the projected quota state for tenants and logical directories
   - These are locally queryable, recoverable projections; they are no longer the sole source of truth.

4. In-process memory layer
   - Hot-path reads and writes, scheduling, and quota decisions rely first on in-memory caches and indexes.
   - SQLite mainly carries the responsibility of persisting projections and restoring state on restart.

## Metadata Residency Model

Locus keeps only scheduler-critical metadata states resident in process memory:

- `Pending`
- `Processing`
- retryable `Failed`

Cold states remain in each tenant's SQLite `metadata.db` and are read in bounded pages by cleanup and management workflows:

- `Completed`
- `DeleteRequested`
- `DeleteSucceeded`
- `PermanentlyFailed`
- `DeadLettered`

This keeps memory proportional to the active processing working set instead of the full historical metadata table. Cleanup paths use SQLite indexes and batch sizes to trade a small amount of background database work for a bounded process memory footprint.

`Pending` and `Processing` scheduling still uses in-memory queues and indexes. Completed-file cleanup, permanently-failed cleanup, physical-path existence checks for cold rows, and broad management listings use SQLite-backed queries.

Each tenant loads its hot states (`Processing`, `Failed`, and `Pending`) only on first successful initialization, in `StartupLoadBatchSize` batches. `Pending` rows rebuild the ready queue in `CreatedAt`, then `FileKey` FIFO order across batches, while future `AvailableForProcessingAt` values go to the delayed queue. Cold rows stay in SQLite. Hydration and row materialization keep `metadata_json` as raw JSON and deserialize it only when `Metadata` is accessed; clones share the immutable raw JSON until materialized.

### Connection Reopen, Persistence Retry, and Recovery Boundaries

Each tenant loads its hot state only on the first successful initialization. A connection reopen caused by VACUUM or transaction recovery does not reload old SQLite rows, nor does it push a newer `Processing` state back to `Pending`. On the first load, or on a retry after a failed load, in-memory updates that have already happened take precedence; old rows that were not admitted are no longer added to the scheduling index.

Background persistence and direct projection writes share a per-file operation order. After a newer operation commits, older upserts/deletes that are reordered across batches are skipped, which prevents state regression or the resurrection of deleted records. Outstanding operation tracking is released once those operations are fully handled, while bounded recent committed watermarks are retained beyond that so a late or replayed older operation still cannot overwrite a newer committed state. A failed or cancelled projection batch releases its tracking and rolls back the in-memory state still held by that batch.

Write-behind admission has a global primary queue bounded by `MaxQueueSize` plus a secondary per-tenant coalesced map of latest state per file key. In addition to that separate global primary limit, all tenants' secondary coalesced maps share one global admission limit of `MaxQueueSize`; retries requeued into the secondary map can exceed that secondary admission limit. Once the primary queue depth reaches `SoftMergeThresholdPercent`, repeated writes for a key that already has a coalesced entry merge into that latest state. New-key callers can wait for admission before the in-memory cache is mutated. Failed SQLite batches are requeued through the coalesced map and retained for retry rather than dropped. Caller cancellation is honored before mutation; once the cache has changed, the resulting persistence operation is enqueued independently of the caller's cancellation token.

A targeted drain waits for the named tenant's in-flight commit and flushes only that tenant's pending writes. Snapshot capture, offset and keyset paging, import-operation lookup, and SQLite lookups for unresolved orphan paths throw `InvalidOperationException` if the required drain fails. Cold-state writes still request an immediate drain and leave failed batches queued for retry. Each SQLite batch reuses its upsert and delete commands within one transaction.

When the same projection batch reads, updates, or deletes a file again, it checks whether that file already has a newer concurrent operation; a batch's staged value cannot overwrite a newer lease. Rollback is decided by whether the batch's last operation still holds that file's state, and an old cold record in SQLite does not prevent hot state from being restored. Once a batch admits a concurrent state, the rollback baseline is updated accordingly. Checkpoint, statistics, or logging failures that occur after the SQL commit affect diagnostics only; they do not reorder committed operations or roll back memory.

With the built-in `MetadataRepository` projection store, the orphan scan does not build a per-run path snapshot; it resolves candidate paths in batches through the repository's indexed physical-path lookup, checking the hot cache/path index first, then, after a targeted tenant drain, SQLite `idx_files_tenant_physical_path` across all statuses, and finally re-checking hot state and outstanding operations. Custom `IQueueProjectionStore` implementations fall back to a streamed page scan to build the known physical path set, using keyset paging where supported and offset paging otherwise. The scan still queries the current metadata for the file key/path before recovery. When a record for the same path already exists, its state, lease, and quota are preserved; records that are genuinely missing are conditionally created through the optional `IQueueProjectionRecoveryStore.TryAddRecoveredFileAsync`, which checks the hot cache, outstanding operations, and SQLite at the same time. The default projection store provides this capability. A custom `IQueueProjectionStore` does not need to add any required member, but if it does not implement atomic creation, orphan recovery is deferred and a log entry is written. If creation does not succeed, the quota compensation already completed in this round is rolled back; a failed compensation rollback is logged as a separate error and requires a later quota reconciliation.

An `IOException` in the source-file fingerprint check (other than the file already being missing) or a permission exception means the check temporarily cannot be performed; this enters the existing cleanup failure and backoff flow and preserves the job and its `ImportOperationId`. The quarantine check performed after the retry limit is reached follows the same rule: when verification is temporarily impossible, `MovePending` is preserved. An old job ends only when the source is confirmed missing or the fingerprint does not match; cancellation does not count as an ordinary failure. The existing `Keep`/`Failed` retention periods, database schema, and journal format are unchanged.

## Formal Architecture Diagram

```mermaid
flowchart LR
    Client["Caller / Worker"] --> Pool["StoragePool / IStoragePool"]
    Pool --> Tenant["Tenant validation"]
    Pool --> Projection["Projection lookup"]
    Projection --> Cache["In-process active-data cache"]
    Cache -. "Warm-up on first access or after restart" .-> Sqlite["Per-tenant SQLite projection<br/>metadata.db / quotas.db"]
    Pool --> Volume["Storage Volume<br/>physical file content"]
    Pool --> Journal["Per-tenant queue.log"]
    Journal --> Projector["QueueEventProjectionService"]
    Projector --> Sqlite
    Projector --> Cache
```

### Architectural Responsibility Definitions

- `Storage Volume` stores the real byte content of files and is the ultimate carrier of file content.
- `queue.log` stores queue state transition events and is the durable source of truth for the queue state machine.
- SQLite stores queryable, rebuildable local projections; it is not responsible for holding file binary content.
- Delete/Move/Keep post-processing of watcher source files is kept in a separate `source-cleanup.db` active-job table; a job is deleted immediately after it succeeds, so it never becomes an unbounded import history.
- The in-process memory cache accelerates hot-path queries and scheduling, and within the current process it is the first thing consulted.

## Queue Event Types

The following events are currently recorded in `queue.log`:

- `Accepted`
- `ProcessingStarted`
- `ProcessingFailed`
- `ProcessingTimedOut`
- `ProcessingCompleted`
- `DeleteRequested`
- `DeleteSucceeded`
- `DeadLettered`

These events are continuously replayed by `QueueEventProjectionService` and projected into metadata / quota / snapshot.

## Global Flow Diagram

```mermaid
flowchart TD
    A["File enters the system"] --> B{"Entry"}
    B -->|"API / SDK"| C["StoragePool.WriteFileAsync"]
    B -->|"FileWatcher import"| FW["FileWatcher"] --> C

    C --> D["Validate tenant + reserve tenant quota + reserve directory quota"]
    D --> E["Select volume + generate fileKey + write physical file"]
    E --> F{"Is queue journal enabled"}

    F -->|"Yes"| G["Append Accepted to queue.log"]
    F -->|"No"| H["Apply accepted projection directly"]

    G --> I["Write metadata projection"]
    H --> I
    I --> J["File state becomes Pending"]

    J --> K["FileScheduler leases a pending file"]
    K --> L["Append ProcessingStarted"]
    L --> M{"Processing result"}

    M -->|"Failure"| N["Append ProcessingFailed"]
    M -->|"Timeout"| O["Cleanup appends ProcessingTimedOut"]
    M -->|"Success"| P["Append ProcessingCompleted + DeleteRequested"]

    P --> Q["Background cleanup deletes the physical file"]
    Q --> R["Append DeleteSucceeded"]
    R --> S["Projector replays and removes the projected metadata"]

    T["Direct read by fileKey"] --> U["Query metadata projection"]
    U --> V["Read the physical file from the volume"]
```

## 1. File Write Flow

### Entry Points

A file enters the system mainly in two ways:

1. The caller writes directly through `StoragePool.WriteFileAsync(...)`
2. `FileWatcher` detects files in a directory and imports them automatically, which ultimately also calls `StoragePool.WriteFileAsync(...)`

### Detailed Steps

1. Validate the tenant
   - The system first confirms that the tenant exists and is enabled.
   - A disabled tenant does not enter the subsequent write flow.

2. Reserve quota
   - First reserve tenant-level quota
   - Then normalize the logical directory path
   - Then reserve directory-level quota

3. Select a storage volume
   - Choose a writable volume from the healthy volumes
   - Generate the `fileKey`
   - If an original file name was supplied, the file extension is preserved

4. Write the physical file
   - The file content is first actually written to a physical path on the volume
   - This step happens before metadata is persisted

5. Build the initial metadata
   - A new file produces one metadata record in `Pending` state
   - It contains:
     - `TenantId`
     - `FileKey`
     - `VolumeId`
     - `PhysicalPath`
     - `DirectoryPath`
     - `FileSize`
     - `CreatedAt`
     - `RetryCount`
     - `OriginalFileName`
     - `FileExtension`

6. Write durable accepted semantics
   - If the queue journal is enabled:
     - `Accepted` is first appended to `queue.log`
   - If the journal is not enabled and legacy mode is explicitly allowed:
     - The accepted quota projection is applied directly

7. Write the projection
   - The metadata enters the projection store
   - The current implementation is "update memory first, then write SQLite asynchronously"

### Key Guarantees

- The physical file is always written before the metadata projection
- In durable journal mode, the system tries hard to make both "the physical file was written successfully" and "the `Accepted` event was written successfully" hold at the same time
- If the physical file was written successfully but `Accepted` could not complete, the system tries to delete the physical file it just wrote and rolls back the reserved quota
- If SQLite is temporarily unavailable, the physical file is still safe, and the metadata can be restored later through orphan recovery

### FileWatcher Source-File Post-Processing

When `SourceCleanup.Enabled=true`, before writing to Locus, `FileWatcher` atomically reserves an `Importing` record in `source-cleanup.db`. The Locus write is performed only after the reservation succeeds; once the write completes, the same record is converted into a Delete/Move cleanup job carrying the source path, the fingerprint, and the `fileKey`, or into a Keep terminal suppression record. `MaxActiveJobs` counts only records still being processed (`Importing`/`Pending`/`Retrying`/`MovePending`); Keep/Failed style terminal suppression records are pruned separately according to `TerminalJobRetentionPeriod` and do not consume import capacity. When the limit is reached, that file is not written to Locus in this round and instead waits for a later scan to retry. Delete/Move does not run on the scanning thread, so a failure to delete one source file does not block other files in the same watcher directory that have not yet been imported; it only occupies one cleanup capacity slot. Cleanup workers claim jobs independently from the database and retry with backoff according to the watcher's post-processing retry configuration. When `SourceCleanup.Enabled=false`, the watcher uses the synchronous post-import fallback on the scanning thread and does not create the durable cleanup queue.

A worker processes jobs, prunes terminal records, or optimizes the database only when both `SourceCleanup.Enabled` and the persisted `FileWatcherOptions.Enabled` are true and at least one enabled watcher configuration exists. After retries are exhausted, if the source file still matches the recorded fingerprint, it is moved to the configured `<SourceCleanupFailureDirectory>/<WatcherId>/`; if the path has been reused by the producer for different content, the old job is discarded and the new file is not moved. Successfully completed Delete/Move jobs are deleted immediately. Keep jobs and Failed jobs without a failure quarantine directory suppress files with the same path and the same fingerprint only within `TerminalJobRetentionPeriod`, and the worker deletes them in batches according to `TerminalPruneBatchSize`; if the source file still exists after expiry, a later scan may import it again. When `EnableDatabaseOptimization` is enabled, the worker runs SQLite `VACUUM` at least every `DatabaseOptimizationInterval` to reclaim the free pages left after pruning.

`ImportReservationTimeout` is used to recover `Importing` reservations left behind when the process is interrupted. Because the reservation happens before the Locus write, a timeout cannot prove that the import has completed, so the watcher only resets that reservation and retries the next time it scans the same path, and never deletes or moves the source file on that basis. For reservation rows whose source file has already disappeared and can no longer be scanned by the watcher, the worker prunes the corresponding `Importing` record after exceeding `TerminalJobRetentionPeriod`, so zombie records do not occupy capacity for long. When the underlying storage pool supports idempotent writes, the same import operation id prevents duplicate files caused by "the write completed but the process crashed before the state switch". With the built-in metadata repository, the idempotent lookup uses `idx_files_tenant_import_operation_id`, a SQLite expression index over the `locus.import_operation_id` value in `metadata_json` that is created lazily on the first lookup for a tenant connection and then maintained automatically by SQLite for inserts, updates, and deletes, including journal-projected rows. The first lookup after connection open or upgrade may pay the index build cost while holding the tenant database lock; the lookup drains only that tenant first and fails closed if the drain fails. Custom stores without `IImportOperationIndexStore` fall back to a one-time paged scan of projected metadata. If `SourceCleanup.Enabled=false`, the Watcher does not create durable cleanup jobs or a SQLite database, and continues to perform the original post-processing actions on the scanning thread.

This chain differs from the Locus business-processing retry described below: `RetryPolicy` only handles files that have already been written to Locus and leased by a consumer, and does not control the deletion or movement of watcher source files.

## 2. Direct Read Flow

The "read" discussed here means obtaining file content directly by `fileKey`, not queue-style scheduled consumption.

### Formal Read Chain Diagram

```mermaid
sequenceDiagram
    participant Caller as Caller
    participant StoragePool
    participant ProjectionStore
    participant Cache as In-memory metadata cache
    participant SQLite as SQLite projection
    participant Volume as Storage Volume

    Caller->>StoragePool: ReadFileAsync(tenant, fileKey)
    StoragePool->>ProjectionStore: GetProjectedFileAsync(tenantId, fileKey)
    ProjectionStore->>Cache: Query metadata

    alt Tenant cache already warmed
        Cache-->>ProjectionStore: FileMetadata
    else First access to the tenant or after a process restart
        Cache->>SQLite: Load active projection rows
        SQLite-->>Cache: Return active metadata
        Cache-->>ProjectionStore: FileMetadata
    end

    ProjectionStore-->>StoragePool: FileMetadata
    StoragePool->>Volume: ReadAsync(physicalPath)
    Volume-->>StoragePool: Stream
    StoragePool-->>Caller: Stream
```

### Formal Conclusions

- When reading file content directly, file bytes are never read from SQLite.
- The read operation first looks up the metadata projection by `(tenantId, fileKey)`, then opens the physical file on the volume using `PhysicalPath`.
- Within the current process, metadata lookups hit the in-memory cache first.
- SQLite's responsibility is projection persistence and restart recovery, not storing file content.

### Steps

1. Validate the tenant state
2. Query the current metadata projection by `(tenantId, fileKey)`
3. Validate the tenant that owns the metadata
4. Find the mounted volume by `VolumeId`
5. Open the physical file stream using `volume.ReadAsync(...)`

### Characteristics

- A direct read never appends events to `queue.log`
- It relies on the metadata projection to locate the file's physical path
- It is essentially "the projection locates, the physical file supplies content"

## 3. Queue-Style Read / Processing Flow

This chain is used when "a consumer thread takes a file from the pool and processes it": it does not return file content directly, but first obtains a processing lease.

### Acquiring a Pending File

1. `FileScheduler` atomically acquires one `Pending` file from the projection
2. That file is marked `Processing`
3. The system appends `ProcessingStarted` to `queue.log`
4. It returns a `FileLocation`

`FileLocation` contains:

- `TenantId`
- `FileKey`
- `VolumeId`
- `PhysicalPath`
- `DirectoryPath`
- `ProcessingStartTime`
- `Lease`

The caller then reads the physical file content itself using this location.

### Successful Processing

1. The caller finishes processing the file
2. It calls `MarkAsCompletedAsync(lease)`
3. The system writes:
   - `ProcessingCompleted`
   - `DeleteRequested`
4. The file enters the "completed, awaiting deletion" stage
5. The actual deletion of the physical file does not happen on the worker thread; it is handed to background cleanup

### Failed Processing

1. It calls `MarkAsFailedAsync(lease, error)`
2. The system writes `ProcessingFailed`
3. `RetryCount` is incremented
4. If the maximum retry count has not been exceeded:
   - The state returns to `Pending`
   - `AvailableForProcessingAt` is set
   - It waits for the delay and then retries
5. If the maximum retry count is reached:
   - The state enters `PermanentlyFailed`

### Processing Timeout

1. Background cleanup notices that a file has stayed in `Processing` for too long
2. The system writes `ProcessingTimedOut`
3. The file is reset back to `Pending`
4. This is not an ordinary failure and is not disguised as a `ProcessingFailed`

## 4. Deletion Flow After Completion

In the current implementation, a file being "done processing" does not equal "immediately deleted from disk".

Deletion is an independent, recoverable stage.

### Steps

1. The worker thread finishes processing successfully
2. It writes `ProcessingCompleted`
3. It writes `DeleteRequested`
4. Background cleanup selects this batch of deletable files in a later cycle
5. The physical file is actually deleted
6. On successful deletion, `DeleteSucceeded` is written
7. The projector replays `DeleteSucceeded`
8. The replay logic completes:
   - Deducting directory quota
   - Deducting tenant quota
   - Removing the metadata projection

### Rationale

This two-phase deletion design has several benefits:

- Physical deletion is kept out of the processing hot path
- The deletion process has durable event records
- If deletion fails or is interrupted, recovery and compensation can continue

## 5. Permanently Failed File Cleanup Flow

For files that have entered `PermanentlyFailed`, background cleanup also performs final cleanup after the retention period.

In journal mode, this chain also goes through the durable delete flow.

### Steps

1. Cleanup selects `PermanentlyFailed` files that have reached the retention time
2. It deletes the physical file
3. It writes:
   - `DeleteRequested`
   - `DeleteSucceeded`
4. The metadata is removed on the projection side and the quota is updated

In other words, the final deletion of permanently failed files is no longer a special path that bypasses queue semantics entirely.

## 6. The Role of QueueEventProjectionService

`QueueEventProjectionService` is a critically important layer in the durable queue architecture.

### What It Is Responsible For

- Reading each tenant's event batches from `queue.log`
- Replaying them into the metadata projection one by one
- Updating the quota projection based on accepted / delete events
- Persisting the projector cursor
- Automatically saving projection snapshots
- Running journal compaction when the projector has caught up to the tail of the journal and reached the threshold

### What This Means

`queue.log` is not only written to at write time; it continuously drives recovery and projection construction for the entire queue state machine. Under the current default configuration, compaction is enabled, so the journal does not grow without bound; once a tenant's projector has caught up to the tail of the journal and the number of processed bytes reaches the `MinBytesBeforeCompaction` threshold, the journal segments that have already been fully projected are trimmed.

Each projection round is bounded by `MaxRecordsPerTenantPerCycle` (records per tenant), `MaxTenantsPerCycle`, and `MaxProjectionTimePerCycle`, with tenant scheduling rotating across rounds. `MaxConcurrentTenantProjections` defaults to `1`, which keeps sequential tenant projection; a value greater than `1` opts into bounded cross-tenant concurrency while each tenant is still serialized by its own projection lock.

Projection snapshots include persisted cold rows and the hot in-memory overlay after a targeted drain. With the built-in `MetadataRepositoryQueueProjectionStore`, capture drains only the target tenant and fails closed if the drain fails, then pins a private SQLite read transaction before releasing the projection gate.

The streaming read follows indexed creation and `file_key` order and writes the same camelCase JSON. Built-in writes and the built-in streaming reader limit each file object to 16 MiB of UTF-8, with a 64 KiB framing allowance in the reader buffer. Rows must satisfy the snapshot validation rules below.

Built-in snapshot writes hash the written bytes with SHA256 and register a same-process baseline for the active connection. Connection-local TEMP triggers opportunistically track original pre-change rows for changed keys, capped at 4096 rows or about 8 MiB. Fast rebuild rehashes the whole snapshot in O(snapshot bytes) and reconstructs only changed rows when the digest, connection, `main.data_version`, snapshot cursor, and tracked rows still match. It falls back to the full validated read after restart or in another process, an external `data_version` change, concurrent capture or baseline replacement, budget exhaustion, or digest mismatch.

Built-in snapshot writes also summarize active directory counts only up to 4096 directories or 262144 normalized path characters. Quota reconciliation reuses that summary only when rebuild replays no journal record, otherwise it reads the full active grouping.

Long reads can grow the WAL, and non-WAL configurations can see writer contention. Snapshot polling caches summaries by file length and modification time, while a cold lookup scans tokens. Full rebuild rereads and validates the snapshot. Snapshot publication, rebuild, and compaction remain serialized per tenant by the maintenance gate.

The incremental baseline has two modes. The default in-memory TEMP mode uses connection-local TEMP triggers and in-process state and is lost on reopen. The internal opt-in durable mode (`MetadataRepository.DurableProjectionTrackingEnabled`, not a supported public configuration option) replaces TEMP tracking: snapshot registration installs persistent `projection_durable_*` tables and four `main.files` triggers in `metadata.db` and removes the TEMP/in-memory baseline, so the baseline survives repository reopen. Durable undo tracking is bounded to 4096 keys or about 8 MiB; overflow, a key rename, invalid trigger/state data, or a `main.data_version`/`total_changes` or generation mismatch invalidates the watch and falls back to the full validated snapshot rebuild. Loading a durable baseline is not free: it verifies trigger definitions and digests, state bindings, generation, and undo consistency, and recomputes the full tenant row witness (current rows plus undo rows) before accepting the candidate; after that, staging relies on `data_version`/`total_changes` checks instead of a second full witness scan. Private or sparse staging, a different active connection, disabled tracking, or any validation failure also falls back to the full path. Disabling durable tracking attempts to deactivate installed triggers on a later snapshot registration.

The internal benchmark-only private empty rebuild (`PrivateEmptyRebuildEnabled`, not a supported configuration option) applies only to an offline, fresh target whose `files` table is empty, has no triggers, has no `projection_pending` or `projection_generation` table, and has exactly the seven expected projection indexes. It works directly in one main-database staging transaction (no shadow database and no TEMP staging rows), drops the seven projection indexes before loading, rebuilds them at publish, validates the restored index definitions, runs `PRAGMA main.integrity_check` and requires `ok`, and commits only if `main.data_version` is unchanged. The index build sets a temporary `PRAGMA main.cache_size = -32768` (32 MiB page-cache hint on the dedicated non-pooled staging connection); `temp_store` stays `FILE` (spillable) and synchronization/durability pragmas are unchanged. Non-eligible targets fall back to the normal staged rebuild.

The optional snapshot v2 shadow (`QueueEventJournalOptions.SnapshotBlockShadowMode`, internal and benchmark/test-only, not a supported configuration option) accepts `raw` or `deflate` and writes a `.v2` block sidecar next to the JSON snapshot. The JSON snapshot root contains `tenantId`, `createdAtUtc`, `cursorOffset`, and `files` and does not itself include a generation. The projector resolves the shadow generation separately from the cached or loaded cursor `generation`, falling back to `1` when the cursor has no positive generation. Before publication the sidecar is decoded and checked against that resolved generation, the snapshot cursor offset, file count, uncompressed length, and the full digest of the JSON snapshot bytes. The JSON snapshot remains the authority for reads and rebuilds and the sidecar is only a validated shadow. While shadow mode is enabled, automatic journal compaction is skipped while automatic snapshot saving still follows its normal policy. The mode adds encoding/validation work and sidecar disk space and does not change snapshot consumers.

### Projection Generation, Cursor, and Completion Recovery

With the built-in `MetadataRepositoryQueueProjectionStore`, `metadata.db` also stores a single-row `projection_generation` table (`slot = 1`, positive `generation`, nonnegative `cursor_offset`, non-empty `completion_id`). A published rebuild writes the next generation (previous durable generation + 1) in the same main database transaction as the projected files and the `projection_pending` row.

Publication fails closed if the durable generation changed before publish, the generation cannot be incremented, or the durable row is malformed, empty, or unreadable. Damaged or unreadable generation metadata requires restoring or repairing `metadata.db`, because an explicit projection rebuild alone cannot repair unreadable metadata.

The built-in cursor file is `<QueueDirectory>/<tenantId>/projector.cursor.json`, written atomically through a sibling `.tmp` file and flushed to disk. Its camelCase JSON has this shape.

```json
{
  "generation": 2,
  "offset": 12345,
  "lastSequenceNumber": 17,
  "gapDetected": false,
  "lastGapDetectedAtUtc": null,
  "gapExpectedSequenceNumber": null,
  "gapObservedSequenceNumber": null
}
```

`generation` is compared with the durable `projection_generation` row. `offset` is the absolute journal offset. `lastSequenceNumber`, `gapDetected`, `lastGapDetectedAtUtc`, `gapExpectedSequenceNumber`, and `gapObservedSequenceNumber` carry sequence tracking and gap diagnostics. Cursor writes are debounced by one second unless forced. A stale generation or an offset below the durable cursor floor is refused before persisting. Missing optional fields deserialize to their defaults, so a legacy cursor without `generation` reads as `0`. When both durable generation metadata and the cursor generation are absent, both sides are treated as generation `0`. A legacy pending completion payload without `generation` also recovers under the generation `0` rule. If durable generation is absent while a pending payload carries a nonzero generation, or if durable generation exists and the pending payload or cursor mismatches it, the path fails closed.

If the durable generation and cursor `generation` differ, the cursor is missing while durable generation exists, the cursor offset is behind the durable cursor offset floor, the cursor JSON is invalid, or a cold cursor load with durable generation sees an offset ahead of the journal tail, the built-in path fails closed with `InvalidDataException` and requires an explicit projection rebuild. Invalid cursor state does not apply quota deltas or overwrite the cursor. An explicit rebuild repairs a stale or invalid cursor by advancing the durable generation and rewriting the cursor. Damaged or unreadable durable generation metadata, or a pending completion payload that does not match the durable generation, cursor offset, completion id, or journal range, fails closed even during explicit rebuild and requires restoring or repairing `metadata.db`.

Pending completion recovery verifies that the durable generation, cursor offset, and completion id match the pending payload and that the cursor offset lies within `[base offset, tail offset]`. It then reconciles quota counts, persists the cursor, acknowledges the pending row by id, and consumes only matching same-owner rebuilt reservation counts. A mismatched or corrupt pending payload leaves the pending row and any existing cursor untouched and fails closed for that tenant. Recovery runs at startup and before later projection, maintenance, state-read, and quota-admission operations.

An `Accepted` record for a file whose originating enqueue is still in flight is deferred rather than applied early. The built-in tenant quota manager marks the `(tenantId, fileKey)` pair while the write is in flight, and projection throws an internal deferred exception before applying quota or metadata. Normal replay logs the deferral and retries later without advancing the cursor, counting a projection failure, or writing a dead-letter entry. The built-in staged rebuild does not catch the deferral, so `RebuildTenantAsync` fails, rolls back staging, and preserves cursor, metadata, and quota. Non-staged rebuild paths catch and log the deferral and then reconcile quota counts at the restored cursor offset. On the built-in volume write path, the in-process mark spans the physical write through projection enqueue or failure cleanup, so orphan recovery and orphaned metadata cleanup defer that key while the write is in flight. Orphan recovery applies the built-in accepted projection without consuming a reservation. Orphaned metadata cleanup consumes a built-in reservation only for an accepted-pending row carrying the current built-in tenant quota manager's owner tag, so it cannot consume unrelated built-in quota reservations.

Quota admission guard coverage is narrower than quota operation coverage. The guard runs only on `CanAddFileAsync` and `IncrementFileCountAsync` of the built-in `TenantQuotaManager` and `DirectoryQuotaManager`. It is active only when `QueueEventJournal.Enabled` is true, `IQuotaProjectionStore` is the built-in `DirectoryQuotaRepositoryProjectionStore`, the projection store is `MetadataRepositoryQueueProjectionStore`, the quota maintenance store is `DirectoryQuotaRepositoryProjectionMaintenanceStore`, and both managers and the maintenance store share the same built-in `DirectoryQuotaRepository` instance. Service registration sets the guard when the journal is enabled and the quota projection store is built-in, and `QueueEventProjectionService.EnsureQuotaAdmissionAsync` additionally requires the full type and shared-repository match before resolving pending completion. The guard resolves pending completion for that tenant before quota checks or reservations and fails closed for that tenant without blocking unrelated tenants. Decrement and compensation methods, `GetFileCountAsync`, custom quota projection stores, custom managers, mixed repository instances, and the legacy non-journal path are not covered by this guard. `StoragePool` rollback only reverts projection steps that were actually applied.

The generation and pending-completion protocol assumes one active writer per tenant and provides eventual consistency only. The metadata transaction atomically writes projected files, generation, and the pending row, while quota counts, the JSON cursor, the pending acknowledgment, and reservations are separate resources. Post-commit failures are repaired cooperatively on startup and before later projection, maintenance, state-read, and quota-admission operations. Per-tenant gates are in-process only, and concurrent writers can invalidate the generation or pending checks.

Older writers may understand `projection_pending`, but they cannot preserve `projection_generation`. Do not downgrade in place while a newer generation exists: an older writer can update projected rows or write a cursor without matching generation metadata and invalidate the generation. To downgrade, stop all writers, drain and reconcile pending completions until none remain, and restore a compatible backup or replay compatible state before starting the older version. If an old writer is still running, do not switch back.

## 7. What SQLite Still Does Today

SQLite is still very important today, but its role has shifted from "the sole database of truth" to "the core projection database".

## `metadata.db`

`metadata.db` is responsible for storing the current projected file state, for example:

- `Pending`
- `Processing`
- `Completed`
- `DeleteRequested`
- `DeleteSucceeded`
- `PermanentlyFailed`
- `DeadLettered`

It is used for:

- Locating `PhysicalPath` during direct reads
- Letting the scheduler take the next pending file
- State transition updates
- Cleanup queries
- Startup recovery and rebuild

## `quotas.db`

`quotas.db` stores:

- Current counts for logical directory-level quotas
- Directory-level limits
- Current counts for tenant-level quotas
- Global quota configuration

For the built-in quota maintenance store, projection quota count reconciliation is non-destructive. It locks the tenant and updates counts in place without deleting or backing up `quotas.db`, preserving configured and disabled quota entries while removing stale default rows. This is separate from the explicit destructive `quotas.db` backup and rebuild, which does not recover previous configured limits from the backup.

Built-in tenant and directory quota managers reload their cached projected counts from the repository on next use after a maintenance generation change. A removed entry reads as zero. Reservations remain intact by default. Pending accepted-projection rows carry the built-in tenant quota manager's reservation owner tag. During a staged rebuild, the built-in store counts only removed live rows that are accepted-pending with that exact owner tag, and completion settles those counts only when the current tenant quota manager has the same owner tag. Other reservations, including reservations from another manager instance or rows outside the rebuilt removed set, are not swept or zeroed. Settled counts are clamped at zero.

For high-cardinality directory sets, quota maintenance groups active rows in SQLite with `PRAGMA temp_store=FILE`, merges normalized aliases in a TEMP aggregate, and applies merges, resets, and stale-row deletion in one bulk transaction. `DirectoryQuotaRepository` opens without loading all quota rows and fetches persisted rows lazily on a cache miss. Full quota listings and `GetAllAsync` still materialize results proportional to quota row cardinality.

### Quota Paging, Cache Bounds, and Manager Admission

`DirectoryQuotaRepository.OpenPageReaderAsync` flushes dirty live counters under the tenant counter write barrier, pins a private read-only SQLite snapshot transaction, and releases repository locks before returning a disposable forward-only `QuotaPageReader`. `ReadNextAsync` is serialized and accepts a page size from 1 to 1000 (`DirectoryQuotaRepository.MaxPageSize = 1000`), returns rows in binary `directory_path` order using keyset paging, and returns an empty page once exhausted. The reader observes a stable point-in-time snapshot that includes live counts flushed at open; later writes are not visible. Keep it open only as long as needed: with WAL journaling it does not hold repository locks or block writers while iterating, but the pinned read snapshot retains WAL frames and can prevent checkpoint truncation and grow the WAL; in non-WAL journal modes the open read transaction can block writers or checkpointing (and vice versa). Always dispose the reader to release the private connection and transaction.

`DirectoryQuotaRepository.GetAllAsync` returns a fully materialized list: it streams persisted rows under the tenant database lock and merges live atomic counts and cache-only entries. Its memory use and lock hold time grow with row and cache cardinality, so use `OpenPageReaderAsync` for large tenants.

The repository's per-tenant quota cache and atomic-counter maps use high/low watermarks of 4096/3072. Every 1024 insertions schedule a trim; after a flush, paging snapshot, or pressure event, clean entries are removed down to the low watermark while dirty entries require a durable flush first. If a pressure trim cannot flush dirty counters, new directory keys for that tenant are rejected with a back-pressure `InvalidOperationException` until a later trim/flush succeeds; existing keys remain usable.

`DirectoryQuotaManager` caps normal in-memory directory states at 4096 per tenant with LRU eviction of clean, unpinned states. Pinned, dirty, or reserved states remain resident and count toward the cap; when no normal slot can be reserved, normal callers wait on capacity backpressure until an existing state is released/evicted, and cancellation removes the waiter. Maintenance projection and reconciliation mutations may use one overflow state beyond the cap (at most 4097 total), and further maintenance callers wait until normal capacity or that overflow state is released. Releasing an existing reservation/decrement always remains possible under pressure.

Stale limit updates are fixed through `DirectoryQuotaRepositoryProjectionStore.UpdateQuotaAsync`, which delegates to the repository's config-only update path: under the counter write barrier it re-reads the current live count (preferring atomic state) and existing `CreatedAt`, persists only `MaxCount`/`Enabled`, and immediately syncs those fields to the atomic state so hot-path admission uses the new limit. A stale caller snapshot's `CurrentCount` therefore cannot overwrite newer dirty or flushed counts across flush or reopen.

For the quota repository, connection initialization validates the configured SQLite options and then overrides `JournalMode=OFF` (case-insensitive) with `PRAGMA journal_mode=DELETE` before setting `temp_store=FILE`, so quota reconciliation transactions retain rollback behavior. The metadata projection rebuild staging connection applies the same `OFF` to `DELETE` override and also sets `temp_store=FILE`. Neither path mutates the caller's `SqliteOptions`, and other journal modes pass through unchanged. Durability still depends on the remaining settings. `SynchronousMode=OFF` or a low numeric synchronous level and memory journals (`JournalMode=MEMORY`, or `OFF` on connections outside these overrides) can lose committed or uncommitted transactions on a crash or process failure, so use them only where crash durability is acceptable.

### Conclusion

SQLite still plays a large role, but it is no longer the only irreplaceable source of truth in the system.

It can be understood this way:

- File content truth: physical files
- Queue state truth: `queue.log`
- Current query and scheduling view: SQLite projections

## 8. Why metadata / quota Can Still Be Rebuilt

Because the current Locus design stores "content" and "state transitions" separately:

- Content lives on volumes
- State transitions live in `queue.log`
- The currently queryable form lives in SQLite projections

So as long as the physical files and the durable queue still exist, the projection layer is not unrecoverable.

## 9. Orphan File Recovery

An orphan file means:

- The physical file genuinely exists
- But the metadata projection has been lost

This situation commonly occurs when:

- The process crashes after the physical file was written but before the metadata was asynchronously flushed to disk
- SQLite is temporarily not writable
- The process exits before the metadata write-behind queue has been flushed

### Recovery Mechanism

`OrphanFileRecoveryService` performs recovery periodically.

Internally it calls `StorageCleanupService.RecoverAllOrphanedFilesAsync(...)`, and the flow is as follows:

1. Scan physical files per tenant and per volume
2. Check whether that physical path already exists in the metadata projection
3. If it does not exist, rebuild the metadata from the path
4. Re-apply the accepted quota projection
5. Put the file back into the queue in `Pending` state

### Key Points

- An orphan file is never deleted directly
- It is recovered into a normal file that can be processed again

## 10. Orphaned Metadata Cleanup

The opposite of an orphan file is another kind of inconsistency:

- The metadata still exists
- But the physical file is gone

Such stale metadata is cleaned up by background cleanup.

### Steps

1. `OrphanedMetadataCleanupService` calls the scheduler's orphaned metadata cleanup according to `OrphanMetadataCleanupInterval`
2. The system confirms that the physical file really does not exist
3. It removes the metadata projection
4. It deducts the corresponding tenant / directory quota

This path is used to repair the abnormal state where "the physical file has disappeared but the projection has not been cleaned up yet".

### Why It Is Scheduled Separately

This scan needs to walk a tenant's entire metadata table, and on a large tenant a single round may take several tens of minutes or more. It previously lived inside the main loop of `BackgroundCleanupService`, ordered after the physical deletion of completed files, so it blocked the deletion step for a long time, which showed up as "the log stops at the orphaned metadata scan while volumes keep growing".

It now runs as an independent background service with two constraints:

- `MaxOrphanMetadataScanPerRun`: an upper bound on the number of records scanned in one round (default 200000, `0` means unlimited, and a negative value reports an error at startup). The round ends as soon as the limit is reached, and the next round continues from the saved cursor without rescanning the head of the table.
- The scan order uses keyset paging (continuing by `created_at, file_key`) instead of `OFFSET`: the per-page cost is constant, and concurrent deletions do not cause later records to be skipped.

The budget takes effect only at **page boundaries** and never reads a page halfway: the continuation cursor records a page boundary, so stopping in the middle of a page leaves the cursor unmoved and the next round would re-read the same page forever. To guarantee that "even the smallest budget still makes progress", a non-zero budget is rounded up at construction time to an integer multiple of 500 records (one page). Therefore setting `MaxOrphanMetadataScanPerRun` to 1–499 is effectively equivalent to one page rather than "stalling".

This scan is controlled separately by `OrphanMetadataCleanupInterval` and is **not affected by `CleanupOptions.Enabled`**: turning off general cleanup does not also turn off orphaned metadata reclamation. To disable it separately, set the interval to `00:00:00`.

The index `idx_files_tenant_created_at_file_key` that backs this query is added automatically through `CREATE INDEX IF NOT EXISTS` when the database is opened, so an upgrade does not require deleting or rebuilding an existing database.

### metadata.db Schema Compatibility Matrix

`MetadataRepository` has no schema version number and no migration scripts; it executes idempotent DDL in a fixed order **every time a tenant database is opened**:

1. `FilesTableDdl`: `CREATE TABLE IF NOT EXISTS files (...)`, creating the table or leaving the existing table untouched
2. `EnsureColumnExists`: adding the `completed_at`, `delete_succeeded_at`, and `dead_lettered_at` columns introduced in later versions
3. `FilesIndexDdl`: `CREATE INDEX IF NOT EXISTS ...`, adding any missing indexes

Step 2 must come before step 3: the indexes include these later-added columns, and reversing the order makes an old database report `no such column: completed_at`, which causes connection initialization to fail.

| Deploy/upgrade scenario | Behavior |
| --- | --- |
| Fresh deployment (no `metadata.db`) | Step 1 creates the table, step 3 creates all indexes, all in one pass |
| Upgrade from the previous version (schema already complete, new index missing) | Steps 1 and 2 are no-ops, step 3 adds only the new index |
| Upgrade from an earlier version (later-added columns missing) | Step 2 adds the columns, step 3 adds the indexes, row data is untouched |
| Rollback to an older version | The extra index is not used by any query in the older version, so there is no side effect |

Additional notes:

- The new index references only `file_key`, `tenant_id`, and `created_at`, and these three columns have existed since the table was first created, so a database from any historical version can successfully build that index.
- Index creation is transactional; if the process exits mid-build it rolls back and retries on the next open. `SQLITE_BUSY/LOCKED/IOERR` go through the existing bounded backoff retry and are not judged as corruption, and do not trigger a backup-and-rebuild.
- Opening a large database for the first time adds the index while holding the tenant database lock; adding columns itself is an instantaneous operation (measured at 0.01 seconds for 500000 rows). The build time depends on how many indexes are missing: adding only the single new one measured about 6 seconds for 1.93 million rows; when upgrading from an earlier version requires several indexes, it measured 2.77 seconds for 500000 rows and about 10 seconds for 1.93 million rows. Disk space comparable to the index size must be reserved.
- A read-only `metadata.db` cannot have indexes added, and a read-only exception is thrown (`SQLITE_READONLY (8)`). This matches existing behavior: adding columns at the same path likewise cannot be done on a read-only database. The metadata directory must be made writable once before the upgrade.

## 11. How to Recover When SQLite Is Corrupted

### metadata.db Temporary Unavailability and Maintenance Mutual Exclusion

`SQLITE_BUSY (5)`, `SQLITE_LOCKED (6)`, `SQLITE_IOERR (10)`, and `IOException` mean temporary unavailability or a temporarily abnormal device; they are not treated as database corruption, and the database is not deleted, backed up, or rebuilt because of them. Both opening connections and batch persistence retry with backoff a bounded number of times. When the first initialization fails, the repository releases the connections created during that initialization and removes only the connection cache instance that failed this time; later metadata access or background persistence retries can initialize again. Operations whose background persistence failed are still retained through the existing queue merging mechanism and continue to be persisted once the database becomes available again. Only `SQLITE_CORRUPT (11)` and `SQLITE_NOTADB (26)` trigger backup and rebuild.

Before opening or maintaining a tenant database, Locus best-effort clears the read-only attribute from `metadata.db` and its `-wal`/`-shm` sidecars so a file left read-only by the host or a backup tool does not block SQLite writes. Sidecars can disappear between the existence check and the attribute read/write because SQLite removes them when the last connection closes; a vanished or concurrently removed artifact is treated as a no-op rather than an initialization failure. An attribute-clear failure is logged only when the path still exists, because the subsequent SQLite open determines whether the database is actually writable.

Metadata connection initialization, publishing, maintenance eviction and closing, and `VACUUM` for the same tenant share the database lock. Access that needs to initialize or confirm a connection through `GetDatabase()` during optimization waits for maintenance to finish; different tenants use independent database locks. Existing in-memory operations that do not touch the connection are still performed in the original way.

### Connection and Cache Lifecycle

Each tenant's metadata connections, hot metadata caches, write-behind queues, lock objects, and journal state stay resident for the lifetime of the process, while built-in quota manager state is capped per tenant at 4096 normal directory states plus one overflow state. Per-tenant baseline memory therefore grows linearly with the number of active tenants, which suits deployments with a relatively stable tenant set. If a deployment must support many tenants that frequently come and go, unload the tenant explicitly after deletion (the current repository has no automatic idle-time unload path). The journal cursor, snapshot, and `projection.deadletter.jsonl` are likewise stored per tenant.

FileWatcher uses polling scans (it does not use the platform `FileSystemWatcher`) so that behavior stays consistent across different file systems, network volumes, and container mounts; the scan interval is controlled by `PollingInterval` / `DefaultPollingInterval`.

Paths that must hold both kinds of locks follow the order "tenant semaphore → database lock → Lazy initialization". The initialization factory does not acquire the tenant semaphore, which avoids a deadlock with a thread that holds the tenant semaphore and is waiting for initialization. This mutual exclusion covers only maintenance and initialization within the current repository instance; SQLite locks caused by other processes are still handled through the temporary-unavailability path described above.

Database corruption recovery is completed cooperatively by two services:

- `DatabaseHealthCheckService`
- `DatabaseRecoveryService`

## Startup Health Check

At application startup, `DatabaseHealthCheckService` will:

1. Wait for other services to finish initializing
2. Check `metadata.db` and `quotas.db` for all tenants
3. Identify corrupted databases
4. Automatically trigger recovery when configuration allows

## metadata.db Rebuild Order

When a tenant's `metadata.db` is corrupted, `DatabaseRecoveryService` uses the following order:

1. For the built-in projection store (`QueueEventProjectionService` with `SupportsStagedRebuild`), try the staged queue projection rebuild first. This path runs without a preemptive backup or clearing of the healthy database.
   - Exceptions from the staged path are reported as a failed rebuild result and do not fall back to destructive recovery.
   - If the staged rebuild succeeds with zero records while physical files still exist, continue to the exclusive backup and physical-scan path below.
2. Acquire that tenant's exclusive rebuild/maintenance lock
3. Back up the corrupted database file
4. For non-staged paths, validate any snapshot and try to recover the metadata from snapshot + `queue.log` replay
5. If queue-based recovery is not sufficient (including a staged rebuild that produced zero records while physical files exist):
   - Fall back to scanning physical files
   - Reconstruct the metadata
   - Restore all states uniformly as `Pending`

Other stores (custom `IQueueProjectionStore` implementations or legacy recovery paths) keep the existing exclusive backup, legacy queue recovery, and physical-scan order. Initialization-time corruption recovery in `MetadataRepository` is separate from this recovery order.

The staged, non-destructive metadata rebuild, snapshot validation, and reservation-settlement guarantees in this document apply only to the built-in store and built-in quota repository and manager path. Non-destructive quota count reconciliation that preserves existing configuration also applies only to the built-in maintenance path. Custom implementations keep their own locking, backup, validation, reconciliation, and failure semantics and are not promised these guarantees.

### Projection Snapshot Validation and Rebuild

The service checks that the snapshot matches the target `tenantId`, contains a non-null `files` array, and has a `cursorOffset` within the captured journal range `[base offset, tail offset]`. Each row must be a non-null object that explicitly includes `fileKey`, `tenantId`, `volumeId`, `physicalPath`, `directoryPath`, `createdAt`, `status`, and `fileSize`: the five string fields must be non-blank, `createdAt` must be non-default, `status` must be a defined `FileProcessingStatus`, and `fileSize` must be nonnegative. Each row must match the target tenant and have a unique `fileKey`. Built-in writes and the built-in streaming reader enforce the same row shape and a 16 MiB UTF-8 limit per file object; the reader buffer adds a 64 KiB framing allowance. A compacted journal with base offset greater than zero requires a snapshot. Custom `IQueueProjectionStore` implementations retain the legacy materialized clear-then-restore path and validate the snapshot before clearing.

For the built-in store, rebuild streams the snapshot into a connection-local file-backed SQLite TEMP table and validates rows as they are streamed. Validation completes before publish, not before staging. Rebuild applies indexed deduplication, replays the journal to the captured tail, and publishes changed rows through one main database transaction. When a valid incremental baseline is available, rebuild instead rehashes the entire snapshot JSON against the stored digest, stages only the tracked baseline keys plus replay keys, and skips streaming the full snapshot.

Before taking the publish or write locks, the built-in diff computes changed row IDs in file-backed `temp.projection_remove` and `temp.projection_insert` tables. On a baseline hit, this diff only visits keys tracked by the baseline and keys touched by replay. The full validated streaming TEMP fallback still scans staged and live rows, except when the live target table is empty (the empty-target shortcut inserts all staged rows without diff scans). Publication checks for outstanding tenant persistence, verifies that the repository's active metadata connection is still the original connection, and aborts on a detected journal range change. Inside the main database transaction, the publish guard verifies that `PRAGMA main.data_version` matches the value captured when staging began. Snapshot load or validation failures leave existing rows untouched.

After a successful commit it refreshes hot scheduling state, then reconciles quota and persists the cursor. With the built-in store, the publish transaction also writes the single-row `projection_generation` and `projection_pending` records in `metadata.db` in the same transaction as the files, storing the generation, cursor offset, completion id, and payload. Completion then acknowledges that row by completion id before settling transient rebuilt reservation counts.

Recovery retries pending completion on startup and before later projection, maintenance, state-read, or quota-admission operations, including tenant state reads, replay, snapshot capture, rebuild, and compaction; these operations can write reconciled quota counts and the cursor.

Reconciliation uses an explicitly configured quota maintenance store or cleanup service. If neither is configured, a manually constructed service can infer the built-in maintenance store when both built-in quota managers share the same built-in repository. Without an explicit store or cleanup service, staged rebuild falls back to managers that implement the quota reconciliation interfaces (`SetFileCountAsync`). If neither manager implements them, quota counts are not reconciled. Custom reconciliation managers with no maintenance store can only set counts for active directories. They cannot enumerate obsolete directories to clear or remove stale entries.

The built-in active quota count excludes `DeadLettered` and `DeleteSucceeded` and uses either the optional bounded directory summary captured with the snapshot (only when no journal records were replayed and the summary stayed within its bounds) or a SQLite `GROUP BY` over `status` and `directory_path` from a pinned view opened after the database commit, streamed into a file-backed TEMP table. These resources are not atomic with one another, so a post-commit failure is normally recovered by the pending completion on startup or before the next operation rather than requiring a blanket manual rerun. `DatabaseRecoveryService` attempts this staged path for the built-in store before destructive fallback, reports thrown errors as a failed result, and falls back to the exclusive backup plus physical scan as `Pending` when a successful rebuild yields zero records while physical files exist.

For the built-in store, a missing snapshot with no replayed journal records is rejected as `InvalidOperationException` when existing projection rows are present, even when empty journal batches (including blank/advancing logs) advance the offset; existing rows are preserved and no publication, cursor, or quota change occurs. A valid snapshot with an empty `files` array is authoritative and clears existing rows.

Quota data, cursor files, journal state, and snapshots remain separate resources, so pending completion recovery is eventual and not atomic across them. The per-tenant gates provide no cross-process guarantees.

**Resource planning**

- Memory limits vary by path. Active metadata caches stay proportional to hot rows. The built-in staged path keeps large intermediates in file-backed TEMP tables and streams rows, with bounded extras (a fixed snapshot-digest buffer, capped baseline undo tracking, and an optional directory summary that is dropped beyond its bounds). The built-in `DirectoryQuotaManager` caps normal directory states at 4096 per tenant plus one overflow state, and the built-in quota repository trims clean cache entries to its low watermark. `GetAllAsync` and full quota listings materialize results proportional to quota row cardinality, and custom store, custom quota manager, or custom quota reconciliation paths can materialize row lists, directory dictionaries, or all tracked keys proportional to their inputs.
- Recovery needs temp disk space for snapshot staging rows plus the change and quota aggregation tables, along with space for the largest row, WAL growth, and journal headroom for long reads and staged rebuilds. Full-fallback rebuild diff and quota aggregation still scan rows at cost proportional to row count and directory cardinality.
- Prefer a quiet maintenance window. The per-tenant maintenance gate serializes maintenance operations within a single process only and provides no cross-process or distributed exclusion.

### The Significance of queue-based Recovery

If the durable queue is complete, the metadata projection can be rebuilt directly from the journal without depending on the old SQLite database.

## quotas.db Rebuild Order

When a tenant's `quotas.db` is corrupted, `DatabaseRecoveryService` uses the following order:

1. Preflight projected metadata before taking the quota rebuild lock or backing up `quotas.db`. If a queue projection maintenance service is available and the metadata projection is empty, try rebuilding that projection from snapshot/journal first. That projection rebuild can itself reconcile quota counts. A preflight failure fails quota recovery before entering the exclusive `quotas.db` backup step.
2. Acquire that tenant's exclusive quota rebuild lock and back up the corrupted database file.
3. Aggregate tenant and directory counts from the current metadata projection, counting only active statuses and excluding `DeadLettered` and `DeleteSucceeded`. A non-empty projection containing only inactive rows is valid and writes zero counts without scanning physical files.
4. If the metadata projection is empty and physical files exist, fall back to scanning physical directories and counting files. If both metadata and physical files are empty, succeed with zero counts.
5. Write rebuilt counts into the new database. This explicit destructive backup and rebuild does not recover previous configured limits from the backup. Only non-destructive projection quota reconciliation preserves existing configured and disabled entries and removes stale default rows. After a successful metadata-based rebuild, release the quota rebuild lock before invoking the optional cleanup service reconciliation callback. Callback failures are logged.
6. If quota drift needs to be repaired without losing existing configuration, run non-destructive projection quota reconciliation explicitly during a maintenance window.

These quota recovery guarantees apply to the built-in `MetadataRepositoryQueueProjectionStore`, `DirectoryQuotaRepository`, and built-in maintenance store. Non-destructive projection quota reconciliation that preserves existing configured limits applies only to that built-in maintenance path. Custom `IQueueProjectionStore` or `IQuotaProjectionMaintenanceStore` implementations keep their own locking, backup, and write semantics, and no stronger guarantees are implied.

## Recovery Flow Diagram

```mermaid
flowchart TD
    A["Application startup"] --> B["DatabaseHealthCheckService"]
    B --> C{"Is the database healthy"}

    C -->|"Yes"| D["Normal startup"]
    C -->|"No"| E["DatabaseRecoveryService"]

    E --> F["Rebuild metadata.db"]
    F --> G["Prefer staged snapshot + queue.log rebuild"]
    G --> H{"Is the recovery result sufficient"}
    H -->|"Yes"| I["metadata projection recovery complete"]
    H -->|"No"| J["Fall back to exclusive backup and physical file scan"]

    I --> K["Rebuild quotas.db"]
    J --> K
    K --> L["Preflight metadata projection; if empty, optionally rebuild before quota lock"]
    L --> M["Acquire quota rebuild lock and back up quotas.db"]
    M --> N["Aggregate active metadata counts"]
    N --> O{"Is metadata empty and physical files exist"}
    O -->|"Yes"| P["Fall back to counting via physical directory scan"]
    O -->|"No"| Q["Write back active counts; inactive-only metadata is valid zero"]
    P --> R["Release quota lock before optional cleanup callback"]
    Q --> R
    R --> S["Run manual quota reconciliation as needed"]
```

## 12. How to Compensate When the Process Crashes but the Database Is Intact

This is not the same thing as "SQLite corruption".

This scenario is usually:

- The physical file was written successfully
- But the metadata was not yet fully flushed to SQLite
- The process exited suddenly

At this point the database file itself is not necessarily corrupted, but the projection may be incomplete.

### Solution

The system handles this through two compensation chains:

1. orphan file recovery
   - Repairs "there is a file on disk but the metadata is gone"

2. orphaned metadata cleanup
   - Repairs "the metadata is still there but the disk file is gone"

In other words, Locus today considers not only "how to recover from database corruption" but also "how to automatically converge when projections are inconsistent".

## 13. Background Services Overview

### `QueueEventProjectionService`

- Replays `queue.log`
- Updates metadata / quota projections
- Maintains the cursor
- Saves snapshots
- Optionally compacts the journal

### `BackgroundCleanupService`

- Cleans up completed files
- Reclaims files whose processing timed out
- Cleans up permanently failed files
- Deletes backup files left behind by corrupted databases
- Optimizes SQLite file space

### `OrphanedMetadataCleanupService`

- Cleans up stale metadata (projections whose physical file no longer exists)
- Runs on its own schedule so that long scans do not block the physical deletion of completed files

### `OrphanFileRecoveryService`

- Scans physical files that have no metadata
- Rebuilds the metadata
- Puts the file back into `Pending`

### `DatabaseHealthCheckService`

- Checks at startup whether SQLite is corrupted
- Automatically triggers a rebuild when necessary

## 14. Recommended Overall Mental Model

When understanding the current Locus architecture, the following mental model is the most recommended:

- The physical file layer is responsible for storing the real content
- `queue.log` is responsible for storing queue state transition facts
- SQLite is responsible for storing the currently queryable, schedulable, recoverable projection
- The memory layer is responsible for making the hot path fast enough

In other words:

- Content truth lives on volumes
- Queue truth lives in `queue.log`
- The current runtime view lives in the projection

## 15. Additional Notes

- Read-only deployments (such as a read-only application directory) must point all five writable locations at explicit writable paths: metadata via `WithMetadataDirectory`, quota via `WithQuotaDirectory`, queue via `WithQueueEventJournalOptions(options => options.QueueDirectory = ...)`, watchers via `WithFileWatcherConfigurationDirectory`, and source cleanup via `WithSourceCleanupOptions(options => options.DatabasePath = ...)`.
- A direct read relies on the metadata projection to locate the physical file
- Successful processing does not delete the file immediately; the file enters an independent durable delete stage
- A process crash can lose in-memory projections, but orphan recovery and queue replay help the system converge
- SQLite is still very important; its positioning has simply shifted from "the sole source of truth" to "the core projection layer"
