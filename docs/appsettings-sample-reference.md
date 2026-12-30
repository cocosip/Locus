# appsettings.sample.json Configuration Reference

This document corresponds to [appsettings.sample.json](../src/Locus/appsettings.sample.json) for Locus
2.3.0 and mirrors [appsettings.json](../samples/Locus.Sample.Console/appsettings.json). The `jsonc`
comments explain the role, defaults, sample overrides, and main trade-offs of each field.

## Usage Notes

- The configuration root node is `Locus`.
- Time types use the .NET `TimeSpan` string format, for example `00:05:00` means 5 minutes and
  `1.00:00:00` means 1 day.
- Booleans use `true` / `false`.
- The JSONC below is convenient for reading and maintaining the explanations. The sample files use
  plain JSON for portability, so treat
  [appsettings.sample.json](../src/Locus/appsettings.sample.json) and
  [appsettings.json](../samples/Locus.Sample.Console/appsettings.json) as authoritative.
- The current sample leans toward high-throughput image writes and directory imports. `AckMode = Async`,
  `ForceFlushAfterWrite = false` for `vol-001`, and the tuned queue, batch, timeout, and cache values are
  intentional throughput overrides. If production cares more about flush behavior after a successful
  return, switch back to the conservative values described in the comments.
- Upgrading from 2.2.3 requires no new JSON key. The only public key added in 2.3.0 is
  `QueueEventJournal.MaxConcurrentTenantProjections`, which defaults to `1` and is already present in
  both samples. `DefaultTenantQuota` is nullable, its code default is `null` (leave the persisted global
  quota untouched), `0` means unlimited, a positive value sets the global limit, and the sample uses
  `1000000`.

When `LocusOptions` or any child `Options` structure it references changes, update the following in sync:

- [appsettings.sample.json](../src/Locus/appsettings.sample.json)
- [appsettings.json](../samples/Locus.Sample.Console/appsettings.json)
- [appsettings-sample-reference.md](./appsettings-sample-reference.md)
- [README.md](../README.md)
- [storage-lifecycle-overview.md](./storage-lifecycle-overview.md)
- [statistics.md](./statistics.md)

## Defaults and Sample Overrides

The public code defaults below differ from the sample values. The sample uses these overrides on purpose
for throughput-oriented image ingestion.

- Core options. `AutoCreateTenants` defaults to `true` and is `false` in the sample.
  `DefaultTenantQuota` defaults to `null` and is `1000000` in the sample.
  `FailFastOnStartupRecoveryFailure` defaults to `false` and is `true` in the sample.
- MetadataRepository. `MaxQueueSize` defaults to `100000` and is `500000` in the sample.
  `DrainBatchSize` defaults to `2000` and is `8000`. `SoftMergeThresholdPercent` defaults to `90` and
  is `80`. `StartupLoadBatchSize` defaults to `2000` and is `8000`.
  `ShutdownDrainTimeoutSeconds` defaults to `30` and is `180`. `PersistenceIntervalSeconds` defaults
  to `2` and is `1`.
- StoragePool. `CompletionGuardStripeCount` defaults to `256` and is `4096`. Other StoragePool values
  match the code defaults.
- QueueEventJournal. `AckMode` defaults to `Durable` and is `Async`. `Linger` defaults to
  `00:00:00.001` and is `00:00:00.005`. `MaxBatchRecords` defaults to `16` and is `32`.
  `MaxBatchBytes` defaults to `262144` and is `1048576`. `WriterIdleTimeout` defaults to `00:00:30`
  and is `00:02:00`. `BalancedFlushWindow` defaults to `00:00:00.005` and is `00:00:00.008`.
  `MaxRecordsPerTenantPerCycle` defaults to `64` and is `1024`. `MaxTenantsPerCycle` defaults to `8`
  and is `32`. `BusyCycleDelay` defaults to `00:00:00.500` and is `00:00:00.100`.
  `IdleCycleDelay` defaults to `00:00:05` and is `00:00:03`. `MaxProjectionTimePerCycle` defaults to
  `00:00:02` and is `00:00:05`. `AutomaticSnapshotInterval` defaults to `00:15:00` and is `00:05:00`.
  `MinBytesBeforeAutomaticSnapshot` defaults to `1048576` and is `8388608`.
  `MinBytesBeforeCompaction` defaults to `4194304` and is `33554432`.
  `MaxConcurrentTenantProjections` defaults to `1` in both code and sample.
- Sqlite. `CacheSizeKb` defaults to `-4000` and is `-32768` in the sample. `BusyTimeoutMs` defaults
  to `5000` and is `30000`.
- RetryPolicy. `MaxRetryCount` defaults to `3` and is `5`. `InitialRetryDelay` defaults to
  `00:00:05` and is `00:00:03`. `MaxRetryDelay` defaults to `00:05:00` and is `00:10:00`.
- Volumes. `InitialDelayMs` defaults to `2000` and is `1000`. `HealthCheckDelayMs` defaults to `500`
  and is `1000`. `ForceFlushAfterWrite` defaults to `true`, is `false` for `vol-001`, and stays
  `true` for `vol-002`.
- FileWatchers. `FilePatterns` defaults to `[]` and the sample lists common image patterns. An omitted
  or empty list matches all files, including extensionless ones; explicit patterns are used without a
  prepended wildcard, and an explicitly configured `"*"` still matches all files. The
  first watcher sets `PollingInterval` to `00:00:20` instead of `00:00:30`, `MinFileAge` to
  `00:00:03` instead of `00:00:05`, `MaxFileSizeBytes` to `536870912` instead of `0`,
  `FileStabilityCheckDelay` to `00:00:00.200` instead of `00:00:00.100`, and
  `SkipStabilityCheckAfterAge` to `00:02:00` instead of `00:01:00`. The second watcher enables
  `MultiTenantMode` and `AutoCreateTenantDirectories`, keeps the default polling interval and
  `MinFileAge`, and shares the sample pattern, size, stability delay, and age overrides.
  `MoveToDirectory` is omitted because `PostImportAction` is `Delete`, and `CreatedAt` and
  `UpdatedAt` are runtime-managed timestamps also omitted from the sample.
- OrphanRecoveryOptions. `Enabled` defaults to `false` and is `true`. `RunOnStartup` defaults to
  `false` and is `true`. `RecoveryInterval` defaults to `06:00:00` and is `00:15:00`. `InitialDelay`
  defaults to `00:00:10` and is `00:03:00`.
- CleanupOptions. `CleanupInterval` defaults to `01:00:00` and is `00:10:00`. `InitialDelay` defaults
  to `00:01:00` and is `00:03:00`. `ProcessingTimeout` defaults to `00:30:00` and is `00:20:00`.
  `FailedFileRetentionPeriod` defaults to `3.00:00:00` and is `1.00:00:00`.
  `CleanupBatchSizePerTenant` defaults to `500` and is `5000`. `MaxOrphanFilesPerRun` defaults to
  `5000` and is `20000`. `OrphanRebuildLookupCacheSize` defaults to `8192` and is `32768`.
  `DatabaseOptimizationPauseBetweenBatches` defaults to `00:00:00.200` and is `00:00:00.500`.
- List options. `Volumes`, `Tenants`, `FileWatchers`, and `CleanupOptions.RetiredVolumes` default to
  empty lists. The sample supplies two volumes, three tenants, two watchers, and one retired-volume
  example. `SourceCleanup`, `FileWatcherOptions`, `Statistics`, and the remaining fields match code
  defaults.

## Complete Configuration Example (JSONC Annotated)

```jsonc
{
  "Locus": {
    // Metadata root directory. Projection data such as each tenant's metadata.db is written here. A relative
    // or absolute path may be used; relative paths resolve against the application working directory.
    "MetadataDirectory": "./locus-metadata",

    // Quota data root directory. Each tenant's quota database is written to
    // {QuotaDirectory}/{tenantId}/quotas.db.
    "QuotaDirectory": "./locus-quota",

    // FileWatcher runtime configuration directory. FileWatcherOptionsManager saves the watcher global options
    // here, and FileWatcherAutoManager keeps the root auto-management configuration in the
    // "auto-manager" subdirectory below it.
    "FileWatcherConfigurationDirectory": "./locus-watchers",

    // Source file post-processing queue. Before import, an Importing reservation is written first; after a
    // successful import it becomes a Delete/Move post-processing task or a Keep suppression record. Completed
    // Delete/Move tasks are deleted immediately, and terminal Keep/Failed records are pruned in batches by
    // retention period, avoiding unbounded SQLite growth during continuous imports. The worker only executes
    // tasks, pruning, and database optimization when this configuration has Enabled=true, the persisted
    // FileWatcherOptions.Enabled=true, and at least one enabled watcher configuration exists.
    "SourceCleanup": {
      // Whether to enable durable source file post-processing. When false, the source-cleanup store/worker is
      // not registered, and the Watcher uses the original synchronous post-processing and imported-files
      // state path.
      "Enabled": true,

      // Path of the durable cleanup SQLite database. Do not place it inside NuGet package content or a
      // temporary publish directory.
      "DatabasePath": "./locus-watchers/source-cleanup.db",

      // Interval at which the worker scans for due tasks.
      "PollingInterval": "00:00:05",

      // Number of Delete/Move/recovery tasks executed concurrently.
      "MaxConcurrentActions": 2,

      // Upper limit on concurrent in-flight tasks (Importing/Pending/Retrying/MovePending). When the limit is
      // reached, the watcher defers that file without writing it to Locus and the scan continues with other
      // files. The deferred file is reconsidered on a later scan. Keep/Failed terminal suppression records
      // do not consume this capacity and are pruned separately by TerminalJobRetentionPeriod.
      "MaxActiveJobs": 10000,

      // How long Keep/Failed terminal records are retained. After pruning on expiry, the same path with the
      // same content is no longer suppressed by that record; if the source file is still in the watcher
      // directory, later scans may import it again.
      "TerminalJobRetentionPeriod": "1.00:00:00",

      // How long an Importing reservation may go without being updated before it is considered interrupted by
      // the process. The next time the Watcher scans the same path it resets the reservation and imports
      // again; reservation rows whose source file has disappeared and which the Watcher can no longer scan
      // are pruned by the worker after exceeding TerminalJobRetentionPeriod. Neither path deletes or moves a
      // source file whose import has not been confirmed successful.
      "ImportReservationTimeout": "00:10:00",

      // Whether to periodically run VACUUM on source-cleanup.db to return pages freed by pruning.
      "EnableDatabaseOptimization": true,

      // Minimum interval between two SQLite VACUUM runs.
      "DatabaseOptimizationInterval": "1.00:00:00",

      // Maximum number of expired Keep/Failed records or abandoned Importing reservations to prune per round,
      // limiting the database work of a single round.
      "TerminalPruneBatchSize": 5000
    },

    // Watcher global scheduling defaults. Used only as initial values when the runtime options file does not
    // yet exist; an already persisted file-watcher-options.json takes precedence.
    "FileWatcherOptions": {
      // Whether to globally enable the Watcher background service.
      "Enabled": true,

      // Default scan interval used when a Watcher has no PollingInterval configured.
      "DefaultPollingInterval": "00:00:30",

      // Allowed minimum and maximum scan interval.
      "MinimumPollingInterval": "00:00:05",
      "MaximumPollingInterval": "01:00:00",

      // Interval for re-checking the configuration while globally disabled.
      "DisabledCheckInterval": "00:01:00",

      // Maximum number of scans for different Watchers running at the same time. The same Watcher never
      // re-enters; different Watchers can run independently within this limit.
      "MaxParallelWatcherScans": 4
    },

    // Whether to automatically create a tenant on first access to an unknown tenant. false: tenants must be
    // provisioned or created manually, which is safer for production. true: suitable for samples, tests, or
    // scenarios that explicitly allow dynamic tenants.
    "AutoCreateTenants": false,

    // Global default tenant file count quota applied at startup. 0 means unlimited; greater than 0 means the
    // maximum allowed number of files; negative values are rejected at startup. When the key is omitted (or
    // bound as null), the persisted global quota is left untouched, so nesting this configuration under a
    // shared appsettings file does not overwrite a limit that an operator changed at runtime.
    "DefaultTenantQuota": 1000000,

    "MetadataRepository": {
      // Whether to enable background write-behind persistence after metadata writes. When true, the hot
      // path updates memory and per-tenant queues first, then a background loop batch-writes to SQLite.
      // Reads that need SQLite consistency (cold-state writes, paged listings, snapshots, import-operation
      // lookups, and unresolved orphan path lookups) drain only the target tenant. Snapshot capture,
      // paging, import-operation lookup, and orphan path lookup fail closed if that tenant drain fails.
      // When false, persistence runs inline on the caller path and queue admission and background retry
      // are bypassed. Default true.
      "EnableBackgroundPersistence": true,

      // Maximum depth of the global primary background persistence queue and also the global admission
      // limit for all tenants' coalesced secondary maps, which store the latest state per file key. New-key
      // callers wait for coalesced admission before the in-memory cache changes, while keys already
      // coalesced or with outstanding persistence bypass that wait. Once the primary queue depth reaches
      // SoftMergeThresholdPercent of this value, writes for a key already in the coalesced map merge into
      // that latest state. Failed SQLite batches are requeued by coalescing without capacity enforcement,
      // so retry entries can exceed the secondary admission limit. The effective DrainBatchSize is capped
      // at MaxQueueSize. Raising it absorbs larger write peaks at higher memory use, and lowering it
      // applies backpressure sooner. Default 100000. Sample 500000.
      "MaxQueueSize": 500000,

      // Global operation budget for one fair drain batch across tenants. Tenants are visited round-robin
      // and each gets a bounded share of this budget, then tenants with remaining work are requeued for
      // another batch. The effective value is capped at MaxQueueSize. Raising it improves batch write
      // throughput but increases the SQLite work time of one batch. Default 2000. Sample 8000.
      "DrainBatchSize": 8000,

      // Primary queue depth threshold as a percentage of MaxQueueSize. At or above this depth, writes for
      // a file key that already has a coalesced secondary entry merge into that latest state instead of
      // entering the primary queue. Value range is 1-100. Lower merges earlier and higher stays closer to
      // merging only under pressure. Default 90. Sample 80.
      "SoftMergeThresholdPercent": 80,

      // Batch size for loading the active file index from SQLite at startup. Raising it shortens recovery
      // time with a large amount of active data, but increases per-batch memory and database pressure.
      "StartupLoadBatchSize": 8000,

      // Maximum number of seconds to wait for the background persistence queue to drain during graceful
      // shutdown. Raising it reduces the chance of orphan files caused by unpersisted metadata at shutdown.
      "ShutdownDrainTimeoutSeconds": 180,

      // Check interval of the background persistence loop when there are no new events, in seconds. Smaller
      // values persist merged writes sooner; larger values wake the background less often while idle.
      "PersistenceIntervalSeconds": 1
    },

    "StoragePool": {
      // Number of shards for completion deduplication protection. With high concurrency completing different
      // fileKeys, a larger value reduces lock contention.
      "CompletionGuardStripeCount": 4096,

      // Batch size for synchronously reclaiming timed-out Processing files when fetching pending files
      // returns empty. 0 means this empty-queue path performs no synchronous reclaim.
      "EmptyQueueTimedOutReclaimBatchSize": 32,

      // Batch size for progressively reclaiming timed-out Processing files in the background while pending
      // files can still be fetched normally. 0 disables this kind of background progressive reclaim.
      "BackgroundTimedOutReclaimBatchSize": 8,

      // Minimum interval between two background timed-out reclaims for the same tenant.
      "TimedOutReclaimCooldown": "00:00:30",

      // Whether to enable low-frequency background timed-out reclaim. true allows timed-out Processing files
      // to gradually return to Pending even while the queue is not empty.
      "EnableBackgroundTimedOutReclaim": true
    },

    "Statistics": {
      // Whether to enable in-process statistics aggregation in Locus. false: a no-op recorder is registered,
      // so the hot path only keeps a very low-cost call; off by default. true: aggregates write, read, take,
      // SQLite persistence, watcher, and other statistics in memory by time window.
      "Enabled": false,

      // Size of a single statistics time bucket. Used to assign events to fixed windows, for example 00:05:00
      // means aggregation in 5-minute windows. File writes, takes, watcher imports, and similar are usually
      // better observed as minute-level trends rather than second-level jitter.
      "WindowSize": "00:05:00",

      // Retention duration of in-memory statistics buckets. When the query range exceeds this duration, older
      // buckets may already have been pruned.
      "Retention": "01:00:00",

      // Maximum number of time bucket and dimension combinations kept for in-process statistics. Once the
      // limit is reached, new combinations are dropped while existing ones keep aggregating, avoiding
      // unbounded memory growth from high-cardinality dimensions.
      "MaxSeries": 16384,

      "Output": {
        // Whether Locus itself periodically outputs a statistics summary. Requires Statistics.Enabled=true.
        // When false, the host application can query through ILocusStatisticsReader and output it itself.
        // When true, Locus registers a background output service that queries QueryWindow by Interval and
        // writes to the configured sink.
        "Enabled": false,

        // Output target. Currently only Logging is supported built-in.
        "Sink": "Logging",

        // Locus self-output interval.
        "Interval": "00:01:00",

        // Time range covered by each statistics output. The default looks at the most recent 15 minutes,
        // which reflects file processing throughput trends more smoothly.
        "QueryWindow": "00:15:00",

        // Whether to output all-zero empty statistics summaries.
        "IncludeEmptySnapshots": false
      },

      "Dimensions": {
        // Whether to keep the tenant_id dimension. Defaults to false to avoid high cardinality and extra
        // memory usage when the number of tenants is large.
        "TenantId": false,

        // Whether to keep the volume_id dimension.
        "VolumeId": true,

        // Whether to keep the watcher_id dimension.
        "WatcherId": true,

        // Whether to keep the operation dimension.
        "Operation": true
      }
    },

    "QueueEventJournal": {
      // Durable queue root directory. Each tenant maintains queue.log, state, cursor, snapshot, and other
      // files here.
      "QueueDirectory": "./locus-queue",

      // Whether to enable the durable queue journal. Production is advised to keep true. Disabling requires
      // AllowLegacyNonJournalMode=true and EnableProjection=false, and validation rejects other combinations.
      "Enabled": true,

      // Whether to allow the legacy non-journal execution path. Only for compatibility or testing; normal
      // deployments should keep false to avoid bypassing the journal durability/recovery model.
      "AllowLegacyNonJournalMode": false,

      // Whether to enable the background projection service. When true, queue.log is continuously
      // projected to metadata and quota SQLite and in-memory state. When false, projection is not run,
      // and this setting must be false when Enabled is false.
      "EnableProjection": true,

      // Encoding format used for new or empty journals. BinaryV1 is the recommended length-prefixed
      // format with CRC protection and better throughput and allocation behavior. JsonLines is a text
      // format mainly for compatibility with older journals or manual troubleshooting. Existing non-empty
      // queue.log files are auto-detected and keep their format, and records are never mixed within one
      // file. Default BinaryV1.
      "JournalFormat": "BinaryV1",

      // Acknowledgment policy for journal appends. Every mode enqueues to the per-tenant writer with
      // MaxPendingRequests backpressure and micro-batching. Durable flushes the append stream to disk
      // before the append returns. Balanced writes and acknowledges, then defers the disk flush only while
      // more requests are queued within BalancedFlushWindow, and flushes before acknowledgment when the
      // queue drains or the window elapses. Async returns as soon as the request is enqueued, before the
      // background writer writes or flushes, and later write failures are reported through logs and
      // metrics instead of the caller. Device-level power-loss behavior still depends on the OS, storage
      // hardware, and other settings. The sample selects Async for throughput, and the default is Durable.
      "AckMode": "Async",

      // Debounce interval for persisting queue.state.json after accepted journal appends. The debounced
      // pass also flushes any pending append stream before saving state. Durable mode still flushes the
      // journal before acknowledging the caller. Setting it to 00:00:00 saves state immediately after every
      // append at the cost of more I/O.
      "StateFlushDebounce": "00:00:01",

      // Maximum time a single-tenant writer waits to merge micro-batches when it detects a backlog. Larger
      // values make batching easier but worsen per-record latency; image burst writes can raise it
      // appropriately.
      "Linger": "00:00:00.005",

      // Maximum number of records merged into a single journal append micro-batch.
      "MaxBatchRecords": 32,

      // Maximum number of serialized bytes merged into a single journal append micro-batch.
      "MaxBatchBytes": 1048576,

      // Maximum number of append requests that may be queued per tenant. When the queue is full, append
      // applies backpressure to callers (it waits instead of growing memory without bound); in Async mode a
      // successful return may also briefly wait due to backpressure.
      "MaxPendingRequests": 100000,

      // How long a single-tenant writer may stay idle before closing its long-lived FileStream. Raising it
      // reduces how often files are opened; lowering it reduces handles held by idle tenants.
      "WriterIdleTimeout": "00:02:00",

      // Only effective when AckMode=Balanced. It is the window used to defer a disk flush while more
      // append requests are queued. When the writer has no queued requests or the window has elapsed, it
      // flushes before acknowledging. A larger window favors merged flushes but can leave more data
      // unflushed in OS or memory buffers if the process stops. Default 5 ms. Sample 8 ms.
      "BalancedFlushWindow": "00:00:00.008",

      // Maximum number of journal records the projector projects for a single tenant per round. It also
      // bounds journal batch reads during replay and rebuild. Must be greater than zero. Default 64.
      // Sample 1024.
      "MaxRecordsPerTenantPerCycle": 1024,

      // Maximum number of tenants scheduled by the projector per round. Must be greater than zero.
      // Default 8. Sample 32.
      "MaxTenantsPerCycle": 32,

      // Maximum number of tenant projections that may run concurrently within one round. The default 1
      // keeps sequential scheduling. Values greater than 1 opt into bounded cross-tenant concurrency so a
      // tenant blocked by a synchronous call such as SQLite does not stall independent tenants. Each
      // tenant is still serialized by its own projection lock, MaxTenantsPerCycle limits how many tenants
      // start in a round, MaxProjectionTimePerCycle is checked before scheduling another tenant, and
      // tenant order rotates across rounds. Already started projections finish before the round ends.
      // Must be greater than zero.
      "MaxConcurrentTenantProjections": 1,

      // Delay after a projection round that made progress or had a tenant failure when no immediate
      // backlog continuation applies. When backlog remains and no tenant failed, the loop yields and
      // continues without this delay. Smaller values retry faster but wake the background CPU and I/O
      // more often. Default 500 ms. Sample 100 ms.
      "BusyCycleDelay": "00:00:00.100",

      // Delay when a projection round did not advance any tenant, had no tenant failure, and left no
      // immediate backlog. Default 5 seconds. Sample 3 seconds.
      "IdleCycleDelay": "00:00:03",

      // Time budget for scheduling work in one projection round. Used with MaxRecordsPerTenantPerCycle
      // and MaxTenantsPerCycle to prevent one busy tenant from occupying the projection loop. When the
      // budget is reached, no new tenant starts in that round while already started projections finish
      // before the round returns. Must be greater than zero. Default 2 seconds. Sample 5 seconds.
      "MaxProjectionTimePerCycle": "00:00:05",

      // After the same starting journal offset fails this many times, the projector replays that batch
      // record by record. Records that still fail are written to
      // <QueueDirectory>/<tenant>/projection.deadletter.jsonl and the cursor advances past them. Deferred
      // records, such as an Accepted write still in flight or a file whose existence cannot be checked,
      // are retried on a later cycle instead of being dead-lettered. Larger values keep retry
      // opportunities longer and smaller values isolate poison records faster. Must be greater than
      // zero. Default 5.
      "MaxProjectionAttemptsPerRecord": 5,

      // Whether to automatically refresh a tenant snapshot after projection reaches the current journal
      // tail and the snapshot refresh conditions are met. Snapshots reduce journal replay cost at startup
      // or recovery, and a valid snapshot is required to rebuild after journal compaction. Default true.
      "EnableAutomaticSnapshots": true,

      // Elapsed-time trigger for the next automatic snapshot when journal progress exists. A snapshot is
      // refreshed when no snapshot exists, the cursor is behind the snapshot, projected bytes since the
      // snapshot reach MinBytesBeforeAutomaticSnapshot, or this interval has elapsed with new progress.
      // Setting it to 00:00:00 refreshes on any new progress at the journal tail. Default 15 minutes.
      // Sample 5 minutes.
      "AutomaticSnapshotInterval": "00:05:00",

      // Newly projected bytes threshold that triggers an automatic snapshot at the journal tail. This
      // threshold and AutomaticSnapshotInterval are alternative triggers, so a timer refresh can occur
      // even below this byte count. Default 1 MiB. Sample 8 MiB.
      "MinBytesBeforeAutomaticSnapshot": 8388608,

      // Whether to enable compaction of the already-projected journal prefix after a snapshot is
      // published. Compaction runs only when this is true, projection reaches the journal tail, the
      // internal snapshot block shadow mode is off, and projected bytes since the current journal base
      // offset reach MinBytesBeforeCompaction. A failed or missing snapshot publication prevents
      // compaction for that round. Default true.
      "EnableCompaction": true,

      // Minimum projected bytes since the current journal base offset before compaction is considered.
      // The comparison uses offsets from the current compaction base, not a lifetime total. Default 4 MiB.
      // Sample 32 MiB.
      "MinBytesBeforeCompaction": 33554432
    },

    // Whether to check metadata/quota database health at startup.
    "EnableDatabaseHealthCheck": true,

    // Whether to automatically attempt rebuild/recovery when the startup health check finds a corrupted
    // database.
    "AutoRecoverCorruptedDatabasesOnStartup": true,

    // Whether to fail application startup after automatic recovery fails. true: prevents the system from
    // continuing to run with corrupted databases; false: logs the error and continues starting.
    "FailFastOnStartupRecoveryFailure": true,

    "Sqlite": {
      // SQLite journal mode. WAL is recommended for normal operation because it supports concurrent
      // readers with one writer. Accepted values are WAL, DELETE, TRUNCATE, PERSIST, MEMORY, and OFF.
      // For quota repository connections and the metadata projection rebuild staging connection, OFF is
      // replaced with DELETE so those transactions retain rollback behavior. Other connections keep the
      // configured mode. This replacement does not make those connections power-loss safe. Default WAL.
      "JournalMode": "WAL",

      // SQLite synchronous mode. Accepted values are OFF, NORMAL, FULL, EXTRA, and numeric 0-3. NORMAL
      // gives better throughput and is suitable for most WAL deployments, though recent commits can still
      // be lost after an OS crash or power loss according to SQLite durability semantics. FULL and EXTRA
      // increase synchronization work at higher I/O cost. OFF is not recommended for production. Default
      // NORMAL.
      "SynchronousMode": "NORMAL",

      // SQLite page cache size. A negative number means the unit is KB; a positive number means pages. -32768
      // means about a 32MB cache per connection.
      "CacheSizeKb": -32768,

      // Maximum number of milliseconds to wait while the database is held by another writer.
      "BusyTimeoutMs": 30000,

      // Whether to run PRAGMA wal_checkpoint(PASSIVE) after each committed metadata or quota batch.
      // When false, throughput is usually better. When true, WAL growth is reduced at the cost of extra
      // per-batch I/O. Default false.
      "CheckpointAfterBatch": false
    },

    "RetryPolicy": {
      // Maximum number of failed processing attempts before a file becomes PermanentlyFailed. Each
      // MarkAsFailed call increments RetryCount, and reaching this count sets PermanentlyFailed. Default 3.
      // Sample 5.
      "MaxRetryCount": 5,

      // Wait time before the first retry. With exponential backoff it is the base delay, otherwise it is
      // the fixed retry delay. Default 5 seconds. Sample 3 seconds.
      "InitialRetryDelay": "00:00:03",

      // Whether to use exponential backoff. When true, subsequent retry intervals increase gradually.
      "UseExponentialBackoff": true,

      // Maximum retry interval allowed by exponential backoff. It has no effect when exponential backoff
      // is disabled. Default 5 minutes. Sample 10 minutes.
      "MaxRetryDelay": "00:10:00"
    },

    "Volumes": [
      {
        // Unique storage volume ID. Metadata records the VolumeId of each file, so consider historical data
        // before changing or removing it.
        "VolumeId": "vol-001",

        // Storage volume mount path. A LocalFileSystem volume writes physical files under this directory.
        "MountPath": "./storage/volume-1",

        // Volume type. The public sample currently uses LocalFileSystem.
        "VolumeType": "LocalFileSystem",

        // File directory sharding depth. 0: no sharding; 1: one level 00-ff; 2: two levels 00/00-ff/ff; 3:
        // three levels. 2 is recommended for large file counts to avoid too many files in a single directory.
        "ShardingDepth": 2,

        // Milliseconds to wait after application startup before the first health check. Network disks, K8s
        // PVCs, and similar may need a longer mount preparation time.
        "InitialDelayMs": 1000,

        // Milliseconds between health check retries while the volume is not ready.
        "HealthCheckDelayMs": 1000,

        // FileStream write buffer size, in bytes.
        "WriteBufferSize": 131072,

        // Pooled buffer size used when copying from an input stream to the volume, in bytes.
        "CopyBufferSize": 262144,

        // Whether to request an OS and storage-device flush after writing a file. When false, throughput
        // is better but bytes may remain in OS or device caches after a successful return. When true,
        // Locus requests a flush at a higher I/O cost. Hardware, OS cache, and volume configuration all
        // affect power-loss behavior. The sample sets this to false for vol-001 and true for vol-002.
        "ForceFlushAfterWrite": false
      },
      {
        "VolumeId": "vol-002",
        "MountPath": "./storage/volume-2",
        "VolumeType": "LocalFileSystem",
        "ShardingDepth": 2,
        "InitialDelayMs": 1000,
        "HealthCheckDelayMs": 1000,
        "WriteBufferSize": 131072,
        "CopyBufferSize": 262144,

        // This volume uses true to demonstrate stronger flush behavior at a higher I/O cost.
        "ForceFlushAfterWrite": true
      }
    ],

    "Tenants": [
      {
        // Tenant ID provisioned at startup.
        "TenantId": "tenant-001",

        // Whether to enable this tenant. When false, operations such as file writes/reads should be rejected.
        "Enabled": true,

        // Tenant-specific file count quota applied at startup. Positive values set a tenant-specific
        // limit. 0 clears the tenant-specific limit so the tenant falls back to the global quota. null
        // (omitted) leaves any persisted tenant-specific quota untouched and also falls back to the global
        // quota when none exists. Negative values are rejected.
        "Quota": 2000000
      },
      {
        "TenantId": "tenant-002",
        "Enabled": true,
        "Quota": 1000000
      },
      {
        "TenantId": "tenant-disabled",
        "Enabled": false,
        "Quota": null
      }
    ],

    "FileWatchers": [
      {
        // Unique watcher ID, used for registration, logging, and runtime management.
        "WatcherId": "watcher-vip-tenant-001",

        // Tenant ID bound in single-tenant mode. Must point to an existing tenant when MultiTenantMode=false;
        // usually left empty when MultiTenantMode=true.
        "TenantId": "tenant-001",

        // false: the entire WatchPath belongs to TenantId. true: first-level subdirectories of WatchPath are
        // recognized as tenant IDs, for example ./watch/shared/tenant-001.
        "MultiTenantMode": false,

        // In multi-tenant mode, whether to automatically create watcher subdirectories for tenants that
        // already exist in the system. Usually keep false in single-tenant mode.
        "AutoCreateTenantDirectories": false,

        // Cache duration of the tenant list when automatically creating/discovering tenant directories.
        "AutoCreateTenantDirectoriesCacheTtl": "00:01:00",

        // Watch root directory.
        "WatchPath": "./watch/vip/tenant-001",

        // Whether to enable this watcher.
        "Enabled": true,

        // Whether to scan subdirectories recursively.
        "IncludeSubdirectories": true,

        // Allowed file name patterns for import. An omitted or empty list matches all files, including
        // extensionless ones. Explicit patterns are used without a prepended wildcard, and an explicitly
        // configured "*" matches all files. Here it is limited to common image formats.
        "FilePatterns": [
          "*.jpg",
          "*.jpeg",
          "*.png",
          "*.webp",
          "*.tif",
          "*.tiff",
          "*.bmp"
        ],

        // How to handle the source file after a successful import. Delete: delete the source file; Move: move
        // it to MoveToDirectory; Keep: keep the source file. Using Move also requires MoveToDirectory to be
        // configured.
        "PostImportAction": "Delete",

        // After Delete/Move retries are exhausted, source files still matching the original fingerprint are
        // moved into a watcher subdirectory under this directory. When unset, failed jobs become terminal
        // suppression records instead of moving the source file.
        "SourceCleanupFailureDirectory": "./locus-source-failed",

        // Directory scan interval.
        "PollingInterval": "00:00:20",

        // Maximum import size per file in bytes. 0 means unlimited.
        "MaxFileSizeBytes": 536870912,

        // Minimum time a file must exist before it may be imported, used to skip files that are still being
        // written.
        "MinFileAge": "00:00:03",

        // Second probe delay of the stability check. A value less than or equal to 0 disables the delayed
        // probe.
        "FileStabilityCheckDelay": "00:00:00.200",

        // Once a file's age exceeds this threshold, the delayed stability check is skipped and only an
        // accessibility check is performed.
        "SkipStabilityCheckAfterAge": "00:02:00",

        // Maximum concurrent imports for a single watcher. Raising it improves throughput but also increases
        // disk and CPU pressure.
        "MaxConcurrentImports": 4,

        // Maximum attempts after a Delete/Move post-processing failure. Retries only re-run post-processing
        // and never write to the storage pool again.
        "MaxPostImportActionRetryCount": 5,

        // Post-processing retries use exponential backoff; below are the initial delay and the maximum delay.
        "PostImportActionRetryInitialDelay": "00:00:05",
        "PostImportActionRetryMaxDelay": "00:05:00",

        // Whether to throttle expiry pruning of imported history.
        "EnableImportedFilesPruneThrottle": true,

        // Minimum interval between two expiry prunes of imported history.
        "ImportedFilesPruneInterval": "00:05:00",

        // Whether to debounce persistence of imported history.
        "EnableImportedFilesHistoryFlushDebounce": true,

        // Minimum interval between two persistences of imported history.
        "ImportedFilesHistoryFlushInterval": "00:00:02"
      },
      {
        "WatcherId": "watcher-all-regular-tenants",

        // A multi-tenant watcher usually leaves this empty and infers the tenant from the first-level
        // subdirectory name.
        "TenantId": "",

        "MultiTenantMode": true,
        "AutoCreateTenantDirectories": true,
        "AutoCreateTenantDirectoriesCacheTtl": "00:01:00",
        "WatchPath": "./watch/shared",
        "Enabled": true,
        "IncludeSubdirectories": true,
        "FilePatterns": [
          "*.jpg",
          "*.jpeg",
          "*.png",
          "*.webp",
          "*.tif",
          "*.tiff",
          "*.bmp"
        ],
        "PostImportAction": "Delete",
        "SourceCleanupFailureDirectory": "./locus-source-failed",
        "PollingInterval": "00:00:30",
        "MaxFileSizeBytes": 536870912,
        "MinFileAge": "00:00:05",
        "FileStabilityCheckDelay": "00:00:00.200",
        "SkipStabilityCheckAfterAge": "00:02:00",
        "MaxConcurrentImports": 4,
        "MaxPostImportActionRetryCount": 5,
        "PostImportActionRetryInitialDelay": "00:00:05",
        "PostImportActionRetryMaxDelay": "00:05:00",
        "EnableImportedFilesPruneThrottle": true,
        "ImportedFilesPruneInterval": "00:05:00",
        "EnableImportedFilesHistoryFlushDebounce": true,
        "ImportedFilesHistoryFlushInterval": "00:00:02"
      }
    ],

    "OrphanRecoveryOptions": {
      // Whether to enable the orphan file recovery service. Orphan files usually mean physical files exist
      // but the metadata/quota projection is missing or inconsistent.
      "Enabled": true,

      // Whether to run one recovery round right after startup.
      "RunOnStartup": true,

      // Periodic orphan recovery scan interval. Must be greater than zero; disable the scan with
      // OrphanRecoveryOptions.Enabled=false instead of a zero interval.
      "RecoveryInterval": "00:15:00",

      // Wait time before the first recovery after startup, giving storage volume mounts and service
      // initialization a window.
      "InitialDelay": "00:03:00"
    },

    "CleanupOptions": {
      // Whether to enable the background cleanup hosted service.
      "Enabled": true,

      // Background cleanup main loop interval. Must be greater than zero; disable cleanup with
      // CleanupOptions.Enabled=false instead of a zero interval.
      "CleanupInterval": "00:10:00",

      // Wait time before the first cleanup after startup.
      "InitialDelay": "00:03:00",

      // Whether to clean up Processing files that have timed out. When true, files exceeding
      // ProcessingTimeout are reset back to Pending.
      "CleanupTimedOutFiles": true,

      // Whether to recursively clean up common junk files such as Thumbs.db, .DS_Store, desktop.ini, and
      // similar.
      "CleanupJunkFiles": true,

      // Minimum interval for the recursive junk file scan. null or 0 means scan on every cleanup round.
      "JunkFileCleanupInterval": "00:20:00",

      // A file is considered to have timed out when it stays in the Processing state longer than this.
      "ProcessingTimeout": "00:20:00",

      // How PermanentlyFailed files are handled after the retention period. Keep: keep in place and wait for
      // manual handling. MoveToDeadLetter: move to the DeadLetter area and remove from active quota. Delete:
      // physically delete and clean up metadata.
      "PermanentlyFailedDisposition": "MoveToDeadLetter",

      // Whether to clean up the *.corrupted.* backup files left behind during SQLite corruption recovery.
      "CleanupInvalidDatabaseBackups": true,

      // How long PermanentlyFailed files are retained before the disposition policy above is applied.
      "FailedFileRetentionPeriod": "1.00:00:00",

      "DeadLetter": {
        // Dead-letter root directory. Relative paths resolve under the corresponding storage volume
        // MountPath.
        "RootPath": ".deadletter",

        // Whether the dead-letter path includes the tenant ID.
        "IncludeTenantInPath": true,

        // Whether the dead-letter path includes an yyyyMMdd date partition.
        "IncludeDatePartition": true,

        // Sharding depth inside the dead-letter area.
        "ShardingDepth": 2
      },

      "RetiredVolumes": [
        {
          // Explicitly declare the IDs of retired historical volumes. Removing a volume from Volumes alone
          // does not automatically clean up historical metadata; undeclared unknown volumes are skipped
          // protectively.
          "VolumeId": "vol-retired-example",

          // How to handle metadata of a retired volume. Keep: keep metadata and continue skipping physical
          // cleanup involving this volume. PurgeMetadataOnly: clean up metadata/quota only, without touching
          // historical physical volumes.
          "Disposition": "Keep"
        }
      ],

      // Whether to clean up Completed files.
      "CleanupCompletedFiles": true,

      // Retention period for Completed files. 00:00:00 means they can be deleted on the next cleanup round.
      "CompletedFileRetentionPeriod": "00:00:00",

      // Whether to periodically optimize SQLite databases. Optimization reclaims space through maintenance
      // operations such as VACUUM and is relatively heavy I/O.
      "OptimizeDatabases": true,

      // Database optimization period, independent of CleanupInterval.
      "DatabaseOptimizationInterval": "1.00:00:00",

      // Cleanup batch size per tenant per round. Cold-state cleanup such as Completed / DeleteRequested /
      // PermanentlyFailed reads pages in batches of this size.
      "CleanupBatchSizePerTenant": 5000,

      // Maximum number of records scanned per round by "metadata orphan cleanup" (across all tenants). The
      // scan walks tenant metadata tables to confirm whether physical files still exist. It runs
      // independently (see OrphanMetadataCleanupInterval) and no longer blocks the physical deletion of
      // completed files. Each record costs "one index page read + one physical existence check", so this
      // value mainly limits the duration of a single round. With the (tenant_id, created_at, file_key)
      // covering index, about 200000 records take a few seconds. When the limit is reached the round ends and
      // the next round continues from the last position; setting it to 0 means unlimited (restoring the old
      // behavior). A non-zero value is rounded up to a multiple of 500: the resume position is saved per
      // "page", so a budget smaller than one page cannot advance the cursor. Negative values are rejected (an
      // ArgumentOutOfRangeException is thrown at startup) and do not degrade into "unlimited".
      "MaxOrphanMetadataScanPerRun": 200000,

      // Run period of the metadata orphan cleanup. This scan walks full tenant tables, so it is scheduled
      // separately; an overly long period lets "file already deleted, metadata left behind" accumulate
      // longer. With the default 200000 records per round + a 15-minute period, a tenant with millions of
      // rows can complete a full scan within a few hours. This switch is independent of
      // CleanupOptions.Enabled: disabling general cleanup does not disable orphan metadata reclaim along with
      // it. Setting it to 00:00:00 disables just this scan; negative values are rejected.
      "OrphanMetadataCleanupInterval": "00:15:00",

      // Per-round orphan file scan limit. A value less than or equal to 0 means unlimited.
      "MaxOrphanFilesPerRun": 20000,

      // Size of the physical path lookup cache during orphan recovery. 0 disables the cache.
      "OrphanRebuildLookupCacheSize": 32768,

      // During database optimization, how many tenant databases are processed per batch before pausing.
      "DatabaseOptimizationTenantBatchSize": 10,

      // Pause time between database optimization batches, used to reduce sustained I/O pressure.
      "DatabaseOptimizationPauseBetweenBatches": "00:00:00.500"
    }
  }
}
```

## Runtime Behavior Notes

- MetadataRepository admission and retry. Metadata write-behind has a global primary queue bounded by
  `MaxQueueSize` and a separate global admission limit of `MaxQueueSize` for all tenants' coalesced
  secondary maps. New file keys wait for coalesced admission before the in-memory cache changes, while
  keys already coalesced or with outstanding persistence bypass that wait. Cancellation is honored
  before mutation, and an accepted mutation enqueues persistence independently of the caller
  cancellation token. Failed SQLite batches are logged and requeued by coalescing without capacity
  enforcement, so retries are retained and newer coalesced state wins. Transient SQLite failures get a
  bounded number of retries with short connection-reopen delays before requeue, and corruption follows
  the backup and recovery path. `DrainBatchSize` is the global budget for one fair drain batch across
  round-robin tenants and is capped by `MaxQueueSize`.
- Queue acknowledgment and compaction. `MaxPendingRequests` backpressure applies before enqueue in
  every acknowledgment mode. `Durable` flushes before returning, `Balanced` writes and defers the disk
  flush only while more requests are queued within `BalancedFlushWindow`, and `Async` returns after
  enqueue before the writer writes or flushes and reports later write failures through logs and
  metrics. Compaction runs only when `EnableCompaction` is true, the internal snapshot block shadow
  mode is off, a projection batch reaches the journal tail, and projected bytes since the current
  journal base offset reach `MinBytesBeforeCompaction`. The projector captures and publishes a
  snapshot first, then compacts the journal up to that snapshot cursor. Automatic snapshots require
  `EnableAutomaticSnapshots` and a projection batch at the journal tail and happen when no snapshot
  exists, the cursor is behind the snapshot, projected bytes reach `MinBytesBeforeAutomaticSnapshot`,
  or `AutomaticSnapshotInterval` elapses with new progress. The byte and time thresholds are
  alternative triggers.
- SQLite durability and rollback. `Sqlite.JournalMode=OFF` is replaced with `DELETE` on quota
  repository connections and on the metadata projection rebuild staging connection so those
  transactions can roll back. Other connections do not use this replacement. The replacement preserves
  rollback behavior on those connections and does not make them power-loss safe. OS cache settings,
  storage hardware, `SynchronousMode`, and the remaining journal modes all affect crash behavior, so do
  not treat any single setting as a power-loss guarantee.

## Internal Experimental Paths

Several experimental code paths are internal to the assembly and cannot be set through `appsettings.json`
or configuration binding. `MetadataRepository.PrivateEmptyRebuildEnabled` is an internal benchmark flag
for an isolated fresh empty target. `MetadataRepository.DurableProjectionTrackingEnabled` is an internal
opt-in for persistent projection baseline tracking and is disabled by default.
`QueueEventJournalOptions.SnapshotBlockShadowMode` is an internal snapshot sidecar shadow switch that
accepts `raw` or `deflate` and disables journal compaction while active. The JSONC example intentionally
omits these switches. They are not public configuration keys, and normal deployments should not depend
on them.

## Quick Tuning Tips

- Safer flush behavior. Change `QueueEventJournal.AckMode` to `Durable` and set `ForceFlushAfterWrite`
  to `true` for critical volumes. Flush requests still depend on OS, storage hardware, and cache
  behavior and do not make separate databases or files transactional together.
- Throughput with deferred disk flushes. Use `AckMode = Balanced`, then tune `BalancedFlushWindow` based
  on load testing. The writer flushes before acknowledgment when the queue drains or the window elapses.
- Load testing or lower consistency requirements. `AckMode = Async` returns after enqueue and can lose
  unflushed or not-yet-written journal records if the process stops. Use it only when that behavior is
  acceptable.
- Stronger SQLite synchronization. Change `Sqlite.SynchronousMode` from `NORMAL` to `FULL` or `EXTRA` at
  the cost of lower write throughput. The `JournalMode=OFF` to `DELETE` replacement on quota and rebuild
  staging connections preserves rollback behavior there and is not a power-loss guarantee.
- Statistics are off by default. Enable `Statistics.Enabled` only when you need to observe write
  throughput, files taken, SQLite persistence volume, or watcher import volume over time windows.
- Dimensions affect memory usage and cardinality. When the number of tenants is large, keep
  `Statistics.Dimensions.TenantId = false`.
- If Locus should periodically write statistics summaries itself, enable `Statistics.Output.Enabled` as
  well as `Statistics.Enabled`. If the host application already has monitoring or log outputs, prefer
  fetching data through `ILocusStatisticsReader` and outputting it yourself.
- The default statistics settings favor observing file processing trends with 5-minute buckets, a
  1-minute self-output interval, a 15-minute output window, and 1 hour of retention. For more real-time
  fluctuation during troubleshooting, temporarily shorten `Statistics.WindowSize` and
  `Statistics.Output.QueryWindow`.
