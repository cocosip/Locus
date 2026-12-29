# appsettings.sample.json Configuration Reference

This document corresponds to [appsettings.sample.json](../src/Locus/appsettings.sample.json) for Locus
2.3.0 and uses `jsonc` comments to explain the role, usage, and main trade-offs of each field in the
configuration file.

## Usage Notes

- The configuration root node is `Locus`.
- Time types use the .NET `TimeSpan` string format, for example `00:05:00` means 5 minutes and
  `1.00:00:00` means 1 day.
- Booleans use `true` / `false`.
- The JSONC below is convenient for reading and maintaining the explanations; the actual runtime JSON
  does not support comments, so treat [appsettings.sample.json](../src/Locus/appsettings.sample.json)
  as authoritative.
- The current sample leans toward high-throughput image writes and directory imports:
  `AckMode = Async` and `ForceFlushAfterWrite = false` on some volumes are both throughput-first
  settings. If production cares more about durability semantics after a successful return, switch back
  to the safer values as described in the comments.

When `LocusOptions` or any child `Options` structure it references changes, update the following in sync:

- [appsettings.sample.json](../src/Locus/appsettings.sample.json)
- [appsettings.json](../samples/Locus.Sample.Console/appsettings.json)
- [appsettings-sample-reference.md](./appsettings-sample-reference.md)
- [README.md](../README.md)
- [storage-lifecycle-overview.md](./storage-lifecycle-overview.md)
- [statistics.md](./statistics.md)

## Complete Configuration Example (JSONC Annotated)

```jsonc
{
  "Locus": {
    // Metadata root directory. Projection data such as each tenant's metadata.db is written here. A relative
    // or absolute path may be used; relative paths resolve against the application working directory.
    "MetadataDirectory": "./locus-metadata",

    // Quota data root directory. Tenant/directory quota related SQLite data is written here.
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

      // Upper limit on concurrent in-flight tasks (Importing/Pending/Retrying/MovePending). Once the limit is
      // reached, the Watcher stops writing new files to Locus, skips the current round, and waits for a later
      // scan; this is the backpressure limit that protects SQLite. Keep/Failed terminal suppression records
      // do not consume this capacity; they are pruned separately by TerminalJobRetentionPeriod.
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
      // Whether to enable asynchronous persistence after metadata writes. true: the hot path updates
      // memory/queues first, then a background loop batch-writes to SQLite, giving better throughput. false:
      // closer to synchronous persistence, usually used only for troubleshooting or specific consistency
      // validation. With write-behind enabled, cold-state writes, paged listings, snapshots, and
      // import-operation lookups drain only the target tenant; snapshot capture and import-operation lookup
      // fail closed if that tenant drain fails.
      "EnableBackgroundPersistence": true,

      // Maximum capacity of the global primary background persistence queue. In addition to that separate
      // global primary limit, all tenants' secondary coalesced maps storing the latest state per file key
      // share one global admission limit of MaxQueueSize; retries requeued into a secondary map can exceed
      // that secondary admission limit. New-key callers can wait for admission before the in-memory cache is
      // published, while failed SQLite batches are requeued/coalesced so retries are retained. Raising it
      // absorbs larger write peaks; too small a value applies backpressure sooner; too large consumes more
      // memory.
      "MaxQueueSize": 500000,

      // Maximum number of metadata operations persisted per background drain round (also the global budget
      // for that round's fair per-tenant drain). Raising it improves batch write throughput but increases the
      // SQLite work time of a single round.
      "DrainBatchSize": 8000,

      // Once the primary queue depth reaches this percentage of MaxQueueSize, writes for a file key that
      // already has a coalesced secondary entry merge into that latest state. Value range 1-100; lower merges
      // earlier, higher stays closer to merging only under high pressure.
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
        // Whether Locus itself periodically outputs a statistics summary. false: the host application can
        // query actively through ILocusStatisticsReader and output it itself. true: registers a background
        // output service that queries QueryWindow by Interval and writes to the configured sink.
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

      // Whether to enable the durable queue journal. Production is advised to keep true; before disabling it,
      // legacy non-journal mode must also be explicitly allowed.
      "Enabled": true,

      // Whether to allow the legacy non-journal execution path. Only for compatibility or testing; normal
      // deployments should keep false to avoid bypassing the journal durability/recovery model.
      "AllowLegacyNonJournalMode": false,

      // Whether to enable the background projection service. true: queue.log is continuously projected to
      // metadata/quota SQLite and in-memory state. false: usually used only for very special maintenance
      // scenarios.
      "EnableProjection": true,

      // Encoding format used for new or empty journals. BinaryV1: recommended format, length prefix + CRC,
      // with better throughput and allocation behavior. JsonLines: text format, mainly for compatibility with
      // older journals or manual troubleshooting. An existing non-empty queue.log is auto-detected and
      // reused; the format is never mixed within the same file.
      "JournalFormat": "BinaryV1",

      // Acknowledgment policy for journal appends. Durable: returns only after writing and flushing, giving
      // the most reliable durability semantics after a successful return. Balanced: allows a short window of
      // merged flush after writing, with higher throughput and a very small risk window of unflushed data.
      // Async: returns as soon as it is enqueued, with the highest throughput, but a successful return does
      // not mean the journal has been persisted. The current sample chooses Async, favoring throughput/load
      // testing; production should usually evaluate Durable or Balanced first.
      "AckMode": "Async",

      // Debounce interval for persisting queue.state.json. This only affects how often the state file is
      // refreshed and does not change the semantics of confirming only after a journal flush in Durable mode.
      // Setting it to 00:00:00 refreshes the state file immediately after every append, at the cost of more
      // I/O.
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

      // Only effective when AckMode = Balanced; it is the maximum delay before a flush after writing. A
      // larger window favors merged flushes, but also enlarges the risk window of unflushed data if the
      // process crashes.
      "BalancedFlushWindow": "00:00:00.008",

      // Maximum number of journal records the projector projects for a single tenant per round. Must be
      // greater than zero.
      "MaxRecordsPerTenantPerCycle": 1024,

      // Maximum number of tenants the projector handles per round. Must be greater than zero.
      "MaxTenantsPerCycle": 32,

      // Maximum number of tenants projected concurrently within a single round. 1 (default) keeps the
      // original sequential scheduling. Values greater than 1 opt into bounded cross-tenant concurrency
      // so a tenant blocked by a synchronous call (for example SQLite) does not stall independent
      // tenants; each tenant is still serialized by its own projection lock, and MaxTenantsPerCycle and
      // MaxProjectionTimePerCycle still bound each round. Must be greater than zero; tenant scheduling
      // rotates across rounds so later tenants are not starved.
      "MaxConcurrentTenantProjections": 1,

      // How long to wait before the next projection round when the previous round still has work. Smaller
      // values catch up faster but wake the background CPU/IO more often.
      "BusyCycleDelay": "00:00:00.100",

      // How long to wait before the next check when there is currently no projectable work.
      "IdleCycleDelay": "00:00:03",

      // Maximum time a single projection round may keep working. Used in addition to
      // MaxRecordsPerTenantPerCycle and MaxTenantsPerCycle to prevent one busy tenant from occupying the
      // projection loop for a long time. Must be greater than zero.
      "MaxProjectionTimePerCycle": "00:00:05",

      // After the same batch of records fails this many times in a row, the projector replays them one by one
      // and writes the still-failing records to <QueueDirectory>/<tenant>/projection.deadletter.jsonl, then
      // continues advancing the cursor. Larger is more conservative (retry opportunities are kept longer),
      // smaller isolates poison records faster.
      "MaxProjectionAttemptsPerRecord": 5,

      // Whether to automatically refresh the snapshot after a tenant's projection catches up to the journal
      // tail. Snapshots reduce the journal replay cost at startup or recovery.
      "EnableAutomaticSnapshots": true,

      // Minimum interval between two automatic snapshots for the same tenant.
      "AutomaticSnapshotInterval": "00:05:00",

      // How many newly projected bytes must accumulate since the last snapshot before it is worth refreshing
      // the automatic snapshot.
      "MinBytesBeforeAutomaticSnapshot": 8388608,

      // Whether to enable compaction of the already-projected journal prefix. true prevents queue.log from
      // growing without bound over time.
      "EnableCompaction": true,

      // Minimum number of processed bytes to accumulate before journal compaction is considered.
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
      // SQLite journal mode. WAL is recommended; it supports concurrent reads during writes and offers better
      // crash recovery behavior. Available values include WAL, DELETE, TRUNCATE, PERSIST, MEMORY, OFF.
      "JournalMode": "WAL",

      // SQLite synchronous mode. NORMAL: better throughput, suitable for most WAL scenarios. FULL/EXTRA:
      // stronger synchronization semantics at higher I/O cost. OFF: not recommended for production.
      "SynchronousMode": "NORMAL",

      // SQLite page cache size. A negative number means the unit is KB; a positive number means pages. -32768
      // means about a 32MB cache per connection.
      "CacheSizeKb": -32768,

      // Maximum number of milliseconds to wait while the database is held by another writer.
      "BusyTimeoutMs": 30000,

      // Whether to actively run a WAL checkpoint after each batch commit. false: usually better throughput;
      // true: suppresses WAL file growth but adds per-batch I/O.
      "CheckpointAfterBatch": false
    },

    "RetryPolicy": {
      // Maximum number of retries after a file processing failure.
      "MaxRetryCount": 5,

      // Wait time before the first retry.
      "InitialRetryDelay": "00:00:03",

      // Whether to use exponential backoff. When true, subsequent retry intervals increase gradually.
      "UseExponentialBackoff": true,

      // Maximum retry interval allowed by exponential backoff.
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

        // Whether to force a flush to disk after writing a file. false: better throughput, but weaker
        // physical durability semantics after a successful return. true: safer, at a higher I/O cost.
        // Production can configure this per volume according to its importance.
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

        // This volume uses true to demonstrate how to configure stronger file durability semantics.
        "ForceFlushAfterWrite": true
      }
    ],

    "Tenants": [
      {
        // Tenant ID provisioned at startup.
        "TenantId": "tenant-001",

        // Whether to enable this tenant. When false, operations such as file writes/reads should be rejected.
        "Enabled": true,

        // File count quota specific to this tenant. null: use DefaultTenantQuota; 0: unlimited for this
        // tenant; greater than 0: the tenant's upper limit.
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

        // Allowed file name patterns for import. Empty means all files; omitting the property defaults to
        // "*" (all files, including extensionless ones). Here it is limited to common image formats.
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
        // moved into a watcher subdirectory under this directory.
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

## Quick Tuning Tips

- Safer: change `QueueEventJournal.AckMode` to `Durable` and set `ForceFlushAfterWrite` to `true` for
  critical volumes.
- Higher throughput while keeping a small flush risk window: use `AckMode = Balanced`, then tune
  `BalancedFlushWindow` based on load testing.
- More geared to load testing / lower consistency requirements: you can use `AckMode = Async`, but
  accept that the journal may not be persisted when a call returns successfully.
- Stronger SQLite durability semantics: change `Sqlite.SynchronousMode` from `NORMAL` to `FULL` or
  `EXTRA`, at the cost of lower write throughput.
- Statistics are off by default; enable `Statistics.Enabled` only when you really need to observe write
  MB/s, files taken, SQLite persistence volume, or watcher import volume over time windows.
- Dimensions affect memory usage and cardinality; when the number of tenants is large, it is recommended
  to keep `Statistics.Dimensions.TenantId = false`.
- If you want Locus to periodically write statistics summaries itself, enable
  `Statistics.Output.Enabled`; if the host application already has monitoring/log outputs, prefer to
  fetch data through `ILocusStatisticsReader` and output it yourself.
- The default statistics settings favor observing file processing trends: 5-minute buckets, a 1-minute
  self-output interval, a 15-minute output window, and 1 hour of retention. During troubleshooting, if
  you need more real-time fluctuation, you can temporarily shorten `Statistics.WindowSize` and
  `Statistics.Output.QueryWindow`.
