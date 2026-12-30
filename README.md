# Locus - Multi-Tenant File Storage Pool System

[![CI/CD](https://github.com/cocosip/Locus/actions/workflows/ci-cd.yml/badge.svg)](https://github.com/cocosip/Locus/actions/workflows/ci-cd.yml)
[![NuGet](https://img.shields.io/nuget/v/Locus.svg)](https://www.nuget.org/packages/Locus/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A high-performance, multi-tenant file storage pool system for .NET, targeting `netstandard2.0`, .NET 8, .NET 9, and .NET 10, with SQLite-based metadata management.

## Overview

Locus is designed as a **file queue system** that provides:
- **Multi-tenant isolation** - Each tenant has isolated storage space with enable/disable controls
- **Queue-based processing** - Files are processed as a queue with automatic retry on failure
- **Unlimited storage expansion** - Add storage volumes without changing file keys
- **High concurrency** - Thread-safe operations with per-tenant SQLite databases and active-data caching
- **Automatic management** - System handles directory structure, file placement, and cleanup
- **Directory-level quota control** - Configurable file count limits per directory
- **Operational statistics** - Optional low-overhead in-process statistics for write throughput, file queue flow, SQLite persistence, and watcher imports

## Supported Frameworks

Locus multi-targets `netstandard2.0`, `net8.0`, `net9.0`, and `net10.0`. NuGet selects the asset
matching the consuming project's target framework, and each asset declares a matching dependency range:

| Target | Microsoft.Extensions / System packages | Microsoft.Data.Sqlite | SQLitePCLRaw |
|---|---|---|---|
| `netstandard2.0` | `[10.0.0,11.0.0)` (`System.Text.Json` is `[10.0.16,11.0.0)`) | `[10.0.0,11.0.0)` | `[2.1.14,)` |
| `net8.0` | `[8.0.0,9.0.0)` (`System.Text.Json` is `[8.0.6,9.0.0)`) | `[8.0.0,9.0.0)` | `[2.1.14,)` |
| `net9.0` | `[9.0.0,10.0.0)` | `[9.0.0,10.0.0)` | `[2.1.14,)` |
| `net10.0` | `[10.0.0,11.0.0)` (`System.Text.Json` is `[10.0.16,11.0.0)`) | `[10.0.0,11.0.0)` | `[3.0.5,)` |

The table lists the project and restore dependency ranges declared by Locus, not necessarily the
dependency groups inside the packed `.nupkg`. When a 2.3.0 package is built with the .NET SDK, the
SDK prunes `System.Text.Json`, `System.Threading.Channels`, and
`System.Diagnostics.DiagnosticSource` from the `net8.0`/`net9.0`/`net10.0` dependency groups
because those assemblies ship in the shared framework. On `netstandard2.0` they are included
explicitly. Keep the consuming .NET runtime patched, since those shared-framework assemblies come
from the runtime.

Dependency declarations use ranges rather than pinned patch versions: the lower bound drops to that
TFM's first version, except where security fixes raise it (net8's `System.Text.Json` starts at
`8.0.6`, the 10.x line at `10.0.16`), so a
consumer's existing higher patch is never forced downward. `Microsoft.Extensions.*`, `System.*` and
`Microsoft.Data.Sqlite` also carry an upper bound at the next major version, because their assemblies
ship framework-tied behavior and a 10.x asset on net8 is not a supported combination.

Third-party packages that other libraries also pull in (`SQLitePCLRaw.bundle_e_sqlite3`, `Dapper`) are
declared as open floors such as `[2.1.14,)`. An upper bound there is what turns into `NU1605`/`NU1107`
when an ORM or another storage library in the same application resolves a newer major, so Locus only
states the minimum native SQLite build and ORM version it was tested against.

NuGet packs an open range as a bare minimum version (`2.1.14`), which already means `>= 2.1.14`; the
ranges above are spelled out in the build props for readability, not because the packed form differs.

A `netstandard2.0` library compiles against the `netstandard2.0` asset; when a .NET 8/9/10 application
consumes it, NuGet resolves the application's own target framework asset instead.

## Upgrading to 2.3.0

2.3.0 adds durable projection generation and pending-completion recovery on the built-in projection path. Follow the [v2.3.0 upgrade checklist](docs/upgrading-to-2.3.0.md) for detailed procedures.

- **Configuration** - No JSON migration is required. `Locus.QueueEventJournal.MaxConcurrentTenantProjections` is a new optional setting that defaults to `1`. The sample configuration sets `AckMode` to `Async`. The library default is `Durable`. Existing snapshots that pass validation remain readable, and generation `0` covers legacy state.
- **FileWatcher patterns** - v2.3.0 fixes `FileWatchers[].FilePatterns` configuration binding, where v2.2.3 could prepend an unintended wildcard `*` to configured filters. The v2.3.0 default list is empty and still matches all files when omitted or empty. Explicit image patterns restrict scanning unless `*` is supplied. Before enabling watchers, audit stored watcher configurations and effective patterns, especially with `PostImportAction=Delete` or `PostImportAction=Move`. An intentional explicit `*` still matches everything. This binding fix requires no schema changes.
- **Legacy snapshots** - Old v2.2.3 built-in snapshots can omit cold metadata rows even when they are valid. A compacted journal cannot recover those rows. Keep an untouched copy of the legacy snapshot until a verified replacement exists.
- **Backup and writers** - Back up the full healthy database, queue, quota, and file set together before the upgrade. Run one quiesced writer per tenant. Do not run mixed v2.2.3 and v2.3.0 writers together. Do not perform an in-place downgrade.
- **Verification** - Run `ReplayTenantAsync` and then a fresh verified `SnapshotTenantAsync` before relying on any rebuild. Pending completion is eventually consistent across metadata, quotas, cursor, and reservations. Confirm healthy tenant state and quota counts before removing old backups.
- **Schema and storage** - Startup applies writable schema and index updates, and normal operation still requires a writable metadata directory. `JournalMode=OFF` maps to `DELETE` for quota and rebuild staging connections. Quota paging is available through `DirectoryQuotaRepository.OpenPageReaderAsync`, and prompt disposal avoids holding WAL frames.
- **Rollback** - Restore the matching backup as a set and account for new writes made since that backup.

See [`docs/storage-lifecycle-overview.md`](docs/storage-lifecycle-overview.md) for generation, cursor, pending-completion, and quota paging details, and [`docs/storage-scale-roadmap.md`](docs/storage-scale-roadmap.md) for scale stages and evidence.

## Key Concepts

### File Queue System

Locus is **not** a traditional file system where users specify file paths. Instead:

1. **Write** - User provides file content, system generates and returns a `fileKey`
2. **Process** - Workers fetch next pending file from queue for processing
3. **Complete/Retry** - Mark file as completed (deleted) or failed (retry)

Users **never** need to know:
- Which storage volume holds the file
- Which directory the file is in
- How files are distributed across volumes

### System-Generated File Keys

```csharp
// Get tenant context
var tenant = await tenantManager.GetTenantAsync("tenant-001", ct);

// Write a file - system generates unique fileKey
// Optional: provide original file name to preserve extension
string fileKey = await storagePool.WriteFileAsync(tenant, fileStream, "invoice.pdf", ct);
// Returns: "f7b3c9d2-4a1e-4f8b-9c3d-2e1a4b5c6d7e"
// Physical file: ./storage/vol-001/tenant-001/f7/b3/f7b3c9d2...pdf ✅

// Without original file name (backward compatible)
string fileKey2 = await storagePool.WriteFileAsync(tenant, fileStream, null, ct);
// Physical file: ./storage/vol-001/tenant-001/a1/b2/a1b2c3d4... (no extension)

// Read file content directly
using var stream = await storagePool.ReadFileAsync(tenant, fileKey, ct);

// Get file basic information
var fileInfo = await storagePool.GetFileInfoAsync(tenant, fileKey, ct);
// Returns: FileInfo { FileKey, FileSize, CreatedAt, Status }

// Get detailed location (for diagnostics)
var location = await storagePool.GetFileLocationAsync(tenant, fileKey, ct);
// Returns: FileLocation { FileKey, VolumeId, PhysicalPath, Status, RetryCount, ... }
```

### Directory Quota Paging and Pressure

For large tenants, enumerate persisted quota rows with `DirectoryQuotaRepository.OpenPageReaderAsync`
and dispose the returned reader. `GetAllAsync` materializes all rows under the tenant database lock
and is intended for smaller result sets.

```csharp
using var reader = await quotaRepository.OpenPageReaderAsync(tenantId, ct);
while (true)
{
    var page = await reader.ReadNextAsync(DirectoryQuotaRepository.MaxPageSize, ct);
    if (page.Count == 0)
        break;

    foreach (var quota in page)
    {
        // Stable point-in-time snapshot as of reader open.
    }
}

// Materialized alternative. Memory use and lock hold time grow with tenant cardinality.
var allQuotas = await quotaRepository.GetAllAsync(tenantId, ct);
```

The reader flushes dirty live counters, pins a private read-only SQLite transaction, releases
repository locks before returning, and must be disposed to release its connection and transaction.
Under WAL journaling it does not hold repository locks or block writers, but the pinned snapshot
retains WAL frames and can delay checkpoint truncation. In non-WAL journal modes an open read
transaction can block writers or checkpointing. Repository cache and atomic-counter maps use
4096/3072 watermarks and trim after 1024 insertions or on flush, paging snapshot, and pressure.
When dirty counters cannot be flushed during a pressure trim, new directory keys for that tenant are
rejected with a back-pressure `InvalidOperationException` while existing keys remain usable.
`DirectoryQuotaManager` bounds normal states at 4096 per tenant, and normal callers wait on capacity
backpressure when no clean unpinned state can be evicted. Maintenance may use one extra overflow
state.

## Architecture

```mermaid
flowchart LR
    Client["Client / Worker"] --> Pool["StoragePool / IStoragePool"]
    Watcher["FileWatcher auto-import"] --> Pool
    Pool --> Tenant["Tenant validation"]
    Pool --> Projection["Projection lookup"]
    Projection --> Cache["In-memory active-data cache"]
    Cache -. "warm on first access or restart" .-> Sqlite["Per-tenant SQLite projections<br/>metadata.db / quotas.db"]
    Pool --> Volume["Storage volumes<br/>physical file bytes"]
    Pool --> Journal["Per-tenant journal files<br/>queue.log / state / cursor / snapshot"]
    Journal --> Projector["QueueEventProjectionService"]
    Projector --> Sqlite
    Projector --> Cache
    Cleanup["Cleanup / recovery services"] --> Projection
    Cleanup --> Volume
    Cleanup --> Journal
```

### Read Path

```mermaid
sequenceDiagram
    participant Caller
    participant StoragePool
    participant ProjectionStore
    participant Cache as In-Memory Cache
    participant SQLite as SQLite Projection
    participant Volume as Storage Volume

    Caller->>StoragePool: ReadFileAsync(tenant, fileKey)
    StoragePool->>ProjectionStore: GetProjectedFileAsync(tenantId, fileKey)
    ProjectionStore->>Cache: Get metadata

    alt Cache already warm
        Cache-->>ProjectionStore: FileMetadata
    else First tenant access or process restart
        Cache->>SQLite: Load active projection rows
        SQLite-->>Cache: Active file metadata
        Cache-->>ProjectionStore: FileMetadata
    end

    ProjectionStore-->>StoragePool: FileMetadata
    StoragePool->>Volume: ReadAsync(physicalPath)
    Volume-->>StoragePool: Stream
    StoragePool-->>Caller: Stream
```

### Key Design Decisions

- **Unified API**: IStoragePool combines file storage and queue processing in one interface
- **Per-Tenant SQLite** - Each tenant has isolated subdirectories under the configured roots. See the layout below.
- **Active-Data Caching**: Only cache files in Pending/Processing/Failed states
- **Completed Files**: Move through `Completed` / `DeleteRequested` and are reaped by background cleanup
- **In-Process Quota Counters** - Per-tenant synchronization and CAS counters coordinate quota admission and write-behind persistence in one process. Metadata, quota, cursor, and reservations are separate resources with eventual consistency, not one cross-database atomic transaction.
- **Startup Volume Configuration**: Storage volumes are configured at startup and managed internally

Tenant-specific SQLite and queue roots use one directory per tenant under `MetadataDirectory`,
`QuotaDirectory`, and `QueueDirectory`.

```csharp
builder
    .WithMetadataDirectory("./locus-metadata")
    .WithQuotaDirectory("./locus-quota")
    .WithQueueEventJournalOptions(options => options.QueueDirectory = "./locus-queue");

// Per-tenant layout
// {MetadataDirectory}/{tenantId}/metadata.db
// {QuotaDirectory}/{tenantId}/quotas.db
// {QueueDirectory}/{tenantId}/queue.log
// {QueueDirectory}/{tenantId}/queue.state.json
// {QueueDirectory}/{tenantId}/projector.cursor.json
// {QueueDirectory}/{tenantId}/projection.snapshot.json
```

## Durable Queue and Recovery Model

Locus separates file content, durable queue state, and queryable projections into different layers.

- **Physical files on storage volumes** hold the actual bytes
- **Per-tenant `queue.log`** stores durable queue-state transitions such as `Accepted`,
  `ProcessingStarted`, `ProcessingFailed`, `ProcessingTimedOut`, `ProcessingCompleted`,
  `DeleteRequested`, `DeleteSucceeded`, and `DeadLettered`
- **Per-tenant SQLite projections** (`metadata.db` and `quotas.db`) provide the current queryable state
- **In-memory caches** keep hot-path reads, leasing, and quota checks fast

SQLite remains operationally important, but durable state is layered across physical files, the queue journal, and rebuildable projections.

- file bytes are durable on the storage volumes
- queue-state transitions are durable in `queue.log` according to the configured `AckMode`
- SQLite stores rebuildable local projections used by normal reads, scheduling, cleanup, and reconciliation
- metadata, quota, cursor, and reservation updates are eventually consistent and are not one cross-database atomic transaction

Direct file reads should therefore be understood as

- metadata lookup is memory-first in the current process
- SQLite is the persistent projection used by normal reads and restart recovery, not the file-content store or the only rebuild source
- file bytes are always read from the mounted storage volume, never from SQLite blobs

For a full lifecycle walkthrough, including orphan recovery, startup rebuild, timeout reset, and delete
reaping, see [`docs/storage-lifecycle-overview.md`](docs/storage-lifecycle-overview.md).

Quota reconciliation is now treated as an explicit maintenance operation rather than a normal scheduled
runtime feature. The manual maintenance APIs on `IStorageCleanupService` remain available for operator
repair flows and recovery tooling.

## Statistics and Observability

Locus includes optional in-process statistics for file-processing workloads. Statistics are disabled by
default; when disabled, the hot paths use a no-op recorder. When enabled, Locus aggregates counters in
memory by fixed time windows and exposes them through `ILocusStatisticsReader`.

The statistics surface is intentionally separate from external Metrics and low-level diagnostics:

- **Statistics** answer business/operations questions such as write MB/s over a query window, written
  file count, dequeued file count, completed file count, SQLite persistence operations, and watcher
  imported/skipped/failed files.
- **Metrics** remain the external monitoring surface through existing `System.Diagnostics.Metrics`
  instruments and any OpenTelemetry/Prometheus pipeline configured by the host.
- **Diagnostics** such as `GetWritePathStatisticsSnapshot()` remain low-level implementation snapshots
  for performance investigations.

Default statistics windows are tuned for file-processing trends rather than per-second tracing:

- `WindowSize = 00:05:00`
- `Retention = 01:00:00`
- `Output.Interval = 00:01:00`
- `Output.QueryWindow = 00:15:00`

Host applications can query `ILocusStatisticsReader` directly, and Locus can also write a periodic
logging summary when `Statistics.Output.Enabled` is set to `true`. See
[`docs/statistics.md`](docs/statistics.md) for the current measurement names, query example, and
configuration guidance.

## Queue Journal Growth and Compaction

`queue.log` is append-only during normal operation, so it grows as files move through the queue lifecycle.
Journal compaction is enabled by default and trims the projected prefix only when all of the following hold.

1. The queue projector has caught up to the current tenant journal tail
2. The processed byte range since the current base offset is at least `MinBytesBeforeCompaction`
3. A fresh projection snapshot covering the projected cursor is saved first. Snapshot persistence failure skips compaction for that cycle.

Default behavior (library defaults, the sample configuration raises the byte thresholds)

- `EnableCompaction = true`
- `EnableAutomaticSnapshots = true`
- `MinBytesBeforeCompaction = 4 MB` (`32 MB` in the sample configuration)
- `MinBytesBeforeAutomaticSnapshot = 1 MB` (`8 MB` in the sample configuration)

When compaction runs, the prefix covered by the saved snapshot is trimmed away. If the entire
journal has been projected, the tenant journal is truncated to a new empty file and its base and
tail offsets advance. Snapshot publication and journal compaction are separate file operations
serialized per tenant by the maintenance gate, not one atomic transaction. Compaction uses a
compaction marker and atomic file replacement for crash recovery, but it does not guarantee a hard
maximum journal size under crashes, snapshot failures, disabled compaction, or shadow mode.

`QueueEventJournalOptions.AckMode` controls when append acknowledgements return. The library default
is `Durable`, which acknowledges after the current micro-batch is written and flushed. `Balanced`
acknowledges after the write while the flush may be deferred by `BalancedFlushWindow`. `Async`
acknowledges after enqueueing before the background writer flushes. These flush helpers use
best-effort OS flush (`Flush(true)` when the underlying stream supports it) and do not make physical
file content, metadata projection, quota, and journal updates one atomic transaction.

The sample appsettings file favors high-throughput image ingestion with `AckMode = Async`,
`JournalFormat = BinaryV1`, larger projection batches, and `ForceFlushAfterWrite = false` on the
first sample volume. `ForceFlushAfterWrite = true` requests a flush of each written physical file
before the write returns. Even `AckMode = Durable` with `ForceFlushAfterWrite = true` does not make
projection, quota, and cursor state durable, and `AckMode = Async` allows process or host failure to
lose journal appends acknowledged before flush. Evaluate these settings for each workload.

```csharp
var journalOptions = new QueueEventJournalOptions
{
    // Acknowledge after the current micro-batch is written and flushed.
    AckMode = QueueEventJournalAckMode.Durable,
    // Balanced acknowledges after the write, with flush deferred up to BalancedFlushWindow.
    // Async acknowledges after enqueueing, before the background writer flushes.
};

var volume = new VolumeConfiguration
{
    ForceFlushAfterWrite = true, // Best-effort flush of each physical file write.
};
```

## Configuration Reference

Runtime options are bound from the `Locus` section. Keep these files aligned when option shapes change:

- [`src/Locus/appsettings.sample.json`](src/Locus/appsettings.sample.json) - repository sample, not packed into the NuGet package
- [`samples/Locus.Sample.Console/appsettings.json`](samples/Locus.Sample.Console/appsettings.json) - runnable sample
- [`docs/appsettings-sample-reference.md`](docs/appsettings-sample-reference.md) - field-by-field reference
- [`docs/statistics.md`](docs/statistics.md) - statistics model, measurement names, and query/output examples
- [`docs/storage-lifecycle-overview.md`](docs/storage-lifecycle-overview.md) - lifecycle, projection generation, quota paging, and recovery boundaries
- [`docs/storage-scale-roadmap.md`](docs/storage-scale-roadmap.md) - scale hardening stage scope, measured evidence, and disabled experimental paths

The current sample includes the major runtime surfaces:

- `MetadataRepository`, `StoragePool`, and `QueueEventJournal` tune write-behind persistence, timeout
  reclaim, journal ACK behavior, snapshots, projection, and compaction.
- `Statistics` controls optional in-process aggregation, retained dimensions, and Locus-owned summary
  output.
- `Sqlite` controls WAL mode, synchronous behavior, cache size, busy timeout, and checkpoint policy.
  When `JournalMode=OFF`, built-in quota connections and the metadata projection rebuild staging
  connection use `DELETE` without mutating the caller options. Other connections keep the configured
  mode, and low synchronous levels or memory journals can lose data.
- `RetryPolicy`, `Volumes`, `Tenants`, and `FileWatchers` define retry cadence, physical storage,
  tenant bootstrap, and directory import behavior.
- `SourceCleanup` controls the independent watcher source-file cleanup queue. When enabled, it stores
  an import reservation before writing to Locus, then converts it to active Delete/Move work or a
  terminal Keep suppression marker in `source-cleanup.db`. Completed Delete/Move rows are removed;
  expired Keep/Failed rows are pruned in bounded batches and SQLite can be periodically compacted, so
  continuous ingestion does not create an unbounded import-history JSON file or an unbounded cleanup
  database. When disabled, the watcher uses its synchronous post-import action path and does not create
  the cleanup database.
- `OrphanRecoveryOptions` and `CleanupOptions` cover startup/periodic recovery, timeout reset,
  completed-file reaping, dead-letter handling, retired-volume metadata handling, invalid database
  backup cleanup, database optimization, junk-file cleanup, and orphaned-metadata reconciliation.

`CleanupOptions.CleanupJunkFiles` enables a background recursive sweep for common system files such as
`Thumbs.db`, `.DS_Store`, and `desktop.ini`. `JunkFileCleanupInterval` controls the minimum time between
those heavier volume scans, independent from the normal status cleanup cadence.

Internal experimental switches (`QueueEventJournalOptions.SnapshotBlockShadowMode`,
`MetadataRepository.DurableProjectionTrackingEnabled`, and
`MetadataRepository.PrivateEmptyRebuildEnabled`) are code-internal, not appsettings, and remain
disabled by default. Stages 2 through 4 in the roadmap are experimental and not required for normal
operation.

Orphaned-metadata reconciliation runs on its own schedule (`OrphanMetadataCleanupInterval`, default 15
minutes) rather than inside the main cleanup loop, so a full tenant walk cannot delay completed-file
deletion. `MaxOrphanMetadataScanPerRun` (default 200000, `0` = unlimited) caps how many records one pass
inspects; the remainder resumes from a saved cursor on the next pass.

The budget is applied at page boundaries only, and a non-zero value is rounded up to whole 500-record
pages, so even a very small budget keeps advancing the cursor instead of re-reading the same page.
Negative values are rejected at startup. Reconciliation is controlled by
`OrphanMetadataCleanupInterval` alone: disabling `CleanupOptions.Enabled` does not turn it off, and
setting the interval to `00:00:00` disables just this pass.

### Continuous FileWatcher ingestion

`FileWatcher` imports each stable source file into the storage pool and then enqueues its configured
`PostImportAction` (`Delete`, `Move`, or `Keep`) in the bounded source-cleanup queue. Capacity is reserved
before the Locus write; `MaxActiveJobs` only counts in-flight rows (`Importing`/`Pending`/`Retrying`/
`MovePending`), so retained Keep/Failed suppression rows never block new imports. When the limit is reached,
that file is deferred without being imported and will be reconsidered by a later scan. The scan continues
with other files while cleanup runs independently.
A source path is suppressed only while its tracked cleanup row has the same fingerprint; if the producer
reuses the path with different content, the old row is discarded before the new import is considered.

The source-cleanup worker runs only when `SourceCleanup.Enabled` is true, the persisted
`FileWatcherOptions.Enabled` is true, and at least one enabled watcher configuration exists; the same gate
also prevents terminal pruning and database optimization while Watcher is inactive. Failed source Delete/Move
operations are retried using the watcher post-import retry settings. After the configured attempts, the worker
moves the still-matching source into `<FailureDirectory>/<WatcherId>/`; when no failure directory is configured,
the job becomes a terminal suppression marker instead. Stale import reservations are reset by the watcher once
`ImportReservationTimeout` elapses so the import can be retried, and reservations whose source disappeared are
pruned by the worker after `TerminalJobRetentionPeriod`; they never authorize deletion of a source whose
Locus write was not durably confirmed. `TerminalJobRetentionPeriod` bounds Keep/Failed suppression history, so
an unchanged retained source can be imported again after its marker is pruned. This queue is separate from
`RetryPolicy`: `RetryPolicy` applies to downstream Locus file processing
(`GetNextFileForProcessingAsync`/`MarkAsFailedAsync`), not to watcher source cleanup.

## Core APIs

### IStoragePool - Unified Storage and Queue Management

**Note**: IStoragePool provides a unified interface that combines file storage operations with queue-based processing. Storage volumes are configured at startup and managed internally.

```csharp
public interface IStoragePool
{
    // ===== File Storage Operations =====

    // Write file → returns system-generated fileKey
    // Optional: provide originalFileName (e.g., "invoice.pdf") to preserve file extension
    Task<string> WriteFileAsync(ITenantContext tenant, Stream content, string? originalFileName, CancellationToken ct);

    // Write file with an explicit logical directory (used for directory quotas and projections)
    Task<string> WriteFileAsync(
        ITenantContext tenant, Stream content, string? originalFileName, string? logicalDirectoryPath, CancellationToken ct);

    // Read file by fileKey
    Task<Stream> ReadFileAsync(ITenantContext tenant, string fileKey, CancellationToken ct);

    // Get file basic information
    Task<FileInfo?> GetFileInfoAsync(ITenantContext tenant, string fileKey, CancellationToken ct);

    // Get file location (for diagnostics)
    Task<FileLocation?> GetFileLocationAsync(ITenantContext tenant, string fileKey, CancellationToken ct);

    // ===== Queue-Based Processing =====

    // Get next pending file (thread-safe, no duplicates)
    Task<FileLocation?> GetNextFileForProcessingAsync(ITenantContext tenant, CancellationToken ct);

    // Get batch of pending files
    Task<IEnumerable<FileLocation>> GetNextBatchForProcessingAsync(
        ITenantContext tenant, int batchSize, CancellationToken ct);

    // Mark file as completed → moves to Completed, then the cleanup reaper deletes file and metadata
    // (requires the processing lease)
    Task MarkAsCompletedAsync(FileProcessingLease lease, CancellationToken ct = default);

    // Mark file as failed → returns to queue for retry (requires the processing lease)
    Task MarkAsFailedAsync(FileProcessingLease lease, string errorMessage, CancellationToken ct = default);

    // Get current file status
    Task<FileProcessingStatus> GetFileStatusAsync(ITenantContext tenant, string fileKey, CancellationToken ct);

    // ===== Capacity Management =====

    // Get total capacity across all volumes
    Task<long> GetTotalCapacityAsync(CancellationToken ct);

    // Get available space across all volumes
    Task<long> GetAvailableSpaceAsync(CancellationToken ct);
}
```

### ITenantManager - Multi-Tenant Management

```csharp
public interface ITenantManager
{
    // Get tenant context (auto-create if enabled)
    Task<ITenantContext> GetTenantAsync(string tenantId, CancellationToken ct);

    // Get tenant context without auto-creating it
    Task<ITenantContext?> TryGetTenantAsync(string tenantId, CancellationToken ct);

    // Check if tenant is enabled
    Task<bool> IsTenantEnabledAsync(string tenantId, CancellationToken ct);

    // Create new tenant
    Task CreateTenantAsync(string tenantId, CancellationToken ct);

    // Enable/Disable tenant
    Task EnableTenantAsync(string tenantId, CancellationToken ct);
    Task DisableTenantAsync(string tenantId, CancellationToken ct);

    // Get all tenants
    Task<IEnumerable<ITenantContext>> GetAllTenantsAsync(CancellationToken ct);
}
```

## Usage Example

### Basic File Queue Processing

```csharp
// Get tenant context
var tenant = await tenantManager.GetTenantAsync("tenant-001", ct);

// Producer: Write files to the queue
// Provide original file names to preserve extensions
var fileKey1 = await storagePool.WriteFileAsync(tenant, stream1, "document.pdf", ct);
var fileKey2 = await storagePool.WriteFileAsync(tenant, stream2, "invoice.xlsx", ct);
// Files are automatically queued as "Pending" status

// Consumer: Process files from the queue (10 concurrent workers)
var tasks = Enumerable.Range(0, 10).Select(async threadId =>
{
    while (true)
    {
        // Get next file (thread-safe, no duplicates across threads)
        var file = await storagePool.GetNextFileForProcessingAsync(tenant, ct);
        if (file == null) break; // No more files

        try
        {
            // Read and process file
            using var stream = await storagePool.ReadFileAsync(tenant, file.FileKey, ct);
            await ProcessFileAsync(stream);

            // Success: mark as completed (deletes file and metadata)
            var lease = new FileProcessingLease
            {
                TenantId = tenant.TenantId,
                FileKey = file.FileKey,
                ProcessingStartTimeUtc = file.ProcessingStartTime
                    ?? throw new InvalidOperationException("Missing processing start time.")
            };
            await storagePool.MarkAsCompletedAsync(lease, ct);
        }
        catch (Exception ex)
        {
            // Failure: return to queue for retry
            var lease = new FileProcessingLease
            {
                TenantId = tenant.TenantId,
                FileKey = file.FileKey,
                ProcessingStartTimeUtc = file.ProcessingStartTime
                    ?? throw new InvalidOperationException("Missing processing start time.")
            };
            await storagePool.MarkAsFailedAsync(lease, ex.Message, ct);
            // File will be retried based on retry policy
        }
    }
});

await Task.WhenAll(tasks);
```

### Batch Processing

```csharp
// Get tenant context
var tenant = await tenantManager.GetTenantAsync("tenant-001", ct);

// Process files in batches
while (true)
{
    // Get batch of 100 files
    var batch = await storagePool.GetNextBatchForProcessingAsync(tenant, 100, ct);
    if (!batch.Any()) break;

    // Process batch in parallel
    await Parallel.ForEachAsync(batch, ct, async (file, token) =>
    {
        try
        {
            using var stream = await storagePool.ReadFileAsync(tenant, file.FileKey, token);
            await ProcessFileAsync(stream);
            var lease = new FileProcessingLease
            {
                TenantId = tenant.TenantId,
                FileKey = file.FileKey,
                ProcessingStartTimeUtc = file.ProcessingStartTime
                    ?? throw new InvalidOperationException("Missing processing start time.")
            };
            await storagePool.MarkAsCompletedAsync(lease, token);
        }
        catch (Exception ex)
        {
            var lease = new FileProcessingLease
            {
                TenantId = tenant.TenantId,
                FileKey = file.FileKey,
                ProcessingStartTimeUtc = file.ProcessingStartTime
                    ?? throw new InvalidOperationException("Missing processing start time.")
            };
            await storagePool.MarkAsFailedAsync(lease, ex.Message, token);
        }
    });
}
```

## Performance

### Benchmark Results

Performance benchmarks run with BenchmarkDotNet and are machine- and commit-specific. This file
therefore keeps no copied results. The benchmark project ([`tests/Locus.Benchmarks`](tests/Locus.Benchmarks))
is the single source of truth: run it on the target hardware and record the BenchmarkDotNet
`-report-github.md` artifact with the commit, .NET version, OS and host, or attach it to the pull
request that changes a measured path.

The benchmark classes, filters and parameter matrices are listed in [`tests/Locus.Benchmarks/README.md`](tests/Locus.Benchmarks/README.md), together with the metric definitions and the current hot-path expectations (queue journal append/flush, metadata write-behind, directory quota CAS, volume health caching, tenant cache).

### Running Benchmarks

```bash
dotnet run -c Release --project tests/Locus.Benchmarks

# Run specific benchmark class
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.MetadataRepositoryBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.DirectoryQuotaBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.TenantManagerBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.StoragePoolWriteThroughputBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.StoragePoolConcurrencyBenchmarks*"
dotnet run -c Release --project tests/Locus.Benchmarks --filter "Locus.Benchmarks.VolumeHealthCheckBenchmarks*"
```

See [Benchmark README](tests/Locus.Benchmarks/README.md) for detailed analysis.

## Project Structure

```
Locus/
├── src/
│   ├── Locus.Core/              # Core abstractions and interfaces
│   │   ├── Abstractions/
│   │   │   ├── IStoragePool.cs
│   │   │   ├── IFileScheduler.cs
│   │   │   ├── ITenantManager.cs
│   │   │   ├── IStorageVolume.cs
│   │   │   ├── IDirectoryQuotaManager.cs
│   │   │   ├── ITenantQuotaManager.cs
│   │   │   └── IStorageCleanupService.cs
│   │   ├── Models/
│   │   │   ├── FileLocation.cs
│   │   │   ├── FileProcessingStatus.cs
│   │   │   ├── TenantStatus.cs
│   │   │   ├── FileRetryPolicy.cs
│   │   │   └── CleanupStatistics.cs
│   │   ├── Exceptions/
│   │   │   ├── TenantDisabledException.cs
│   │   │   ├── TenantNotFoundException.cs
│   │   │   ├── DirectoryQuotaExceededException.cs
│   │   │   └── InsufficientStorageException.cs
│   │   └── Validation/
│   │       └── TenantIdValidator.cs
│   ├── Locus.FileSystem/        # Local file system implementation
│   │   ├── LocalFileSystemVolume.cs
│   │   └── FileSystemPathSanitizer.cs
│   ├── Locus.Storage/           # Storage pool and metadata management
│   │   ├── StoragePool.cs
│   │   ├── FileScheduler.cs
│   │   ├── DirectoryQuotaManager.cs
│   │   ├── TenantQuotaManager.cs
│   │   ├── StorageCleanupService.cs
│   │   └── Data/
│   │       ├── FileMetadata.cs
│   │       ├── DirectoryQuota.cs
│   │       ├── MetadataRepository.cs
│   │       └── DirectoryQuotaRepository.cs
│   ├── Locus.MultiTenant/       # Multi-tenant isolation
│   │   ├── TenantManager.cs
│   │   ├── TenantContext.cs
│   │   └── Models/
│   │       └── TenantMetadata.cs
│   └── Locus/                   # Main library (aggregates all components)
│       ├── LocusBuilder.cs
│       └── ServiceCollectionExtensions.cs
├── tests/
│   ├── Locus.FileSystem.Tests/  # 40 tests ✅
│   ├── Locus.Storage.Tests/     # 671 tests ✅
│   ├── Locus.MultiTenant.Tests/ # 17 tests ✅
│   ├── Locus.IntegrationTests/  # 9 tests ✅
│   └── Locus.Benchmarks/        # Performance benchmarks
│       ├── MetadataRepositoryBenchmarks.cs
│       ├── DirectoryQuotaBenchmarks.cs
│       ├── TenantManagerBenchmarks.cs
│       └── ConcurrentOperationsBenchmarks.cs
└── samples/
    └── Locus.Sample.Console/
```

## Verification

The solution is covered by focused xUnit projects and BenchmarkDotNet harnesses:

- `tests/Locus.FileSystem.Tests`
- `tests/Locus.Storage.Tests`
- `tests/Locus.MultiTenant.Tests`
- `tests/Locus.IntegrationTests`
- `tests/Locus.NetStandardSmoke`
- `tests/Locus.Benchmarks`

The test projects multi-target `net8.0;net9.0;net10.0`, so the full suite runs once per supported
runtime and dependency line. `Locus.NetStandardSmoke` is a compile-only guard for the `netstandard2.0`
asset and its 10.x dependency group.

Use `dotnet test --solution Locus.slnx --no-build` after a successful build, or run a focused project such as
`dotnet test --project tests/Locus.Storage.Tests/Locus.Storage.Tests.csproj --no-restore` while working on storage
regressions.

## Implementation Status

Locus is implemented as a single public package surface over the core modules, with the console sample and
configuration reference kept in the repository:

**Runtime Core:**
- Solution and project structure with central package management
- `IStoragePool`, `IFileScheduler`, `ITenantManager`, FileWatcher, cleanup, and quota abstractions
- `LocalFileSystemVolume`, path sanitization, volume health checks, and cross-platform path handling
- Per-tenant metadata and quota persistence using SQLite with WAL-oriented defaults

**Queue and Recovery:**
- Durable per-tenant `queue.log` with binary journal format support
- Background projection to metadata/quota state, automatic snapshots, and compaction
- Startup database health checks and corrupted database recovery
- Processing timeout recovery, orphan recovery, retired-volume metadata handling, and dead-letter lifecycle

**Operations and Configuration:**
- `LocusBuilder` and appsettings binding through the `Locus` section
- Background cleanup for completed files, timed-out processing rows, permanently failed rows,
  invalid database backups, and junk files
- FileWatcher auto-import with single-tenant and multi-tenant modes
- Sample console application with the current sample appsettings
- Optional in-process statistics with external querying and configurable Locus-owned logging output

## Build Commands

```bash
# Build the solution
dotnet build Locus.slnx

# Build in Release mode
dotnet build Locus.slnx -c Release

# Run tests
dotnet test --solution Locus.slnx

# Pack NuGet package (includes all components)
dotnet pack src/Locus/Locus.csproj -c Release
```

## Documentation

### Core Documentation
- **[v2.3.0 upgrade checklist](docs/upgrading-to-2.3.0.md)** - Step-by-step upgrade, verification, and rollback procedures
- **[docs/appsettings-sample-reference.md](docs/appsettings-sample-reference.md)** - Current appsettings field reference with JSONC-style comments
- **[docs/statistics.md](docs/statistics.md)** - Locus statistics model, configuration, measurements, and query/output examples
- **[docs/storage-lifecycle-overview.md](docs/storage-lifecycle-overview.md)** - End-to-end lifecycle, projection generation, cursor and pending recovery, quota paging, and cleanup flow
- **[docs/storage-scale-roadmap.md](docs/storage-scale-roadmap.md)** - Scale hardening stage scope, measured evidence, and experimental path boundaries
- **[docs/queue-journal-observability.md](docs/queue-journal-observability.md)** - Queue journal metrics, state files, and recovery signals

### Sample Projects
- **[Locus.Sample.Console](samples/Locus.Sample.Console/)** - Complete working example with appsettings.json configuration

### Key Features

📦 **Multi-Tenant Storage**
- Tenant isolation with enable/disable controls
- Per-tenant SQLite databases in isolated subdirectories
- Active-data caching for high concurrency
- **File extension preservation** - Original file extensions are preserved in physical storage

🔄 **File Queue Processing**
- System-generated file keys
- Automatic retry on failure with exponential backoff
- Processing status tracking (`Pending` -> `Processing` -> `Completed`/`Failed`/`PermanentlyFailed`/`DeadLettered`)
- Durable queue journal, projection snapshots, and compaction

📁 **FileWatcher Auto-Import**
- Multi-tenant mode with automatic directory creation
- Independent scheduling for multiple watchers with per-watcher non-overlap
- Configurable global scan concurrency and per-watcher import concurrency
- Independent durable source-cleanup queue for post-import actions (Delete/Move/Keep)
- Failure-directory quarantine after exhausted source cleanup retries, with fingerprint protection

📊 **Operational Statistics**
- Optional in-memory aggregation for write throughput, queue movement, SQLite persistence, and watcher imports
- Queryable through `ILocusStatisticsReader`
- Optional periodic logging output controlled by `Statistics.Output`
- Separate from external Metrics and low-level diagnostics

🧹 **Automatic Cleanup**
- Completed-file reaping and empty directory cleanup
- Junk-file cleanup for `Thumbs.db`, `.DS_Store`, and `desktop.ini`
- Timeout detection and reset
- Orphan recovery and orphaned metadata cleanup
- Failed file retention, dead-letter handling, and retired-volume metadata policies

🔧 **Storage Management**
- Startup volume configuration with automatic volume expansion
- Load balancing across volumes
- Directory-level quota control

## License

MIT
