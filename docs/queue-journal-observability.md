# Queue journal observability

This document describes the observability signals emitted by `QueueEventJournal` in the current
implementation — metrics, state fields, and log events — so monitoring integrations and troubleshooting
share a single reference.

## Goals

The current signal set covers three problem classes:

- journal sequence gap
- corrupt journal tail
- auto-repair / auto-recovery

They map to the following goals:

- Detectable: when a gap or a corrupt tail appears, the system leaves an explicit state and counter behind
- Alertable: a logging or metrics platform can trigger alerts from them
- Compensable: the system already has orphan recovery and automatic corrupt-tail truncation

## Metrics

The module exposes a single meter through `System.Diagnostics.Metrics`:

- `Locus.Storage.QueueJournal`

The available instruments are listed below.

Note: every instrument currently records without tags. The counters below describe what is counted and
when; they are not labeled by journal `format` or by detection `stage`. Counter values are process-lifetime
monotonic totals, so alerts should watch for increases over a window rather than the absolute value.

### Sequence Gap

- `locus.queue_journal.sequence_gap.detected`
  - Meaning: number of times the projection pipeline observed a non-contiguous positive sequence
  - Emitted when: `ApplySequenceTracking` sees a record with positive `SequenceNumber` greater than `LastSequenceNumber + 1` while `LastSequenceNumber > 0`, during normal replay, rebuild replay, or quarantine replay
  - Caveat: retries can increment this counter again for the same gap because sequence tracking is reapplied to the batch
- `locus.queue_journal.sequence_gap.recovery_attempted`
  - Meaning: number of orphan recovery attempts triggered after a gap
  - Emitted when: just before calling `RecoverOrphanedFilesAsync` when a storage cleanup service is configured
- `locus.queue_journal.sequence_gap.recovery_failed`
  - Meaning: number of failed automatic orphan recoveries after a gap
  - Emitted when: `RecoverOrphanedFilesAsync` throws

### Corrupt Tail

- `locus.queue_journal.corrupt_tail.detected`
  - Meaning: number of corrupt journal tails detected
  - Emitted when: a read encounters a corrupt tail or a state normalization scan reports one
  - Caveat: a read increments this before a misaligned-offset retry, so a read that recovers after offset normalization can still count one detection. Repair scans that only truncate during append do not increment it.
- `locus.queue_journal.corrupt_tail.auto_repaired`
  - Meaning: number of corrupt tails that were automatically truncated and repaired
  - Emitted when: the journal truncates bytes to a valid tail boundary and records a repair
  - Caveat: a journal whose first record cannot be decoded is left untouched and does not increment this counter

### Append

- `locus.queue_journal.append.failed`
  - Meaning: number of records whose append batch failed, including writes the caller does not await in `Async` mode and requests failed when the writer stops
  - Emitted when: a batch write, flush, or collection fails, or the writer stops with queued or dequeued requests, and the affected request records are marked failed

### Projection

- `locus.queue_projection.record.failed`
  - Meaning: number of failed projection attempts retried on a later cycle, counted once per failing batch attempt keyed by the batch start offset rather than per record in the batch
  - Emitted when: `QueueEventProjectionService` rolls back a failed batch and its attempt count is still below `MaxProjectionAttemptsPerRecord`
  - Caveat: deferred projection for an in-flight `Accepted` write and a deferred abort of a quarantine replay do not increment it. Attempt counts are in memory and reset on process restart.
- `locus.queue_projection.record.quarantined`
  - Meaning: number of records quarantined to the dead-letter file after exhausting the retry budget
  - Emitted when: a record still fails during single-record quarantine replay, after the service attempts to append its dead-letter entry

### Throughput

- `locus.queue_journal.append.batch.count`
  - Meaning: number of append batches written successfully to a tenant journal
- `locus.queue_journal.append.bytes`
  - Meaning: bytes written per successful append batch
- `locus.queue_journal.append.duration`
  - Meaning: latency of a successful append batch in milliseconds, from batch start through write and required ack flush
- `locus.queue_journal.flush.count`
  - Meaning: number of append-stream flush calls, normally fsync operations through the durable flush helper
- `locus.queue_journal.flush.duration`
  - Meaning: flush latency in milliseconds

## Projection Dead Letter

Once a batch fails `MaxProjectionAttemptsPerRecord` times in a row (default 5, tracked in memory per tenant
and batch start offset), the projector replays that batch one record at a time:

- Records that succeed are projected
- Records that still fail are appended to `<QueueDirectory>/<tenant>/projection.deadletter.jsonl` as one
  camelCase JSON object per line containing `writtenAtUtc`, `tenantId`, `recordOffset`, `nextOffset`,
  `eventType`, `fileKey`, `error`, and `exceptionType`
- The cursor advances past all replayed records at the end of the replay so a single poison record cannot
  block the tenant projection. If appending a dead-letter entry fails, a warning is logged and the record
  is still skipped in that replay.

Quarantined records are never replayed automatically. After fixing the data, compensate manually from
the dead-letter entries. Deleting `projection.deadletter.jsonl` only clears the log. It does not restore
skipped events, and a rebuild that starts from a later snapshot cursor will not replay them. Only a
rebuild that replays the journal from an earlier offset can project those records again.

When projection fails the whole batch is retried from the batch start, so records that already succeeded
in that batch are executed again. When the projection store exposes a rollable batch, tenant and directory
quota counts are applied outside that metadata batch and the service records the quota deltas already
committed, then compensates them one by one before retrying or quarantining so retries do not
double-count. `Accepted` rolls back the increment, and `DeleteSucceeded` or `DeadLettered` rolls back the
decrement. A projection store without rollable batch staging hands earlier records to the write-behind
path immediately, so that path does not roll those quota deltas back.

Known limitation: the quota database and the metadata database are two separate SQLite files and cannot
commit atomically. If the process crashes between "quota written" and "metadata batch not yet flushed",
quota counts can still disagree with metadata; in that case use
`IStorageCleanupService.ReconcileQuotaCountsAsync` to recompute them from metadata. Eliminating that
window entirely would require folding quota application into the projection batch (a cross-database
transaction) and is a separate design change.

## Maintenance state fields

Besides metrics, the maintenance query `QueueProjectionTenantState` also exposes the most recent gap and
corrupt-tail diagnostics.

### Gap-related

- `GapDetected`
  - Whether a sequence gap has ever been detected
- `LastGapDetectedAtUtc`
  - When the most recent gap was detected
- `GapExpectedSequenceNumber`
  - The sequence the system "expected to see" in the most recent gap
- `GapObservedSequenceNumber`
  - The sequence actually read in the most recent gap

### Journal health

- `JournalFormat`
  - The format the tenant's journal is actually using, or null when `queue.state.json` is unavailable
  - Note: this reflects the format that was detected and actually used, not just the configured default
- `JournalCorruptTailDetected`
  - Whether a corrupt tail has ever been detected
- `LastJournalCorruptTailDetectedAtUtc`
  - When the most recent corrupt tail was detected
- `LastJournalCorruptTailOffset`
  - The journal offset where the most recent corrupt tail starts or was truncated
- `JournalAutoRepairCount`
  - The number of automatic repairs for this tenant's journal

The corrupt-tail and format fields are read from the tenant's persisted `queue.state.json`, so a detection
that has not reached that file yet may not appear in the query result.

## queue.state.json

Each tenant's `queue.state.json` (under `<QueueDirectory>/<tenantId>/`) stores journal offsets, sequence
tracking, format, and journal health. Fields use camelCase.

```json
{
  "baseOffset": 0,
  "tailOffset": 12345,
  "lastSequenceNumber": 17,
  "format": "BinaryV1",
  "corruptTailDetected": false,
  "lastCorruptTailDetectedAtUtc": null,
  "lastCorruptTailOffset": null,
  "autoRepairCount": 0
}
```

Key points:

- `format` is persisted as a string, for example `BinaryV1` or `JsonLines`
- `corruptTailDetected`, `lastCorruptTailDetectedAtUtc`, `lastCorruptTailOffset`, and `autoRepairCount` are updated when a corrupt tail is detected or automatically repaired
- The file is written through a temporary file and atomic replace. Append-driven saves are debounced by `StateFlushDebounce` with a default of one second, while repair and compaction save immediately.
- A detection observed only during an in-memory state scan may not appear in `queue.state.json` until the next state save.

This means:

- You can recover the most recent journal health event from the state file without reading logs
- Projection maintenance queries can surface that state directly to callers

## Log events

The key paths already use fixed `EventId` values so an external logging platform can filter and alert by
event type.

### FileQueueEventJournal

- `4101`: corrupt tail found while reading
- `4102`: corrupt tail truncated and repaired automatically
- `4103`: corrupt tail found during a state scan
- `4104`: read offset recovered after a misaligned offset (debug level)

### QueueEventProjectionService

- `4201`: sequence gap detected
- `4202`: automatic orphan recovery failed after a gap

## Alerting suggestions

If you are wiring this into Prometheus / OpenTelemetry / another metrics platform, start with these rules:

- Any increase in `locus.queue_journal.sequence_gap.detected`
  - Suggested severity: warning
  - Means journal entry contiguity was broken. Confirm whether records were lost or the journal was modified externally, and note that retries can increment the detected counter again for the same gap.
- Any increase in `locus.queue_journal.sequence_gap.recovery_failed`
  - Suggested severity: critical
  - Means a gap was detected but automatic compensation failed, which usually needs manual intervention
- Any increase in `locus.queue_journal.corrupt_tail.detected`
  - Suggested severity: warning
  - Means the journal developed a corrupt tail. Even if the system handled it, watch disk and process-exit stability.
- `locus.queue_journal.corrupt_tail.auto_repaired` trending upward
  - Suggested severity: warning
  - Means the system keeps depending on automatic repair, which usually points at recurring process exits or filesystem/storage problems

## How to read the signals together

Reading all three layers together is recommended:

- metrics: best for trend analysis and alerting
- `QueueProjectionTenantState`: best for operational queries and per-tenant troubleshooting
- `queue.state.json` / logs: best for reconstructing events for a single tenant

If all three look wrong at once, work in this order:

1. Start with `sequence_gap.recovery_failed`
2. Then check `JournalCorruptTailDetected` and `LastJournalCorruptTailOffset`
3. Finally combine the log events with the tenant's physical files to decide whether manual repair is needed
