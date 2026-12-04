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
when; they are not labeled by journal `format` or by detection `stage`.

### Sequence Gap

- `locus.queue_journal.sequence_gap.detected`
  - Meaning: number of times the projection pipeline observed a non-contiguous sequence
  - Emitted when: `QueueEventProjectionService` sees a record whose `SequenceNumber` is greater than `LastSequenceNumber + 1` while replaying the journal
- `locus.queue_journal.sequence_gap.recovery_attempted`
  - Meaning: number of orphan recovery attempts triggered after a gap
  - Emitted when: just before calling `RecoverOrphanedFilesAsync`
- `locus.queue_journal.sequence_gap.recovery_failed`
  - Meaning: number of failed automatic orphan recoveries after a gap
  - Emitted when: `RecoverOrphanedFilesAsync` throws

### Corrupt Tail

- `locus.queue_journal.corrupt_tail.detected`
  - Meaning: number of corrupt journal tails detected
  - Emitted when: a read or a state scan encounters a corrupt tail
- `locus.queue_journal.corrupt_tail.auto_repaired`
  - Meaning: number of corrupt tails that were automatically truncated and repaired
  - Emitted when: the journal truncates and repairs a corrupt tail

### Append

- `locus.queue_journal.append.failed`
  - Meaning: number of records whose append batch failed (including writes the caller does not await in `Async` mode)
  - Emitted when: the writer fails to write or flush and the requests in that batch are marked failed

### Projection

- `locus.queue_projection.record.failed`
  - Meaning: number of single journal records whose projection failed and was left for a later retry cycle
  - Emitted when: `QueueEventProjectionService` catches a projection error but has not reached `MaxProjectionAttemptsPerRecord`
- `locus.queue_projection.record.quarantined`
  - Meaning: number of records quarantined to the dead-letter file after exhausting the retry budget
  - Emitted when: a record still fails after record-by-record replay and is quarantined

### Throughput

- `locus.queue_journal.append.batch.count`
  - Meaning: number of append batches written to a tenant journal
- `locus.queue_journal.append.bytes`
  - Meaning: bytes written per append batch
- `locus.queue_journal.append.duration`
  - Meaning: append batch latency in milliseconds
- `locus.queue_journal.flush.count`
  - Meaning: number of append-stream flushes, i.e. fsync operations
- `locus.queue_journal.flush.duration`
  - Meaning: flush latency in milliseconds

## Projection Dead Letter

Once a batch fails `MaxProjectionAttemptsPerRecord` times in a row, the projector replays that batch one
record at a time:

- Records that succeed are projected and advance the cursor;
- Records that still fail are written to `<QueueDirectory>/<tenant>/projection.deadletter.jsonl` (one JSON
  object per line, containing `writtenAtUtc`, `tenantId`, `recordOffset`, `nextOffset`, `eventType`,
  `fileKey`, `error`, `exceptionType`),
  and the cursor advances past them so a single poison record cannot block the whole tenant's projection.

Quarantined records are never replayed automatically; after fixing the data you can compensate manually
from the dead-letter file, or delete the file and rebuild the projection as needed.

When projection fails the whole batch is retried from the batch start, so records that already succeeded
in that batch are executed again. Tenant and directory quota counts are applied outside the projection
batch, so when the projector rolls a batch back it records the quota deltas already committed for that
batch and compensates them one by one (Accepted rolls back the increment; DeleteSucceeded/DeadLettered
roll back the decrement) before retrying or quarantining, so retries never double-count.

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
  - The format the tenant's journal is actually using
  - Note: this reflects the format that was detected and actually used, not just the configured default
- `JournalCorruptTailDetected`
  - Whether a corrupt tail has ever been detected
- `LastJournalCorruptTailDetectedAtUtc`
  - When the most recent corrupt tail was detected
- `LastJournalCorruptTailOffset`
  - The logical offset where the most recent corrupt tail starts
- `JournalAutoRepairCount`
  - The number of automatic repairs for this tenant's journal

## queue.state.json

Each tenant's `queue.state.json` now stores journal health information in addition to the basic offset and
sequence state.

Key points:

- `Format` is persisted as a string, for example `BinaryV1`
- `CorruptTailDetected`, `LastCorruptTailDetectedAtUtc`, `LastCorruptTailOffset`, and `AutoRepairCount` are updated when a corrupt tail is detected or automatically repaired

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

- `sequence_gap.detected > 0`
  - Suggested severity: warning
  - Means journal entry contiguity was broken; confirm whether records were lost or the journal was modified externally
- `sequence_gap.recovery_failed > 0`
  - Suggested severity: critical
  - Means a gap was detected but automatic compensation failed, which usually needs manual intervention
- `corrupt_tail.detected > 0`
  - Suggested severity: warning
  - Means the journal developed a corrupt tail; even if the system handled it, watch disk and process-exit stability
- `corrupt_tail.auto_repaired` trending upward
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
