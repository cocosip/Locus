using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.IO;
using Locus.Core.Models;
using Locus.Core.Validation;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// Stores durable queue events as per-tenant journals with configurable codecs.
    /// </summary>
    public class FileQueueEventJournal : IQueueEventJournal, IQueueEventJournalWritePathDiagnostics, IDisposable
    {
        private static readonly EventId CorruptTailReadEventId = new EventId(4101, nameof(CorruptTailReadEventId));
        private static readonly EventId CorruptTailTruncatedEventId = new EventId(4102, nameof(CorruptTailTruncatedEventId));
        private static readonly EventId CorruptTailStateScanEventId = new EventId(4103, nameof(CorruptTailStateScanEventId));
        private static readonly EventId MisalignedReadOffsetRecoveredEventId = new EventId(4104, nameof(MisalignedReadOffsetRecoveredEventId));
        private static readonly JsonSerializerOptions JsonOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            WriteIndented = false,
        };
        private static readonly TimeSpan DefaultStateFlushDebounce = TimeSpan.FromSeconds(1);
        private readonly IFileSystem _fileSystem;
        private readonly ILogger<FileQueueEventJournal> _logger;
        private readonly string _queueDirectory;
        private readonly ConcurrentDictionary<string, SemaphoreSlim> _appendLocks;
        private readonly ConcurrentDictionary<string, JournalState> _stateCache;
        private readonly ConcurrentDictionary<string, JournalStateFileStamp> _stateFileStamps;
        private readonly ConcurrentDictionary<string, byte> _dirtyStateTenants;
        private readonly ConcurrentDictionary<string, TenantWriterState> _tenantWriters;
        private readonly Timer? _stateFlushTimer;
        private readonly TimeSpan _stateFlushDebounce;
        private readonly TimeSpan _linger;
        private readonly TimeSpan _writerIdleTimeout;
        private readonly TimeSpan _balancedFlushWindow;
        private readonly int _maxBatchRecords;
        private readonly int _maxBatchBytes;

        private readonly int _maxPendingRequests;
        private readonly QueueEventJournalAckMode _ackMode;
        private readonly JournalFormat _defaultFormat;
        private readonly IQueueEventJournalCodec _jsonCodec;
        private readonly IQueueEventJournalCodec _binaryCodec;
        private long _observedAppendBatchCount;
        private long _observedSingleRecordAppendBatchCount;
        private long _observedMultiRecordAppendBatchCount;
        private long _observedAppendedRecordCount;
        private long _observedAppendedBytes;
        private long _observedAppendTicks;
        private long _observedFlushCount;
        private long _observedFlushTicks;
        private int _stateFlushInProgress;
        private bool _disposed;

        /// <summary>
        /// Initializes a new instance of the <see cref="FileQueueEventJournal"/> class.
        /// </summary>
        public FileQueueEventJournal(
            IFileSystem fileSystem,
            ILogger<FileQueueEventJournal> logger,
            string queueDirectory,
            TimeSpan? stateFlushDebounce = null)
            : this(
                fileSystem,
                logger,
                new QueueEventJournalOptions
                {
                    QueueDirectory = queueDirectory,
                    StateFlushDebounce = stateFlushDebounce ?? DefaultStateFlushDebounce,
                })
        {
        }

        /// <summary>
        /// Initializes a new instance of the <see cref="FileQueueEventJournal"/> class.
        /// </summary>
        public FileQueueEventJournal(
            IFileSystem fileSystem,
            ILogger<FileQueueEventJournal> logger,
            QueueEventJournalOptions options)
        {
            _fileSystem = fileSystem ?? throw new ArgumentNullException(nameof(fileSystem));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            if (options == null)
                throw new ArgumentNullException(nameof(options));

            options.Validate();

            _queueDirectory = options.QueueDirectory;
            _appendLocks = new ConcurrentDictionary<string, SemaphoreSlim>(StringComparer.Ordinal);
            _stateCache = new ConcurrentDictionary<string, JournalState>(StringComparer.Ordinal);
            _stateFileStamps = new ConcurrentDictionary<string, JournalStateFileStamp>(StringComparer.Ordinal);
            _dirtyStateTenants = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
            _tenantWriters = new ConcurrentDictionary<string, TenantWriterState>(StringComparer.Ordinal);
            _stateFlushDebounce = options.StateFlushDebounce;
            _linger = options.Linger;
            _writerIdleTimeout = options.WriterIdleTimeout;
            _balancedFlushWindow = options.BalancedFlushWindow;
            _maxBatchRecords = options.MaxBatchRecords;
            _maxBatchBytes = options.MaxBatchBytes;
            _maxPendingRequests = options.MaxPendingRequests;
            _ackMode = options.AckMode;
            _defaultFormat = options.JournalFormat;
            _jsonCodec = new JsonQueueEventJournalCodec();
            _binaryCodec = new BinaryQueueEventJournalCodec();

            if (!_fileSystem.Directory.Exists(_queueDirectory))
                _fileSystem.Directory.CreateDirectory(_queueDirectory);

            if (_stateFlushDebounce > TimeSpan.Zero)
                _stateFlushTimer = new Timer(OnStateFlushTimer, null, Timeout.Infinite, Timeout.Infinite);
        }

        /// <inheritdoc/>
        public async Task AppendAsync(QueueEventRecord record, CancellationToken ct = default)
        {
            ThrowIfDisposed();

            if (record == null)
                throw new ArgumentNullException(nameof(record));

            ct.ThrowIfCancellationRequested();

            var tenantId = ValidateAppendRecord(record, nameof(record));
            var request = new PendingAppendRequest(
                CloneRecord(record),
                EstimateRecordSize(record),
                createCompletion: _ackMode != QueueEventJournalAckMode.Async);

            // Every ack mode goes through the tenant writer. Durable used to bypass it and fsync
            // once per individual event, which made batch appends arbitrarily slower and left the
            // writer's batching/backpressure settings unused for the strictest mode.
            var writer = GetOrCreateTenantWriter(tenantId, ensureWorkerStarted: true);
            await EnqueueWithBackpressureAsync(writer, request, ct).ConfigureAwait(false);

            if (_ackMode == QueueEventJournalAckMode.Async)
                return;

            await request.Completion!.Task.ConfigureAwait(false);
        }

        /// <inheritdoc/>
        public async Task AppendBatchAsync(IReadOnlyList<QueueEventRecord> records, CancellationToken ct = default)
        {
            ThrowIfDisposed();

            if (records == null)
                throw new ArgumentNullException(nameof(records));

            if (records.Count == 0)
                return;

            if (records.Count == 1 && records[0] != null)
            {
                await AppendAsync(records[0], ct).ConfigureAwait(false);
                return;
            }

            ct.ThrowIfCancellationRequested();

            var tenantId = ValidateAppendBatch(records);
            var request = new PendingAppendRequest(
                CloneRecords(records),
                EstimateBatchSize(records),
                createCompletion: _ackMode != QueueEventJournalAckMode.Async);
            var writer = GetOrCreateTenantWriter(tenantId, ensureWorkerStarted: true);
            await EnqueueWithBackpressureAsync(writer, request, ct).ConfigureAwait(false);

            if (_ackMode == QueueEventJournalAckMode.Async)
                return;

            await request.Completion!.Task.ConfigureAwait(false);
        }

        /// <inheritdoc/>
        public Task<IReadOnlyList<string>> GetTenantIdsAsync(CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();

            if (!_fileSystem.Directory.Exists(_queueDirectory))
                return Task.FromResult<IReadOnlyList<string>>(Array.Empty<string>());

            var tenantIds = _fileSystem.Directory
                .EnumerateDirectories(_queueDirectory)
                .Select(path => _fileSystem.Path.GetFileName(path))
                .Where(name => !string.IsNullOrWhiteSpace(name))
                .Distinct(StringComparer.Ordinal)
                .OrderBy(name => name, StringComparer.Ordinal)
                .ToArray();

            return Task.FromResult<IReadOnlyList<string>>(tenantIds);
        }

        /// <inheritdoc/>
        public async Task<QueueEventReadBatch> ReadBatchAsync(
            string tenantId,
            long offset,
            int maxRecords,
            CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            ValidateTenantIdForPath(tenantId, nameof(tenantId));

            if (offset < 0)
                throw new ArgumentOutOfRangeException(nameof(offset), "Offset cannot be negative.");

            if (maxRecords <= 0)
                throw new ArgumentOutOfRangeException(nameof(maxRecords), "MaxRecords must be greater than zero.");

            var path = GetJournalPath(tenantId);
            if (!_fileSystem.File.Exists(path))
                return new QueueEventReadBatch(Array.Empty<QueueEventRecord>(), 0, true);

            var appendLock = _appendLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await appendLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                using (await AcquireTenantJournalLockAsync(tenantId, ct).ConfigureAwait(false))
                {
                    await FlushAppendStreamWithoutTakingLockAsync(tenantId, ct).ConfigureAwait(false);

                    var state = LoadJournalStateForLockedOperation(tenantId, allowJournalScanCatchUp: false);
                    path = GetJournalPath(tenantId);
                    if (!_fileSystem.File.Exists(path))
                        return new QueueEventReadBatch(Array.Empty<QueueEventRecord>(), state.BaseOffset, true);

                    var effectiveOffset = offset < state.BaseOffset ? state.BaseOffset : offset;
                    var nextRelativeOffset = effectiveOffset - state.BaseOffset;
                    await RepairCorruptTailCoreAsync(tenantId, state, appendLock, ct, lockAlreadyHeld: true).ConfigureAwait(false);

                    using (var stream = _fileSystem.File.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
                    {
                        if (nextRelativeOffset > stream.Length)
                            nextRelativeOffset = stream.Length;

                        var codec = GetCodec(tenantId);
                        var result = await codec.ReadBatchAsync(stream, nextRelativeOffset, maxRecords, ct).ConfigureAwait(false);
                        if (result.EncounteredCorruptTail)
                        {
                            QueueJournalMetrics.RecordCorruptTailDetected();

                            var normalizedRelativeOffset = codec.NormalizeReadOffset(stream, nextRelativeOffset);
                            if (normalizedRelativeOffset < nextRelativeOffset)
                            {
                                var recoveredResult = await codec.ReadBatchAsync(stream, normalizedRelativeOffset, maxRecords, ct).ConfigureAwait(false);
                                if (!recoveredResult.EncounteredCorruptTail)
                                {
                                    _logger.LogDebug(
                                        MisalignedReadOffsetRecoveredEventId,
                                        "Recovered queue journal read offset for tenant {TenantId} from {RequestedOffset} to {RecoveredOffset} while reading {Format}.",
                                        tenantId,
                                        state.BaseOffset + nextRelativeOffset,
                                        state.BaseOffset + normalizedRelativeOffset,
                                        codec.Format);

                                    return new QueueEventReadBatch(
                                        recoveredResult.Records,
                                        state.BaseOffset + recoveredResult.NextOffset,
                                        recoveredResult.ReachedEndOfFile);
                                }
                            }

                            _logger.LogWarning(
                                CorruptTailReadEventId,
                                "Queue journal corrupt tail detected for tenant {TenantId} at offset {Offset} while reading {Format}.",
                                tenantId,
                                state.BaseOffset + result.NextOffset,
                                codec.Format);
                        }

                        return new QueueEventReadBatch(
                            result.Records,
                            state.BaseOffset + result.NextOffset,
                            result.ReachedEndOfFile);
                    }
                }
            }
            finally
            {
                appendLock.Release();
            }
        }

        /// <inheritdoc/>
        public async Task<long> CompactAsync(string tenantId, long processedOffset, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            ValidateTenantIdForPath(tenantId, nameof(tenantId));

            if (processedOffset < 0)
                throw new ArgumentOutOfRangeException(nameof(processedOffset), "Processed offset cannot be negative.");

            var appendLock = _appendLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
            await appendLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                using (await AcquireTenantJournalLockAsync(tenantId, ct).ConfigureAwait(false))
                {
                    CloseTenantAppendStream(tenantId);

                    var state = LoadJournalStateForLockedOperation(tenantId, allowJournalScanCatchUp: false);
                    await RepairCorruptTailCoreAsync(tenantId, state, appendLock, ct, lockAlreadyHeld: true).ConfigureAwait(false);
                    var path = GetJournalPath(tenantId);
                    if (!_fileSystem.File.Exists(path))
                        return state.BaseOffset;

                    var fileInfo = _fileSystem.FileInfo.New(path);
                    var length = fileInfo.Length;
                    var relativeProcessedOffset = processedOffset - state.BaseOffset;
                    if (relativeProcessedOffset <= 0 || relativeProcessedOffset > length)
                        return relativeProcessedOffset > length ? state.BaseOffset + length : state.BaseOffset;

                    if (relativeProcessedOffset == length)
                    {
                        WriteCompactionMarker(tenantId, processedOffset);
                        using (var truncateStream = _fileSystem.File.Open(path, FileMode.Create, FileAccess.Write, FileShare.ReadWrite | FileShare.Delete))
                        {
                            await truncateStream.FlushAsync(ct).ConfigureAwait(false);
                            DurableFileWrite.FlushToDisk(truncateStream);
                        }

                        state.BaseOffset = processedOffset;
                        state.TailOffset = processedOffset;
                        SaveJournalState(tenantId, state);
                        DeleteCompactionMarker(tenantId);
                        return processedOffset;
                    }

                    var tempPath = path + ".compact";
                    WriteCompactionMarker(tenantId, processedOffset);
                    using (var source = _fileSystem.File.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
                    using (var destination = _fileSystem.File.Open(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
                    {
                        source.Seek(relativeProcessedOffset, SeekOrigin.Begin);
                        await source.CopyToAsync(destination, 16 * 1024, ct).ConfigureAwait(false);
                        await DurableFileWrite.FlushToDiskAsync(destination, ct).ConfigureAwait(false);
                    }

                    ReplaceFileAtomically(tempPath, path);
                    state.BaseOffset = processedOffset;
                    state.TailOffset = processedOffset + (length - relativeProcessedOffset);
                    SaveJournalState(tenantId, state);
                    DeleteCompactionMarker(tenantId);
                    return processedOffset;
                }
            }
            finally
            {
                appendLock.Release();
            }
        }

        /// <inheritdoc/>
        public async Task<long> GetTailOffsetAsync(string tenantId, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            ValidateTenantIdForPath(tenantId, nameof(tenantId));

            ct.ThrowIfCancellationRequested();
            using (await AcquireTenantJournalLockAsync(tenantId, ct).ConfigureAwait(false))
            {
                var state = LoadJournalStateForLockedOperation(tenantId, allowJournalScanCatchUp: false);
                return state.TailOffset;
            }
        }

        /// <inheritdoc/>
        public async Task<long> GetBaseOffsetAsync(string tenantId, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            ValidateTenantIdForPath(tenantId, nameof(tenantId));

            ct.ThrowIfCancellationRequested();
            using (await AcquireTenantJournalLockAsync(tenantId, ct).ConfigureAwait(false))
            {
                var state = LoadJournalStateForLockedOperation(tenantId, allowJournalScanCatchUp: false);
                return state.BaseOffset;
            }
        }

        /// <inheritdoc/>
        public QueueJournalWritePathStatistics GetWritePathStatisticsSnapshot()
        {
            return new QueueJournalWritePathStatistics
            {
                AppendBatchCount = Interlocked.Read(ref _observedAppendBatchCount),
                SingleRecordAppendBatchCount = Interlocked.Read(ref _observedSingleRecordAppendBatchCount),
                MultiRecordAppendBatchCount = Interlocked.Read(ref _observedMultiRecordAppendBatchCount),
                AppendedRecordCount = Interlocked.Read(ref _observedAppendedRecordCount),
                AppendedBytes = Interlocked.Read(ref _observedAppendedBytes),
                AppendTicks = Interlocked.Read(ref _observedAppendTicks),
                FlushCount = Interlocked.Read(ref _observedFlushCount),
                FlushTicks = Interlocked.Read(ref _observedFlushTicks),
            };
        }

        private TenantWriterState GetOrCreateTenantWriter(string tenantId, bool ensureWorkerStarted)
        {
            var writer = _tenantWriters.GetOrAdd(tenantId, id => new TenantWriterState(id, _maxPendingRequests));
            if (ensureWorkerStarted)
                EnsureTenantWriterStarted(writer);

            return writer;
        }

        private void EnsureTenantWriterStarted(TenantWriterState writer)
        {
            if (Volatile.Read(ref writer.WorkerStarted) == 1)
                return;

            lock (writer.StartSync)
            {
                if (writer.WorkerStarted == 1)
                    return;

                // Publish the worker task before the started flag, so a concurrent append can never
                // observe "started" together with the pristine Task.CompletedTask placeholder and
                // wrongly conclude that the writer has stopped.
                writer.WorkerTask = Task.Run(() => RunTenantWriterAsync(writer));
                Volatile.Write(ref writer.WorkerStarted, 1);
            }
        }

        private async Task RunTenantWriterAsync(TenantWriterState writer)
        {
            PendingAppendRequest? dequeuedRequest = null;
            try
            {
                while (true)
                {
                    if (writer.ShutdownRequested && writer.PendingRequests.IsEmpty)
                        break;

                    dequeuedRequest = await WaitForNextRequestAsync(writer).ConfigureAwait(false);
                    if (dequeuedRequest == null)
                        continue;

                    var firstRequest = dequeuedRequest;
                    dequeuedRequest = null;
                    var batch = await CollectBatchAsync(writer, firstRequest).ConfigureAwait(false);
                    try
                    {
                        await WriteBatchAsync(writer, batch).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        CloseTenantAppendStream(writer);
                        FailRequests(batch, ex);
                        _logger.LogError(ex, "Queue journal append batch failed for tenant {TenantId}", writer.TenantId);
                    }
                }

                await FlushAppendStreamIfNeededAsync(writer).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (writer.ShutdownRequested)
            {
                // Shutdown cancels the writer's waits. Requests that were dequeued before the
                // cancellation are failed in the finally block instead of leaving their awaiters
                // blocked forever.
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Queue journal writer crashed for tenant {TenantId}", writer.TenantId);
            }
            finally
            {
                writer.StopAcceptingRequests();
                var stoppedException = new OperationCanceledException(
                    $"The queue journal writer for tenant '{writer.TenantId}' stopped before the append completed.");
                if (dequeuedRequest != null)
                    FailRequests(new[] { dequeuedRequest }, stoppedException);

                FailPendingRequests(writer, stoppedException);
                CloseTenantAppendStream(writer);
            }
        }

        private async Task<PendingAppendRequest?> WaitForNextRequestAsync(TenantWriterState writer)
        {
            while (true)
            {
                if (TryDequeuePendingRequest(writer, out var request))
                    return request;

                if (writer.ShutdownRequested)
                    return null;

                if (_ackMode == QueueEventJournalAckMode.Balanced && writer.HasUnflushedData)
                {
                    var flushDelay = GetBalancedFlushDelay(writer);
                    if (flushDelay <= TimeSpan.Zero)
                    {
                        await FlushAppendStreamIfNeededAsync(writer).ConfigureAwait(false);
                        continue;
                    }

                    var waitTimeout = GetNextIdleWaitTimeout(flushDelay);
                    var signaled = await writer.Signal.WaitAsync(waitTimeout, writer.Cancellation.Token).ConfigureAwait(false);
                    if (!signaled)
                    {
                        if (flushDelay <= waitTimeout)
                            await FlushAppendStreamIfNeededAsync(writer).ConfigureAwait(false);
                        else
                            CloseTenantAppendStream(writer);

                        continue;
                    }

                    if (TryDequeuePendingRequest(writer, out request, signalAlreadyConsumed: true))
                        return request;

                    continue;
                }

                if (_writerIdleTimeout == TimeSpan.Zero)
                {
                    CloseTenantAppendStream(writer);
                    await writer.Signal.WaitAsync(writer.Cancellation.Token).ConfigureAwait(false);
                    if (TryDequeuePendingRequest(writer, out request, signalAlreadyConsumed: true))
                        return request;

                    continue;
                }

                var hasSignal = await writer.Signal.WaitAsync(_writerIdleTimeout, writer.Cancellation.Token).ConfigureAwait(false);
                if (!hasSignal)
                {
                    CloseTenantAppendStream(writer);
                    continue;
                }

                if (TryDequeuePendingRequest(writer, out request, signalAlreadyConsumed: true))
                    return request;
            }
        }

        private async Task<List<PendingAppendRequest>> CollectBatchAsync(TenantWriterState writer, PendingAppendRequest firstRequest)
        {
            var batch = new List<PendingAppendRequest> { firstRequest };
            try
            {
                var totalRecords = firstRequest.RecordCount;
                var totalBytes = firstRequest.EstimatedBytes;
                var sawBacklog = !writer.PendingRequests.IsEmpty;

                if (!IsBatchBudgetReached(totalRecords, totalBytes)
                    && DrainQueuedRequests(writer, batch, ref totalRecords, ref totalBytes))
                {
                    sawBacklog = true;
                }

                if (_linger <= TimeSpan.Zero
                    || IsBatchBudgetReached(totalRecords, totalBytes)
                    || !sawBacklog
                    || HasPendingRequestThatExceedsBudget(writer, totalRecords, totalBytes))
                {
                    return batch;
                }

                var deadlineUtc = DateTime.UtcNow + _linger;
                while (!writer.ShutdownRequested)
                {
                    if (IsBatchBudgetReached(totalRecords, totalBytes)
                        || HasPendingRequestThatExceedsBudget(writer, totalRecords, totalBytes))
                    {
                        break;
                    }

                    var remaining = deadlineUtc - DateTime.UtcNow;
                    if (remaining <= TimeSpan.Zero)
                        break;

                    var signaled = await writer.Signal.WaitAsync(remaining, writer.Cancellation.Token).ConfigureAwait(false);
                    if (!signaled)
                        break;

                    DrainQueuedRequests(writer, batch, ref totalRecords, ref totalBytes);
                }

                return batch;
            }
            catch (Exception ex)
            {
                // Requests drained into the local batch are no longer reachable from the queue, so
                // they must be failed here or their awaiters would block forever.
                FailRequests(batch, ex);
                throw;
            }
        }

        private bool DrainQueuedRequests(
            TenantWriterState writer,
            List<PendingAppendRequest> batch,
            ref int totalRecords,
            ref int totalBytes)
        {
            var drainedAny = false;
            while (writer.PendingRequests.TryPeek(out var nextRequest)
                && nextRequest != null
                && CanAddToBatch(nextRequest, totalRecords, totalBytes)
                && TryDequeuePendingRequest(writer, out var dequeuedRequest))
            {
                batch.Add(dequeuedRequest);
                totalRecords += dequeuedRequest.RecordCount;
                totalBytes += dequeuedRequest.EstimatedBytes;
                drainedAny = true;
            }

            return drainedAny;
        }

        private bool IsBatchBudgetReached(int totalRecords, int totalBytes)
        {
            return totalRecords >= _maxBatchRecords || totalBytes >= _maxBatchBytes;
        }

        private bool HasPendingRequestThatExceedsBudget(TenantWriterState writer, int totalRecords, int totalBytes)
        {
            if (!writer.PendingRequests.TryPeek(out var nextRequest) || nextRequest == null)
                return false;

            return !CanAddToBatch(nextRequest, totalRecords, totalBytes);
        }

        private bool CanAddToBatch(PendingAppendRequest request, int totalRecords, int totalBytes)
        {
            // Requests are atomic: a request larger than the budget is written by itself, while
            // smaller requests are only coalesced when the whole request fits the remaining budget.
            return request.RecordCount <= _maxBatchRecords - totalRecords
                && request.EstimatedBytes <= _maxBatchBytes - totalBytes;
        }

        private bool TryDequeuePendingRequest(
            TenantWriterState writer,
            [NotNullWhen(true)] out PendingAppendRequest? request,
            bool signalAlreadyConsumed = false)
        {
            if (writer.PendingRequests.TryDequeue(out request))
            {
                if (!signalAlreadyConsumed)
                    writer.Signal.Wait(0);

                writer.ReleasePendingSlot();
                return true;
            }

            request = null;
            return false;
        }

        private async Task WriteBatchAsync(TenantWriterState writer, IReadOnlyList<PendingAppendRequest> batch)
        {
            var batchStartedAt = Stopwatch.GetTimestamp();
            var appendLock = _appendLocks.GetOrAdd(writer.TenantId, _ => new SemaphoreSlim(1, 1));
            await appendLock.WaitAsync(writer.Cancellation.Token).ConfigureAwait(false);
            try
            {
                using (await AcquireTenantJournalLockAsync(writer.TenantId, writer.Cancellation.Token).ConfigureAwait(false))
                {
                    // Durable re-opens the journal per batch. Balanced/Async may reuse the handle
                    // only after the state and repair checks below prove it still matches this
                    // locked view; another instance may have appended interleaved records or
                    // atomically replaced queue.log during compaction.
                    if (_ackMode == QueueEventJournalAckMode.Durable)
                        CloseTenantAppendStream(writer);

                    var state = LoadJournalStateForLockedOperationCore(writer.TenantId, allowJournalScanCatchUp: true, out var journalLengthMatched);
                    // The cross-instance tenant lock is held, so no other instance can append,
                    // compact, or rewrite the journal; with the state stamp unchanged and the
                    // journal's measured length equal to the expected length, RepairCorruptTailCoreAsync
                    // could not find a tail to repair.
                    if (!journalLengthMatched)
                        await RepairCorruptTailCoreAsync(writer.TenantId, state, appendLock, writer.Cancellation.Token, lockAlreadyHeld: true).ConfigureAwait(false);
                    var stream = GetOrOpenAppendStream(writer, state);
                    var shouldFlushBeforeAck = ShouldFlushBeforeAck(writer);
                    var keepStreamOpen = false;

                    // Both shapes serialize here and then share one write/flush/metrics/completion
                    // path, so no exit can skip CompleteRequests and strand an awaiter.
                    QueueEventJournalBatchBuffer? serializedBatch = null;
                    byte[] buffer;
                    int length;
                    int recordCount;
                    try
                    {
                        if (batch.Count == 1 && batch[0].TryGetSingleRecord(out var singleAppendRecord))
                        {
                            buffer = SerializeSingleRecord(state, singleAppendRecord);
                            length = buffer.Length;
                            recordCount = 1;
                        }
                        else
                        {
                            serializedBatch = SerializeBatch(state, batch, out var batchRecords);
                            buffer = serializedBatch.Buffer;
                            length = serializedBatch.Length;
                            recordCount = batchRecords.Length;
                        }

                        if (length == 0)
                        {
                            // Nothing was serialized (defensive: an empty request). The requests are
                            // already dequeued, so they still have to be completed.
                            CompleteRequests(batch);
                            return;
                        }

                        await stream.WriteAsync(buffer, 0, length, writer.Cancellation.Token).ConfigureAwait(false);

                        if (shouldFlushBeforeAck)
                        {
                            await FlushAppendStreamCoreAsync(writer).ConfigureAwait(false);
                        }
                        else
                        {
                            // Hand any managed FileStream buffer to the OS before the file lock is
                            // released, without fsyncing so Balanced/Async ack contracts stay intact.
                            await stream.FlushAsync(writer.Cancellation.Token).ConfigureAwait(false);
                            writer.HasUnflushedData = true;
                        }

                        state.TailOffset += length;

                        // Persist the state only after the bytes are visible in the journal file: the
                        // state save rescans the file, so saving first would drop the new tail offset.
                        MarkJournalStateDirty(writer.TenantId);

                        // One timestamp pair per operation: the append metrics and the write-path
                        // statistics report the same span.
                        var durationTicks = Stopwatch.GetTimestamp() - batchStartedAt;
                        QueueJournalOperationMetrics.RecordAppendBatch(length, durationTicks);
                        RecordObservedAppendBatch(recordCount, length, durationTicks);
                        CompleteRequests(batch);
                        keepStreamOpen = _ackMode != QueueEventJournalAckMode.Durable;
                    }
                    finally
                    {
                        serializedBatch?.Dispose();
                        if (!keepStreamOpen)
                            CloseTenantAppendStream(writer);
                    }
                }
            }
            finally
            {
                appendLock.Release();
            }
        }

        private async Task EnqueueWithBackpressureAsync(TenantWriterState writer, PendingAppendRequest request, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            await writer.WaitForPendingSlotAsync(ct).ConfigureAwait(false);

            var enqueued = false;
            try
            {
                ct.ThrowIfCancellationRequested();
                if (!writer.TryEnqueue(request))
                    throw writer.CreateStoppedException();

                enqueued = true;
            }
            finally
            {
                if (!enqueued)
                    writer.ReleasePendingSlot();
            }
        }

        private byte[] SerializeSingleRecord(JournalState state, QueueEventRecord record)
        {
            var nextSequence = state.LastSequenceNumber + 1;
            var bytes = GetCodec(state.Format).SerializeRecord(record, nextSequence);
            state.LastSequenceNumber = nextSequence;
            return bytes;
        }

        private QueueEventJournalBatchBuffer SerializeBatch(JournalState state, IReadOnlyList<QueueEventRecord> records)
        {
            var serializedBatch = GetCodec(state.Format).SerializeBatch(records, state.LastSequenceNumber);
            state.LastSequenceNumber += records.Count;
            return serializedBatch;
        }

        private QueueEventJournalBatchBuffer SerializeBatch(JournalState state, IReadOnlyList<PendingAppendRequest> batch, out QueueEventRecord[] batchRecords)
        {
            var totalRecordCount = 0;
            foreach (var request in batch)
                totalRecordCount += request.RecordCount;

            batchRecords = new QueueEventRecord[totalRecordCount];
            var recordIndex = 0;

            foreach (var request in batch)
            {
                if (request.TryGetSingleRecord(out var singleRecord))
                {
                    batchRecords[recordIndex++] = singleRecord;
                    continue;
                }

                foreach (var record in request.Records)
                    batchRecords[recordIndex++] = record;
            }

            return SerializeBatch(state, batchRecords);
        }

        private Stream GetOrOpenAppendStream(TenantWriterState writer, JournalState state)
        {
            var stream = writer.AppendStream;
            if (stream != null
                && ReferenceEquals(writer.AppendState, state)
                && stream.CanSeek
                && stream.Position == state.TailOffset - state.BaseOffset)
            {
                return stream;
            }

            CloseTenantAppendStream(writer);
            return EnsureAppendStream(writer, state);
        }

        private Stream EnsureAppendStream(TenantWriterState writer, JournalState? appendState)
        {
            if (writer.AppendStream != null)
                return writer.AppendStream;

            var tenantDirectory = GetTenantDirectory(writer.TenantId);
            if (!_fileSystem.Directory.Exists(tenantDirectory))
                _fileSystem.Directory.CreateDirectory(tenantDirectory);

            var stream = _fileSystem.File.Open(
                GetJournalPath(writer.TenantId),
                FileMode.Append,
                FileAccess.Write,
                FileShare.ReadWrite | FileShare.Delete);
            writer.AppendStream = stream;
            writer.AppendState = appendState;
            return stream;
        }

        private bool ShouldFlushBeforeAck(TenantWriterState writer)
        {
            if (_ackMode == QueueEventJournalAckMode.Durable)
                return true;

            if (_ackMode != QueueEventJournalAckMode.Balanced)
                return false;

            if (writer.PendingRequests.IsEmpty)
                return true;

            return GetBalancedFlushDelay(writer) <= TimeSpan.Zero;
        }

        private TimeSpan GetBalancedFlushDelay(TenantWriterState writer)
        {
            if (_balancedFlushWindow <= TimeSpan.Zero)
                return TimeSpan.Zero;

            var elapsed = DateTime.UtcNow - writer.LastFlushUtc;
            return elapsed >= _balancedFlushWindow
                ? TimeSpan.Zero
                : _balancedFlushWindow - elapsed;
        }

        private TimeSpan GetNextIdleWaitTimeout(TimeSpan flushDelay)
        {
            if (_writerIdleTimeout == TimeSpan.Zero)
                return flushDelay;

            return flushDelay <= _writerIdleTimeout ? flushDelay : _writerIdleTimeout;
        }

        private async Task FlushAppendStreamIfNeededAsync(TenantWriterState writer)
        {
            if (!writer.HasUnflushedData)
                return;

            var appendLock = _appendLocks.GetOrAdd(writer.TenantId, _ => new SemaphoreSlim(1, 1));
            await appendLock.WaitAsync(writer.Cancellation.Token).ConfigureAwait(false);
            try
            {
                await FlushAppendStreamCoreAsync(writer).ConfigureAwait(false);
            }
            finally
            {
                appendLock.Release();
            }
        }

        private async Task FlushAppendStreamWithoutTakingLockAsync(string tenantId, CancellationToken ct)
        {
            if (!_tenantWriters.TryGetValue(tenantId, out var writer))
                return;

            if (!writer.HasUnflushedData)
                return;

            await FlushAppendStreamCoreAsync(writer, ct).ConfigureAwait(false);
        }

        private async Task FlushAppendStreamCoreAsync(TenantWriterState writer)
        {
            await FlushAppendStreamCoreAsync(writer, writer.Cancellation.Token).ConfigureAwait(false);
        }

        private async Task FlushAppendStreamCoreAsync(TenantWriterState writer, CancellationToken ct)
        {
            var flushStartedAt = Stopwatch.GetTimestamp();
            var reopenedForFlush = false;
            if (writer.AppendStream == null)
            {
                // The idle timeout closed the append stream, but the bytes were only handed to the
                // OS. Reopen the journal so this flush actually reaches the device; reporting
                // success without an fsync would be a false durability signal.
                if (!_fileSystem.File.Exists(GetJournalPath(writer.TenantId)))
                {
                    CompleteAppendFlush(writer, flushStartedAt);
                    return;
                }

                EnsureAppendStream(writer, appendState: null);
                reopenedForFlush = true;
            }

            try
            {
                await DurableFileWrite.FlushToDiskAsync(writer.AppendStream!, ct).ConfigureAwait(false);
            }
            finally
            {
                // Do not cache a handle that a cross-instance compaction may already have replaced;
                // the next append reopens any way (the idle timeout closed it before this flush).
                if (reopenedForFlush)
                    CloseTenantAppendStream(writer);
            }

            CompleteAppendFlush(writer, flushStartedAt);
        }

        private void CompleteAppendFlush(TenantWriterState writer, long flushStartedAt)
        {
            writer.HasUnflushedData = false;
            writer.LastFlushUtc = DateTime.UtcNow;
            var durationTicks = Stopwatch.GetTimestamp() - flushStartedAt;
            QueueJournalOperationMetrics.RecordFlush(durationTicks);
            Interlocked.Increment(ref _observedFlushCount);
            Interlocked.Add(ref _observedFlushTicks, durationTicks);
        }

        private void RecordObservedAppendBatch(int recordCount, int totalBytes, long durationTicks)
        {
            Interlocked.Increment(ref _observedAppendBatchCount);
            if (recordCount == 1)
                Interlocked.Increment(ref _observedSingleRecordAppendBatchCount);
            else
                Interlocked.Increment(ref _observedMultiRecordAppendBatchCount);

            Interlocked.Add(ref _observedAppendedRecordCount, recordCount);
            Interlocked.Add(ref _observedAppendedBytes, totalBytes);
            Interlocked.Add(ref _observedAppendTicks, durationTicks);
        }

        private void CompleteRequests(IReadOnlyList<PendingAppendRequest> batch)
        {
            foreach (var request in batch)
                request.TrySetCompleted();
        }

        private void FailRequests(IReadOnlyList<PendingAppendRequest> batch, Exception exception)
        {
            var failedRecords = 0;
            foreach (var request in batch)
            {
                failedRecords += request.RecordCount;
                request.TrySetException(exception);
            }

            QueueJournalMetrics.RecordAppendFailed(failedRecords);
        }

        private void FailPendingRequests(TenantWriterState writer, Exception exception)
        {
            writer.StopAcceptingRequests();
            var failedRecords = 0;
            while (writer.PendingRequests.TryDequeue(out var request))
            {
                failedRecords += request.RecordCount;
                writer.ReleasePendingSlot();
                request.TrySetException(exception);
            }

            QueueJournalMetrics.RecordAppendFailed(failedRecords);
        }

        private string ValidateAppendBatch(IReadOnlyList<QueueEventRecord> records)
        {
            var tenantId = ValidateAppendRecord(records[0], nameof(records));

            for (var i = 0; i < records.Count; i++)
            {
                var record = records[i];
                ValidateAppendRecord(record, nameof(records));

                if (!string.Equals(record.TenantId, tenantId, StringComparison.Ordinal))
                    throw new ArgumentException("All queue event records in a batch must belong to the same tenant.", nameof(records));
            }

            return tenantId!;
        }

        private static string ValidateAppendRecord(QueueEventRecord record, string paramName)
        {
            if (record == null)
                throw new ArgumentException("Queue event record cannot be null.", paramName);

            if (string.IsNullOrWhiteSpace(record.TenantId))
                throw new ArgumentException("TenantId cannot be empty", paramName);

            ValidateTenantIdForPath(record.TenantId, paramName);

            if (string.IsNullOrWhiteSpace(record.FileKey))
                throw new ArgumentException("FileKey cannot be empty", paramName);

            return record.TenantId;
        }

        private static void ValidateTenantIdForPath(string? tenantId, string paramName)
        {
            TenantIdValidator.Validate(tenantId, paramName);
        }

        private IReadOnlyList<QueueEventRecord> CloneRecords(IReadOnlyList<QueueEventRecord> records)
        {
            var clones = new QueueEventRecord[records.Count];
            for (var i = 0; i < records.Count; i++)
                clones[i] = CloneRecord(records[i]);

            return clones;
        }

        private static QueueEventRecord CloneRecord(QueueEventRecord record)
        {
            return new QueueEventRecord
            {
                SchemaVersion = record.SchemaVersion,
                EventId = record.EventId,
                TenantId = record.TenantId,
                FileKey = record.FileKey,
                EventType = record.EventType,
                OccurredAtUtc = record.OccurredAtUtc,
                SequenceNumber = record.SequenceNumber,
                PayloadCrc32 = record.PayloadCrc32,
                VolumeId = record.VolumeId,
                PhysicalPath = record.PhysicalPath,
                DirectoryPath = record.DirectoryPath,
                FileSize = record.FileSize,
                Status = record.Status,
                ProcessingStartTimeUtc = record.ProcessingStartTimeUtc,
                RetryCount = record.RetryCount,
                AvailableForProcessingAtUtc = record.AvailableForProcessingAtUtc,
                ErrorMessage = record.ErrorMessage,
                OriginalFileName = record.OriginalFileName,
                FileExtension = record.FileExtension,
                ImportOperationId = record.ImportOperationId,
            };
        }

        private static int EstimateBatchSize(IReadOnlyList<QueueEventRecord> records)
        {
            var total = 0;
            for (var i = 0; i < records.Count; i++)
                total += EstimateRecordSize(records[i]);

            return total;
        }

        private static int EstimateRecordSize(QueueEventRecord record)
        {
            var total = 256;
            total += record.EventId?.Length ?? 0;
            total += record.TenantId?.Length ?? 0;
            total += record.FileKey?.Length ?? 0;
            total += record.VolumeId?.Length ?? 0;
            total += record.PhysicalPath?.Length ?? 0;
            total += record.DirectoryPath?.Length ?? 0;
            total += record.ErrorMessage?.Length ?? 0;
            total += record.OriginalFileName?.Length ?? 0;
            total += record.FileExtension?.Length ?? 0;
            total += record.ImportOperationId?.Length ?? 0;
            return total;
        }

        private void CloseTenantAppendStream(string tenantId)
        {
            if (_tenantWriters.TryGetValue(tenantId, out var writer))
                CloseTenantAppendStream(writer);
        }

        private void CloseTenantAppendStream(TenantWriterState writer)
        {
            var stream = writer.AppendStream;
            writer.AppendStream = null;
            writer.AppendState = null;
            if (stream == null)
                return;

            try
            {
                stream.Dispose();
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }

        private void ThrowIfDisposed()
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(FileQueueEventJournal));
        }

        private string GetTenantDirectory(string tenantId)
        {
            ValidateTenantIdForPath(tenantId, nameof(tenantId));
            return _fileSystem.Path.Combine(_queueDirectory, tenantId);
        }

        private string GetJournalPath(string tenantId)
        {
            return _fileSystem.Path.Combine(GetTenantDirectory(tenantId), "queue.log");
        }

        private string GetJournalStatePath(string tenantId)
        {
            return _fileSystem.Path.Combine(GetTenantDirectory(tenantId), "queue.state.json");
        }

        private string GetJournalLockPath(string tenantId)
        {
            return _fileSystem.Path.Combine(GetTenantDirectory(tenantId), "queue.lock");
        }

        private async Task<IDisposable> AcquireTenantJournalLockAsync(string tenantId, CancellationToken ct)
        {
            var tenantDirectory = GetTenantDirectory(tenantId);
            if (!_fileSystem.Directory.Exists(tenantDirectory))
                _fileSystem.Directory.CreateDirectory(tenantDirectory);

            var lockPath = GetJournalLockPath(tenantId);
            const int retryDelayMs = 10;
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                try
                {
                    var stream = _fileSystem.File.Open(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
                    return new TenantJournalFileLock(stream);
                }
                catch (IOException)
                {
                    await Task.Delay(retryDelayMs, ct).ConfigureAwait(false);
                }
                catch (UnauthorizedAccessException)
                {
                    await Task.Delay(retryDelayMs, ct).ConfigureAwait(false);
                }
            }
        }

        private IQueueEventJournalCodec GetCodec(string tenantId)
        {
            return GetCodec(ResolveJournalFormat(tenantId));
        }

        private IQueueEventJournalCodec GetCodec(JournalFormat format)
        {
            return format == JournalFormat.BinaryV1 ? _binaryCodec : _jsonCodec;
        }

        private JournalFormat ResolveJournalFormat(string tenantId)
        {
            var path = GetJournalPath(tenantId);
            if (!_fileSystem.File.Exists(path))
                return _defaultFormat;

            try
            {
                var fileInfo = _fileSystem.FileInfo.New(path);
                if (fileInfo.Length == 0)
                    return _defaultFormat;

                using (var stream = _fileSystem.File.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
                {
                    var prefix = new byte[4];
                    var bytesRead = stream.Read(prefix, 0, prefix.Length);
                    if (BinaryQueueEventJournalCodec.MatchesMagic(prefix, bytesRead))
                        return JournalFormat.BinaryV1;

                    // Skip a UTF-8 BOM before the JSON check: the JSON codec tolerates a BOM per
                    // line, so treating a BOM'd journal as BinaryV1 would make the scan fail at
                    // offset 0 and the repair path would truncate the whole journal.
                    var jsonStart = bytesRead >= 3
                        && prefix[0] == 0xEF
                        && prefix[1] == 0xBB
                        && prefix[2] == 0xBF
                        ? 3
                        : 0;

                    if (bytesRead > jsonStart && prefix[jsonStart] == (byte)'{')
                        return JournalFormat.JsonLines;
                }
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
            {
                _logger.LogWarning(ex, "Failed to detect queue journal format for tenant {TenantId}. Falling back to configured default.", tenantId);
            }

            return _defaultFormat;
        }

        private async Task RepairCorruptTailCoreAsync(
            string tenantId,
            JournalState state,
            SemaphoreSlim appendLock,
            CancellationToken ct,
            bool lockAlreadyHeld)
        {
            var path = GetJournalPath(tenantId);
            if (!_fileSystem.File.Exists(path))
                return;

            var expectedLength = Math.Max(0, state.TailOffset - state.BaseOffset);
            var fileLength = _fileSystem.FileInfo.New(path).Length;
            if (fileLength <= expectedLength)
                return;

            if (!lockAlreadyHeld)
                await appendLock.WaitAsync(ct).ConfigureAwait(false);

            try
            {
                var currentState = LoadJournalState(tenantId);
                if (!ReferenceEquals(currentState, state))
                {
                    var currentExpectedLength = Math.Max(0, currentState.TailOffset - currentState.BaseOffset);
                    if (currentExpectedLength >= expectedLength)
                    {
                        state = currentState;
                        expectedLength = currentExpectedLength;
                    }
                }

                fileLength = _fileSystem.FileInfo.New(path).Length;
                if (fileLength <= expectedLength)
                    return;

                var scan = ScanJournal(tenantId, state.Format);
                if (scan.LastValidOffset > expectedLength)
                {
                    expectedLength = scan.LastValidOffset;
                    state.TailOffset = state.BaseOffset + scan.LastValidOffset;
                    state.LastSequenceNumber = scan.LastSequenceNumber;

                    if (!scan.EncounteredCorruptTail || fileLength <= expectedLength)
                    {
                        SaveJournalState(tenantId, state);
                        return;
                    }
                }

                // A journal whose very first record cannot be read is not a "corrupt tail": the
                // configured format may simply not match the file. Truncating would erase all
                // records, so leave the file untouched and surface the problem instead.
                if (expectedLength == 0 && scan.LastValidOffset == 0)
                {
                    _logger.LogError(
                        "Queue journal for tenant {TenantId} does not start with a valid {Format} record; refusing to truncate the file (length {FileLength}). Verify JournalFormat or recover the file manually.",
                        tenantId,
                        state.Format,
                        fileLength);
                    return;
                }

                CloseTenantAppendStream(tenantId);
                using (var stream = _fileSystem.File.Open(path, FileMode.Open, FileAccess.Write, FileShare.Read))
                {
                    stream.SetLength(expectedLength);
                    await DurableFileWrite.FlushToDiskAsync(stream, ct).ConfigureAwait(false);
                }

                state.CorruptTailDetected = true;
                state.LastCorruptTailDetectedAtUtc = DateTime.UtcNow;
                state.LastCorruptTailOffset = state.BaseOffset + expectedLength;
                state.AutoRepairCount++;
                QueueJournalMetrics.RecordCorruptTailAutoRepaired();

                _logger.LogWarning(
                    CorruptTailTruncatedEventId,
                    "Truncated corrupt queue journal tail for tenant {TenantId} from {OriginalLength} bytes to {RecoveredLength} bytes.",
                    tenantId,
                    fileLength,
                    expectedLength);

                SaveJournalState(tenantId, state);
            }
            finally
            {
                if (!lockAlreadyHeld)
                    appendLock.Release();
            }
        }

        private QueueEventJournalCodecScanResult ScanJournal(string tenantId, JournalFormat format)
        {
            var path = GetJournalPath(tenantId);
            if (!_fileSystem.File.Exists(path))
                return new QueueEventJournalCodecScanResult(0, 0, false);

            using (var stream = _fileSystem.File.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
                return GetCodec(format).Scan(stream);
        }

        private JournalState LoadJournalState(string tenantId)
        {
            return _stateCache.GetOrAdd(tenantId, LoadJournalStateFromDisk);
        }

        private JournalState LoadJournalStateForLockedOperation(string tenantId, bool allowJournalScanCatchUp)
        {
            return LoadJournalStateForLockedOperationCore(tenantId, allowJournalScanCatchUp, out _);
        }

        private JournalState LoadJournalStateForLockedOperationCore(
            string tenantId,
            bool allowJournalScanCatchUp,
            out bool journalLengthMatched)
        {
            journalLengthMatched = false;
            var state = LoadJournalState(tenantId);
            if (!HasJournalStateFileChangedSinceCached(tenantId))
            {
                if (allowJournalScanCatchUp)
                {
                    var path = GetJournalPath(tenantId);
                    var fileInfo = _fileSystem.FileInfo.New(path);
                    if (fileInfo.Exists)
                    {
                        var expectedLength = Math.Max(0, state.TailOffset - state.BaseOffset);
                        var fileLength = fileInfo.Length;
                        if (fileLength != expectedLength)
                            return ReloadJournalStateFromDisk(tenantId, scanJournal: true);

                        journalLengthMatched = true;
                    }
                }

                return state;
            }

            return ReloadJournalStateFromDisk(tenantId, scanJournal: false);
        }

        private JournalState ReloadJournalStateFromDisk(string tenantId, bool scanJournal)
        {
            var state = LoadJournalStateFromDisk(tenantId, scanJournal);
            _stateCache[tenantId] = state;
            return state;
        }

        private JournalState LoadJournalStateFromDisk(string tenantId)
        {
            return LoadJournalStateFromDisk(tenantId, scanJournal: true);
        }

        private JournalState LoadJournalStateFromDisk(string tenantId, bool scanJournal)
        {
            var path = GetJournalStatePath(tenantId);
            var needsRepair = false;
            if (_fileSystem.File.Exists(path))
            {
                try
                {
                    // Allow readers to coexist with atomic state-file replacement on Windows.
                    using (var stream = _fileSystem.File.Open(
                        path,
                        FileMode.Open,
                        FileAccess.Read,
                        FileShare.ReadWrite | FileShare.Delete))
                    {
                        var state = JsonSerializer.Deserialize<JournalState>(stream, JsonOptions);
                        if (state != null)
                        {
                            // Must run before NormalizeJournalState: the marker relies on the
                            // state file's TailOffset and the compacted journal's byte length.
                            ApplyCompactionMarker(tenantId, state);
                            NormalizeJournalState(tenantId, state, scanJournal);
                            CacheJournalStateFileStamp(tenantId);
                            return state;
                        }
                    }

                    needsRepair = true;
                }
                catch (Exception ex) when (ex is IOException || ex is JsonException || ex is UnauthorizedAccessException)
                {
                    _logger.LogWarning(ex, "Failed to load journal state for tenant {TenantId}", tenantId);
                    needsRepair = true;
                }
            }

            var fallback = new JournalState();
            NormalizeJournalState(tenantId, fallback, scanJournal);
            CacheJournalStateFileStamp(tenantId);

            if (needsRepair)
            {
                try
                {
                    SaveJournalState(tenantId, fallback);
                }
                catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
                {
                    _logger.LogWarning(ex, "Failed to repair journal state for tenant {TenantId}", tenantId);
                }
            }

            return fallback;
        }

        private void SaveJournalState(string tenantId, JournalState state, bool rescanJournal = false)
        {
            // The caller normally owns the authoritative tail offset for this save; rescanning the
            // journal here would discard in-memory progress that has not been flushed yet. Shutdown
            // is the exception: writers may have timed out mid-append, so the persisted tail must be
            // reconciled with the bytes that actually reached the file.
            NormalizeJournalState(tenantId, state, scanJournal: rescanJournal);
            var tenantDirectory = GetTenantDirectory(tenantId);
            if (!_fileSystem.Directory.Exists(tenantDirectory))
                _fileSystem.Directory.CreateDirectory(tenantDirectory);

            var path = GetJournalStatePath(tenantId);
            var tempPath = path + ".tmp." + Guid.NewGuid().ToString("N");
            try
            {
                using (var stream = _fileSystem.File.Open(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
                {
                    JsonSerializer.Serialize(stream, state, JsonOptions);
                    DurableFileWrite.FlushToDisk(stream);
                }

                ReplaceFileAtomically(tempPath, path);
                _stateCache[tenantId] = state;
                CacheJournalStateFileStamp(tenantId);
                _dirtyStateTenants.TryRemove(tenantId, out _);
            }
            finally
            {
                if (_fileSystem.File.Exists(tempPath))
                {
                    try
                    {
                        _fileSystem.File.Delete(tempPath);
                    }
                    catch (IOException)
                    {
                    }
                    catch (UnauthorizedAccessException)
                    {
                    }
                }
            }
        }

        private string GetCompactionMarkerPath(string tenantId)
        {
            return GetJournalPath(tenantId) + ".compact-marker";
        }

        private void WriteCompactionMarker(string tenantId, long baseOffset)
        {
            var path = GetCompactionMarkerPath(tenantId);
            var tempPath = path + ".tmp." + Guid.NewGuid().ToString("N");
            try
            {
                using (var stream = _fileSystem.File.Open(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
                {
                    JsonSerializer.Serialize(stream, new CompactionMarker { BaseOffset = baseOffset }, JsonOptions);
                    DurableFileWrite.FlushToDisk(stream);
                }

                ReplaceFileAtomically(tempPath, path);
            }
            finally
            {
                DeleteFileQuietly(tempPath);
            }
        }

        private void DeleteCompactionMarker(string tenantId)
        {
            DeleteFileQuietly(GetCompactionMarkerPath(tenantId));
        }

        private void DeleteFileQuietly(string path)
        {
            try
            {
                if (_fileSystem.File.Exists(path))
                    _fileSystem.File.Delete(path);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }

        /// <summary>
        /// Recovers the journal base offset when a compaction swapped the journal file but crashed
        /// before the journal state file was persisted. The marker records the new base offset and
        /// is only trusted when the journal length still matches it.
        /// </summary>
        private void ApplyCompactionMarker(string tenantId, JournalState state)
        {
            var markerPath = GetCompactionMarkerPath(tenantId);
            if (!_fileSystem.File.Exists(markerPath))
                return;

            CompactionMarker? marker;
            try
            {
                using (var stream = _fileSystem.File.Open(
                    markerPath,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.ReadWrite | FileShare.Delete))
                {
                    marker = JsonSerializer.Deserialize<CompactionMarker>(stream, JsonOptions);
                }
            }
            catch (Exception ex) when (ex is IOException || ex is JsonException || ex is UnauthorizedAccessException)
            {
                _logger.LogWarning(ex, "Failed to read the queue journal compaction marker for tenant {TenantId}", tenantId);
                return;
            }

            if (marker == null)
            {
                DeleteCompactionMarker(tenantId);
                return;
            }

            var journalPath = GetJournalPath(tenantId);
            if (!_fileSystem.File.Exists(journalPath))
            {
                DeleteCompactionMarker(tenantId);
                return;
            }

            var recoveredBaseOffset = state.TailOffset - _fileSystem.FileInfo.New(journalPath).Length;
            if (recoveredBaseOffset != marker.BaseOffset)
            {
                // The journal was never swapped (or the state file was already persisted), so the
                // marker describes a compaction that did not take effect.
                DeleteCompactionMarker(tenantId);
                return;
            }

            if (state.BaseOffset != recoveredBaseOffset)
            {
                _logger.LogWarning(
                    "Recovered the queue journal base offset for tenant {TenantId} after an interrupted compaction: {PreviousBaseOffset} -> {RecoveredBaseOffset}",
                    tenantId,
                    state.BaseOffset,
                    recoveredBaseOffset);
                state.BaseOffset = recoveredBaseOffset;
                SaveJournalState(tenantId, state);
            }

            DeleteCompactionMarker(tenantId);
        }

        private void MarkJournalStateDirty(string tenantId)
        {
            if (_stateFlushDebounce == TimeSpan.Zero)
            {
                SaveJournalState(tenantId, LoadJournalState(tenantId));
                return;
            }

            var newlyDirty = _dirtyStateTenants.TryAdd(tenantId, 0);
            if (_disposed || _stateFlushTimer == null)
                return;

            if (!newlyDirty)
                return;

            try
            {
                _stateFlushTimer.Change(_stateFlushDebounce, Timeout.InfiniteTimeSpan);
            }
            catch (ObjectDisposedException)
            {
            }
        }

        private void OnStateFlushTimer(object? state)
        {
            _ = FlushDirtyJournalStatesAsync();
        }

        private async Task FlushDirtyJournalStatesAsync()
        {
            if (_disposed)
                return;

            if (Interlocked.CompareExchange(ref _stateFlushInProgress, 1, 0) != 0)
                return;

            try
            {
                var dirtyTenants = _dirtyStateTenants.Keys.ToArray();
                foreach (var tenantId in dirtyTenants)
                {
                    if (!_dirtyStateTenants.ContainsKey(tenantId))
                        continue;

                    var appendLock = _appendLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
                    await appendLock.WaitAsync().ConfigureAwait(false);
                    try
                    {
                        using (await AcquireTenantJournalLockAsync(tenantId, CancellationToken.None).ConfigureAwait(false))
                        {
                            await FlushAppendStreamWithoutTakingLockAsync(tenantId, CancellationToken.None).ConfigureAwait(false);

                            if (_dirtyStateTenants.ContainsKey(tenantId))
                            {
                                // Another instance may have compacted the journal while this writer
                                // held dirty state in memory; refresh from disk (with journal
                                // catch-up) under the file lock before persisting the state.
                                SaveJournalState(tenantId, LoadJournalStateForLockedOperation(tenantId, allowJournalScanCatchUp: true));
                            }
                        }
                    }
                    finally
                    {
                        appendLock.Release();
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to flush debounced queue journal state file");
            }
            finally
            {
                Interlocked.Exchange(ref _stateFlushInProgress, 0);
                if (!_disposed && !_dirtyStateTenants.IsEmpty && _stateFlushTimer != null)
                {
                    try
                    {
                        _stateFlushTimer.Change(_stateFlushDebounce, Timeout.InfiniteTimeSpan);
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }
            }
        }

        private void ReplaceFileAtomically(string tempPath, string destinationPath)
        {
            const int maxAttempts = 5;
            for (var attempt = 0; attempt < maxAttempts; attempt++)
            {
                try
                {
                    if (_fileSystem.File.Exists(destinationPath))
                    {
                        _fileSystem.File.Replace(tempPath, destinationPath, null);
                    }
                    else
                    {
                        _fileSystem.File.Move(tempPath, destinationPath);
                    }

                    return;
                }
                catch (Exception ex) when (IsTransientReplaceFailure(ex) && attempt < maxAttempts - 1)
                {
                    Thread.Sleep(TimeSpan.FromMilliseconds(15 * (attempt + 1)));
                }
            }

            if (_fileSystem.File.Exists(destinationPath))
            {
                _fileSystem.File.Replace(tempPath, destinationPath, null);
                return;
            }

            _fileSystem.File.Move(tempPath, destinationPath);
        }

        private static bool IsTransientReplaceFailure(Exception exception)
        {
            return exception is IOException || exception is UnauthorizedAccessException;
        }

        private bool HasJournalStateFileChangedSinceCached(string tenantId)
        {
            var currentStamp = GetJournalStateFileStamp(tenantId);
            if (!_stateFileStamps.TryGetValue(tenantId, out var cachedStamp))
                return currentStamp.Exists;

            return !cachedStamp.Equals(currentStamp);
        }

        private void CacheJournalStateFileStamp(string tenantId)
        {
            _stateFileStamps[tenantId] = GetJournalStateFileStamp(tenantId);
        }

        private JournalStateFileStamp GetJournalStateFileStamp(string tenantId)
        {
            var path = GetJournalStatePath(tenantId);
            var info = _fileSystem.FileInfo.New(path);
            if (!info.Exists)
                return JournalStateFileStamp.Missing;

            return new JournalStateFileStamp(exists: true, info.Length, info.LastWriteTimeUtc);
        }

        private void NormalizeJournalState(string tenantId, JournalState state, bool scanJournal)
        {
            if (state.BaseOffset < 0)
                state.BaseOffset = 0;

            if (state.LastSequenceNumber < 0)
                state.LastSequenceNumber = 0;

            state.Format = ResolveJournalFormat(tenantId);
            var path = GetJournalPath(tenantId);
            var fileLength = _fileSystem.File.Exists(path)
                ? _fileSystem.FileInfo.New(path).Length
                : 0;

            if (state.TailOffset < state.BaseOffset)
                state.TailOffset = state.BaseOffset;

            if (scanJournal && fileLength > 0)
            {
                try
                {
                    var scan = ScanJournal(tenantId, state.Format);
                    state.TailOffset = state.BaseOffset + scan.LastValidOffset;
                    state.LastSequenceNumber = scan.LastSequenceNumber;

                    if (scan.EncounteredCorruptTail)
                    {
                        state.CorruptTailDetected = true;
                        state.LastCorruptTailDetectedAtUtc = DateTime.UtcNow;
                        state.LastCorruptTailOffset = state.TailOffset;
                        QueueJournalMetrics.RecordCorruptTailDetected();
                        _logger.LogWarning(
                            CorruptTailStateScanEventId,
                            "Queue journal corrupt tail detected for tenant {TenantId} while loading state. Using recovered tail offset {TailOffset} for format {Format}.",
                            tenantId,
                            state.TailOffset,
                            state.Format);
                    }
                }
                catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException || ex is InvalidDataException)
                {
                    _logger.LogWarning(ex, "Failed to scan queue journal state for tenant {TenantId}", tenantId);
                    state.TailOffset = Math.Max(state.TailOffset, state.BaseOffset + fileLength);
                }
            }
        }

        private sealed class PendingAppendRequest
        {
            private readonly IReadOnlyList<QueueEventRecord>? _records;
            private readonly QueueEventRecord? _singleRecord;
            private IReadOnlyList<QueueEventRecord>? _singleRecordWrapper;

            public PendingAppendRequest(QueueEventRecord record, int estimatedBytes, bool createCompletion)
            {
                _singleRecord = record ?? throw new ArgumentNullException(nameof(record));
                EstimatedBytes = estimatedBytes;
                Completion = createCompletion
                    ? new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously)
                    : null;
            }

            public PendingAppendRequest(IReadOnlyList<QueueEventRecord> records, int estimatedBytes, bool createCompletion)
            {
                _records = records ?? throw new ArgumentNullException(nameof(records));
                EstimatedBytes = estimatedBytes;
                Completion = createCompletion
                    ? new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously)
                    : null;
            }

            public IReadOnlyList<QueueEventRecord> Records
            {
                get
                {
                    if (_records != null)
                        return _records;

                    if (_singleRecordWrapper == null)
                        _singleRecordWrapper = new[] { _singleRecord! };

                    return _singleRecordWrapper;
                }
            }

            public int RecordCount => _singleRecord != null ? 1 : _records!.Count;

            public int EstimatedBytes { get; }

            public TaskCompletionSource<object?>? Completion { get; }

            public bool TryGetSingleRecord(out QueueEventRecord record)
            {
                if (_singleRecord != null)
                {
                    record = _singleRecord;
                    return true;
                }

                record = null!;
                return false;
            }

            public void TrySetCompleted()
            {
                Completion?.TrySetResult(null);
            }

            public void TrySetException(Exception exception)
            {
                Completion?.TrySetException(exception);
            }
        }

        private sealed class CompactionMarker
        {
            public long BaseOffset { get; set; }
        }

        private sealed class TenantWriterState
        {
            private readonly SemaphoreSlim _pendingSlots;
            private readonly object _lifecycleSync = new object();
            private readonly CancellationTokenSource _stopAcceptingSource = new CancellationTokenSource();
            private bool _acceptingRequests = true;

            public TenantWriterState(string tenantId, int maxPendingRequests)
            {
                TenantId = tenantId ?? throw new ArgumentNullException(nameof(tenantId));
                PendingRequests = new ConcurrentQueue<PendingAppendRequest>();
                Signal = new SemaphoreSlim(0);
                Cancellation = new CancellationTokenSource();
                _pendingSlots = new SemaphoreSlim(maxPendingRequests, maxPendingRequests);
                LastFlushUtc = DateTime.UtcNow;
            }

            public string TenantId { get; }

            public ConcurrentQueue<PendingAppendRequest> PendingRequests { get; }

            public SemaphoreSlim Signal { get; }

            public CancellationTokenSource Cancellation { get; }

            public Task WorkerTask { get; set; } = Task.CompletedTask;

            public object StartSync { get; } = new object();

            public int WorkerStarted;

            public Stream? AppendStream { get; set; }

            public JournalState? AppendState { get; set; }

            public bool HasUnflushedData { get; set; }

            public DateTime LastFlushUtc { get; set; }

            private volatile bool _shutdownRequested;

            public bool ShutdownRequested => _shutdownRequested;

            public async Task WaitForPendingSlotAsync(CancellationToken ct)
            {
                CancellationToken stopToken;
                lock (_lifecycleSync)
                {
                    if (!_acceptingRequests)
                        throw CreateStoppedException();

                    stopToken = _stopAcceptingSource.Token;
                }

                // Fast path for the common uncontended case: Wait(0) avoids allocating a linked
                // CancellationTokenSource. StopAcceptingRequests may race after the state check,
                // but TryEnqueue rechecks _acceptingRequests and the caller releases the slot.
                if (_pendingSlots.Wait(0))
                    return;

                using (var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, stopToken))
                {
                    try
                    {
                        await _pendingSlots.WaitAsync(linked.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        ct.ThrowIfCancellationRequested();
                        throw;
                    }
                    catch (OperationCanceledException)
                    {
                        throw CreateStoppedException();
                    }
                }
            }

            public bool TryEnqueue(PendingAppendRequest request)
            {
                lock (_lifecycleSync)
                {
                    if (!_acceptingRequests)
                        return false;

                    PendingRequests.Enqueue(request);
                    Signal.Release();
                    return true;
                }
            }

            public void ReleasePendingSlot()
            {
                _pendingSlots.Release();
            }

            public void StopAcceptingRequests()
            {
                CancellationTokenSource? stopSource = null;
                lock (_lifecycleSync)
                {
                    if (_acceptingRequests)
                    {
                        _acceptingRequests = false;
                        stopSource = _stopAcceptingSource;
                    }
                }

                if (stopSource != null)
                {
                    try
                    {
                        stopSource.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }
            }

            public InvalidOperationException CreateStoppedException()
            {
                return new InvalidOperationException(
                    $"The queue journal writer for tenant '{TenantId}' has stopped; the append was rejected.");
            }

            public void RequestShutdown()
            {
                StopAcceptingRequests();
                _shutdownRequested = true;
                Signal.Release();
            }
        }

        private sealed class TenantJournalFileLock : IDisposable
        {
            private readonly Stream _stream;

            public TenantJournalFileLock(Stream stream)
            {
                _stream = stream ?? throw new ArgumentNullException(nameof(stream));
            }

            public void Dispose()
            {
                _stream.Dispose();
            }
        }

        private sealed class JournalStateFileStamp : IEquatable<JournalStateFileStamp>
        {
            public static readonly JournalStateFileStamp Missing = new JournalStateFileStamp(exists: false, 0, DateTime.MinValue);

            public JournalStateFileStamp(bool exists, long length, DateTime lastWriteTimeUtc)
            {
                Exists = exists;
                Length = length;
                LastWriteTimeUtc = lastWriteTimeUtc;
            }

            public bool Exists { get; }

            public long Length { get; }

            public DateTime LastWriteTimeUtc { get; }

            public bool Equals(JournalStateFileStamp? other)
            {
                return other != null
                    && Exists == other.Exists
                    && Length == other.Length
                    && LastWriteTimeUtc == other.LastWriteTimeUtc;
            }

            public override bool Equals(object? obj)
            {
                return Equals(obj as JournalStateFileStamp);
            }

            public override int GetHashCode()
            {
                unchecked
                {
                    var hash = Exists ? 17 : 23;
                    hash = (hash * 31) + Length.GetHashCode();
                    hash = (hash * 31) + LastWriteTimeUtc.GetHashCode();
                    return hash;
                }
            }
        }

        private sealed class JournalState
        {
            private long _baseOffset;
            private long _tailOffset;
            private long _lastSequenceNumber;

            public long BaseOffset
            {
                get => Volatile.Read(ref _baseOffset);
                set => Volatile.Write(ref _baseOffset, value);
            }

            public long TailOffset
            {
                get => Volatile.Read(ref _tailOffset);
                set => Volatile.Write(ref _tailOffset, value);
            }

            public long LastSequenceNumber
            {
                get => Volatile.Read(ref _lastSequenceNumber);
                set => Volatile.Write(ref _lastSequenceNumber, value);
            }

            [JsonConverter(typeof(JsonStringEnumConverter))]
            public JournalFormat Format { get; set; } = JournalFormat.JsonLines;

            public bool CorruptTailDetected { get; set; }

            public DateTime? LastCorruptTailDetectedAtUtc { get; set; }

            public long? LastCorruptTailOffset { get; set; }

            public int AutoRepairCount { get; set; }
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            if (_disposed)
                return;

            _disposed = true;

            if (_stateFlushTimer != null)
            {
                try
                {
                    _stateFlushTimer.Change(Timeout.Infinite, Timeout.Infinite);
                }
                catch (ObjectDisposedException)
                {
                }

                _stateFlushTimer.Dispose();
            }

            // One snapshot for every shutdown pass: separate enumerations could observe different
            // writer sets, so a writer drained in one pass might not be closed in the next.
            var tenantWriters = _tenantWriters.Values.ToArray();

            foreach (var tenantWriter in tenantWriters)
                tenantWriter.RequestShutdown();

            const int drainTimeoutMs = 30_000;
            var drainTasks = tenantWriters.Select(w => w.WorkerTask).ToArray();
            if (!Task.WaitAll(drainTasks, drainTimeoutMs))
            {
                _logger.LogWarning(
                    "Queue journal writers did not drain within {TimeoutMs}ms during disposal; {PendingCount} writer(s) still active",
                    drainTimeoutMs,
                    drainTasks.Count(t => !t.IsCompleted));
            }

            foreach (var tenantWriter in tenantWriters)
            {
                try
                {
                    if (tenantWriter.WorkerTask.IsCompleted)
                        tenantWriter.WorkerTask.GetAwaiter().GetResult();
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Queue journal writer for tenant {TenantId} threw during drain", tenantWriter.TenantId);
                }
            }

            foreach (var tenantWriter in tenantWriters)
                CloseTenantAppendStream(tenantWriter);

            if (!_dirtyStateTenants.IsEmpty)
            {
                try
                {
                    foreach (var tenantId in _dirtyStateTenants.Keys.ToArray())
                    {
                        var appendLock = _appendLocks.GetOrAdd(tenantId, _ => new SemaphoreSlim(1, 1));
                        appendLock.Wait();
                        try
                        {
                            using (AcquireTenantJournalLockAsync(tenantId, CancellationToken.None).GetAwaiter().GetResult())
                            {
                                SaveJournalState(tenantId, LoadJournalStateForLockedOperation(tenantId, allowJournalScanCatchUp: true), rescanJournal: true);
                            }
                        }
                        finally
                        {
                            appendLock.Release();
                        }
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Failed to flush queue journal state during disposal");
                }
            }
        }
    }
}
