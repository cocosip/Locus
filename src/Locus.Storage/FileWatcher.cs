using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.IO;
using Locus.Core.Models;
using Locus.Storage.Statistics;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// Monitors directories for new files and automatically imports them into the storage pool.
    /// </summary>
    public class FileWatcher : IFileWatcher, IFileWatcherStateFlusher
    {
        private readonly IFileSystem _fileSystem;
        private readonly IStoragePool _storagePool;
        private readonly ITenantManager _tenantManager;
        private readonly ILogger<FileWatcher> _logger;
        private readonly ILocusStatisticsRecorder _statisticsRecorder;
        private readonly ISourceCleanupStore? _sourceCleanupStore;
        private readonly SourceCleanupOptions? _sourceCleanupOptions;
        private readonly ISourceFileRelocator _sourceFileRelocator;
        private readonly string _configurationRoot;
        private readonly StringComparer _pathComparer;

        // Track imported files to avoid duplicates: filepath -> fileKey
        private readonly ConcurrentDictionary<string, string> _importedFiles;
        private readonly Channel<ImportedHistoryOperation> _pendingImportedHistoryChannel;
        private readonly ChannelWriter<ImportedHistoryOperation> _pendingImportedHistoryWriter;
        private readonly ChannelReader<ImportedHistoryOperation> _pendingImportedHistoryReader;
        private readonly ConcurrentDictionary<string, ImportedHistoryOperation> _coalescedImportedHistoryOperations;
        private readonly SemaphoreSlim _historySaveLock;
        private int _importedHistoryDirty;
        private int _pendingImportedHistoryDepth;
        private int _coalescedImportedHistoryDepth;
        private int _importedFilesCount;
        private int _historyJournalOperationCount;
        private long _lastImportedHistoryFlushUtcTicks;
        private long _lastImportedFilesPruneUtcTicks;
        private int _pruneInProgress;
        private int _importedPruneCursor;
        private string[]? _importedPruneSnapshot;
        private readonly ConcurrentDictionary<string, PatternMatcherCacheEntry> _patternMatcherCache;
        private readonly ConcurrentDictionary<string, AutoCreateTenantDirectoryCacheEntry> _autoCreateTenantDirectoryCache;
        private readonly SemaphoreSlim _watcherCacheLock;
        private volatile IReadOnlyList<FileWatcherConfiguration>? _cachedWatchers;
        private long _watchersCacheExpiresAtTicks;
        private long _watchersCacheVersion;
        private readonly StringComparer _tenantIdComparer;
        private readonly RegexOptions _patternRegexOptions;

        // Prune stale entries when the cache exceeds this size to prevent unbounded growth in Keep mode.
        private const int MaxImportedFilesCacheSize = 10_000;
        private const int ImportedFilesPruneBudgetPerScan = 500;
        private const int MaxRecordedErrorsPerScanResult = 100;
        private const string InFlightImportMarker = "__LOCUS_IN_FLIGHT__";
        private const string ImportedFilesCheckpointFileName = "imported-files.json";
        private const string ImportedFilesJournalFileName = "imported-files.journal.jsonl";
        private const string ImportedFilesCheckpointTempFileName = "imported-files.tmp.json";
        private const int ImportedHistoryCompactThresholdOperationCount = 4_000;
        private const long ImportedHistoryCompactThresholdBytes = 4L * 1024 * 1024;
        private const int MaxImportedHistoryChannelSize = 20_000;
        private const int MinImportQueueCapacity = 64;
        private const int MaxImportQueueCapacity = 1024;
        private const int ImportStreamBufferSize = 256 * 1024;
        private const int FingerprintSampleSize = 4 * 1024;
        private const string ImportedFileFingerprintPrefix = "fp:v3:";
        private const string LegacyImportedFileFingerprintV2Prefix = "fp:v2:";
        private const string LegacyImportedFileFingerprintV1Prefix = "fp:v1:";
        private const string ImportedFileStatePrefix = "state:v1:";
        private const string InFlightPostImportActionMarker = "__LOCUS_POST_IMPORT_ACTION_IN_FLIGHT__";
        private static readonly long WatchersCacheTtlTicks = TimeSpan.FromSeconds(2).Ticks;
        private static readonly TimeSpan DefaultAutoCreateTenantDirectoriesCacheTtl = TimeSpan.FromSeconds(60);
        private static readonly TimeSpan DefaultImportedHistoryPruneInterval = TimeSpan.FromMinutes(5);
        private static readonly TimeSpan DefaultImportedHistoryFlushInterval = TimeSpan.FromSeconds(2);

        // Locks for configuration operations
        private readonly SemaphoreSlim _watcherConfigurationMutationLock;

        private static readonly JsonSerializerOptions JsonOptions = new JsonSerializerOptions
        {
            WriteIndented = true,
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase
        };

        private static readonly JsonSerializerOptions HistoryJournalJsonOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase
        };

        /// <summary>
        /// Initializes a new instance of the <see cref="FileWatcher"/> class.
        /// </summary>
        public FileWatcher(
            IFileSystem fileSystem,
            IStoragePool storagePool,
            ITenantManager tenantManager,
            ILogger<FileWatcher> logger,
            string? configurationRoot = null,
            ILocusStatisticsRecorder? statisticsRecorder = null,
            ISourceCleanupStore? sourceCleanupStore = null,
            SourceCleanupOptions? sourceCleanupOptions = null)
            : this(
                fileSystem,
                storagePool,
                tenantManager,
                logger,
                configurationRoot,
                statisticsRecorder,
                sourceCleanupStore,
                sourceCleanupOptions,
                new SourceFileRelocator(fileSystem))
        {
        }

        internal FileWatcher(
            IFileSystem fileSystem,
            IStoragePool storagePool,
            ITenantManager tenantManager,
            ILogger<FileWatcher> logger,
            string? configurationRoot,
            ILocusStatisticsRecorder? statisticsRecorder,
            ISourceCleanupStore? sourceCleanupStore,
            SourceCleanupOptions? sourceCleanupOptions,
            ISourceFileRelocator sourceFileRelocator)
        {
            _fileSystem = fileSystem ?? throw new ArgumentNullException(nameof(fileSystem));
            _storagePool = storagePool ?? throw new ArgumentNullException(nameof(storagePool));
            _tenantManager = tenantManager ?? throw new ArgumentNullException(nameof(tenantManager));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _statisticsRecorder = statisticsRecorder ?? NoopLocusStatisticsRecorder.Instance;
            _sourceCleanupStore = sourceCleanupStore;
            _sourceCleanupOptions = sourceCleanupOptions;
            _sourceFileRelocator = sourceFileRelocator ?? throw new ArgumentNullException(nameof(sourceFileRelocator));
            _configurationRoot = configurationRoot ?? Path.Combine(".locus", "watchers");

            // Use case-insensitive comparison on Windows (NTFS is case-insensitive),
            // and case-sensitive on Linux/macOS to match the underlying file system behavior.
            var isCaseInsensitivePlatform = RuntimeInformation.IsOSPlatform(OSPlatform.Windows);
            var pathComparer = isCaseInsensitivePlatform
                ? StringComparer.OrdinalIgnoreCase
                : StringComparer.Ordinal;
            _pathComparer = pathComparer;
            _tenantIdComparer = isCaseInsensitivePlatform
                ? StringComparer.OrdinalIgnoreCase
                : StringComparer.Ordinal;
            _patternRegexOptions = RegexOptions.CultureInvariant | RegexOptions.Compiled;
            if (isCaseInsensitivePlatform)
                _patternRegexOptions |= RegexOptions.IgnoreCase;
            _importedFiles = new ConcurrentDictionary<string, string>(pathComparer);
            _pendingImportedHistoryChannel = Channel.CreateBounded<ImportedHistoryOperation>(new BoundedChannelOptions(MaxImportedHistoryChannelSize)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait,
                AllowSynchronousContinuations = false
            });
            _pendingImportedHistoryWriter = _pendingImportedHistoryChannel.Writer;
            _pendingImportedHistoryReader = _pendingImportedHistoryChannel.Reader;
            _coalescedImportedHistoryOperations = new ConcurrentDictionary<string, ImportedHistoryOperation>(StringComparer.Ordinal);
            _watcherConfigurationMutationLock = new SemaphoreSlim(1, 1);
            _patternMatcherCache = new ConcurrentDictionary<string, PatternMatcherCacheEntry>(StringComparer.Ordinal);
            _autoCreateTenantDirectoryCache = new ConcurrentDictionary<string, AutoCreateTenantDirectoryCacheEntry>(StringComparer.Ordinal);
            _historySaveLock = new SemaphoreSlim(1, 1);
            _watcherCacheLock = new SemaphoreSlim(1, 1);

            // Ensure configuration directory exists
            if (!_fileSystem.Directory.Exists(_configurationRoot))
            {
                _fileSystem.Directory.CreateDirectory(_configurationRoot);
            }

            // The production watcher uses the bounded source-cleanup store. The legacy
            // history remains available only for callers that construct FileWatcher without it.
            if (_sourceCleanupStore == null)
                LoadImportedFilesHistory();
        }

        /// <summary>
        /// Loads the imported files history from persistent storage to prevent re-importing files after restart.
        /// This is especially important for PostImportAction.Keep mode.
        /// </summary>
        private void LoadImportedFilesHistory()
        {
            try
            {
                var checkpoint = LoadImportedHistoryCheckpoint();
                var journalResult = ReplayImportedHistoryJournal(checkpoint);
                var loaded = 0;
                var upgradedLegacyEntries = 0;

                foreach (var kvp in checkpoint)
                {
                    // Normalize the path so it is always absolute and uses the current platform's
                    // separator style. This ensures the key matches what Directory.EnumerateFiles()
                    // returns on all platforms (e.g. on Linux a Windows-style path recorded in the
                    // checkpoint would otherwise be treated as a relative path by Path.GetFullPath).
                    var normalizedKey = _fileSystem.Path.GetFullPath(kvp.Key);

                    // Skip entries whose source file no longer exists or whose current fingerprint
                    // no longer matches the recorded import snapshot.
                    var resolvedValue = ResolveImportedHistoryValue(normalizedKey, kvp.Value);
                    if (resolvedValue != null)
                    {
                        if (TryAddImportedFileValue(normalizedKey, resolvedValue))
                            loaded++;
                        if (!string.Equals(resolvedValue, kvp.Value, StringComparison.Ordinal))
                            upgradedLegacyEntries++;
                    }
                }

                if (upgradedLegacyEntries > 0)
                    MarkImportedFilesHistoryDirty();

                if (checkpoint.Count > 0 || journalResult.AppliedOperations > 0 || journalResult.InvalidLines > 0)
                {
                    _logger.LogInformation(
                        "Loaded {Loaded}/{Total} imported file records from history checkpoint + journal ({Skipped} stale, JournalOps={JournalOps}, InvalidJournalLines={InvalidLines}, UpgradedLegacy={UpgradedLegacy})",
                        loaded,
                        checkpoint.Count,
                        checkpoint.Count - loaded,
                        journalResult.AppliedOperations,
                        journalResult.InvalidLines,
                        upgradedLegacyEntries);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to load imported files history, will start fresh");
            }
        }

        /// <summary>
        /// Removes entries from the in-memory cache whose source files no longer exist.
        /// Called when the cache exceeds MaxImportedFilesCacheSize to prevent unbounded growth in Keep mode.
        /// </summary>
        private void PruneStaleImportedEntries()
        {
            if (Volatile.Read(ref _importedFilesCount) == 0)
                return;

            var directoryExistsCache = new Dictionary<string, bool>(StringComparer.Ordinal);
            var snapshot = _importedPruneSnapshot;
            if (snapshot == null || snapshot.Length == 0 || _importedPruneCursor >= snapshot.Length)
            {
                snapshot = _importedFiles.Keys
                    .Where(path => !string.IsNullOrWhiteSpace(path))
                    .ToArray();
                _importedPruneSnapshot = snapshot;
                _importedPruneCursor = 0;
            }

            if (snapshot.Length == 0)
                return;

            int pruned = 0;
            var processed = 0;
            while (_importedPruneCursor < snapshot.Length && processed < ImportedFilesPruneBudgetPerScan)
            {
                var key = snapshot[_importedPruneCursor++];
                processed++;

                if (string.IsNullOrWhiteSpace(key))
                    continue;

                if (!_importedFiles.ContainsKey(key))
                    continue;

                if (IsImportedSourceMissing(key, directoryExistsCache))
                {
                    if (TryRemoveImportedFileRecord(key))
                        pruned++;
                }
            }

            if (_importedPruneCursor >= snapshot.Length)
            {
                _importedPruneSnapshot = null;
                _importedPruneCursor = 0;
            }

            if (pruned > 0)
            {
                _logger.LogInformation(
                    "Pruned {Count} stale imported file entries (processed {Processed} of {Total} this round)",
                    pruned,
                    processed,
                    snapshot.Length);
            }
        }

        private bool IsImportedSourceMissing(string sourcePath, Dictionary<string, bool> directoryExistsCache)
        {
            try
            {
                var directoryPath = _fileSystem.Path.GetDirectoryName(sourcePath);
                if (!string.IsNullOrWhiteSpace(directoryPath))
                {
                    var directoryKey = directoryPath!;
                    if (!directoryExistsCache.TryGetValue(directoryKey, out var directoryExists))
                    {
                        directoryExists = _fileSystem.Directory.Exists(directoryPath);
                        directoryExistsCache[directoryKey] = directoryExists;
                    }

                    if (!directoryExists)
                        return true;
                }

                return !_fileSystem.File.Exists(sourcePath);
            }
            catch
            {
                // Fail-open: keep the record if the path probe throws transient IO exceptions.
                return false;
            }
        }

        private void MarkImportedFilesHistoryDirty()
        {
            Interlocked.Exchange(ref _importedHistoryDirty, 1);
        }

        private void EnqueueImportedHistoryOperation(ImportedHistoryOperation operation)
        {
            if (!TryWriteImportedHistoryOperation(operation))
            {
                var added = _coalescedImportedHistoryOperations.TryAdd(operation.Path, operation);
                if (!added)
                    _coalescedImportedHistoryOperations[operation.Path] = operation;

                if (added)
                    Interlocked.Increment(ref _coalescedImportedHistoryDepth);
            }

            MarkImportedFilesHistoryDirty();
        }

        private bool TryWriteImportedHistoryOperation(ImportedHistoryOperation operation)
        {
            Interlocked.Increment(ref _pendingImportedHistoryDepth);
            if (_pendingImportedHistoryWriter.TryWrite(operation))
                return true;

            Interlocked.Decrement(ref _pendingImportedHistoryDepth);
            return false;
        }

        /// <summary>
        /// Saves the imported files history to persistent storage.
        /// </summary>
        private async Task SaveImportedFilesHistoryAsync(bool force, CancellationToken ct = default)
        {
            var lockTaken = false;
            List<ImportedHistoryOperation>? pendingOperations = null;
            try
            {
                await _historySaveLock.WaitAsync(ct).ConfigureAwait(false);
                lockTaken = true;

                if (Volatile.Read(ref _importedHistoryDirty) == 0
                    && Volatile.Read(ref _pendingImportedHistoryDepth) == 0
                    && Volatile.Read(ref _coalescedImportedHistoryDepth) == 0)
                    return;

                // Claim the current dirty set before snapshotting so concurrent updates can
                // re-mark dirty and trigger a follow-up flush with newer state.
                Interlocked.Exchange(ref _importedHistoryDirty, 0);

                pendingOperations = DrainImportedHistoryOperations();
                var appendedOperations = 0;
                if (pendingOperations.Count > 0)
                    appendedOperations = await AppendImportedHistoryJournalAsync(pendingOperations, ct).ConfigureAwait(false);

                if (ShouldCompactImportedHistory(force))
                {
                    await CompactImportedHistoryAsync(ct).ConfigureAwait(false);
                }

                Interlocked.Exchange(ref _lastImportedHistoryFlushUtcTicks, DateTime.UtcNow.Ticks);

                if (Volatile.Read(ref _pendingImportedHistoryDepth) > 0
                    || Volatile.Read(ref _coalescedImportedHistoryDepth) > 0)
                    MarkImportedFilesHistoryDirty();

                if (appendedOperations > 0)
                {
                    _logger.LogDebug(
                        "Flushed imported files history journal operations: {Count} (pending: {Pending})",
                        appendedOperations,
                        Volatile.Read(ref _pendingImportedHistoryDepth));
                }
            }
            catch (Exception ex)
            {
                if (pendingOperations != null && pendingOperations.Count > 0)
                    RequeueImportedHistoryOperations(pendingOperations);

                MarkImportedFilesHistoryDirty();
                _logger.LogWarning(ex, "Failed to save imported files history");
            }
            finally
            {
                if (lockTaken)
                    _historySaveLock.Release();
            }
        }

        private async Task FlushImportedFilesHistoryIfDirtyAsync(
            FileWatcherConfiguration configuration,
            bool force,
            CancellationToken ct = default)
        {
            if (Volatile.Read(ref _importedHistoryDirty) == 0)
                return;

            if (!force && configuration.EnableImportedFilesHistoryFlushDebounce)
            {
                var flushInterval = NormalizeInterval(
                    configuration.ImportedFilesHistoryFlushInterval,
                    DefaultImportedHistoryFlushInterval);
                var lastFlushTicks = Interlocked.Read(ref _lastImportedHistoryFlushUtcTicks);
                if (lastFlushTicks > 0)
                {
                    var elapsedSinceFlush = DateTime.UtcNow - new DateTime(lastFlushTicks, DateTimeKind.Utc);
                    if (elapsedSinceFlush < flushInterval)
                        return;
                }
            }

            await SaveImportedFilesHistoryAsync(force, ct).ConfigureAwait(false);
        }

        internal Task PersistImportedFilesHistoryAsync(CancellationToken ct = default)
        {
            return SaveImportedFilesHistoryAsync(force: false, ct);
        }

        internal Task FlushImportedFilesHistoryAsync(CancellationToken ct = default)
        {
            return SaveImportedFilesHistoryAsync(force: true, ct);
        }

        Task IFileWatcherStateFlusher.FlushStateAsync(CancellationToken ct)
        {
            return FlushImportedFilesHistoryAsync(ct);
        }

        private static TimeSpan NormalizeInterval(TimeSpan configured, TimeSpan fallback)
        {
            return configured <= TimeSpan.Zero ? fallback : configured;
        }

        private Dictionary<string, string> LoadImportedHistoryCheckpoint()
        {
            var checkpointPath = GetImportedHistoryCheckpointPath();
            if (!_fileSystem.File.Exists(checkpointPath))
                return new Dictionary<string, string>();

            var json = _fileSystem.File.ReadAllText(checkpointPath);
            return JsonSerializer.Deserialize<Dictionary<string, string>>(json)
                ?? new Dictionary<string, string>();
        }

        private (int AppliedOperations, int InvalidLines) ReplayImportedHistoryJournal(
            Dictionary<string, string> checkpointState)
        {
            var journalPath = GetImportedHistoryJournalPath();
            if (!_fileSystem.File.Exists(journalPath))
            {
                Interlocked.Exchange(ref _historyJournalOperationCount, 0);
                return (0, 0);
            }

            var applied = 0;
            var invalid = 0;
            using (var stream = _fileSystem.File.OpenRead(journalPath))
            using (var reader = new StreamReader(stream))
            {
                while (!reader.EndOfStream)
                {
                    var line = reader.ReadLine();
                    if (string.IsNullOrWhiteSpace(line))
                        continue;

                    ImportedHistoryJournalEntry? entry;
                    try
                    {
                        entry = JsonSerializer.Deserialize<ImportedHistoryJournalEntry>(line, HistoryJournalJsonOptions);
                    }
                    catch
                    {
                        invalid++;
                        continue;
                    }

                    if (entry == null || string.IsNullOrWhiteSpace(entry.Path))
                    {
                        invalid++;
                        continue;
                    }

                    switch (entry.Operation)
                    {
                        case ImportedHistoryOperationType.Delete:
                            checkpointState.Remove(entry.Path);
                            applied++;
                            break;
                        case ImportedHistoryOperationType.Upsert:
                            if (string.IsNullOrWhiteSpace(entry.FileKey))
                            {
                                invalid++;
                                continue;
                            }

                            checkpointState[entry.Path] = entry.FileKey!;
                            applied++;
                            break;
                        default:
                            invalid++;
                            break;
                    }
                }
            }

            Interlocked.Exchange(ref _historyJournalOperationCount, applied);
            return (applied, invalid);
        }

        private void UpsertImportedFileRecord(string path, string fingerprint)
        {
            SetImportedFileValue(path, fingerprint);
            EnqueueImportedHistoryOperation(ImportedHistoryOperation.CreateUpsert(path, fingerprint));
        }

        private bool TryRemoveImportedFileRecord(string path)
        {
            if (!TryRemoveImportedFileValue(path, out var removedFileKey))
                return false;

            if (string.Equals(removedFileKey, InFlightImportMarker, StringComparison.Ordinal))
                return true;

            EnqueueImportedHistoryOperation(ImportedHistoryOperation.CreateDelete(path));
            return true;
        }

        private bool TryAddImportedFileValue(string path, string value)
        {
            if (!_importedFiles.TryAdd(path, value))
                return false;

            Interlocked.Increment(ref _importedFilesCount);
            return true;
        }

        private void SetImportedFileValue(string path, string value)
        {
            if (TryAddImportedFileValue(path, value))
                return;

            _importedFiles[path] = value;
        }

        private bool TryRemoveImportedFileValue(string path, [NotNullWhen(true)] out string? removedValue)
        {
            if (!_importedFiles.TryRemove(path, out removedValue))
                return false;

            Interlocked.Decrement(ref _importedFilesCount);
            return true;
        }

        private List<ImportedHistoryOperation> DrainImportedHistoryOperations()
        {
            var operations = new List<ImportedHistoryOperation>();
            var channelDepthSnapshot = Volatile.Read(ref _pendingImportedHistoryDepth);
            for (var i = 0; i < channelDepthSnapshot; i++)
            {
                if (!_pendingImportedHistoryReader.TryRead(out var operation))
                    break;

                operations.Add(operation);
                Interlocked.Decrement(ref _pendingImportedHistoryDepth);
            }

            if (Volatile.Read(ref _coalescedImportedHistoryDepth) > 0)
            {
                foreach (var kvp in _coalescedImportedHistoryOperations)
                {
                    if (!_coalescedImportedHistoryOperations.TryRemove(kvp.Key, out var operation))
                        continue;

                    operations.Add(operation);
                    Interlocked.Decrement(ref _coalescedImportedHistoryDepth);
                }
            }

            return operations;
        }

        private void RequeueImportedHistoryOperations(List<ImportedHistoryOperation> operations)
        {
            foreach (var operation in operations)
                EnqueueImportedHistoryOperation(operation);
        }

        private async Task<int> AppendImportedHistoryJournalAsync(
            List<ImportedHistoryOperation> operations,
            CancellationToken ct = default)
        {
            if (operations.Count == 0)
                return 0;

            var journalPath = GetImportedHistoryJournalPath();

            using (var stream = _fileSystem.File.Open(journalPath, FileMode.Append, FileAccess.Write, FileShare.Read))
            using (var writer = new StreamWriter(stream))
            {
                foreach (var operation in operations)
                {
                    ct.ThrowIfCancellationRequested();
                    var entry = new ImportedHistoryJournalEntry
                    {
                        Operation = operation.Operation,
                        Path = operation.Path,
                        FileKey = operation.FileKey
                    };

                    var line = JsonSerializer.Serialize(entry, HistoryJournalJsonOptions);
                    await writer.WriteLineAsync(line).ConfigureAwait(false);
                }

                await writer.FlushAsync().ConfigureAwait(false);
            }

            Interlocked.Add(ref _historyJournalOperationCount, operations.Count);
            return operations.Count;
        }

        private bool ShouldCompactImportedHistory(bool force)
        {
            if (force)
                return true;

            if (Interlocked.CompareExchange(ref _historyJournalOperationCount, 0, 0)
                >= ImportedHistoryCompactThresholdOperationCount)
            {
                return true;
            }

            var journalPath = GetImportedHistoryJournalPath();
            if (!_fileSystem.File.Exists(journalPath))
                return false;

            try
            {
                var length = _fileSystem.FileInfo.New(journalPath).Length;
                return length >= ImportedHistoryCompactThresholdBytes;
            }
            catch
            {
                return false;
            }
        }

        private async Task CompactImportedHistoryAsync(CancellationToken ct = default)
        {
            var checkpointPath = GetImportedHistoryCheckpointPath();
            var tempPath = GetImportedHistoryCheckpointTempPath();
            var journalPath = GetImportedHistoryJournalPath();

            try
            {
                using (var stream = _fileSystem.File.Create(tempPath))
                {
                    // Stream checkpoint JSON directly to avoid allocating a large intermediate
                    // dictionary when imported history contains many entries.
                    using (var writer = new Utf8JsonWriter(stream, new JsonWriterOptions { Indented = JsonOptions.WriteIndented }))
                    {
                        writer.WriteStartObject();
                        foreach (var kvp in _importedFiles)
                        {
                            if (string.Equals(kvp.Value, InFlightImportMarker, StringComparison.Ordinal))
                                continue;

                            writer.WriteString(kvp.Key, kvp.Value);
                        }

                        writer.WriteEndObject();
                        writer.Flush();
                    }
                }

                if (_fileSystem.File.Exists(checkpointPath))
                    _fileSystem.File.Delete(checkpointPath);
                _fileSystem.File.Move(tempPath, checkpointPath);

                if (_fileSystem.File.Exists(journalPath))
                    _fileSystem.File.Delete(journalPath);

                Interlocked.Exchange(ref _historyJournalOperationCount, 0);
                _logger.LogDebug("Compacted imported files history checkpoint");
            }
            catch
            {
                if (_fileSystem.File.Exists(tempPath))
                {
                    try
                    {
                        _fileSystem.File.Delete(tempPath);
                    }
                    catch
                    {
                        // Ignore cleanup failures for temporary checkpoint file.
                    }
                }

                throw;
            }
        }

        private string GetImportedHistoryCheckpointPath()
        {
            return _fileSystem.Path.Combine(_configurationRoot, ImportedFilesCheckpointFileName);
        }

        private string GetImportedHistoryJournalPath()
        {
            return _fileSystem.Path.Combine(_configurationRoot, ImportedFilesJournalFileName);
        }

        private string GetImportedHistoryCheckpointTempPath()
        {
            return _fileSystem.Path.Combine(_configurationRoot, ImportedFilesCheckpointTempFileName);
        }

        private void TryPruneStaleImportedEntries(FileWatcherConfiguration configuration)
        {
            if (Volatile.Read(ref _importedFilesCount) < MaxImportedFilesCacheSize)
                return;

            if (configuration.EnableImportedFilesPruneThrottle)
            {
                var pruneInterval = NormalizeInterval(
                    configuration.ImportedFilesPruneInterval,
                    DefaultImportedHistoryPruneInterval);
                var lastPruneTicks = Interlocked.Read(ref _lastImportedFilesPruneUtcTicks);
                if (lastPruneTicks > 0)
                {
                    var elapsedSincePrune = DateTime.UtcNow - new DateTime(lastPruneTicks, DateTimeKind.Utc);
                    if (elapsedSincePrune < pruneInterval)
                        return;
                }
            }

            if (Interlocked.CompareExchange(ref _pruneInProgress, 1, 0) != 0)
                return;

            try
            {
                Interlocked.Exchange(ref _lastImportedFilesPruneUtcTicks, DateTime.UtcNow.Ticks);
                PruneStaleImportedEntries();
            }
            finally
            {
                Volatile.Write(ref _pruneInProgress, 0);
            }
        }

        private void InvalidateWatchersCache()
        {
            Interlocked.Increment(ref _watchersCacheVersion);
            _cachedWatchers = null;
            Interlocked.Exchange(ref _watchersCacheExpiresAtTicks, 0);
        }

        private void InvalidatePatternMatcherCache(string watcherId)
        {
            if (string.IsNullOrWhiteSpace(watcherId))
                return;

            _patternMatcherCache.TryRemove(watcherId, out _);
        }

        private void InvalidateAutoCreateTenantDirectoryCache(string watcherId)
        {
            if (string.IsNullOrWhiteSpace(watcherId))
                return;

            _autoCreateTenantDirectoryCache.TryRemove(watcherId, out _);
        }

        /// <inheritdoc/>
        public async Task RegisterWatcherAsync(FileWatcherConfiguration configuration, CancellationToken ct = default)
        {
            if (configuration == null)
                throw new ArgumentNullException(nameof(configuration));

            if (string.IsNullOrWhiteSpace(configuration.WatcherId))
                configuration.WatcherId = Guid.NewGuid().ToString("N");

            await _watcherConfigurationMutationLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await ValidateWatcherConfigurationAsync(configuration, ct).ConfigureAwait(false);

                configuration.CreatedAt = DateTime.UtcNow;
                configuration.UpdatedAt = DateTime.UtcNow;

                await SaveConfigurationAsync(configuration, ct);
                InvalidateAutoCreateTenantDirectoryCache(configuration.WatcherId);
            }
            finally
            {
                _watcherConfigurationMutationLock.Release();
            }

            _logger.LogInformation(
                "Registered file watcher {WatcherId} for tenant {TenantId} at path {WatchPath}",
                configuration.WatcherId, configuration.TenantId, configuration.WatchPath);
        }

        /// <inheritdoc/>
        public async Task UpdateWatcherAsync(FileWatcherConfiguration configuration, CancellationToken ct = default)
        {
            await _watcherConfigurationMutationLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var existing = await LoadConfigurationAsync(configuration.WatcherId, ct);
                if (existing == null)
                {
                    throw new InvalidOperationException($"Watcher '{configuration.WatcherId}' not found.");
                }

                await ValidateWatcherConfigurationAsync(configuration, ct).ConfigureAwait(false);

                configuration.CreatedAt = existing.CreatedAt;
                configuration.UpdatedAt = DateTime.UtcNow;

                await SaveConfigurationAsync(configuration, ct);
                InvalidateAutoCreateTenantDirectoryCache(configuration.WatcherId);
            }
            finally
            {
                _watcherConfigurationMutationLock.Release();
            }

            _logger.LogInformation("Updated file watcher {WatcherId}", configuration.WatcherId);
        }

        private async Task ValidateWatcherConfigurationAsync(FileWatcherConfiguration configuration, CancellationToken ct)
        {
            if (configuration == null)
                throw new ArgumentNullException(nameof(configuration));

            // Validate tenant exists (only in single-tenant mode)
            if (!configuration.MultiTenantMode)
            {
                if (string.IsNullOrWhiteSpace(configuration.TenantId))
                {
                    throw new ArgumentException("TenantId is required in single-tenant mode.", nameof(configuration));
                }

                var tenant = await _tenantManager.GetTenantAsync(configuration.TenantId, ct).ConfigureAwait(false);
                if (tenant == null)
                {
                    throw new InvalidOperationException($"Tenant '{configuration.TenantId}' not found.");
                }
            }

            if (configuration.PostImportAction == PostImportAction.Move
                && string.IsNullOrWhiteSpace(configuration.MoveToDirectory))
            {
                throw new ArgumentException(
                    "MoveToDirectory is required when PostImportAction is Move.",
                    nameof(configuration));
            }

            // Ensure watch path exists (auto-create if missing)
            if (!_fileSystem.Directory.Exists(configuration.WatchPath))
            {
                _fileSystem.Directory.CreateDirectory(configuration.WatchPath);
                _logger.LogInformation("Created watch path directory: {WatchPath}", configuration.WatchPath);
            }

            var existingWatchers = await GetAllWatchersAsync(ct).ConfigureAwait(false);
            var overlappingWatcher = existingWatchers.FirstOrDefault(existing =>
                !string.Equals(existing.WatcherId, configuration.WatcherId, StringComparison.Ordinal)
                && WatchPathsOverlap(existing, configuration));
            if (overlappingWatcher != null)
            {
                throw new InvalidOperationException(
                    $"Watcher '{configuration.WatcherId}' path '{configuration.WatchPath}' overlaps " +
                    $"watcher '{overlappingWatcher.WatcherId}' path '{overlappingWatcher.WatchPath}'.");
            }
        }

        private bool WatchPathsOverlap(
            FileWatcherConfiguration first,
            FileWatcherConfiguration second)
        {
            var firstPath = NormalizeWatchPath(first.WatchPath);
            var secondPath = NormalizeWatchPath(second.WatchPath);

            if (_pathComparer.Equals(firstPath, secondPath))
                return true;

            return (first.IncludeSubdirectories && IsDescendantPath(secondPath, firstPath))
                || (second.IncludeSubdirectories && IsDescendantPath(firstPath, secondPath));
        }

        private string NormalizeWatchPath(string path)
        {
            return _fileSystem.Path.GetFullPath(path)
                .TrimEnd(_fileSystem.Path.DirectorySeparatorChar, _fileSystem.Path.AltDirectorySeparatorChar);
        }

        private bool IsDescendantPath(string candidatePath, string parentPath)
        {
            var parentWithSeparator = parentPath + _fileSystem.Path.DirectorySeparatorChar;
            return candidatePath.StartsWith(
                parentWithSeparator,
                _pathComparer == StringComparer.OrdinalIgnoreCase
                    ? StringComparison.OrdinalIgnoreCase
                    : StringComparison.Ordinal);
        }

        /// <inheritdoc/>
        public async Task RemoveWatcherAsync(string watcherId, CancellationToken ct = default)
        {
            await _watcherConfigurationMutationLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var configPath = GetConfigurationPath(watcherId);
                if (_fileSystem.File.Exists(configPath))
                {
                    _fileSystem.File.Delete(configPath);
                    InvalidateWatchersCache();
                    InvalidatePatternMatcherCache(watcherId);
                    InvalidateAutoCreateTenantDirectoryCache(watcherId);
                    _logger.LogInformation("Removed file watcher {WatcherId}", watcherId);
                }
            }
            finally
            {
                _watcherConfigurationMutationLock.Release();
            }
        }

        /// <inheritdoc/>
        public async Task EnableWatcherAsync(string watcherId, CancellationToken ct = default)
        {
            await UpdateWatcherStatusAsync(watcherId, true, ct);
        }

        /// <inheritdoc/>
        public async Task DisableWatcherAsync(string watcherId, CancellationToken ct = default)
        {
            await UpdateWatcherStatusAsync(watcherId, false, ct);
        }

        /// <inheritdoc/>
        public async Task<IEnumerable<FileWatcherConfiguration>> GetWatchersForTenantAsync(string tenantId, CancellationToken ct = default)
        {
            var allWatchers = await GetAllWatchersAsync(ct);
            return allWatchers.Where(w => w.TenantId == tenantId);
        }

        /// <inheritdoc/>
        public async Task<FileWatcherConfiguration?> GetWatcherAsync(string watcherId, CancellationToken ct = default)
        {
            return await LoadConfigurationAsync(watcherId, ct);
        }

        /// <inheritdoc/>
        public async Task<FileWatcherScanResult> ScanNowAsync(string watcherId, CancellationToken ct = default)
        {
            // Fast path for BackgroundFileWatcherService: it calls GetAllWatchersAsync first,
            // so we can reuse the same in-memory snapshot and avoid a second file read.
            var configuration = TryGetCachedWatcherConfiguration(watcherId);
            if (configuration == null)
                configuration = await LoadConfigurationAsync(watcherId, ct);

            if (configuration == null)
            {
                throw new InvalidOperationException($"Watcher '{watcherId}' not found.");
            }

            return await ScanNowAsync(configuration, ct);
        }

        /// <inheritdoc/>
        public async Task<FileWatcherScanResult> ScanNowAsync(FileWatcherConfiguration configuration, CancellationToken ct = default)
        {
            if (configuration == null)
                throw new ArgumentNullException(nameof(configuration));

            var watcherId = string.IsNullOrWhiteSpace(configuration.WatcherId)
                ? "<unknown>"
                : configuration.WatcherId;

            if (!configuration.Enabled)
                throw new InvalidOperationException($"Watcher '{watcherId}' is disabled.");

            var result = await ScanDirectoryAsync(configuration, ct);
            RecordScanStatistics(configuration, result);
            return result;
        }

        private void RecordScanStatistics(FileWatcherConfiguration configuration, FileWatcherScanResult result)
        {
            var dimensions = new Dictionary<string, string?>
            {
                ["tenant_id"] = configuration.MultiTenantMode ? null : configuration.TenantId,
                ["watcher_id"] = configuration.WatcherId,
                ["operation"] = "scan"
            };
            var timestamp = DateTimeOffset.UtcNow;
            _statisticsRecorder.Record("watcher.scan.count", 1, timestamp, dimensions);
            _statisticsRecorder.Record("watcher.files.discovered", result.FilesDiscovered, timestamp, dimensions);
            _statisticsRecorder.Record("watcher.files.imported", result.FilesImported, timestamp, dimensions);
            _statisticsRecorder.Record("watcher.files.skipped", result.FilesSkipped, timestamp, dimensions);
            _statisticsRecorder.Record("watcher.files.failed", result.FilesFailed, timestamp, dimensions);
            _statisticsRecorder.Record("watcher.bytes.imported", result.BytesImported, timestamp, dimensions);
        }

        private FileWatcherConfiguration? TryGetCachedWatcherConfiguration(string watcherId)
        {
            if (string.IsNullOrWhiteSpace(watcherId))
                return null;

            var cached = _cachedWatchers;
            if (cached == null)
                return null;

            var nowTicks = DateTime.UtcNow.Ticks;
            if (nowTicks >= Interlocked.Read(ref _watchersCacheExpiresAtTicks))
                return null;

            for (var i = 0; i < cached.Count; i++)
            {
                var candidate = cached[i];
                if (string.Equals(candidate.WatcherId, watcherId, StringComparison.Ordinal))
                    return candidate;
            }

            return null;
        }

        /// <inheritdoc/>
        public async Task<IEnumerable<FileWatcherConfiguration>> GetAllWatchersAsync(CancellationToken ct = default)
        {
            var nowTicks = DateTime.UtcNow.Ticks;
            var cached = _cachedWatchers;
            if (cached != null && nowTicks < Interlocked.Read(ref _watchersCacheExpiresAtTicks))
                return cached;

            await _watcherCacheLock.WaitAsync(ct);
            try
            {
                cached = _cachedWatchers;
                if (cached != null && DateTime.UtcNow.Ticks < Interlocked.Read(ref _watchersCacheExpiresAtTicks))
                    return cached;

                // Do not publish a snapshot read before a concurrent save/remove: the invalidation
                // that follows those mutations must win, otherwise the deleted watcher stays cached
                // until the TTL expires.
                var cacheVersion = Interlocked.Read(ref _watchersCacheVersion);
                var configFiles = _fileSystem.Directory.GetFiles(_configurationRoot, "*.json");
                var configurations = new List<FileWatcherConfiguration>();

                foreach (var filePath in configFiles)
                {
                    try
                    {
                        var fileName = _fileSystem.Path.GetFileNameWithoutExtension(filePath);
                        if (fileName.StartsWith("imported-files", StringComparison.OrdinalIgnoreCase))
                            continue;

                        var config = await LoadConfigurationAsync(fileName, ct);
                        if (config != null)
                            configurations.Add(config);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Failed to load watcher configuration from {FilePath}", filePath);
                    }
                }

                var snapshot = configurations.ToArray();
                if (Interlocked.Read(ref _watchersCacheVersion) == cacheVersion)
                {
                    _cachedWatchers = snapshot;
                    Interlocked.Exchange(ref _watchersCacheExpiresAtTicks, DateTime.UtcNow.AddTicks(WatchersCacheTtlTicks).Ticks);
                }

                return snapshot;
            }
            finally
            {
                _watcherCacheLock.Release();
            }
        }

        private async Task<FileWatcherScanResult> ScanDirectoryAsync(FileWatcherConfiguration configuration, CancellationToken ct = default)
        {
            var result = new FileWatcherScanResult();

            try
            {
                if (configuration.MultiTenantMode)
                {
                    // Multi-tenant mode: each subdirectory is a tenant
                    await ScanMultiTenantDirectoryAsync(configuration, result, ct);
                }
                else
                {
                    // Single-tenant mode: all files belong to one tenant
                    await ScanSingleTenantDirectoryAsync(configuration, result, ct);
                }
            }
            catch (Exception ex)
            {
                AppendError(result, $"Scan error: {ex.Message}");
                _logger.LogError(ex, "Error scanning directory for watcher {WatcherId}", configuration.WatcherId);
            }

            return result;
        }

        private async Task ScanSingleTenantDirectoryAsync(FileWatcherConfiguration configuration, FileWatcherScanResult result, CancellationToken ct = default)
        {
            var tenant = await _tenantManager.GetTenantAsync(configuration.TenantId, ct);

            // Single-tenant watchers only need to short-circuit known disabled states.
            // Avoid a second IsTenantEnabledAsync lookup here so mocked or partially-populated
            // tenant contexts with an unknown/default status do not get skipped accidentally.
            if (tenant.Status == TenantStatus.Disabled || tenant.Status == TenantStatus.Suspended)
            {
                _logger.LogDebug("Skipping watcher {WatcherId} - tenant {TenantId} is disabled",
                    configuration.WatcherId, configuration.TenantId);
                return;
            }

            // Get all files recursively
            var files = GetFilesRecursive(
                configuration.WatcherId,
                configuration.WatchPath,
                configuration.FilePatterns,
                configuration.IncludeSubdirectories);

            var discovered = await ProcessFilesAsync(configuration, tenant, files, result, ct);
            result.FilesDiscovered += discovered;
        }

        private async Task ScanMultiTenantDirectoryAsync(FileWatcherConfiguration configuration, FileWatcherScanResult result, CancellationToken ct = default)
        {
            var tenantDirectories = _fileSystem.Directory.GetDirectories(configuration.WatchPath);

            // Auto-create tenant directories if enabled
            if (configuration.AutoCreateTenantDirectories)
            {
                try
                {
                    tenantDirectories = await EnsureTenantDirectoriesAsync(configuration, tenantDirectories, ct);
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Failed to auto-create tenant directories in {WatchPath}", configuration.WatchPath);
                }
            }

            foreach (var tenantDirectory in tenantDirectories)
            {
                if (ct.IsCancellationRequested)
                    break;

                try
                {
                    // Extract tenant ID from directory name
                    var tenantId = _fileSystem.Path.GetFileName(tenantDirectory);

                    // Validate tenant exists
                    ITenantContext tenant;
                    try
                    {
                        tenant = await _tenantManager.GetTenantAsync(tenantId, ct);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Skipping directory {TenantDirectory} - tenant {TenantId} not found or disabled",
                            tenantDirectory, tenantId);
                        continue;
                    }

                    // Reuse the status from GetTenantAsync to avoid a second tenant lookup.
                    // Fallback to IsTenantEnabledAsync only when Status is an unknown value
                    // (e.g. mocked ITenantContext that does not set Status).
                    if (tenant.Status != TenantStatus.Enabled)
                    {
                        if (tenant.Status == TenantStatus.Disabled || tenant.Status == TenantStatus.Suspended)
                        {
                            _logger.LogDebug("Skipping directory {TenantDirectory} - tenant {TenantId} is disabled",
                                tenantDirectory, tenantId);
                            continue;
                        }

                        if (!await _tenantManager.IsTenantEnabledAsync(tenantId, ct))
                        {
                            _logger.LogDebug("Skipping directory {TenantDirectory} - tenant {TenantId} is disabled",
                                tenantDirectory, tenantId);
                            continue;
                        }
                    }

                    // Scan tenant directory recursively
                    var files = GetFilesRecursive(
                        configuration.WatcherId,
                        tenantDirectory,
                        configuration.FilePatterns,
                        configuration.IncludeSubdirectories);

                    var discovered = await ProcessFilesAsync(configuration, tenant, files, result, ct);
                    result.FilesDiscovered += discovered;

                    _logger.LogDebug("Found {FileCount} files in tenant directory {TenantDirectory}",
                        discovered, tenantDirectory);
                }
                catch (Exception ex)
                {
                    AppendError(result, $"Error scanning tenant directory {tenantDirectory}: {ex.Message}");
                    _logger.LogError(ex, "Error scanning tenant directory {TenantDirectory}", tenantDirectory);
                }
            }
        }

        private async Task<string[]> EnsureTenantDirectoriesAsync(
            FileWatcherConfiguration configuration,
            string[] existingDirectories,
            CancellationToken ct = default)
        {
            _logger.LogDebug("Auto-creating tenant directories in {WatchPath}", configuration.WatchPath);

            var tenants = await GetTenantsForAutoCreateAsync(configuration, ct);
            var mergedDirectories = existingDirectories.ToList();
            var existingTenantIds = new HashSet<string>(
                existingDirectories.Select(path => _fileSystem.Path.GetFileName(path)),
                _tenantIdComparer);

            foreach (var tenantId in tenants)
            {
                if (existingTenantIds.Contains(tenantId))
                    continue;

                var tenantDir = _fileSystem.Path.Combine(configuration.WatchPath, tenantId);
                _fileSystem.Directory.CreateDirectory(tenantDir);
                mergedDirectories.Add(tenantDir);
                existingTenantIds.Add(tenantId);

                _logger.LogInformation("Auto-created tenant directory: {TenantDirectory}", tenantDir);
            }

            return mergedDirectories.ToArray();
        }

        private async Task<string[]> GetTenantsForAutoCreateAsync(
            FileWatcherConfiguration configuration,
            CancellationToken ct = default)
        {
            var watcherId = string.IsNullOrWhiteSpace(configuration.WatcherId)
                ? configuration.WatchPath
                : configuration.WatcherId;

            var now = DateTime.UtcNow;
            var cacheTtl = NormalizeInterval(
                configuration.AutoCreateTenantDirectoriesCacheTtl,
                DefaultAutoCreateTenantDirectoriesCacheTtl);

            if (_autoCreateTenantDirectoryCache.TryGetValue(watcherId, out var cached)
                && now < cached.ExpiresAtUtc)
            {
                return cached.TenantIds;
            }

            var allTenants = await _tenantManager.GetAllTenantsAsync(ct);
            var tenantIds = allTenants
                .Where(tenant => tenant.Status == TenantStatus.Enabled)
                .Select(tenant => tenant.TenantId)
                .Where(id => !string.IsNullOrWhiteSpace(id))
                .Distinct(_tenantIdComparer)
                .ToArray();

            _autoCreateTenantDirectoryCache[watcherId] = new AutoCreateTenantDirectoryCacheEntry(
                tenantIds,
                now.Add(cacheTtl));

            return tenantIds;
        }

        private async Task<int> ProcessFilesAsync(
            FileWatcherConfiguration configuration,
            ITenantContext tenant,
            IEnumerable<string> files,
            FileWatcherScanResult result,
            CancellationToken ct = default)
        {
            // Validate MaxConcurrentImports
            var maxConcurrency = Math.Max(1, configuration.MaxConcurrentImports);
            var discovered = 0;

            try
            {
                if (maxConcurrency == 1)
                {
                    // Sequential processing keeps memory flat by streaming file enumeration.
                    foreach (var filePath in files)
                    {
                        if (ct.IsCancellationRequested)
                            break;

                        discovered++;
                        var fileResult = await ProcessSingleFileAsync(configuration, tenant, filePath, ct);
                        MergeResult(result, fileResult);
                    }
                }
                else
                {
                    // Concurrent processing with a fixed-size queue keeps memory bounded even when
                    // directory scans return very large file sets.
                    var queueCapacity = Math.Min(
                        MaxImportQueueCapacity,
                        Math.Max(MinImportQueueCapacity, maxConcurrency * 4));
                    var queue = Channel.CreateBounded<string>(new BoundedChannelOptions(queueCapacity)
                    {
                        SingleWriter = true,
                        SingleReader = false,
                        FullMode = BoundedChannelFullMode.Wait,
                        AllowSynchronousContinuations = false
                    });
                    var workers = Enumerable.Range(0, maxConcurrency).Select(async _ =>
                    {
                        var workerResult = new FileWatcherScanResult();
                        while (!ct.IsCancellationRequested && await queue.Reader.WaitToReadAsync(ct))
                        {
                            if (!queue.Reader.TryRead(out var filePath))
                                continue;

                            var fileResult = await ProcessSingleFileAsync(configuration, tenant, filePath, ct);
                            MergeResult(workerResult, fileResult);
                        }
                        return workerResult;
                    }).ToArray();
                    Exception? producerException = null;
                    FileWatcherScanResult[] workerResults = Array.Empty<FileWatcherScanResult>();
                    try
                    {
                        foreach (var filePath in files)
                        {
                            ct.ThrowIfCancellationRequested();
                            discovered++;
                            if (!queue.Writer.TryWrite(filePath))
                                await queue.Writer.WriteAsync(filePath, ct);
                        }
                    }
                    catch (Exception ex)
                    {
                        producerException = ex;
                    }
                    finally
                    {
                        queue.Writer.TryComplete();
                        try
                        {
                            workerResults = await Task.WhenAll(workers);
                        }
                        catch (OperationCanceledException) when (ct.IsCancellationRequested)
                        {
                            if (producerException == null)
                                producerException = new OperationCanceledException(ct);
                        }
                    }

                    foreach (var workerResult in workerResults)
                    {
                        MergeResult(result, workerResult);
                    }

                    if (producerException != null)
                        ExceptionDispatchInfo.Capture(producerException).Throw();
                }
            }
            finally
            {
                // Run stale-history pruning once per scan batch instead of once per file
                // to keep file-import hot path free of O(n) File.Exists sweeps.
                TryPruneStaleImportedEntries(configuration);
                await FlushImportedFilesHistoryIfDirtyAsync(configuration, force: false, ct).ConfigureAwait(false);
            }

            return discovered;
        }

        private async Task<FileWatcherScanResult> ProcessSingleFileAsync(
            FileWatcherConfiguration configuration,
            ITenantContext tenant,
            string filePath,
            CancellationToken ct = default)
        {
            var fileResult = new FileWatcherScanResult();
            var importSlotTaken = false;
            long? sourceCleanupReservationId = null;
            SourceCleanupJob? sourceCleanupReservation = null;
            var preserveSourceCleanupReservation = false;

            try
            {
                if (ct.IsCancellationRequested)
                    return fileResult;

                // Get file info for validation (single stat object reused by stability probes).
                var fileInfo = _fileSystem.FileInfo.New(filePath);
                var fileSize = fileInfo.Length;
                var lastWriteTime = fileInfo.LastWriteTimeUtc;

                // Skip empty files (0 bytes)
                if (fileSize == 0)
                {
                    _logger.LogDebug("Skipping empty file {FilePath} (0 bytes)", filePath);
                    fileResult.FilesSkipped++;
                    return fileResult;
                }

                // Check file age (prevent importing files still being written)
                var fileAge = DateTime.UtcNow - lastWriteTime;
                if (fileAge < configuration.MinFileAge)
                {
                    _logger.LogDebug("Skipping file {FilePath} - too recent (age: {Age})",
                        filePath, fileAge);
                    fileResult.FilesSkipped++;
                    return fileResult;
                }

                // Check if file is still being written (multiple methods)
                if (!await IsFileReadyForImportAsync(filePath, fileInfo, fileAge, configuration, ct))
                {
                    _logger.LogDebug("Skipping file {FilePath} - still being written", filePath);
                    fileResult.FilesSkipped++;
                    return fileResult;
                }

                // Refresh fingerprint after stability checks so we record the final size/timestamps.
                fileInfo.Refresh();
                var importFingerprint = CreateImportedFileFingerprint(fileInfo);

                // Acquire import slot atomically to prevent duplicate imports under concurrent scans.
                if (_sourceCleanupStore != null)
                {
                    var existingCleanup = await _sourceCleanupStore
                        .GetActiveAsync(configuration.WatcherId, filePath, ct)
                        .ConfigureAwait(false);
                    if (existingCleanup != null)
                    {
                        if (string.Equals(existingCleanup.Fingerprint, importFingerprint, StringComparison.Ordinal))
                        {
                            var reservationExpired = existingCleanup.State == SourceCleanupJobState.Importing
                                && existingCleanup.UpdatedAtUtc.Add(GetImportReservationTimeout()) <= DateTime.UtcNow;
                            if (!reservationExpired)
                            {
                                fileResult.FilesSkipped++;
                                return fileResult;
                            }

                            sourceCleanupReservation = existingCleanup;
                            if (string.IsNullOrWhiteSpace(sourceCleanupReservation.ImportOperationId))
                            {
                                sourceCleanupReservation.ImportOperationId = CreateImportOperationId(
                                    tenant.TenantId,
                                    filePath,
                                    importFingerprint);
                            }
                            sourceCleanupReservation.UpdatedAtUtc = DateTime.UtcNow;
                            sourceCleanupReservation.NextAttemptUtc = DateTime.UtcNow.Add(GetImportReservationTimeout());
                            await _sourceCleanupStore.UpdateAsync(sourceCleanupReservation, ct).ConfigureAwait(false);
                            sourceCleanupReservationId = sourceCleanupReservation.Id;
                        }
                        else
                        {
                            // The producer reused the same source path for new content. The old
                            // cleanup job must not be allowed to delete the replacement file.
                            await _sourceCleanupStore.RemoveAsync(existingCleanup.Id, ct).ConfigureAwait(false);
                        }
                    }

                    if (sourceCleanupReservation == null)
                    {
                        sourceCleanupReservation = CreateSourceCleanupReservation(configuration, tenant, filePath, importFingerprint);
                        var reserved = await _sourceCleanupStore.TryReserveAsync(
                            sourceCleanupReservation,
                            _sourceCleanupOptions?.MaxActiveJobs ?? 0,
                            DateTime.UtcNow.Add(GetImportReservationTimeout()),
                            ct).ConfigureAwait(false);
                        if (!reserved)
                        {
                            fileResult.FilesSkipped++;
                            _logger.LogWarning(
                                "Deferring watcher import for {FilePath} because source cleanup capacity is full",
                                filePath);
                            return fileResult;
                        }

                        sourceCleanupReservationId = sourceCleanupReservation.Id;
                    }
                }
                else if (await TryProcessPendingPostImportActionAsync(
                    configuration,
                    filePath,
                    importFingerprint,
                    fileResult,
                    ct).ConfigureAwait(false))
                {
                    return fileResult;
                }

                if (!TryAcquireImportSlot(filePath, importFingerprint))
                {
                    fileResult.FilesSkipped++;
                    return fileResult;
                }
                importSlotTaken = true;

                var importStream = TryOpenImportStream(filePath);
                if (importStream == null)
                {
                    _logger.LogDebug("Skipping file {FilePath} - cannot acquire exclusive read access", filePath);
                    fileResult.FilesSkipped++;
                    return fileResult;
                }

                var importSize = importStream.Length;
                if (configuration.MaxFileSizeBytes > 0 && importSize > configuration.MaxFileSizeBytes)
                {
                    _logger.LogWarning(
                        "Skipping file {FilePath} - size {FileSize} exceeds limit {MaxSize}",
                        filePath, importSize, configuration.MaxFileSizeBytes);
                    importStream.Dispose();
                    fileResult.FilesSkipped++;
                    return fileResult;
                }

                // Import file
                string fileKey;
                using (importStream)
                {
                    var fileName = _fileSystem.Path.GetFileName(filePath);
                    if (_storagePool is IIdempotentStoragePool idempotentStoragePool)
                    {
                        var operationId = sourceCleanupReservation?.ImportOperationId ?? string.Empty;
                        if (string.IsNullOrWhiteSpace(operationId))
                        {
                            operationId = CreateImportOperationId(
                                tenant.TenantId,
                                filePath,
                                importFingerprint);
                        }

                        preserveSourceCleanupReservation = sourceCleanupReservationId.HasValue;
                        fileKey = await idempotentStoragePool.WriteFileIdempotentlyAsync(
                            tenant,
                            importStream,
                            fileName,
                            operationId,
                            ct).ConfigureAwait(false);
                    }
                    else
                    {
                        fileKey = await _storagePool.WriteFileAsync(tenant, importStream, fileName, ct)
                            .ConfigureAwait(false);
                    }

                    fileResult.FilesImported++;
                    fileResult.BytesImported += importSize;

                    _logger.LogInformation(
                        "Imported file {FilePath} as {FileKey} for tenant {TenantId}",
                        filePath, fileKey, tenant.TenantId);
                }

                if (_sourceCleanupStore != null)
                {
                    if (sourceCleanupReservation == null || !sourceCleanupReservationId.HasValue)
                        throw new InvalidOperationException("Source cleanup reservation was lost after import.");

                    sourceCleanupReservation.FileKey = fileKey;
                    sourceCleanupReservation.State = configuration.PostImportAction == PostImportAction.Keep
                        ? SourceCleanupJobState.Failed
                        : SourceCleanupJobState.Pending;
                    sourceCleanupReservation.NextAttemptUtc = configuration.PostImportAction == PostImportAction.Keep
                        ? (DateTime?)null
                        : DateTime.UtcNow;
                    sourceCleanupReservation.UpdatedAtUtc = DateTime.UtcNow;
                    await _sourceCleanupStore.UpdateAsync(sourceCleanupReservation, ct).ConfigureAwait(false);
                    sourceCleanupReservationId = null;
                    preserveSourceCleanupReservation = false;
                    ReleaseImportSlot(filePath);
                    importSlotTaken = false;
                }
                else if (configuration.PostImportAction == PostImportAction.Keep)
                {
                    UpsertImportedFileRecord(filePath, importFingerprint);
                    await PersistImportedFilesHistoryAsync(CancellationToken.None)
                        .ConfigureAwait(false);
                }
                else
                {
                    var pendingAction = new ImportedFileStateRecord
                    {
                        Fingerprint = importFingerprint,
                        FileKey = fileKey,
                        WatcherId = configuration.WatcherId,
                        TenantId = tenant.TenantId,
                        PostImportAction = configuration.PostImportAction,
                        MoveTargetPath = ResolveMoveTargetPath(configuration, filePath)
                    };

                    UpsertImportedFileRecord(filePath, SerializeImportedFileState(pendingAction));
                    await PersistImportedFilesHistoryAsync(CancellationToken.None)
                        .ConfigureAwait(false);

                    try
                    {
                        await ExecutePostImportActionAsync(
                            pendingAction.PostImportAction,
                            filePath,
                            pendingAction.MoveTargetPath,
                            ct).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        if (await RecordPostImportActionFailureAsync(configuration, filePath, pendingAction, ex)
                            .ConfigureAwait(false))
                        {
                            fileResult.FilesQuarantined++;
                        }
                        throw;
                    }

                    TryRemoveImportedFileRecord(filePath);
                    await PersistImportedFilesHistoryAsync(CancellationToken.None)
                        .ConfigureAwait(false);
                }

                importSlotTaken = false;
            }
            catch (Exception ex)
            {
                fileResult.FilesFailed++;
                AppendError(fileResult, $"{filePath}: {ex.Message}");
                _logger.LogError(ex, "Failed to import file {FilePath}", filePath);
            }
            finally
            {
                if (sourceCleanupReservationId.HasValue
                    && _sourceCleanupStore != null
                    && !preserveSourceCleanupReservation)
                {
                    try
                    {
                        await _sourceCleanupStore.RemoveAsync(sourceCleanupReservationId.Value, CancellationToken.None)
                            .ConfigureAwait(false);
                    }
                    catch (Exception cleanupEx)
                    {
                        _logger.LogWarning(cleanupEx, "Failed to remove abandoned source cleanup reservation for {FilePath}", filePath);
                    }
                }

                // Release import slot if either import or the configured post-import action failed.
                if (importSlotTaken)
                {
                    // Only remove if the value is still the in-flight marker.
                    // Another thread might have updated it concurrently (unlikely but possible).
                    if (_importedFiles.TryGetValue(filePath, out var currentValue)
                        && string.Equals(currentValue, InFlightImportMarker, StringComparison.Ordinal))
                    {
                        TryRemoveImportedFileValue(filePath, out _);
                    }
                    // Note: If the value is not the in-flight marker, it means another thread
                    // has already updated the record (e.g., a concurrent scan imported the file).
                    // In this case, we don't remove the record to avoid breaking the other import.
                }
            }

            return fileResult;
        }

        private SourceCleanupJob CreateSourceCleanupReservation(
            FileWatcherConfiguration configuration,
            ITenantContext tenant,
            string filePath,
            string fingerprint)
        {
            return new SourceCleanupJob
            {
                WatcherId = configuration.WatcherId,
                TenantId = tenant.TenantId,
                SourcePath = filePath,
                Fingerprint = fingerprint,
                Action = (SourceCleanupJobAction)configuration.PostImportAction,
                MoveTargetPath = ResolveMoveTargetPath(configuration, filePath),
                FailureDirectory = configuration.SourceCleanupFailureDirectory,
                ImportOperationId = Guid.NewGuid().ToString("N"),
                MaxAttempts = Math.Max(1, configuration.MaxPostImportActionRetryCount),
                RetryInitialDelay = configuration.PostImportActionRetryInitialDelay,
                RetryMaxDelay = configuration.PostImportActionRetryMaxDelay,
                State = SourceCleanupJobState.Importing
            };
        }

        private TimeSpan GetImportReservationTimeout()
        {
            var timeout = _sourceCleanupOptions?.ImportReservationTimeout ?? TimeSpan.FromMinutes(10);
            return timeout > TimeSpan.Zero ? timeout : TimeSpan.FromMinutes(10);
        }

        private void MergeResult(FileWatcherScanResult target, FileWatcherScanResult source)
        {
            target.FilesImported += source.FilesImported;
            target.FilesSkipped += source.FilesSkipped;
            target.FilesFailed += source.FilesFailed;
            target.PostImportActionsRetried += source.PostImportActionsRetried;
            target.FilesQuarantined += source.FilesQuarantined;
            target.BytesImported += source.BytesImported;

            foreach (var error in source.Errors)
                AppendError(target, error);
        }

        private static void AppendError(FileWatcherScanResult result, string error)
        {
            if (result.Errors.Count >= MaxRecordedErrorsPerScanResult)
                return;

            result.Errors.Add(error);
        }

        private IEnumerable<string> GetFilesRecursive(
            string watcherId,
            string path,
            List<string> patterns,
            bool includeSubdirectories)
        {
            List<string> normalizedPatterns;

            try
            {
                normalizedPatterns = (patterns ?? new List<string> { "*" })
                    .Where(p => !string.IsNullOrWhiteSpace(p))
                    .Distinct(StringComparer.OrdinalIgnoreCase)
                    .ToList();

                if (normalizedPatterns.Count == 0)
                    normalizedPatterns.Add("*");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error scanning directory {Path}", path);
                return Enumerable.Empty<string>();
            }

            var searchOption = includeSubdirectories ? SearchOption.AllDirectories : SearchOption.TopDirectoryOnly;
            if (normalizedPatterns.Count == 1 && normalizedPatterns[0] == "*")
                return EnumerateFilesSafe(path, searchOption);

            var matcherCacheEntry = GetOrCreatePatternMatcherCacheEntry(
                ResolvePatternMatcherCacheKey(watcherId, path),
                normalizedPatterns);
            return EnumerateMatchingFiles(path, searchOption, matcherCacheEntry.Matchers);
        }

        private static string ResolvePatternMatcherCacheKey(string watcherId, string path)
        {
            if (!string.IsNullOrWhiteSpace(watcherId))
                return watcherId;

            // ScanNowAsync(configuration) may be called with an ad-hoc configuration that does
            // not have a persisted WatcherId yet. Use watch path as a stable in-memory cache key.
            return string.IsNullOrWhiteSpace(path) ? "<anonymous-watcher>" : path;
        }

        private IEnumerable<string> EnumerateFilesSafe(string path, SearchOption searchOption)
        {
            IEnumerator<string>? enumerator;
            try
            {
                enumerator = _fileSystem.Directory.EnumerateFiles(path, "*", searchOption).GetEnumerator();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error scanning directory {Path}", path);
                return Enumerable.Empty<string>();
            }

            return EnumerateFiles(path, enumerator);
        }

        private IEnumerable<string> EnumerateMatchingFiles(string path, SearchOption searchOption, Regex[] matchers)
        {
            IEnumerator<string>? enumerator;
            try
            {
                enumerator = _fileSystem.Directory.EnumerateFiles(path, "*", searchOption).GetEnumerator();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error scanning directory {Path}", path);
                return Enumerable.Empty<string>();
            }

            return EnumerateFiles(path, enumerator, matchers);
        }

        private IEnumerable<string> EnumerateFiles(string path, IEnumerator<string> enumerator, Regex[]? matchers = null)
        {
            using (enumerator)
            {
                while (true)
                {
                    string file;
                    try
                    {
                        if (!enumerator.MoveNext())
                            yield break;

                        file = enumerator.Current;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Error scanning directory {Path}", path);
                        yield break;
                    }

                    if (matchers == null)
                    {
                        yield return file;
                        continue;
                    }

                    var fileName = _fileSystem.Path.GetFileName(file);
                    if (MatchesAnyPattern(fileName, matchers))
                        yield return file;
                }
            }
        }

        private static bool MatchesAnyPattern(string fileName, Regex[] matchers)
        {
            for (var i = 0; i < matchers.Length; i++)
            {
                if (matchers[i].IsMatch(fileName))
                    return true;
            }

            return false;
        }

        private Regex CreateWildcardMatcher(string pattern)
        {
            var normalized = string.IsNullOrWhiteSpace(pattern) ? "*" : pattern.Trim();
            var regexPattern = "^" + Regex.Escape(normalized)
                .Replace("\\*", ".*")
                .Replace("\\?", ".") + "$";

            return new Regex(regexPattern, _patternRegexOptions);
        }

        private bool TryAcquireImportSlot(string filePath, string fingerprint)
        {
            while (true)
            {
                if (!_importedFiles.TryGetValue(filePath, out var currentValue))
                    return TryAddImportedFileValue(filePath, InFlightImportMarker);

                if (string.Equals(currentValue, InFlightImportMarker, StringComparison.Ordinal)
                    || string.Equals(currentValue, InFlightPostImportActionMarker, StringComparison.Ordinal)
                    || string.Equals(currentValue, fingerprint, StringComparison.Ordinal))
                {
                    return false;
                }

                if (TryDeserializeImportedFileState(currentValue, out var state)
                    && string.Equals(state.Fingerprint, fingerprint, StringComparison.Ordinal))
                {
                    return false;
                }

                if (_importedFiles.TryUpdate(filePath, InFlightImportMarker, currentValue))
                    return true;
            }
        }

        private void ReleaseImportSlot(string filePath)
        {
            // Remove the in-flight marker atomically with the value check so the imported-file
            // count stays in sync with the dictionary (a plain TryRemove skips the decrement and
            // lets the prune gate latch open).
            if (((ICollection<KeyValuePair<string, string>>)_importedFiles)
                .Remove(new KeyValuePair<string, string>(filePath, InFlightImportMarker)))
            {
                Interlocked.Decrement(ref _importedFilesCount);
            }
        }

        private string? ResolveImportedHistoryValue(string path, string storedFingerprint)
        {
            if (!_fileSystem.File.Exists(path))
                return null;

            try
            {
                var fileInfo = _fileSystem.FileInfo.New(path);
                var currentFingerprint = CreateImportedFileFingerprint(fileInfo);

                if (TryDeserializeImportedFileState(storedFingerprint, out var state))
                {
                    if (!FingerprintsMatch(state.Fingerprint, fileInfo))
                        return null;

                    state.Fingerprint = currentFingerprint;
                    return SerializeImportedFileState(state);
                }

                if (!IsFingerprintValue(storedFingerprint))
                    return currentFingerprint;

                return FingerprintsMatch(storedFingerprint, fileInfo)
                    ? currentFingerprint
                    : null;
            }
            catch
            {
                return null;
            }
        }

        private static bool IsFingerprintValue(string value)
        {
            return !string.IsNullOrWhiteSpace(value)
                && (value.StartsWith(ImportedFileFingerprintPrefix, StringComparison.Ordinal)
                    || value.StartsWith(LegacyImportedFileFingerprintV2Prefix, StringComparison.Ordinal)
                    || value.StartsWith(LegacyImportedFileFingerprintV1Prefix, StringComparison.Ordinal));
        }

        private string CreateImportedFileFingerprint(IFileInfo fileInfo)
        {
            if (fileInfo == null)
                throw new ArgumentNullException(nameof(fileInfo));

            var contentSampleHash = ComputeContentSampleHash(fileInfo.FullName, fileInfo.Length);
            return CreateImportedFileFingerprint(
                fileInfo.Length,
                fileInfo.LastWriteTimeUtc,
                fileInfo.CreationTimeUtc,
                contentSampleHash);
        }

        private static string CreateImportedFileFingerprint(
            long fileSize,
            DateTime lastWriteTimeUtc,
            DateTime creationTimeUtc,
            string contentSampleHash)
        {
            var normalizedLastWrite = NormalizeFingerprintTimestamp(lastWriteTimeUtc);
            var normalizedCreation = NormalizeFingerprintTimestamp(creationTimeUtc);
            var effectiveCreation = normalizedCreation > DateTime.MinValue
                ? normalizedCreation
                : normalizedLastWrite;

            return $"{ImportedFileFingerprintPrefix}{fileSize}:{normalizedLastWrite.Ticks}:{effectiveCreation.Ticks}:{contentSampleHash}";
        }

        private bool FingerprintsMatch(string storedFingerprint, IFileInfo fileInfo)
        {
            if (!TryParseImportedFileFingerprint(
                    storedFingerprint,
                    out var version,
                    out var storedFileSize,
                    out var storedLastWriteTicks,
                    out var storedCreationTicks,
                    out var storedContentSampleHash))
            {
                return false;
            }

            var normalizedLastWrite = NormalizeFingerprintTimestamp(fileInfo.LastWriteTimeUtc);
            if (storedFileSize != fileInfo.Length || storedLastWriteTicks != normalizedLastWrite.Ticks)
                return false;

            if (version == 1)
                return true;

            var normalizedCreation = NormalizeFingerprintTimestamp(fileInfo.CreationTimeUtc);
            var effectiveCreationTicks = (normalizedCreation > DateTime.MinValue
                ? normalizedCreation
                : normalizedLastWrite).Ticks;
            if (storedCreationTicks != effectiveCreationTicks)
                return false;

            if (version == 2)
                return true;

            var currentContentSampleHash = ComputeContentSampleHash(fileInfo.FullName, fileInfo.Length);
            return string.Equals(storedContentSampleHash, currentContentSampleHash, StringComparison.Ordinal);
        }

        private static bool TryParseImportedFileFingerprint(
            string value,
            out int version,
            out long fileSize,
            out long lastWriteTicks,
            out long creationTicks,
            out string contentSampleHash)
        {
            version = 0;
            fileSize = 0;
            lastWriteTicks = 0;
            creationTicks = 0;
            contentSampleHash = string.Empty;

            if (string.IsNullOrWhiteSpace(value))
                return false;

            string payload;
            if (value.StartsWith(ImportedFileFingerprintPrefix, StringComparison.Ordinal))
            {
                version = 3;
                payload = value.Substring(ImportedFileFingerprintPrefix.Length);
            }
            else if (value.StartsWith(LegacyImportedFileFingerprintV2Prefix, StringComparison.Ordinal))
            {
                version = 2;
                payload = value.Substring(LegacyImportedFileFingerprintV2Prefix.Length);
            }
            else if (value.StartsWith(LegacyImportedFileFingerprintV1Prefix, StringComparison.Ordinal))
            {
                version = 1;
                payload = value.Substring(LegacyImportedFileFingerprintV1Prefix.Length);
            }
            else
            {
                return false;
            }

            var parts = payload.Split(':');
            if (version == 1)
            {
                return parts.Length == 2
                    && long.TryParse(parts[0], out fileSize)
                    && long.TryParse(parts[1], out lastWriteTicks);
            }

            if (version == 2)
            {
                return parts.Length == 3
                    && long.TryParse(parts[0], out fileSize)
                    && long.TryParse(parts[1], out lastWriteTicks)
                    && long.TryParse(parts[2], out creationTicks);
            }

            if (parts.Length != 4
                || !long.TryParse(parts[0], out fileSize)
                || !long.TryParse(parts[1], out lastWriteTicks)
                || !long.TryParse(parts[2], out creationTicks)
                || string.IsNullOrWhiteSpace(parts[3]))
            {
                return false;
            }

            contentSampleHash = parts[3];
            return true;
        }

        private string ComputeContentSampleHash(string filePath, long fileSize)
        {
            // Sample start/middle/end with a single rented buffer and one incremental hash pass.
            // The positions are de-duplicated in order (a HashSet is not worth an allocation for
            // three values) and the exact bytes fed to the hash are unchanged, so persisted
            // fingerprint strings stay byte-for-byte compatible.
            var start = 0L;
            var middle = Math.Max(0L, (fileSize - FingerprintSampleSize) / 2L);
            var end = Math.Max(0L, fileSize - FingerprintSampleSize);

            var buffer = ArrayPool<byte>.Shared.Rent(FingerprintSampleSize);
            try
            {
                using (var source = _fileSystem.File.OpenRead(filePath))
                using (var sha256 = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
                {
                    AppendContentSample(source, sha256, buffer, start, fileSize);
                    if (middle != start)
                        AppendContentSample(source, sha256, buffer, middle, fileSize);
                    if (end != start && end != middle)
                        AppendContentSample(source, sha256, buffer, end, fileSize);

                    return Convert.ToBase64String(sha256.GetHashAndReset());
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }

        private static void AppendContentSample(
            Stream source,
            IncrementalHash sha256,
            byte[] buffer,
            long position,
            long fileSize)
        {
            source.Position = position;
            var remaining = (int)Math.Min(FingerprintSampleSize, Math.Max(0L, fileSize - position));
            while (remaining > 0)
            {
                // The rented buffer can be larger than the requested sample size.
                var read = source.Read(buffer, 0, Math.Min(FingerprintSampleSize, remaining));
                if (read == 0)
                    break;

                sha256.AppendData(buffer, 0, read);
                remaining -= read;
            }
        }

        private string CreateImportOperationId(string tenantId, string filePath, string fingerprint)
        {
            var normalizedPath = _fileSystem.Path.GetFullPath(filePath);
            var payload = $"{tenantId}\n{normalizedPath}\n{fingerprint}";
            using (var sha256 = SHA256.Create())
            {
                var hash = sha256.ComputeHash(Encoding.UTF8.GetBytes(payload));
                var builder = new StringBuilder(hash.Length * 2);
                foreach (var value in hash)
                    builder.Append(value.ToString("x2"));
                return builder.ToString();
            }
        }

        private static DateTime NormalizeFingerprintTimestamp(DateTime timestampUtc)
        {
            if (timestampUtc == DateTime.MinValue)
                return DateTime.MinValue;

            return timestampUtc.Kind == DateTimeKind.Utc
                ? timestampUtc
                : timestampUtc.ToUniversalTime();
        }

        private PatternMatcherCacheEntry GetOrCreatePatternMatcherCacheEntry(
            string watcherId,
            List<string> normalizedPatterns)
        {
            var fingerprint = string.Join(
                "\u001F",
                normalizedPatterns.Select(p => p.Trim().ToUpperInvariant()));

            if (_patternMatcherCache.TryGetValue(watcherId, out var existing)
                && string.Equals(existing.PatternFingerprint, fingerprint, StringComparison.Ordinal))
            {
                return existing;
            }

            var matchers = normalizedPatterns
                .Select(CreateWildcardMatcher)
                .ToArray();
            var created = new PatternMatcherCacheEntry(fingerprint, matchers);
            _patternMatcherCache[watcherId] = created;
            return created;
        }

        private async Task<bool> TryProcessPendingPostImportActionAsync(
            FileWatcherConfiguration configuration,
            string filePath,
            string fingerprint,
            FileWatcherScanResult result,
            CancellationToken ct)
        {
            while (_importedFiles.TryGetValue(filePath, out var currentValue))
            {
                if (!TryDeserializeImportedFileState(currentValue, out var state)
                    || !string.Equals(state.Fingerprint, fingerprint, StringComparison.Ordinal))
                {
                    return false;
                }

                if (state.IsQuarantined
                    || (state.NextAttemptUtc.HasValue && state.NextAttemptUtc.Value > DateTime.UtcNow))
                {
                    result.FilesSkipped++;
                    if (state.IsQuarantined)
                        result.FilesQuarantined++;
                    return true;
                }

                if (!_importedFiles.TryUpdate(filePath, InFlightPostImportActionMarker, currentValue))
                    continue;

                try
                {
                    result.PostImportActionsRetried++;
                    await ExecutePostImportActionAsync(
                        state.PostImportAction,
                        filePath,
                        state.MoveTargetPath,
                        ct).ConfigureAwait(false);
                    TryRemoveImportedFileRecord(filePath);
                    await PersistImportedFilesHistoryAsync(CancellationToken.None)
                        .ConfigureAwait(false);
                    result.FilesSkipped++;
                }
                catch (Exception ex)
                {
                    if (await RecordPostImportActionFailureAsync(configuration, filePath, state, ex)
                        .ConfigureAwait(false))
                    {
                        result.FilesQuarantined++;
                    }
                    result.FilesFailed++;
                    AppendError(result, $"{filePath}: {ex.Message}");
                    _logger.LogError(ex, "Failed to retry post-import action for file {FilePath}", filePath);
                }

                return true;
            }

            return false;
        }

        private async Task<bool> RecordPostImportActionFailureAsync(
            FileWatcherConfiguration configuration,
            string filePath,
            ImportedFileStateRecord state,
            Exception exception)
        {
            state.FailureCount++;
            state.LastError = exception.Message;

            var maxAttempts = Math.Max(1, configuration.MaxPostImportActionRetryCount);
            state.IsQuarantined = state.FailureCount >= maxAttempts;
            state.NextAttemptUtc = state.IsQuarantined
                ? (DateTime?)null
                : DateTime.UtcNow.Add(CalculatePostImportActionRetryDelay(configuration, state.FailureCount));

            UpsertImportedFileRecord(filePath, SerializeImportedFileState(state));
            await PersistImportedFilesHistoryAsync(CancellationToken.None)
                .ConfigureAwait(false);
            return state.IsQuarantined;
        }

        private static TimeSpan CalculatePostImportActionRetryDelay(
            FileWatcherConfiguration configuration,
            int failureCount)
        {
            var initialDelay = configuration.PostImportActionRetryInitialDelay;
            if (initialDelay <= TimeSpan.Zero)
                return TimeSpan.Zero;

            var maximumDelay = configuration.PostImportActionRetryMaxDelay > TimeSpan.Zero
                ? configuration.PostImportActionRetryMaxDelay
                : initialDelay;
            var exponent = Math.Min(Math.Max(0, failureCount - 1), 30);
            var multiplier = 1L << exponent;
            var delayTicks = initialDelay.Ticks > long.MaxValue / multiplier
                ? long.MaxValue
                : initialDelay.Ticks * multiplier;
            return TimeSpan.FromTicks(Math.Min(delayTicks, maximumDelay.Ticks));
        }

        private string? ResolveMoveTargetPath(FileWatcherConfiguration configuration, string filePath)
        {
            if (configuration.PostImportAction != PostImportAction.Move
                || string.IsNullOrEmpty(configuration.MoveToDirectory))
            {
                return null;
            }

            var fileName = _fileSystem.Path.GetFileName(filePath);
            return _fileSystem.Path.Combine(configuration.MoveToDirectory!, fileName);
        }

        private static string SerializeImportedFileState(ImportedFileStateRecord state)
        {
            return ImportedFileStatePrefix + JsonSerializer.Serialize(state, HistoryJournalJsonOptions);
        }

        private static bool TryDeserializeImportedFileState(string value, out ImportedFileStateRecord state)
        {
            state = null!;
            if (string.IsNullOrWhiteSpace(value)
                || !value.StartsWith(ImportedFileStatePrefix, StringComparison.Ordinal))
            {
                return false;
            }

            try
            {
                state = JsonSerializer.Deserialize<ImportedFileStateRecord>(
                    value.Substring(ImportedFileStatePrefix.Length),
                    HistoryJournalJsonOptions)!;
                return state != null && !string.IsNullOrWhiteSpace(state.Fingerprint);
            }
            catch (JsonException)
            {
                return false;
            }
        }

        private async Task ExecutePostImportActionAsync(
            PostImportAction postImportAction,
            string filePath,
            string? moveTargetPath,
            CancellationToken ct = default)
        {
            switch (postImportAction)
            {
                case PostImportAction.Delete:
                    _fileSystem.File.Delete(filePath);
                    _logger.LogDebug("Deleted file {FilePath} after import", filePath);
                    break;

                case PostImportAction.Move:
                    if (!string.IsNullOrEmpty(moveTargetPath))
                    {
                        var targetPath = moveTargetPath!;
                        var moveToDir = _fileSystem.Path.GetDirectoryName(targetPath)!;
                        if (!_fileSystem.Directory.Exists(moveToDir))
                        {
                            _fileSystem.Directory.CreateDirectory(moveToDir);
                        }

                        var actualTargetPath = await _sourceFileRelocator
                            .RelocateAsync(filePath, targetPath, ct)
                            .ConfigureAwait(false);
                        _logger.LogDebug("Relocated file {FilePath} to {TargetPath}", filePath, actualTargetPath);
                    }
                    break;

                case PostImportAction.Keep:
                    // Do nothing
                    break;
            }

        }

        private async Task UpdateWatcherStatusAsync(string watcherId, bool enabled, CancellationToken ct = default)
        {
            await _watcherConfigurationMutationLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var configuration = await LoadConfigurationAsync(watcherId, ct).ConfigureAwait(false);
                if (configuration == null)
                {
                    throw new InvalidOperationException($"Watcher '{watcherId}' not found.");
                }

                configuration.Enabled = enabled;
                configuration.UpdatedAt = DateTime.UtcNow;

                await SaveConfigurationAsync(configuration, ct).ConfigureAwait(false);
            }
            finally
            {
                _watcherConfigurationMutationLock.Release();
            }

            _logger.LogInformation(
                "Watcher {WatcherId} {Status}",
                watcherId, enabled ? "enabled" : "disabled");
        }

        private async Task<FileWatcherConfiguration?> LoadConfigurationAsync(string watcherId, CancellationToken ct = default)
        {
            var configPath = GetConfigurationPath(watcherId);

            if (!_fileSystem.File.Exists(configPath))
            {
                return null;
            }

            try
            {
                using (var stream = _fileSystem.File.OpenRead(configPath))
                {
                    return await JsonSerializer.DeserializeAsync<FileWatcherConfiguration>(stream, JsonOptions, ct);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to load watcher configuration {WatcherId}", watcherId);
                throw;
            }
        }

        private async Task SaveConfigurationAsync(FileWatcherConfiguration configuration, CancellationToken ct = default)
        {
            var configPath = GetConfigurationPath(configuration.WatcherId);
            var tempPath = configPath + ".tmp." + Guid.NewGuid().ToString("N");

            try
            {
                using (var stream = _fileSystem.File.Create(tempPath))
                {
                    await JsonSerializer.SerializeAsync(stream, configuration, JsonOptions, ct);
                    await DurableFileWrite.FlushToDiskAsync(stream, ct).ConfigureAwait(false);
                }

                if (_fileSystem.File.Exists(configPath))
                {
                    _fileSystem.File.Replace(tempPath, configPath, null);
                }
                else
                {
                    _fileSystem.File.Move(tempPath, configPath);
                }
            }
            catch
            {
                try
                {
                    if (_fileSystem.File.Exists(tempPath))
                        _fileSystem.File.Delete(tempPath);
                }
                catch
                {
                    // Best-effort cleanup only.
                }

                throw;
            }

            InvalidateWatchersCache();
            InvalidatePatternMatcherCache(configuration.WatcherId);
            InvalidateAutoCreateTenantDirectoryCache(configuration.WatcherId);
        }

        private string GetConfigurationPath(string watcherId)
        {
            ValidateWatcherId(watcherId);
            return _fileSystem.Path.Combine(_configurationRoot, $"{watcherId}.json");
        }

        private static void ValidateWatcherId(string watcherId)
        {
            if (string.IsNullOrWhiteSpace(watcherId))
                throw new ArgumentException("WatcherId cannot be empty.", nameof(watcherId));

            if (watcherId.IndexOf('/') >= 0 || watcherId.IndexOf('\\') >= 0 || watcherId.Contains(".."))
                throw new ArgumentException($"WatcherId contains invalid path characters: '{watcherId}'", nameof(watcherId));
        }

        private readonly struct AutoCreateTenantDirectoryCacheEntry
        {
            public AutoCreateTenantDirectoryCacheEntry(string[] tenantIds, DateTime expiresAtUtc)
            {
                TenantIds = tenantIds;
                ExpiresAtUtc = expiresAtUtc;
            }

            public string[] TenantIds { get; }

            public DateTime ExpiresAtUtc { get; }
        }

        private readonly struct PatternMatcherCacheEntry
        {
            public PatternMatcherCacheEntry(string patternFingerprint, Regex[] matchers)
            {
                PatternFingerprint = patternFingerprint;
                Matchers = matchers;
            }

            public string PatternFingerprint { get; }

            public Regex[] Matchers { get; }
        }

        private readonly struct ImportedHistoryOperation
        {
            public ImportedHistoryOperation(ImportedHistoryOperationType operation, string path, string? fileKey)
            {
                Operation = operation;
                Path = path;
                FileKey = fileKey;
            }

            public ImportedHistoryOperationType Operation { get; }

            public string Path { get; }

            public string? FileKey { get; }

            public static ImportedHistoryOperation CreateUpsert(string path, string fileKey)
            {
                return new ImportedHistoryOperation(ImportedHistoryOperationType.Upsert, path, fileKey);
            }

            public static ImportedHistoryOperation CreateDelete(string path)
            {
                return new ImportedHistoryOperation(ImportedHistoryOperationType.Delete, path, null);
            }
        }

        private sealed class ImportedHistoryJournalEntry
        {
            public ImportedHistoryOperationType Operation { get; set; }

            public string Path { get; set; } = string.Empty;

            public string? FileKey { get; set; }
        }

        private sealed class ImportedFileStateRecord
        {
            public string Fingerprint { get; set; } = string.Empty;

            public string FileKey { get; set; } = string.Empty;

            public string WatcherId { get; set; } = string.Empty;

            public string TenantId { get; set; } = string.Empty;

            public PostImportAction PostImportAction { get; set; }

            public string? MoveTargetPath { get; set; }

            public int FailureCount { get; set; }

            public string? LastError { get; set; }

            public DateTime? NextAttemptUtc { get; set; }

            public bool IsQuarantined { get; set; }
        }

        private enum ImportedHistoryOperationType
        {
            Upsert = 1,
            Delete = 2
        }

        /// <summary>
        /// Check if file is ready for import by using multiple detection methods.
        /// </summary>
        private async Task<bool> IsFileReadyForImportAsync(
            string filePath,
            IFileInfo fileInfo,
            TimeSpan fileAge,
            FileWatcherConfiguration configuration,
            CancellationToken ct = default)
        {
            try
            {
                // Old files are unlikely to still be mutating; skip delayed probes to improve throughput.
                if (fileAge >= configuration.SkipStabilityCheckAfterAge)
                    return true;

                var stabilityDelay = configuration.FileStabilityCheckDelay;
                if (stabilityDelay <= TimeSpan.Zero)
                    return true;

                // Check if file size/write-time remain stable across a short delay.
                // Wait a short time and verify size hasn't changed
                var initialSize = fileInfo.Length;
                var initialWriteTime = fileInfo.LastWriteTimeUtc;

                await Task.Delay(stabilityDelay, ct);

                fileInfo.Refresh();
                var finalSize = fileInfo.Length;
                var finalWriteTime = fileInfo.LastWriteTimeUtc;

                // If size or write time changed, file is still being written
                if (initialSize != finalSize || initialWriteTime != finalWriteTime)
                {
                    return false;
                }

                return true;
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Error checking file readiness for {FilePath}", filePath);
                return false;
            }
        }

        private Stream? TryOpenImportStream(string filePath)
        {
            try
            {
                if (_fileSystem.GetType() == typeof(System.IO.Abstractions.FileSystem))
                {
                    return new FileStream(
                        filePath,
                        FileMode.Open,
                        FileAccess.Read,
                        FileShare.None,
                        ImportStreamBufferSize,
                        FileOptions.SequentialScan);
                }

                return _fileSystem.File.Open(
                    filePath,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.None);
            }
            catch (IOException)
            {
                return null;
            }
            catch (UnauthorizedAccessException)
            {
                return null;
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Error opening file for import {FilePath}", filePath);
                return null;
            }
        }
    }
}
