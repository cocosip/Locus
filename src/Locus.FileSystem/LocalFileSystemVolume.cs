using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.IO;
using Locus.Core.Models;
using Microsoft.Extensions.Logging;

namespace Locus.FileSystem
{
    /// <summary>
    /// Local file system implementation of IStorageVolume.
    /// </summary>
    public class LocalFileSystemVolume : IStorageVolume, IStorageVolumeHealthProbe, IStorageVolumeWritePathWarmup, IStorageVolumeWritePathDiagnostics
    {
        private readonly IFileSystem _fileSystem;
        private readonly ILogger<LocalFileSystemVolume> _logger;
        private readonly string _mountPath;
        private readonly string _mountPathWithTrailingSeparator;
        private readonly string _volumeId;
        // Reused on every write so the histogram/counter path never allocates a tag array.
        private readonly KeyValuePair<string, object?>[] _writeMetricTags;
        private readonly int _shardingDepth;
        private readonly StringComparison _pathComparison;
        private readonly int _writeBufferSize;
        private readonly int _copyBufferSize;
        private readonly bool _forceFlushAfterWrite;
        private readonly int _knownDirectoryCacheMaxEntries;
        private readonly bool _usesFileSystemAbstractionForWrites;

        // --- Optimization 1: IsHealthy TTL cache ---
        // Avoid file write+delete on every WriteFileAsync call.
        // Only one thread performs the real check per TTL window (singleflight via CAS).
        private volatile bool _cachedIsHealthy = true;
        private long _lastHealthCheckTicks;          // Stopwatch ticks, Interlocked access
        private readonly long _healthCacheDurationTicks;

        // --- Optimization 1: AvailableSpace TTL cache ---
        // Avoid DriveInfo.GetDrives() on every WriteFileAsync call.
        private long _cachedAvailableSpace;          // Interlocked access
        private long _cachedTotalCapacity;           // Interlocked access
        private long _lastSpaceCheckTicks;           // Stopwatch ticks, Interlocked access
        private readonly long _spaceCacheDurationTicks;

        // --- Optimization 4: Known-directory cache ---
        // Avoid Directory.Exists() stat on every write for already-created shard directories.
        // Cache is bounded to keep long-running memory usage predictable.
        private readonly ConcurrentDictionary<string, byte> _knownDirectories;
        private readonly ConcurrentDictionary<string, TaskCompletionSource<bool>> _pendingDirectoryCreations;
        private int _knownDirectoryTrimInProgress;
        // Separate O(1) counter so TrackKnownDirectory can check the size without
        // calling ConcurrentDictionary.Count (which is O(N) due to segment locking).
        private int _knownDirectoryCount;
        private long _observedWriteCount;
        private long _observedMemoryStreamWriteCount;
        private long _observedVisibleMemoryBufferWriteCount;
        private long _observedDirectMemoryWriteCount;
        private long _observedDirectMemoryWriteBytes;
        private long _observedDirectMemorySyncWriteCount;
        private long _observedDirectMemoryAsyncWriteCount;
        private long _observedSynchronousSeekableFileWriteCount;
        private long _observedHiddenMemoryStreamWriteCount;
        private long _observedNonMemorySeekableWriteCount;
        private long _observedNonSeekableWriteCount;
        private long _observedDirectoryPreparationCount;
        private long _observedDirectoryPreparationTicks;
        private long _observedOpenStreamCount;
        private long _observedOpenStreamTicks;
        private long _observedCopyOperationCount;
        private long _observedCopyTicks;
        private long _observedSynchronousSeekableFileCopyToOperationCount;
        private long _observedSynchronousSeekableFileCopyToTicks;
        private long _observedSynchronousSeekableFileLoopOperationCount;
        private long _observedSynchronousSeekableFileLoopTicks;
        private long _observedFlushOperationCount;
        private long _observedFlushTicks;

        private const int DefaultWriteBufferSize = 128 * 1024;
        private const int DefaultCopyBufferSize = 256 * 1024;
        private const int LargeSeekableFileCopyBufferSize = 512 * 1024;
        private const int LargeSeekableFileThresholdBytes = 8 * 1024 * 1024;
        private const int LargeSeekableFileCopyToThresholdBytes = 16 * 1024 * 1024;
        private const int DefaultKnownDirectoryCacheMaxEntries = 200_000;
        private const int DefaultSynchronousSmallWriteThresholdBytes = 1024 * 1024;
        private const int DefaultExactSeekableCopyThresholdBytes = 2 * 1024 * 1024;
        /// <summary>
        /// Initializes a new instance of the <see cref="LocalFileSystemVolume"/> class.
        /// </summary>
        /// <param name="fileSystem">The file system abstraction.</param>
        /// <param name="logger">The logger.</param>
        /// <param name="volumeId">Unique volume identifier.</param>
        /// <param name="mountPath">Root directory of this volume.</param>
        /// <param name="shardingDepth">Number of directory sharding levels (0 disables sharding). Default 2.</param>
        /// <param name="healthCheckCacheDuration">
        /// How long to cache IsHealthy and AvailableSpace results.
        /// Eliminates the file-write+delete health probe and DriveInfo syscall on every write.
        /// Default: 30 seconds. Pass <see cref="TimeSpan.Zero"/> to disable caching (original behavior).
        /// </param>
        /// <param name="writeBufferSize">Write stream buffer size in bytes. Default 128 KB.</param>
        /// <param name="copyBufferSize">Pooled copy buffer size in bytes. Default 256 KB.</param>
        /// <param name="forceFlushAfterWrite">
        /// Whether to force <see cref="Stream.FlushAsync(CancellationToken)"/> after each write.
        /// Default: true.
        /// </param>
        /// <param name="knownDirectoryCacheMaxEntries">
        /// Maximum number of cached directory entries before trimming. Default 200,000.
        /// </param>
        public LocalFileSystemVolume(
            IFileSystem fileSystem,
            ILogger<LocalFileSystemVolume> logger,
            string volumeId,
            string mountPath,
            int shardingDepth = 2,
            TimeSpan healthCheckCacheDuration = default,
            int writeBufferSize = DefaultWriteBufferSize,
            int copyBufferSize = DefaultCopyBufferSize,
            bool forceFlushAfterWrite = true,
            int knownDirectoryCacheMaxEntries = DefaultKnownDirectoryCacheMaxEntries)
        {
            _fileSystem = fileSystem ?? throw new ArgumentNullException(nameof(fileSystem));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));

            if (string.IsNullOrWhiteSpace(volumeId))
                throw new ArgumentException("Volume ID cannot be empty", nameof(volumeId));

            if (string.IsNullOrWhiteSpace(mountPath))
                throw new ArgumentException("Mount path cannot be empty", nameof(mountPath));

            if (shardingDepth < 0 || shardingDepth > 3)
                throw new ArgumentException("Sharding depth must be between 0 and 3", nameof(shardingDepth));

            if (writeBufferSize <= 0)
                throw new ArgumentException("Write buffer size must be greater than zero", nameof(writeBufferSize));

            if (copyBufferSize <= 0)
                throw new ArgumentException("Copy buffer size must be greater than zero", nameof(copyBufferSize));

            if (knownDirectoryCacheMaxEntries <= 0)
                throw new ArgumentException("Known directory cache size must be greater than zero", nameof(knownDirectoryCacheMaxEntries));

            _volumeId = volumeId;
            _writeMetricTags = new[] { new KeyValuePair<string, object?>("volume_id", volumeId) };
            _mountPath = _fileSystem.Path.GetFullPath(mountPath);
            _mountPathWithTrailingSeparator = _mountPath.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar) + Path.DirectorySeparatorChar;
            _shardingDepth = shardingDepth;
            _pathComparison = Path.DirectorySeparatorChar == '/'
                ? StringComparison.Ordinal
                : StringComparison.OrdinalIgnoreCase;
            _writeBufferSize = writeBufferSize;
            _copyBufferSize = copyBufferSize;
            _forceFlushAfterWrite = forceFlushAfterWrite;
            _knownDirectoryCacheMaxEntries = knownDirectoryCacheMaxEntries;
            // The abstraction cannot return a sized asynchronous FileStream, so writes use a raw
            // FileStream only when the process owns the real file system. Every other
            // implementation (test doubles, decorators, wrappers) must stay behind the abstraction.
            _usesFileSystemAbstractionForWrites = _fileSystem.GetType() != typeof(System.IO.Abstractions.FileSystem);

            // Default TTL: 30 seconds
            var cacheDuration = healthCheckCacheDuration == default
                ? TimeSpan.FromSeconds(30)
                : healthCheckCacheDuration;

            // TimeSpan.Zero means no caching — set ticks to 0 so every call checks
            _healthCacheDurationTicks = cacheDuration == TimeSpan.Zero
                ? 0
                : (long)(cacheDuration.TotalSeconds * Stopwatch.Frequency);
            _spaceCacheDurationTicks = _healthCacheDurationTicks;

            // Use the same case-sensitivity as _pathComparison so that cache hits on Linux
            // (case-sensitive FS) are never falsely triggered by differently-cased paths.
            _knownDirectories = new ConcurrentDictionary<string, byte>(
                _pathComparison == StringComparison.Ordinal
                    ? StringComparer.Ordinal
                    : StringComparer.OrdinalIgnoreCase);
            _pendingDirectoryCreations = new ConcurrentDictionary<string, TaskCompletionSource<bool>>(
                _pathComparison == StringComparison.Ordinal
                    ? StringComparer.Ordinal
                    : StringComparer.OrdinalIgnoreCase);

            // Ensure mount path exists
            if (!_fileSystem.Directory.Exists(_mountPath))
            {
                try
                {
                    _fileSystem.Directory.CreateDirectory(_mountPath);
                    _logger.LogInformation("Created mount path: {MountPath} with sharding depth {ShardingDepth}",
                        _mountPath, _shardingDepth);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to create mount path: {MountPath}", _mountPath);
                    throw;
                }
            }

            // Pre-populate mount path in known-directory cache
            if (_knownDirectories.TryAdd(_mountPath, 0))
                Interlocked.Increment(ref _knownDirectoryCount);
        }

        /// <inheritdoc/>
        public string VolumeId => _volumeId;

        /// <inheritdoc/>
        public string MountPath => _mountPath;

        /// <inheritdoc/>
        public int ShardingDepth => _shardingDepth;

        /// <inheritdoc/>
        public long TotalCapacity
        {
            get
            {
                // TotalCapacity shares the same cache refresh window as AvailableSpace
                EnsureSpaceCacheRefreshed();
                return Interlocked.Read(ref _cachedTotalCapacity);
            }
        }

        /// <inheritdoc/>
        public long AvailableSpace
        {
            get
            {
                EnsureSpaceCacheRefreshed();
                return Interlocked.Read(ref _cachedAvailableSpace);
            }
        }

        /// <inheritdoc/>
        public bool IsHealthy
        {
            get
            {
                if (_healthCacheDurationTicks == 0)
                    return PerformHealthCheckInternal();

                var now = Stopwatch.GetTimestamp();
                var last = Interlocked.Read(ref _lastHealthCheckTicks);

                // First health check should be synchronous so startup callers don't
                // observe the optimistic default value before any real probe runs.
                if (last == 0)
                {
                    var result = PerformHealthCheckInternal();
                    _cachedIsHealthy = result;
                    Interlocked.CompareExchange(ref _lastHealthCheckTicks, now, 0);
                    return result;
                }

                // Within TTL: return cached result immediately (no I/O)
                if (last != 0 && (now - last) < _healthCacheDurationTicks)
                    return _cachedIsHealthy;

                // Singleflight: only the CAS winner triggers the background refresh.
                // Losers return the (slightly stale) cached value — acceptable.
                if (Interlocked.CompareExchange(ref _lastHealthCheckTicks, now, last) != last)
                    return _cachedIsHealthy;

                // Dispatch the real probe on the thread pool so the caller is never blocked
                // by disk/network I/O (critical when volumes are NFS/SMB mounts).
                // The cached value returned here is at most one TTL window stale.
                //
                // ContinueWith logs any unexpected exception that escapes PerformHealthCheckInternal
                // (it has a catch-all, but defensive programming).
                // The lambda captures `this`; it is released as soon as the task finishes
                // (typically within milliseconds), so there is no memory leak.
                Task.Run(() =>
                {
                    var result = PerformHealthCheckInternal();
                    _cachedIsHealthy = result; // volatile write — visible to all threads
                }).ContinueWith(
                    t => _logger.LogError(t.Exception, "Unexpected error in background health check for volume {VolumeId}", _volumeId),
                    TaskContinuationOptions.OnlyOnFaulted);
                return _cachedIsHealthy;
            }
        }

        /// <inheritdoc/>
        public bool ProbeHealth()
        {
            var result = PerformHealthCheckInternal();
            _cachedIsHealthy = result;
            Interlocked.Exchange(ref _lastHealthCheckTicks, Stopwatch.GetTimestamp());
            return result;
        }

        /// <inheritdoc/>
        public Task WarmWritePathCacheAsync(CancellationToken ct = default)
        {
            var directoriesScanned = 0;
            var cacheLimitReached = false;
            var pending = new Stack<string>();
            pending.Push(_mountPath);

            while (pending.Count > 0)
            {
                ct.ThrowIfCancellationRequested();

                var current = pending.Pop();
                TrackKnownDirectory(current);
                directoriesScanned++;

                // TrackKnownDirectory trims the cache back to half the limit as soon as it is
                // exceeded, so the cache-size counter cannot bound this walk. Bound the walk by the
                // number of directories actually visited instead.
                if (directoriesScanned >= _knownDirectoryCacheMaxEntries)
                {
                    cacheLimitReached = true;
                    break;
                }

                IEnumerable<string> childDirectories;
                try
                {
                    childDirectories = _fileSystem.Directory.EnumerateDirectories(current);
                }
                catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
                {
                    _logger.LogWarning(
                        ex,
                        "Skipping directory cache warmup subtree for volume {VolumeId} because {Directory} could not be enumerated",
                        _volumeId,
                        current);
                    continue;
                }

                foreach (var childDirectory in childDirectories)
                    pending.Push(childDirectory);
            }

            if (cacheLimitReached)
            {
                _logger.LogInformation(
                    "Write-path directory cache warmup for volume {VolumeId} stopped at the cache limit after scanning {ScannedCount} directories",
                    _volumeId,
                    directoriesScanned);
            }
            else
            {
                _logger.LogInformation(
                    "Warmed write-path directory cache for volume {VolumeId}: scanned {ScannedCount} directories, cached {CachedCount}",
                    _volumeId,
                    directoriesScanned,
                    Volatile.Read(ref _knownDirectoryCount));
            }

            return Task.CompletedTask;
        }

        /// <inheritdoc/>
        public StorageVolumeWritePathStatistics GetWritePathStatisticsSnapshot()
        {
            return new StorageVolumeWritePathStatistics
            {
                TotalWrites = Interlocked.Read(ref _observedWriteCount),
                MemoryStreamWrites = Interlocked.Read(ref _observedMemoryStreamWriteCount),
                VisibleBufferWrites = Interlocked.Read(ref _observedVisibleMemoryBufferWriteCount),
                DirectFastPathWrites = Interlocked.Read(ref _observedDirectMemoryWriteCount),
                DirectFastPathBytes = Interlocked.Read(ref _observedDirectMemoryWriteBytes),
                DirectFastPathSyncWrites = Interlocked.Read(ref _observedDirectMemorySyncWriteCount),
                DirectFastPathAsyncWrites = Interlocked.Read(ref _observedDirectMemoryAsyncWriteCount),
                SynchronousSeekableFileWrites = Interlocked.Read(ref _observedSynchronousSeekableFileWriteCount),
                HiddenMemoryStreamWrites = Interlocked.Read(ref _observedHiddenMemoryStreamWriteCount),
                NonMemorySeekableWrites = Interlocked.Read(ref _observedNonMemorySeekableWriteCount),
                NonSeekableWrites = Interlocked.Read(ref _observedNonSeekableWriteCount),
                DirectoryPreparationCount = Interlocked.Read(ref _observedDirectoryPreparationCount),
                DirectoryPreparationTicks = Interlocked.Read(ref _observedDirectoryPreparationTicks),
                OpenStreamCount = Interlocked.Read(ref _observedOpenStreamCount),
                OpenStreamTicks = Interlocked.Read(ref _observedOpenStreamTicks),
                CopyOperationCount = Interlocked.Read(ref _observedCopyOperationCount),
                CopyTicks = Interlocked.Read(ref _observedCopyTicks),
                SynchronousSeekableFileCopyToOperationCount = Interlocked.Read(ref _observedSynchronousSeekableFileCopyToOperationCount),
                SynchronousSeekableFileCopyToTicks = Interlocked.Read(ref _observedSynchronousSeekableFileCopyToTicks),
                SynchronousSeekableFileLoopOperationCount = Interlocked.Read(ref _observedSynchronousSeekableFileLoopOperationCount),
                SynchronousSeekableFileLoopTicks = Interlocked.Read(ref _observedSynchronousSeekableFileLoopTicks),
                FlushOperationCount = Interlocked.Read(ref _observedFlushOperationCount),
                FlushTicks = Interlocked.Read(ref _observedFlushTicks),
            };
        }

        // ---------------------------------------------------------------------------
        // Private helpers
        // ---------------------------------------------------------------------------

        /// <summary>
        /// Refreshes cached AvailableSpace/TotalCapacity if the TTL has expired.
        /// Uses singleflight (CAS): only one thread calls DriveInfo.GetDrives() per window.
        ///
        /// The CAS winner dispatches the actual drive enumeration onto the thread pool
        /// (same pattern as IsHealthy) so the calling thread — which may be inside
        /// WriteAsync — is never blocked by a potentially slow GetDrives() syscall on
        /// network volumes.  All other callers return the (slightly stale) cached values.
        ///
        /// Exception: when _spaceCacheDurationTicks == 0 (caching disabled) the call
        /// is always synchronous for correctness, mirroring the original implementation.
        /// </summary>
        private void EnsureSpaceCacheRefreshed()
        {
            if (_spaceCacheDurationTicks == 0)
            {
                RefreshSpaceFromDrive();
                return;
            }

            var now = Stopwatch.GetTimestamp();
            var last = Interlocked.Read(ref _lastSpaceCheckTicks);

            // First refresh should be synchronous for correctness. Without this,
            // startup health probes can observe zero-space before async refresh finishes.
            // The timestamp is published only after the refresh completes, so concurrent
            // callers never read the zero-initialized fields (same contract as IsHealthy).
            if (last == 0)
            {
                RefreshSpaceFromDrive();
                Interlocked.CompareExchange(ref _lastSpaceCheckTicks, Stopwatch.GetTimestamp(), 0);
                return;
            }

            if (last != 0 && (now - last) < _spaceCacheDurationTicks)
                return; // Still within TTL — cached values are fresh enough

            // Singleflight: only the CAS winner triggers the refresh.
            // Losers return immediately with the stale (but acceptable) cached values.
            if (Interlocked.CompareExchange(ref _lastSpaceCheckTicks, now, last) != last)
                return;

            // Dispatch onto the thread pool so the caller is never blocked by
            // DriveInfo.GetDrives() — a syscall that can take seconds on NFS/SMB mounts.
            Task.Run(RefreshSpaceFromDrive)
                .ContinueWith(
                    t => _logger.LogWarning(t.Exception, "Background space refresh failed for volume {VolumeId}", _volumeId),
                    TaskContinuationOptions.OnlyOnFaulted);
        }

        private void RefreshSpaceFromDrive()
        {
            try
            {
                var driveInfo = GetDriveInfo();
                Interlocked.Exchange(ref _cachedAvailableSpace, driveInfo?.AvailableFreeSpace ?? 0);
                Interlocked.Exchange(ref _cachedTotalCapacity, driveInfo?.TotalSize ?? 0);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to get drive info for volume {VolumeId}", _volumeId);
                // Leave cached values unchanged — use last known values
            }
        }

        /// <summary>
        /// Performs the real health check: directory exists + write/delete probe.
        /// Result is cached by the caller for <see cref="_healthCacheDurationTicks"/>.
        /// </summary>
        private bool PerformHealthCheckInternal()
        {
            try
            {
                if (!_fileSystem.Directory.Exists(_mountPath))
                {
                    _logger.LogWarning("Mount path does not exist: {MountPath}", _mountPath);
                    return false;
                }

                EnsureSpaceCacheRefreshed();
                if (Interlocked.Read(ref _cachedAvailableSpace) <= 0)
                {
                    // Retry synchronously once: async refresh may still be in-flight.
                    RefreshSpaceFromDrive();
                    if (Interlocked.Read(ref _cachedAvailableSpace) <= 0)
                    {
                        _logger.LogWarning("No available space on volume {VolumeId}", _volumeId);
                        return false;
                    }
                }

                // Single probe write — no retries to avoid blocking the thread pool with Thread.Sleep.
                // A transient failure here simply marks the volume unhealthy for the 30-second TTL
                // window, after which the next IsHealthy access will re-probe.
                var testFilePath = _fileSystem.Path.Combine(_mountPath, $".health-check-{Guid.NewGuid()}.tmp");
                try
                {
                    _fileSystem.File.WriteAllText(testFilePath, "health check");
                    return true;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Health check probe failed for volume {VolumeId}", _volumeId);
                    return false;
                }
                finally
                {
                    // Always attempt to remove the temp file. Without this, a WriteAllText that
                    // succeeds but whose Delete subsequently throws (e.g. permission change, race
                    // with antivirus) would leave .health-check-*.tmp files accumulating on disk.
                    try { _fileSystem.File.Delete(testFilePath); }
                    catch { /* best-effort; the file will be cleaned up by the next probe cycle */ }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Health check failed for volume {VolumeId}", _volumeId);
                return false;
            }
        }

        // ---------------------------------------------------------------------------
        // IStorageVolume I/O methods
        // ---------------------------------------------------------------------------

        /// <inheritdoc/>
        public Task<Stream> ReadAsync(string path, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(path))
                throw new ArgumentException("Path cannot be empty", nameof(path));

            ValidatePathWithinMountPath(path);

            if (!_fileSystem.File.Exists(path))
                throw new FileNotFoundException($"File not found: {path}");

            try
            {
                Stream stream = _fileSystem.File.OpenRead(path);
                _logger.LogDebug("Opened file for reading: {Path}", path);
                return Task.FromResult(stream);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to read file: {Path}", path);
                throw;
            }
        }

        /// <inheritdoc/>
        public async Task WriteAsync(string path, Stream content, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(path))
                throw new ArgumentException("Path cannot be empty", nameof(path));

            if (content == null)
                throw new ArgumentNullException(nameof(content));

            ValidatePathWithinMountPath(path);

            try
            {
                var remainingBytes = TryGetRemainingLength(content);
                var memoryStream = content as MemoryStream;
                var hasDirectWriteBuffer = TryGetMemoryStreamWriteBuffer(
                    content,
                    remainingBytes,
                    out var directBuffer,
                    out var directMemoryStream,
                    out var hasVisibleMemoryBuffer);
                var useHiddenMemoryStreamWritePath = ShouldUseHiddenMemoryStreamWritePath(
                    memoryStream,
                    remainingBytes,
                    hasDirectWriteBuffer);
                var directory = _fileSystem.Path.GetDirectoryName(path);
                var useSynchronousSeekableFileWritePath = !useHiddenMemoryStreamWritePath
                    && ShouldUseSynchronousSeekableFileWritePath(content, remainingBytes);
                var useSynchronousSmallWritePath = !useSynchronousSeekableFileWritePath
                    && !useHiddenMemoryStreamWritePath
                    && ShouldUseSynchronousSmallWritePath(content, remainingBytes, hasDirectWriteBuffer);
                var useSynchronousDirectMemoryWritePath = hasDirectWriteBuffer
                    && useSynchronousSmallWritePath;
                ObserveWriteSource(
                    content,
                    remainingBytes,
                    useSynchronousDirectMemoryWritePath,
                    useSynchronousSeekableFileWritePath,
                    memoryStream != null,
                    hasVisibleMemoryBuffer,
                    hasDirectWriteBuffer);

                // Optimization 4: skip Directory.Exists() for directories we already know exist.
                // Shard directories are created once and never deleted during normal operation.
                if (!string.IsNullOrEmpty(directory))
                {
                    await MeasureDirectoryPreparationAsync(
                            () => EnsureDirectoryTrackedAsync(directory!, ct))
                        .ConfigureAwait(false);
                }

                if (hasDirectWriteBuffer)
                {
                    var directSource = directMemoryStream!;
                    if (useSynchronousDirectMemoryWritePath)
                    {
                        using (var fileStream = MeasureOpenStream(() => CreateSynchronousWriteStream(path, remainingBytes)))
                        {
                            ct.ThrowIfCancellationRequested();
                            MeasureCopy(() => fileStream.Write(directBuffer.Array!, directBuffer.Offset, directBuffer.Count));
                            directSource.Position += directBuffer.Count;
                            if (_forceFlushAfterWrite)
                                MeasureFlush(() => DurableFileWrite.FlushToDisk(fileStream));
                        }
                    }
                    else
                    {
                        using (var fileStream = MeasureOpenStream(() => CreateWriteStream(path, remainingBytes)))
                        {
                            await MeasureCopyAsync(
                                () => WriteBufferDirectAsync(fileStream, directBuffer, ct))
                                .ConfigureAwait(false);
                            directSource.Position += directBuffer.Count;
                            if (_forceFlushAfterWrite)
                                await MeasureFlushAsync(
                                    () => DurableFileWrite.FlushToDiskAsync(fileStream, ct))
                                    .ConfigureAwait(false);
                        }
                    }
                }
                else if (useHiddenMemoryStreamWritePath)
                {
                    using (var fileStream = MeasureOpenStream(() => CreateSynchronousWriteStream(path, remainingBytes)))
                    {
                        ct.ThrowIfCancellationRequested();
                        MeasureCopy(() => WriteHiddenMemoryStreamSynchronously(memoryStream!, fileStream, ct));
                        if (_forceFlushAfterWrite)
                            MeasureFlush(() => DurableFileWrite.FlushToDisk(fileStream));
                    }
                }
                else if (useSynchronousSmallWritePath)
                {
                    using (var fileStream = MeasureOpenStream(() => CreateSynchronousWriteStream(path, remainingBytes)))
                    {
                        MeasureCopy(() => CopySmallSeekableStreamSynchronously(content, fileStream, checked((int)remainingBytes!.Value), ct));
                        if (_forceFlushAfterWrite)
                            MeasureFlush(() => DurableFileWrite.FlushToDisk(fileStream));
                    }
                }
                else if (useSynchronousSeekableFileWritePath)
                {
                    using (var fileStream = MeasureOpenStream(() => CreateSynchronousWriteStream(path, remainingBytes)))
                    {
                        MeasureCopy(() => CopySeekableStreamSynchronously(content, fileStream, remainingBytes, ct));
                        if (_forceFlushAfterWrite)
                            MeasureFlush(() => DurableFileWrite.FlushToDisk(fileStream));
                    }
                }
                else
                {
                    using (var fileStream = MeasureOpenStream(() => CreateWriteStream(path, remainingBytes)))
                    {
                        await MeasureCopyAsync(() => CopyStreamAsync(content, fileStream, ct)).ConfigureAwait(false);
                        if (_forceFlushAfterWrite)
                            await MeasureFlushAsync(() => DurableFileWrite.FlushToDiskAsync(fileStream, ct)).ConfigureAwait(false);
                    }
                }

                // content.Length throws NotSupportedException on non-seekable streams (e.g. NetworkStream).
                _logger.LogDebug("Wrote file: {Path}, Size: {Size} bytes", path,
                    content.CanSeek ? content.Length : -1L);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to write file: {Path}", path);
                throw;
            }
        }

        /// <inheritdoc/>
        public Task DeleteAsync(string path, CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(path))
                throw new ArgumentException("Path cannot be empty", nameof(path));

            ValidatePathWithinMountPath(path);

            if (!_fileSystem.File.Exists(path))
            {
                _logger.LogDebug("Attempted to delete non-existent file: {Path}", path);
                return Task.CompletedTask;
            }

            try
            {
                _fileSystem.File.Delete(path);
                _logger.LogDebug("Deleted file: {Path}", path);
                return Task.CompletedTask;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to delete file: {Path}", path);
                throw;
            }
        }

        // ---------------------------------------------------------------------------
        // Drive info helper
        // ---------------------------------------------------------------------------

        /// <summary>
        /// Gets the DriveInfo for the mount path.
        /// Cross-platform compatible: matches the longest drive root that contains the mount path,
        /// because on Linux a volume directory is usually below the actual mount point.
        /// </summary>
        private IDriveInfo? GetDriveInfo()
        {
            try
            {
                var volumePath = _fileSystem.Path.GetFullPath(_mountPath);
                return SelectDriveForVolume(
                    _fileSystem.DriveInfo.GetDrives(),
                    volumePath,
                    _pathComparison,
                    _fileSystem.Path.DirectorySeparatorChar);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to get drive info for volume {VolumeId}", _volumeId);
                return null;
            }
        }

        internal static IDriveInfo? SelectDriveForVolume(
            IEnumerable<IDriveInfo> drives,
            string volumePath,
            StringComparison pathComparison,
            char directorySeparator)
        {
            foreach (var drive in drives.OrderByDescending(drive => drive.RootDirectory.FullName.Length))
            {
                if (!drive.IsReady)
                    continue;

                if (IsPathUnderMountPoint(volumePath, drive.RootDirectory.FullName, pathComparison, directorySeparator))
                    return drive;
            }

            return null;
        }

        internal static bool IsPathUnderMountPoint(
            string path,
            string mountPoint,
            StringComparison pathComparison,
            char directorySeparator)
        {
            if (string.IsNullOrEmpty(mountPoint))
                return false;

            if (path.Equals(mountPoint, pathComparison))
                return true;

            var prefix = mountPoint.EndsWith(directorySeparator.ToString(), StringComparison.Ordinal)
                ? mountPoint
                : mountPoint + directorySeparator;

            return path.StartsWith(prefix, pathComparison);
        }

        // ---------------------------------------------------------------------------
        // Path building
        // ---------------------------------------------------------------------------

        /// <summary>
        /// Builds the physical path for a file with automatic directory sharding.
        /// Uses 2-character hex segments from fileKey as subdirectories (similar to FastDFS).
        /// Each sharding level creates a 2-character directory (00-FF), allowing 256 subdirectories per level.
        /// Example with depth=2 and fileKey="a1b2c3d4...": {mountPath}/{tenantId}/a1/b2/a1b2c3d4...
        /// </summary>
        /// <param name="tenantId">The tenant identifier.</param>
        /// <param name="fileKey">The file key (hex string).</param>
        /// <param name="fileExtension">The file extension (e.g., ".pdf"). If provided, appended to the file key.</param>
        /// <returns>The full physical path with sharding.</returns>
        public string BuildPhysicalPath(string tenantId, string fileKey, string? fileExtension = null)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));

            if (string.IsNullOrWhiteSpace(fileKey))
                throw new ArgumentException("FileKey cannot be empty", nameof(fileKey));

            // Storage-generated file keys remain lowercase 32-character hex strings,
            // so ToLowerInvariant() is redundant and avoided here to reduce hot-path allocations.
            // Path.Combine with fixed argument counts avoids the List<string> + ToArray overhead.
            var fileName = string.IsNullOrEmpty(fileExtension) ? fileKey : fileKey + fileExtension;

            switch (_shardingDepth)
            {
                case 0:
                    return _fileSystem.Path.Combine(_mountPath, tenantId, fileName);

                case 1:
                {
                    var shard0 = fileKey.Length >= 2 ? fileKey.Substring(0, 2)
                               : fileKey.Length == 1 ? fileKey[0] + "0"
                               : "00";
                    return _fileSystem.Path.Combine(_mountPath, tenantId, shard0, fileName);
                }

                case 2:
                {
                    var shard0 = fileKey.Length >= 2 ? fileKey.Substring(0, 2)
                               : fileKey.Length == 1 ? fileKey[0] + "0"
                               : "00";
                    var shard1 = fileKey.Length >= 4 ? fileKey.Substring(2, 2)
                               : fileKey.Length == 3 ? fileKey[2] + "0"
                               : "00";
                    return _fileSystem.Path.Combine(_mountPath, tenantId, shard0, shard1, fileName);
                }

                default:
                {
                    // Depth >= 3: fall back to the general loop (rare configuration).
                    var pathParts = new List<string> { _mountPath, tenantId };
                    for (int i = 0; i < _shardingDepth; i++)
                    {
                        int startIndex = i * 2;
                        if (startIndex + 1 < fileKey.Length)
                            pathParts.Add(fileKey.Substring(startIndex, 2));
                        else if (startIndex < fileKey.Length)
                            pathParts.Add(fileKey[startIndex] + "0");
                        else
                            break;
                    }
                    pathParts.Add(fileName);
                    return _fileSystem.Path.Combine(pathParts.ToArray());
                }
            }
        }

        /// <summary>
        /// Returns a string representation of the volume using only cached fields.
        /// Reads directly from the atomic cache variables to avoid triggering disk I/O,
        /// which would be unacceptable in hot logging paths (e.g. structured log formatters).
        /// </summary>
        public override string ToString()
        {
            var availableMB = Interlocked.Read(ref _cachedAvailableSpace) / 1024 / 1024;
            var totalMB = Interlocked.Read(ref _cachedTotalCapacity) / 1024 / 1024;
            return $"LocalFileSystemVolume(Id={_volumeId}, Path={_mountPath}, " +
                   $"ShardingDepth={_shardingDepth}, " +
                   $"Available={availableMB}MB, " +
                   $"Total={totalMB}MB, " +
                   $"Healthy={_cachedIsHealthy})";
        }

        private void ValidatePathWithinMountPath(string path)
        {
            if (IsKnownSafeInternalPath(path))
                return;

            if (!FileSystemPathSanitizer.IsPathWithinBase(_mountPath, path))
                throw new InvalidOperationException($"Path is outside volume mount path: {path}");
        }

        private bool IsKnownSafeInternalPath(string path)
        {
            if (!_fileSystem.Path.IsPathRooted(path))
                return false;

            if (path.IndexOf('\0') >= 0 || path.IndexOf("..", StringComparison.Ordinal) >= 0)
                return false;

            return path.Equals(_mountPath, _pathComparison)
                || path.StartsWith(_mountPathWithTrailingSeparator, _pathComparison);
        }

        private void TrackKnownDirectory(string directory)
        {
            if (_knownDirectories.TryAdd(directory, 0))
                Interlocked.Increment(ref _knownDirectoryCount);

            // Use the O(1) counter instead of ConcurrentDictionary.Count (which is O(N)).
            var observedCount = Volatile.Read(ref _knownDirectoryCount);
            if (observedCount <= _knownDirectoryCacheMaxEntries)
                return;

            if (Interlocked.CompareExchange(ref _knownDirectoryTrimInProgress, 1, 0) != 0)
                return;

            try
            {
                var targetSize = Math.Max(1, _knownDirectoryCacheMaxEntries / 2);
                var removeBudget = Math.Max(0, observedCount - targetSize);
                if (removeBudget == 0)
                    return;

                var removed = 0;
                foreach (var cachedDirectory in _knownDirectories.Keys)
                {
                    if (removed >= removeBudget)
                        break;

                    if (string.Equals(cachedDirectory, _mountPath, _pathComparison))
                        continue;

                    if (_knownDirectories.TryRemove(cachedDirectory, out _))
                    {
                        Interlocked.Decrement(ref _knownDirectoryCount);
                        removed++;
                    }
                }

                if (_knownDirectories.TryAdd(_mountPath, 0))
                    Interlocked.Increment(ref _knownDirectoryCount);
            }
            finally
            {
                Volatile.Write(ref _knownDirectoryTrimInProgress, 0);
            }
        }

        private void MeasureCopy(Action copyAction)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                copyAction();
            }
            finally
            {
                Interlocked.Increment(ref _observedCopyOperationCount);
                Interlocked.Add(ref _observedCopyTicks, Stopwatch.GetTimestamp() - started);
            }
        }

        private async Task MeasureDirectoryPreparationAsync(Func<Task> directoryAction)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                await directoryAction().ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Increment(ref _observedDirectoryPreparationCount);
                Interlocked.Add(ref _observedDirectoryPreparationTicks, Stopwatch.GetTimestamp() - started);
            }
        }

        private Stream MeasureOpenStream(Func<Stream> openStream)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                return openStream();
            }
            finally
            {
                Interlocked.Increment(ref _observedOpenStreamCount);
                Interlocked.Add(ref _observedOpenStreamTicks, Stopwatch.GetTimestamp() - started);
            }
        }

        private async Task MeasureCopyAsync(Func<Task> copyAction)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                await copyAction().ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Increment(ref _observedCopyOperationCount);
                Interlocked.Add(ref _observedCopyTicks, Stopwatch.GetTimestamp() - started);
            }
        }

        private void MeasureSeekableCopyTo(Action copyAction)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                copyAction();
            }
            finally
            {
                var elapsed = Stopwatch.GetTimestamp() - started;
                Interlocked.Increment(ref _observedSynchronousSeekableFileCopyToOperationCount);
                Interlocked.Add(ref _observedSynchronousSeekableFileCopyToTicks, elapsed);
            }
        }

        private void MeasureSeekableLoopCopy(Action copyAction)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                copyAction();
            }
            finally
            {
                var elapsed = Stopwatch.GetTimestamp() - started;
                Interlocked.Increment(ref _observedSynchronousSeekableFileLoopOperationCount);
                Interlocked.Add(ref _observedSynchronousSeekableFileLoopTicks, elapsed);
            }
        }

        private void MeasureFlush(Action flushAction)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                flushAction();
            }
            finally
            {
                Interlocked.Increment(ref _observedFlushOperationCount);
                Interlocked.Add(ref _observedFlushTicks, Stopwatch.GetTimestamp() - started);
            }
        }

        private async Task MeasureFlushAsync(Func<Task> flushAction)
        {
            var started = Stopwatch.GetTimestamp();
            try
            {
                await flushAction().ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Increment(ref _observedFlushOperationCount);
                Interlocked.Add(ref _observedFlushTicks, Stopwatch.GetTimestamp() - started);
            }
        }

        private async Task WriteBufferDirectAsync(
            Stream destination,
            ArraySegment<byte> buffer,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            await destination.WriteAsync(buffer.Array!, buffer.Offset, buffer.Count, ct).ConfigureAwait(false);
        }

        private void ObserveWriteSource(
            Stream content,
            long? remainingBytes,
            bool usesSynchronousSmallWritePath,
            bool usesSynchronousSeekableFileWritePath,
            bool isMemoryStream,
            bool hasVisibleMemoryBuffer,
            bool usesDirectMemoryWritePath)
        {
            Interlocked.Increment(ref _observedWriteCount);

            if (isMemoryStream)
                Interlocked.Increment(ref _observedMemoryStreamWriteCount);
            else if (content.CanSeek)
                Interlocked.Increment(ref _observedNonMemorySeekableWriteCount);
            else
                Interlocked.Increment(ref _observedNonSeekableWriteCount);

            if (isMemoryStream && !hasVisibleMemoryBuffer)
                Interlocked.Increment(ref _observedHiddenMemoryStreamWriteCount);

            if (hasVisibleMemoryBuffer)
                Interlocked.Increment(ref _observedVisibleMemoryBufferWriteCount);

            if (usesDirectMemoryWritePath)
            {
                Interlocked.Increment(ref _observedDirectMemoryWriteCount);
                if (remainingBytes.HasValue && remainingBytes.Value > 0)
                    Interlocked.Add(ref _observedDirectMemoryWriteBytes, remainingBytes.Value);

                if (usesSynchronousSmallWritePath)
                    Interlocked.Increment(ref _observedDirectMemorySyncWriteCount);
                else
                    Interlocked.Increment(ref _observedDirectMemoryAsyncWriteCount);
            }

            if (usesSynchronousSeekableFileWritePath)
                Interlocked.Increment(ref _observedSynchronousSeekableFileWriteCount);

            LocalFileSystemVolumeMetrics.RecordWrite(_writeMetricTags, remainingBytes);
        }

        private async Task EnsureDirectoryTrackedAsync(string directory, CancellationToken ct)
        {
            if (_knownDirectories.ContainsKey(directory))
                return;

            var pendingCreation = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var activeCreation = _pendingDirectoryCreations.GetOrAdd(directory, pendingCreation);
            if (!ReferenceEquals(activeCreation, pendingCreation))
            {
                await WaitForDirectoryCreationAsync(activeCreation.Task, ct).ConfigureAwait(false);
                return;
            }

            try
            {
                ct.ThrowIfCancellationRequested();
                _fileSystem.Directory.CreateDirectory(directory);
                TrackKnownDirectoryHierarchy(directory);
                pendingCreation.TrySetResult(true);
            }
            catch (Exception ex)
            {
                pendingCreation.TrySetException(ex);
                throw;
            }
            finally
            {
                _pendingDirectoryCreations.TryRemove(directory, out _);
            }
        }

        private Stream CreateWriteStream(string path, long? expectedBytes)
        {
            // Test doubles and wrappers do not map to OS file handles; keep using the abstraction.
            if (_usesFileSystemAbstractionForWrites)
                return _fileSystem.File.Open(path, FileMode.CreateNew, FileAccess.Write, FileShare.None);

            var bufferSize = ResolveWriteBufferSize(expectedBytes);
            return new FileStream(
                path,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                bufferSize,
                FileOptions.Asynchronous);
        }

        private Stream CreateSynchronousWriteStream(string path, long? expectedBytes)
        {
            if (_usesFileSystemAbstractionForWrites)
                return _fileSystem.File.Open(path, FileMode.CreateNew, FileAccess.Write, FileShare.None);

            var bufferSize = ResolveWriteBufferSize(expectedBytes);
            return new FileStream(
                path,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                bufferSize,
                FileOptions.None);
        }

        private async Task CopyStreamAsync(Stream source, Stream destination, CancellationToken ct = default)
        {
            if (TryGetRemainingLength(source) is long remainingBytes
                && remainingBytes >= 0
                && remainingBytes <= _copyBufferSize)
            {
                var exactLength = (int)remainingBytes;
                if (exactLength == 0)
                    return;

                var singleBuffer = ArrayPool<byte>.Shared.Rent(exactLength);
                try
                {
                    var totalRead = 0;
                    while (totalRead < exactLength)
                    {
                        var bytesRead = await source.ReadAsync(singleBuffer, totalRead, exactLength - totalRead, ct).ConfigureAwait(false);
                        if (bytesRead <= 0)
                            break;

                        totalRead += bytesRead;
                    }

                    if (totalRead > 0)
                        await destination.WriteAsync(singleBuffer, 0, totalRead, ct).ConfigureAwait(false);

                    return;
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(singleBuffer);
                }
            }

            var rented = ArrayPool<byte>.Shared.Rent(_copyBufferSize);
            try
            {
                while (true)
                {
                    var bytesRead = await source.ReadAsync(rented, 0, _copyBufferSize, ct).ConfigureAwait(false);
                    if (bytesRead <= 0)
                        break;

                    await destination.WriteAsync(rented, 0, bytesRead, ct).ConfigureAwait(false);
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }

        private int ResolveWriteBufferSize(long? expectedBytes)
        {
            if (!expectedBytes.HasValue || expectedBytes.Value <= 0)
                return _writeBufferSize;

            var candidate = expectedBytes.Value > int.MaxValue
                ? _writeBufferSize
                : (int)expectedBytes.Value;

            if (candidate <= 0)
                return _writeBufferSize;

            if (candidate < 4096)
                candidate = 4096;

            return candidate < _writeBufferSize ? candidate : _writeBufferSize;
        }

        private bool ShouldUseSynchronousSmallWritePath(Stream content, long? remainingBytes, bool hasDirectWriteBuffer)
        {
            var threshold = hasDirectWriteBuffer
                ? DefaultSynchronousSmallWriteThresholdBytes
                : DefaultExactSeekableCopyThresholdBytes;

            return content.CanSeek
                && remainingBytes.HasValue
                && remainingBytes.Value > 0
                && remainingBytes.Value <= threshold;
        }

        private bool ShouldUseSynchronousSeekableFileWritePath(Stream content, long? remainingBytes)
        {
            return content is FileStream
                && remainingBytes.HasValue
                && remainingBytes.Value > DefaultExactSeekableCopyThresholdBytes;
        }

        private static bool ShouldUseHiddenMemoryStreamWritePath(
            MemoryStream? memoryStream,
            long? remainingBytes,
            bool hasDirectWriteBuffer)
        {
            return memoryStream != null
                && !hasDirectWriteBuffer
                && remainingBytes.HasValue
                && remainingBytes.Value > 0
                && memoryStream.Position == 0
                && remainingBytes.Value == memoryStream.Length;
        }

        private static bool TryGetMemoryStreamWriteBuffer(
            Stream content,
            long? remainingBytes,
            out ArraySegment<byte> buffer,
            out MemoryStream? memoryStream,
            out bool hasVisibleMemoryBuffer)
        {
            buffer = default;
            memoryStream = content as MemoryStream;
            hasVisibleMemoryBuffer = false;

            if (memoryStream == null)
            {
                return false;
            }

            hasVisibleMemoryBuffer = memoryStream.TryGetBuffer(out var segment);
            if (!hasVisibleMemoryBuffer
                || !remainingBytes.HasValue
                || remainingBytes.Value <= 0
                || remainingBytes.Value > int.MaxValue)
            {
                return false;
            }

            var position = memoryStream.Position;
            if (position < 0 || position > int.MaxValue)
                return false;

            var remaining = checked((int)remainingBytes.Value);
            var available = segment.Count - checked((int)position);
            if (available < remaining)
                return false;

            buffer = new ArraySegment<byte>(
                segment.Array!,
                segment.Offset + checked((int)position),
                remaining);
            return true;
        }

        private static void CopySmallSeekableStreamSynchronously(
            Stream source,
            Stream destination,
            int exactLength,
            CancellationToken ct)
        {
            if (exactLength <= 0)
                return;

            ct.ThrowIfCancellationRequested();

            var buffer = ArrayPool<byte>.Shared.Rent(exactLength);
            try
            {
                var totalRead = 0;
                while (totalRead < exactLength)
                {
                    ct.ThrowIfCancellationRequested();
                    var bytesRead = source.Read(buffer, totalRead, exactLength - totalRead);
                    if (bytesRead <= 0)
                        break;

                    totalRead += bytesRead;
                }

                if (totalRead > 0)
                    destination.Write(buffer, 0, totalRead);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }

        private static void WriteHiddenMemoryStreamSynchronously(
            MemoryStream source,
            Stream destination,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            source.WriteTo(destination);
            source.Position = source.Length;
        }

        private void CopySeekableStreamSynchronously(
            Stream source,
            Stream destination,
            long? remainingBytes,
            CancellationToken ct)
        {
            var copyBufferSize = ResolveSeekableFileCopyBufferSize(remainingBytes);
            if (remainingBytes.HasValue
                && remainingBytes.Value >= LargeSeekableFileCopyToThresholdBytes
                && source is FileStream
                && destination is FileStream)
            {
                MeasureSeekableCopyTo(() =>
                {
                    ct.ThrowIfCancellationRequested();
                    source.CopyTo(destination, copyBufferSize);
                });
                return;
            }

            var rented = ArrayPool<byte>.Shared.Rent(copyBufferSize);
            try
            {
                MeasureSeekableLoopCopy(() =>
                {
                    while (true)
                    {
                        ct.ThrowIfCancellationRequested();
                        var bytesRead = source.Read(rented, 0, copyBufferSize);
                        if (bytesRead <= 0)
                            break;

                        destination.Write(rented, 0, bytesRead);
                    }
                });
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }

        private int ResolveSeekableFileCopyBufferSize(long? remainingBytes)
        {
            if (remainingBytes.HasValue && remainingBytes.Value >= LargeSeekableFileThresholdBytes)
                return LargeSeekableFileCopyBufferSize;

            return _copyBufferSize;
        }

        private static long? TryGetRemainingLength(Stream stream)
        {
            if (!stream.CanSeek)
                return null;

            return stream.Length - stream.Position;
        }

        private void TrackKnownDirectoryHierarchy(string directory)
        {
            string? current = directory;
            while (!string.IsNullOrEmpty(current) && IsKnownSafeInternalPath(current!))
            {
                TrackKnownDirectory(current!);
                if (current!.Equals(_mountPath, _pathComparison))
                    break;

                current = _fileSystem.Path.GetDirectoryName(current);
            }
        }

        private static async Task WaitForDirectoryCreationAsync(Task creationTask, CancellationToken ct)
        {
            if (!ct.CanBeCanceled)
            {
                await creationTask.ConfigureAwait(false);
                return;
            }

            var completedTask = await Task.WhenAny(
                creationTask,
                Task.Delay(Timeout.Infinite, ct)).ConfigureAwait(false);

            if (!ReferenceEquals(completedTask, creationTask))
                ct.ThrowIfCancellationRequested();

            await creationTask.ConfigureAwait(false);
        }
    }
}
