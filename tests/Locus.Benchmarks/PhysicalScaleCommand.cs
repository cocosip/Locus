#nullable enable
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Abstractions;
using FileInfo = System.IO.FileInfo;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging.Abstractions;

namespace Locus.Benchmarks
{
    internal static class PhysicalScaleCommand
    {
        private const string ScenarioName = "physical-scale";
        private const string RootPrefix = "locus-bench-physical-scale-";
        private const string SentinelFileName = "physical-scale.sentinel";
        private const int DefaultFiles = 10_000;
        private const int MaxFiles = 10_000_000;
        private const int MaxShards = 256;
        private const int ParallelFileThreshold = 100_000;
        private const int MinParallelWorkers = 4;
        private const int MaxParallelWorkers = 8;
        private const int HeadroomCheckInterval = 65_536;
        private const int ProgressInterval = 1_000_000;
        private const int FaultFiles = 8;
        private const long FaultTrigger = 3;
        private const long ReplayFileSize = 4;
        private const string FilePrefix = "file-";
        private const string FileSuffix = ".zero";
        private const string GeneratedNameFormat = FilePrefix + "<D8>" + FileSuffix;
        private const ulong EstimatedBytesPerFile = 4_096UL;
        private const ulong Ext4EstimatedBytesPerFile = 1_024UL;
        private const ulong EstimatedBytesPerDirectory = 4_096UL;
        private const ulong WorkspaceReserveBytes = 64UL * 1024UL * 1024UL;
        private const ulong MinimumHeadroomBytes = 256UL * 1024UL * 1024UL;
        private const ulong Ext4MinimumHeadroomBytes = 1024UL * 1024UL * 1024UL;
        private const uint Ext4SuperMagic = 0xEF53U;

        private static readonly StringComparison PathComparison =
            OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;

        public static bool ShouldRun(string[] args)
        {
            if (args.Length == 0)
                return false;

            if (string.Equals(args[0], ScenarioName, StringComparison.OrdinalIgnoreCase))
                return true;

            return args.Length >= 2
                && string.Equals(args[0], "--scenario", StringComparison.OrdinalIgnoreCase)
                && string.Equals(args[1], ScenarioName, StringComparison.OrdinalIgnoreCase);
        }

        public static async Task<int> RunAsync(string[] args)
        {
            if (!TryParseOptions(args, out var options, out var showHelp, out var parseError))
            {
                if (showHelp)
                {
                    PrintUsage();
                    return 0;
                }

                Console.Error.WriteLine($"Error: {parseError}");
                PrintUsage();
                return 1;
            }

            var parsedOptions = options!;
            string? root = null;
            try
            {
                var tempRoot = GetTempRoot();
                Preflight(tempRoot, parsedOptions.Files, parsedOptions.Layout);

                var token = Guid.NewGuid().ToString("N");
                root = Path.Combine(tempRoot, RootPrefix + Guid.NewGuid().ToString("N"));
                if (Directory.Exists(root) || File.Exists(root))
                    throw new InvalidOperationException($"Generated root already exists: {root}");

                Directory.CreateDirectory(root);
                WriteSentinel(root, tempRoot, token);
                var layoutName = LayoutName(parsedOptions.Layout);
                Console.WriteLine($"physical-scale files={parsedOptions.Files} layout={layoutName} root={Path.GetFileName(root)} nameFormat={GeneratedNameFormat}");

                RunScaleBenchmark(root, parsedOptions);
                await RunRepresentativeReplayAsync(root).ConfigureAwait(false);
                RunFaultInjectionChecks(root, tempRoot, token);

                Console.WriteLine("projection-crash-check: invoking existing crash check");
                var crashExitCode = await ProjectionCrashCheckCommand
                    .RunAsync(new[] { "projection-crash-check" })
                    .ConfigureAwait(false);
                if (crashExitCode != 0)
                    throw new InvalidOperationException($"Existing projection crash check failed with exit code {crashExitCode}.");

                CleanupGeneratedRoot(root, tempRoot, token);
                root = null;
                Console.WriteLine($"PASS physical-scale files={parsedOptions.Files} layout={layoutName}");
                return 0;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"FAILED: {ex.GetType().Name}: {ex.Message}");
                if (root != null && Directory.Exists(root))
                    Console.Error.WriteLine($"Diagnostic preserved: {root}");
                return 2;
            }
        }

        private static bool TryParseOptions(string[] args, out Options? options, out bool showHelp, out string? error)
        {
            options = null;
            showHelp = false;
            error = null;

            var index = 0;
            if (args.Length >= 2 && string.Equals(args[0], "--scenario", StringComparison.OrdinalIgnoreCase))
                index = 2;
            else if (args.Length >= 1 && string.Equals(args[0], ScenarioName, StringComparison.OrdinalIgnoreCase))
                index = 1;
            else
            {
                error = "Expected the physical-scale command.";
                return false;
            }

            var parsed = new Options();
            for (var i = index; i < args.Length; i++)
            {
                var arg = args[i];
                if (arg == "--help" || arg == "-h" || arg == "?")
                {
                    showHelp = true;
                    return false;
                }

                if (arg == "--files")
                {
                    if (i + 1 >= args.Length
                        || !int.TryParse(args[++i], NumberStyles.Integer, CultureInfo.InvariantCulture, out var files)
                        || files < 1
                        || files > MaxFiles)
                    {
                        error = $"--files must be an integer between 1 and {MaxFiles}.";
                        return false;
                    }

                    parsed.Files = files;
                    continue;
                }

                if (arg == "--layout")
                {
                    if (i + 1 >= args.Length)
                    {
                        error = "--layout requires flat or sharded.";
                        return false;
                    }

                    var layout = args[++i];
                    if (string.Equals(layout, "flat", StringComparison.OrdinalIgnoreCase))
                        parsed.Layout = Layout.Flat;
                    else if (string.Equals(layout, "sharded", StringComparison.OrdinalIgnoreCase))
                        parsed.Layout = Layout.Sharded;
                    else
                    {
                        error = "--layout must be flat or sharded.";
                        return false;
                    }

                    continue;
                }

                if (arg == "--root")
                {
                    error = "--root is not accepted; physical-scale only creates unique directories under the system temp path.";
                    return false;
                }

                error = $"Unknown argument '{arg}'.";
                return false;
            }

            options = parsed;
            return true;
        }

        private static void PrintUsage()
        {
            Console.WriteLine("Usage:");
            Console.WriteLine("  dotnet run -c Release --project tests/Locus.Benchmarks -- physical-scale --files 10000 --layout flat");
            Console.WriteLine("  --files  1..10000000 (default 10000); --layout flat|sharded (default flat)");
        }

        private static string GetTempRoot()
        {
            var tempRoot = Path.TrimEndingDirectorySeparator(Path.GetFullPath(Path.GetTempPath()));
            if (string.IsNullOrWhiteSpace(tempRoot) || !Directory.Exists(tempRoot))
                throw new InvalidOperationException($"System temp path does not exist: {tempRoot}");
            return tempRoot;
        }

        private static void Preflight(string tempRoot, int files, Layout layout)
        {
            var shardCount = layout == Layout.Sharded ? Math.Min(MaxShards, files) : 1;
            QueryCapacity(
                tempRoot,
                out var freeBytes,
                out var totalBytes,
                out var freeInodes,
                out var totalInodes,
                out var hasInodes,
                out var ext4ZeroByte);
            ComputeBudget(
                totalInodes,
                ext4ZeroByte,
                files,
                layout,
                shardCount,
                out var requiredBytes,
                out var headroomBytes,
                out var requiredInodes,
                out var inodeHeadroom);

            if (freeBytes < requiredBytes || freeBytes - requiredBytes < headroomBytes)
            {
                throw new InvalidOperationException(
                    $"Refused: insufficient disk capacity or headroom for files={files} layout={LayoutName(layout)}. "
                    + $"availableBytes={freeBytes} requiredBytes={requiredBytes} headroomBytes={headroomBytes} tempPath='{tempRoot}'.");
            }

            if (hasInodes && (freeInodes < requiredInodes || freeInodes - requiredInodes < inodeHeadroom))
            {
                throw new InvalidOperationException(
                    $"Refused: insufficient Linux inode capacity or headroom for files={files} layout={LayoutName(layout)}. "
                    + $"availableInodes={freeInodes} requiredInodes={requiredInodes} headroomInodes={inodeHeadroom} totalInodes={totalInodes} tempPath='{tempRoot}'.");
            }

            var inodeSummary = hasInodes
                ? $"freeInodes={freeInodes} requiredInodes={requiredInodes}"
                : "freeInodes=n/a requiredInodes=n/a";
            Console.WriteLine(
                $"preflight: freeBytes={freeBytes} totalBytes={totalBytes} requiredBytes={requiredBytes} headroomBytes={headroomBytes} {inodeSummary} ext4ZeroByte={ext4ZeroByte}");
        }

        private static void QueryCapacity(
            string path,
            out ulong freeBytes,
            out ulong totalBytes,
            out ulong freeInodes,
            out ulong totalInodes,
            out bool hasInodes,
            out bool ext4ZeroByte)
        {
            if (OperatingSystem.IsLinux())
            {
                if (!TryQueryLinuxStatVfs(path, out freeBytes, out totalBytes, out freeInodes, out totalInodes))
                    throw new InvalidOperationException($"Refused: unable to query Linux filesystem capacity and inodes for '{path}'.");
                hasInodes = totalInodes > 0;
                var validInodes = totalInodes > 0 && freeInodes > 0 && freeInodes <= totalInodes;
                ext4ZeroByte = validInodes && IsVerifiedLinuxExt4(path);
                return;
            }

            var driveRoot = Path.GetPathRoot(path);
            if (string.IsNullOrWhiteSpace(driveRoot))
                throw new InvalidOperationException($"Refused: unable to resolve filesystem root for '{path}'.");
            var drive = new DriveInfo(driveRoot);
            if (!drive.IsReady)
                throw new InvalidOperationException($"Refused: filesystem is not ready for '{path}'.");
            var available = drive.AvailableFreeSpace;
            var total = drive.TotalSize;
            if (available < 0 || total < 0)
                throw new InvalidOperationException($"Refused: invalid filesystem capacity reported for '{path}'.");
            freeBytes = (ulong)available;
            totalBytes = (ulong)total;
            freeInodes = 0;
            totalInodes = 0;
            hasInodes = false;
            ext4ZeroByte = false;
        }

        private static void ComputeBudget(
            ulong totalInodes,
            bool ext4ZeroByte,
            int files,
            Layout layout,
            int shardCount,
            out ulong requiredBytes,
            out ulong headroomBytes,
            out ulong requiredInodes,
            out ulong inodeHeadroom)
        {
            var directoryCount = layout == Layout.Sharded ? shardCount + 1 : 1;
            requiredInodes = (ulong)files + (ulong)directoryCount + 1_024UL;
            var bytesPerFile = ext4ZeroByte ? Ext4EstimatedBytesPerFile : EstimatedBytesPerFile;
            requiredBytes = (ulong)files * bytesPerFile
                + (ulong)directoryCount * EstimatedBytesPerDirectory
                + WorkspaceReserveBytes;
            if (ext4ZeroByte)
            {
                headroomBytes = Ext4MinimumHeadroomBytes;
                inodeHeadroom = requiredInodes;
                return;
            }

            headroomBytes = Math.Max(requiredBytes, MinimumHeadroomBytes);
            inodeHeadroom = Math.Max(requiredInodes, Math.Max(1_024UL, totalInodes / 10UL));
        }

        private static void RecheckCreationHeadroom(
            string dataRoot,
            int remainingFiles,
            Layout layout,
            int shardCount,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            QueryCapacity(
                dataRoot,
                out var freeBytes,
                out _,
                out var freeInodes,
                out var totalInodes,
                out var hasInodes,
                out var ext4ZeroByte);
            ComputeBudget(
                totalInodes,
                ext4ZeroByte,
                remainingFiles,
                layout,
                shardCount,
                out var requiredBytes,
                out var headroomBytes,
                out var requiredInodes,
                out var inodeHeadroom);

            if (freeBytes < requiredBytes || freeBytes - requiredBytes < headroomBytes)
            {
                throw new InvalidOperationException(
                    $"Refused: disk capacity or headroom declined during creation. remainingFiles={remainingFiles} "
                    + $"availableBytes={freeBytes} requiredBytes={requiredBytes} headroomBytes={headroomBytes} dataRoot='{dataRoot}'.");
            }

            if (hasInodes && (freeInodes < requiredInodes || freeInodes - requiredInodes < inodeHeadroom))
            {
                throw new InvalidOperationException(
                    $"Refused: Linux inode capacity or headroom declined during creation. remainingFiles={remainingFiles} "
                    + $"availableInodes={freeInodes} requiredInodes={requiredInodes} headroomInodes={inodeHeadroom} totalInodes={totalInodes} dataRoot='{dataRoot}'.");
            }
        }

        private static bool IsVerifiedLinuxExt4(string path)
        {
            var fullPath = Path.TrimEndingDirectorySeparator(Path.GetFullPath(path));
            try
            {
                var foundMount = false;
                string? bestMountPoint = null;
                string? bestType = null;
                foreach (var line in File.ReadLines("/proc/self/mountinfo"))
                {
                    var fields = line.Split(' ');
                    if (fields.Length < 7)
                        continue;
                    var separator = -1;
                    for (var i = 6; i < fields.Length; i++)
                    {
                        if (fields[i] == "-")
                        {
                            separator = i;
                            break;
                        }
                    }

                    if (separator < 0 || separator + 1 >= fields.Length)
                        continue;
                    var mountPoint = UnescapeMountInfoField(fields[4]);
                    if (!IsWithinMountPoint(fullPath, mountPoint))
                        continue;
                    foundMount = true;
                    if (bestMountPoint == null || mountPoint.Length > bestMountPoint.Length)
                    {
                        bestMountPoint = mountPoint;
                        bestType = fields[separator + 1];
                    }
                }

                if (foundMount)
                {
                    if (!string.Equals(bestType, "ext4", StringComparison.Ordinal))
                        return false;
                    return !TryQueryLinuxStatFs(path, out var magic) || magic == Ext4SuperMagic;
                }
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }

            return TryQueryLinuxStatFs(path, out var fallbackMagic) && fallbackMagic == Ext4SuperMagic;
        }

        private static string UnescapeMountInfoField(string value)
        {
            if (value.IndexOf('\\') < 0)
                return value;
            var builder = new StringBuilder(value.Length);
            for (var i = 0; i < value.Length; i++)
            {
                if (value[i] == '\\'
                    && i + 3 < value.Length
                    && value[i + 1] >= '0' && value[i + 1] <= '7'
                    && value[i + 2] >= '0' && value[i + 2] <= '7'
                    && value[i + 3] >= '0' && value[i + 3] <= '7')
                {
                    var code = ((value[i + 1] - '0') << 6)
                        | ((value[i + 2] - '0') << 3)
                        | (value[i + 3] - '0');
                    builder.Append((char)code);
                    i += 3;
                }
                else
                {
                    builder.Append(value[i]);
                }
            }

            return builder.ToString();
        }

        private static bool IsWithinMountPoint(string path, string mountPoint)
        {
            if (string.Equals(path, mountPoint, StringComparison.Ordinal))
                return true;
            if (mountPoint == "/")
                return path.StartsWith("/", StringComparison.Ordinal);
            return path.Length > mountPoint.Length
                && path.StartsWith(mountPoint, StringComparison.Ordinal)
                && path[mountPoint.Length] == '/';
        }

        private static bool TryQueryLinuxStatFs(string path, out uint magic)
        {
            magic = 0;
            StatFsBuffer buffer = default;
            var ok = false;
            try
            {
                ok = StatFsLibc(path, out buffer) == 0;
            }
            catch (DllNotFoundException)
            {
            }
            catch (EntryPointNotFoundException)
            {
            }

            if (!ok)
            {
                try
                {
                    ok = StatFsGlibc(path, out buffer) == 0;
                }
                catch (DllNotFoundException)
                {
                }
                catch (EntryPointNotFoundException)
                {
                }
            }

            if (!ok)
            {
                try
                {
                    ok = StatFsLibcSo(path, out buffer) == 0;
                }
                catch (DllNotFoundException)
                {
                }
                catch (EntryPointNotFoundException)
                {
                }
            }

            if (!ok)
                return false;
            magic = buffer.FType;
            return true;
        }

        private static bool TryQueryLinuxStatVfs(
            string path,
            out ulong freeBytes,
            out ulong totalBytes,
            out ulong freeInodes,
            out ulong totalInodes)
        {
            freeBytes = 0;
            totalBytes = 0;
            freeInodes = 0;
            totalInodes = 0;
            StatVfsBuffer buffer = default;
            var ok = false;
            try
            {
                ok = StatVfsLibc(path, out buffer) == 0;
            }
            catch (DllNotFoundException)
            {
            }
            catch (EntryPointNotFoundException)
            {
            }

            if (!ok)
            {
                try
                {
                    ok = StatVfsGlibc(path, out buffer) == 0;
                }
                catch (DllNotFoundException)
                {
                }
                catch (EntryPointNotFoundException)
                {
                }
            }

            if (!ok)
            {
                try
                {
                    ok = StatVfsLibcSo(path, out buffer) == 0;
                }
                catch (DllNotFoundException)
                {
                }
                catch (EntryPointNotFoundException)
                {
                }
            }

            if (!ok)
                return false;

            var frsize = (ulong)buffer.Frsize;
            if (frsize == 0)
                frsize = (ulong)buffer.Bsize;
            if (frsize == 0)
                return false;

            freeBytes = SafeMultiply((ulong)buffer.Bavail, frsize);
            totalBytes = SafeMultiply((ulong)buffer.Blocks, frsize);
            totalInodes = (ulong)buffer.Files;
            freeInodes = (ulong)buffer.Favail;
            if (freeInodes == 0 && (ulong)buffer.Ffree > 0)
                freeInodes = (ulong)buffer.Ffree;
            return true;
        }

        private static ulong SafeMultiply(ulong left, ulong right)
        {
            if (left == 0 || right == 0)
                return 0;
            if (left > ulong.MaxValue / right)
                return ulong.MaxValue;
            return left * right;
        }

        private static void RunScaleBenchmark(string root, Options options)
        {
            var files = options.Files;
            var layout = options.Layout;
            var shardCount = layout == Layout.Sharded ? Math.Min(MaxShards, files) : 1;
            var dataRoot = Path.Combine(root, "data");
            Directory.CreateDirectory(dataRoot);
            if (IsLink(dataRoot))
                throw new InvalidOperationException($"Generated data directory is a link or reparse point: {dataRoot}");

            var allowParallel = files >= ParallelFileThreshold;
            var createWatch = Stopwatch.StartNew();
            var created = CreateZeroByteFiles(dataRoot, files, layout, CancellationToken.None, null, allowParallel);
            createWatch.Stop();
            if (created != files)
                throw new InvalidDataException($"Expected to create {files} physical files, created {created}.");

            var verifyWatch = Stopwatch.StartNew();
            var verified = VerifyStreamingFiles(dataRoot, files, layout, shardCount, CancellationToken.None);
            verifyWatch.Stop();

            var deleteWatch = Stopwatch.StartNew();
            var deleted = DeleteStreamingFiles(
                dataRoot,
                layout == Layout.Sharded,
                CancellationToken.None,
                null,
                null,
                null,
                allowParallel);
            deleteWatch.Stop();
            if (deleted != files)
                throw new InvalidDataException($"Expected to delete {files} physical files, deleted {deleted}.");

            var remaining = CountStreamingFiles(dataRoot, layout == Layout.Sharded, CancellationToken.None);
            if (remaining != 0)
                throw new InvalidDataException($"Expected zero remaining physical files under '{dataRoot}', found {remaining}.");

            var bitsetBytes = (files + 7) / 8;
            Console.WriteLine($"create: files={created} ms={createWatch.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture)}");
            Console.WriteLine($"verify: files={verified} unique={verified} bitsetBytes={bitsetBytes.ToString(CultureInfo.InvariantCulture)} ms={verifyWatch.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture)}");
            Console.WriteLine($"delete: files={deleted} remaining={remaining} ms={deleteWatch.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture)}");
        }

        private static int CreateZeroByteFiles(
            string dataRoot,
            int fileCount,
            Layout layout,
            CancellationToken ct,
            FaultInjector? fault,
            bool allowParallel = false)
        {
            var shardCount = layout == Layout.Sharded ? Math.Min(MaxShards, fileCount) : 1;
            string[]? shardPaths = null;
            if (layout == Layout.Sharded)
            {
                Directory.CreateDirectory(dataRoot);
                if (IsLink(dataRoot))
                    throw new InvalidOperationException($"Generated data directory is a link or reparse point: {dataRoot}");
                shardPaths = new string[shardCount];
                for (var shard = 0; shard < shardCount; shard++)
                {
                    var shardPath = Path.Combine(dataRoot, FormatShard(shard));
                    Directory.CreateDirectory(shardPath);
                    if (IsLink(shardPath))
                        throw new InvalidOperationException($"Generated shard directory is a link or reparse point: {shardPath}");
                    shardPaths[shard] = shardPath;
                }
            }
            else
            {
                Directory.CreateDirectory(dataRoot);
                if (IsLink(dataRoot))
                    throw new InvalidOperationException($"Generated data directory is a link or reparse point: {dataRoot}");
            }

            if (allowParallel && fault == null && fileCount >= ParallelFileThreshold)
                return CreateZeroByteFilesParallel(dataRoot, fileCount, layout, shardPaths, shardCount, ct);

            var created = 0;
            for (var index = 0; index < fileCount; index++)
            {
                if (fault != null)
                    fault.Check(ct);
                else
                    ct.ThrowIfCancellationRequested();

                var fileName = FilePrefix + index.ToString("D8", CultureInfo.InvariantCulture) + FileSuffix;
                var directory = shardPaths == null ? dataRoot : shardPaths[index % shardCount];
                var path = Path.Combine(directory, fileName);
                using (var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 1, FileOptions.None))
                {
                }

                created++;
                ReportProgress("create", created);
            }

            return created;
        }

        private static int CreateZeroByteFilesParallel(
            string dataRoot,
            int fileCount,
            Layout layout,
            string[]? shardPaths,
            int shardCount,
            CancellationToken ct)
        {
            var created = 0;
            var options = new ParallelOptions
            {
                CancellationToken = ct,
                MaxDegreeOfParallelism = GetParallelWorkerCount(),
            };
            try
            {
                Parallel.For(
                    0,
                    fileCount,
                    options,
                    index =>
                    {
                        ct.ThrowIfCancellationRequested();
                        var fileName = FilePrefix + index.ToString("D8", CultureInfo.InvariantCulture) + FileSuffix;
                        var directory = shardPaths == null ? dataRoot : shardPaths[index % shardCount];
                        var path = Path.Combine(directory, fileName);
                        using (var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 1, FileOptions.None))
                        {
                        }

                        var completed = Interlocked.Increment(ref created);
                        ReportProgress("create", completed);
                        if (completed % HeadroomCheckInterval == 0)
                            RecheckCreationHeadroom(dataRoot, fileCount - completed, layout, shardCount, ct);
                    });
            }
            catch (AggregateException ex) when (ex.InnerExceptions.Count == 1)
            {
                ExceptionDispatchInfo.Capture(ex.InnerExceptions[0]).Throw();
            }

            return created;
        }

        private static int GetParallelWorkerCount()
        {
            return Math.Clamp(Environment.ProcessorCount, MinParallelWorkers, MaxParallelWorkers);
        }

        private static void ReportProgress(string phase, int completed)
        {
            if (completed >= ProgressInterval && completed % ProgressInterval == 0)
                Console.WriteLine($"{phase}-progress: files={completed}");
        }

        private static int VerifyStreamingFiles(
            string dataRoot,
            int fileCount,
            Layout layout,
            int shardCount,
            CancellationToken ct)
        {
            var seen = new byte[(fileCount + 7) / 8];
            var count = 0;
            foreach (var path in EnumerateProductionFiles(dataRoot, layout == Layout.Sharded))
            {
                ct.ThrowIfCancellationRequested();
                var index = ParseFileIndex(path, dataRoot, layout, shardCount, fileCount);
                var byteIndex = index >> 3;
                var mask = (byte)(1 << (index & 7));
                if ((seen[byteIndex] & mask) != 0)
                    throw new InvalidDataException($"Duplicate physical file key '{path}'.");
                seen[byteIndex] |= mask;
                count++;
                if (count > fileCount)
                    throw new InvalidDataException($"Unexpected extra physical files under '{dataRoot}'.");
            }

            if (count != fileCount)
                throw new InvalidDataException($"Expected {fileCount} physical files under '{dataRoot}', enumerated {count}.");
            return count;
        }

        private static int ParseFileIndex(
            string path,
            string dataRoot,
            Layout layout,
            int shardCount,
            int fileCount)
        {
            var fileName = Path.GetFileName(path);
            if (fileName.Length != FilePrefix.Length + 8 + FileSuffix.Length
                || !fileName.StartsWith(FilePrefix, StringComparison.Ordinal)
                || !fileName.EndsWith(FileSuffix, StringComparison.Ordinal))
            {
                throw new InvalidDataException($"Unexpected physical file name '{path}'.");
            }

            var index = 0;
            for (var i = FilePrefix.Length; i < FilePrefix.Length + 8; i++)
            {
                var digit = fileName[i];
                if (digit < '0' || digit > '9')
                    throw new InvalidDataException($"Unexpected physical file name '{path}'.");
                index = checked(index * 10 + (digit - '0'));
            }

            if (index < 0 || index >= fileCount)
                throw new InvalidDataException($"Physical file index out of range at '{path}'.");

            var root = Path.TrimEndingDirectorySeparator(dataRoot);
            var parent = Path.TrimEndingDirectorySeparator(Path.GetDirectoryName(path) ?? string.Empty);
            if (layout == Layout.Flat)
            {
                if (!string.Equals(parent, root, PathComparison))
                    throw new InvalidDataException($"Physical file is not directly under the flat data root: '{path}'.");
            }
            else
            {
                var expectedParent = Path.Combine(root, FormatShard(index % shardCount));
                if (!string.Equals(parent, expectedParent, PathComparison))
                    throw new InvalidDataException($"Physical file is in the wrong shard directory: '{path}'.");
            }

            return index;
        }

        private static int DeleteStreamingFiles(
            string dataRoot,
            bool recursive,
            CancellationToken ct,
            FaultInjector? fault,
            Func<string, bool>? filter,
            Action<string>? onDeleted,
            bool allowParallel = false)
        {
            if (allowParallel && fault == null && filter == null && onDeleted == null)
                return DeleteStreamingFilesParallel(dataRoot, recursive, ct);

            var deleted = 0;
            foreach (var path in EnumerateProductionFiles(dataRoot, recursive))
            {
                if (filter != null && !filter(path))
                    continue;
                if (fault != null)
                    fault.Check(ct);
                else
                    ct.ThrowIfCancellationRequested();

                File.Delete(path);
                deleted++;
                ReportProgress("delete", deleted);
                onDeleted?.Invoke(path);
            }

            return deleted;
        }

        private static int DeleteStreamingFilesParallel(string dataRoot, bool recursive, CancellationToken ct)
        {
            if (IsLink(dataRoot))
                throw new InvalidOperationException($"Generated data directory is a link or reparse point: {dataRoot}");

            var deleted = 0;
            var options = new ParallelOptions
            {
                CancellationToken = ct,
                MaxDegreeOfParallelism = GetParallelWorkerCount(),
            };
            var partitioner = Partitioner.Create(
                EnumerateProductionFiles(dataRoot, recursive),
                EnumerablePartitionerOptions.NoBuffering);
            try
            {
                Parallel.ForEach(
                    partitioner,
                    options,
                    path =>
                    {
                        ct.ThrowIfCancellationRequested();
                        File.Delete(path);
                        var completed = Interlocked.Increment(ref deleted);
                        ReportProgress("delete", completed);
                    });
            }
            catch (AggregateException ex) when (ex.InnerExceptions.Count == 1)
            {
                ExceptionDispatchInfo.Capture(ex.InnerExceptions[0]).Throw();
            }

            return deleted;
        }

        private static int CountStreamingFiles(string root, bool recursive, CancellationToken ct)
        {
            var count = 0;
            foreach (var _ in EnumerateProductionFiles(root, recursive))
            {
                ct.ThrowIfCancellationRequested();
                count++;
            }

            return count;
        }

        private static IEnumerable<string> EnumerateProductionFiles(string root, bool recursive)
        {
            var fileSystem = new System.IO.Abstractions.FileSystem();
            var discovery = new FileDiscovery(fileSystem, NullLogger.Instance);
            return discovery.GetFiles("physical-scale", root, new[] { "*" }, recursive);
        }

        private static async Task RunRepresentativeReplayAsync(string root)
        {
            const string tenantId = "physical-scale-tenant";
            const string directoryPath = "/incoming";
            var replayRoot = Path.Combine(root, "replay");
            var volumeDirectory = Path.Combine(replayRoot, "volume", tenantId, "incoming");
            Directory.CreateDirectory(volumeDirectory);

            var keys = new[] { "keep-001", "keep-002", "del-001", "del-002" };
            var deleteKeys = new[] { "del-001", "del-002" };
            var deleteKeySet = new HashSet<string>(deleteKeys, StringComparer.Ordinal);
            var physicalPaths = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var key in keys)
            {
                var physicalPath = Path.Combine(volumeDirectory, key + ".dcm");
                File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3, 4 });
                physicalPaths[key] = physicalPath;
            }

            var initialStatuses = new Dictionary<string, FileProcessingStatus>(StringComparer.Ordinal);
            foreach (var key in keys)
            {
                initialStatuses[key] = deleteKeySet.Contains(key)
                    ? FileProcessingStatus.DeleteRequested
                    : FileProcessingStatus.Completed;
            }

            using (var context = new ReplayContext(replayRoot))
            {
                var eventTime = DateTime.UtcNow.AddMinutes(-5);
                foreach (var key in keys)
                {
                    eventTime = eventTime.AddMilliseconds(10);
                    await context.Journal.AppendAsync(
                        CreateReplayEvent(tenantId, directoryPath, key, physicalPaths[key], QueueEventType.Accepted, FileProcessingStatus.Pending, eventTime),
                        CancellationToken.None).ConfigureAwait(false);
                }

                foreach (var key in keys)
                {
                    eventTime = eventTime.AddMilliseconds(10);
                    await context.Journal.AppendAsync(
                        CreateReplayEvent(tenantId, directoryPath, key, physicalPaths[key], QueueEventType.ProcessingCompleted, FileProcessingStatus.Completed, eventTime),
                        CancellationToken.None).ConfigureAwait(false);
                }

                foreach (var key in deleteKeys)
                {
                    eventTime = eventTime.AddMilliseconds(10);
                    await context.Journal.AppendAsync(
                        CreateReplayEvent(tenantId, directoryPath, key, physicalPaths[key], QueueEventType.DeleteRequested, FileProcessingStatus.DeleteRequested, eventTime),
                        CancellationToken.None).ConfigureAwait(false);
                }

                var tail = await context.Journal.GetTailOffsetAsync(tenantId, CancellationToken.None).ConfigureAwait(false);
                var state = await context.Service.ReplayTenantAsync(tenantId, CancellationToken.None).ConfigureAwait(false);
                await ValidateReplayStateAsync(
                    context,
                    tenantId,
                    directoryPath,
                    tail,
                    state,
                    4,
                    initialStatuses,
                    Array.Empty<string>()).ConfigureAwait(false);
            }

            var removedKeys = new List<string>();
            using (var cts = new CancellationTokenSource())
            {
                var injector = new FaultInjector(FaultKind.Cancellation, 2, cts);
                var interrupted = false;
                try
                {
                    DeleteStreamingFiles(
                        volumeDirectory,
                        false,
                        cts.Token,
                        injector,
                        path => deleteKeySet.Contains(Path.GetFileNameWithoutExtension(path)),
                        path => removedKeys.Add(Path.GetFileNameWithoutExtension(path)));
                }
                catch (OperationCanceledException) when (cts.IsCancellationRequested)
                {
                    interrupted = true;
                }

                if (!interrupted)
                    throw new InvalidOperationException("Expected representative scan/delete to be interrupted.");
            }

            if (removedKeys.Count != 1)
                throw new InvalidOperationException($"Expected one partially deleted representative file, got {removedKeys.Count}.");
            var interruptedKey = removedKeys[0];
            if (!deleteKeySet.Contains(interruptedKey) || File.Exists(physicalPaths[interruptedKey]))
                throw new InvalidOperationException($"Representative partial deletion state is invalid for '{interruptedKey}'.");

            using (var interrupted = new ReplayContext(replayRoot))
            {
                await interrupted.Journal.AppendAsync(
                    CreateReplayEvent(tenantId, directoryPath, interruptedKey, physicalPaths[interruptedKey], QueueEventType.DeleteSucceeded, FileProcessingStatus.DeleteSucceeded, DateTime.UtcNow),
                    CancellationToken.None).ConfigureAwait(false);
            }

            using (var restarted = new ReplayContext(replayRoot))
            {
                var tail = await restarted.Journal.GetTailOffsetAsync(tenantId, CancellationToken.None).ConfigureAwait(false);
                var state = await restarted.Service.ReplayTenantAsync(tenantId, CancellationToken.None).ConfigureAwait(false);
                var partialStatuses = new Dictionary<string, FileProcessingStatus>(StringComparer.Ordinal)
                {
                    ["keep-001"] = FileProcessingStatus.Completed,
                    ["keep-002"] = FileProcessingStatus.Completed,
                    [deleteKeys[0] == interruptedKey ? deleteKeys[1] : deleteKeys[0]] = FileProcessingStatus.DeleteRequested,
                };
                await ValidateReplayStateAsync(
                    restarted,
                    tenantId,
                    directoryPath,
                    tail,
                    state,
                    3,
                    partialStatuses,
                    removedKeys).ConfigureAwait(false);

                var idempotentState = await restarted.Service.ReplayTenantAsync(tenantId, CancellationToken.None).ConfigureAwait(false);
                await ValidateReplayStateAsync(
                    restarted,
                    tenantId,
                    directoryPath,
                    tail,
                    idempotentState,
                    3,
                    partialStatuses,
                    removedKeys).ConfigureAwait(false);

                var remainingDeleteKey = deleteKeys[0] == interruptedKey ? deleteKeys[1] : deleteKeys[0];
                var remainingPhysicalPath = physicalPaths[remainingDeleteKey];
                if (!File.Exists(remainingPhysicalPath))
                    throw new InvalidOperationException($"Expected remaining representative file '{remainingDeleteKey}'.");
                File.Delete(remainingPhysicalPath);
                await restarted.Journal.AppendAsync(
                    CreateReplayEvent(tenantId, directoryPath, remainingDeleteKey, remainingPhysicalPath, QueueEventType.DeleteSucceeded, FileProcessingStatus.DeleteSucceeded, DateTime.UtcNow),
                    CancellationToken.None).ConfigureAwait(false);
                var finalTail = await restarted.Journal.GetTailOffsetAsync(tenantId, CancellationToken.None).ConfigureAwait(false);
                var finalState = await restarted.Service.ReplayTenantAsync(tenantId, CancellationToken.None).ConfigureAwait(false);
                var finalStatuses = new Dictionary<string, FileProcessingStatus>(StringComparer.Ordinal)
                {
                    ["keep-001"] = FileProcessingStatus.Completed,
                    ["keep-002"] = FileProcessingStatus.Completed,
                };
                await ValidateReplayStateAsync(
                    restarted,
                    tenantId,
                    directoryPath,
                    finalTail,
                    finalState,
                    2,
                    finalStatuses,
                    deleteKeys).ConfigureAwait(false);

                foreach (var keepKey in new[] { "keep-001", "keep-002" })
                {
                    if (!File.Exists(physicalPaths[keepKey]))
                        throw new InvalidOperationException($"Expected kept physical file '{keepKey}' after restart.");
                }
            }

            Console.WriteLine("replay: real-nonempty-journal=true interruptedDelete=1 restarts=2 metadata/quota=PASS");
        }

        private static QueueEventRecord CreateReplayEvent(
            string tenantId,
            string directoryPath,
            string fileKey,
            string physicalPath,
            QueueEventType eventType,
            FileProcessingStatus status,
            DateTime occurredAtUtc)
        {
            return new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = eventType,
                OccurredAtUtc = occurredAtUtc,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = directoryPath,
                FileSize = ReplayFileSize,
                Status = status,
                RetryCount = 0,
                OriginalFileName = fileKey + ".dcm",
                FileExtension = ".dcm",
            };
        }

        private static async Task ValidateReplayStateAsync(
            ReplayContext context,
            string tenantId,
            string directoryPath,
            long expectedTailOffset,
            QueueProjectionTenantState state,
            int expectedCount,
            Dictionary<string, FileProcessingStatus> expectedStatuses,
            IReadOnlyCollection<string> deletedKeys)
        {
            if (expectedTailOffset <= 0)
                throw new InvalidOperationException("Expected a nonempty representative journal.");
            if (state.CursorOffset != expectedTailOffset)
                throw new InvalidOperationException($"Expected projection cursor {expectedTailOffset}, got {state.CursorOffset}.");
            if (state.LagBytes != 0)
                throw new InvalidOperationException($"Expected zero projection lag, got {state.LagBytes}.");
            if (context.Repository.ReadProjectionCompletion(tenantId) != null)
                throw new InvalidOperationException("Projection completion marker remained after replay/restart.");

            var tenantCount = await context.TenantQuotaManager
                .GetFileCountAsync(tenantId, CancellationToken.None)
                .ConfigureAwait(false);
            var directoryCount = await context.DirectoryQuotaManager
                .GetFileCountAsync(tenantId, directoryPath, CancellationToken.None)
                .ConfigureAwait(false);
            if (tenantCount != expectedCount || directoryCount != expectedCount)
            {
                throw new InvalidOperationException(
                    $"Expected tenant/directory quota counts {expectedCount}/{expectedCount}, got {tenantCount}/{directoryCount}.");
            }

            foreach (var deletedKey in deletedKeys)
            {
                var metadata = await context.Repository
                    .GetAsync(tenantId, deletedKey, CancellationToken.None)
                    .ConfigureAwait(false);
                if (metadata != null)
                    throw new InvalidOperationException($"Deleted representative key '{deletedKey}' remained in metadata.");
            }

            foreach (var expected in expectedStatuses)
            {
                var metadata = await context.Repository
                    .GetAsync(tenantId, expected.Key, CancellationToken.None)
                    .ConfigureAwait(false);
                if (metadata == null)
                    throw new InvalidOperationException($"Expected metadata for representative key '{expected.Key}'.");
                if (metadata.Status != expected.Value)
                {
                    throw new InvalidOperationException(
                        $"Expected status {expected.Value} for representative key '{expected.Key}', got {metadata.Status}.");
                }
            }
        }

        private static void RunFaultInjectionChecks(string root, string tempRoot, string token)
        {
            var canaryPath = Path.Combine(root, "existing", "canary.bin");
            var canaryContent = new byte[] { 0x4C, 0x4F, 0x43, 0x55, 0x53 };
            Directory.CreateDirectory(Path.GetDirectoryName(canaryPath)!);
            File.WriteAllBytes(canaryPath, canaryContent);

            var kinds = new[] { FaultKind.PermissionDenied, FaultKind.DiskFull, FaultKind.Cancellation };
            foreach (var kind in kinds)
            {
                foreach (var phase in new[] { "create", "delete" })
                {
                    ValidateGeneratedRoot(root, tempRoot, token);
                    var scenarioRoot = Path.Combine(root, "faults", FaultKindName(kind) + "-" + phase);
                    var dataRoot = Path.Combine(scenarioRoot, "data");
                    Directory.CreateDirectory(dataRoot);
                    var cts = kind == FaultKind.Cancellation ? new CancellationTokenSource() : null;
                    try
                    {
                        if (phase == "create")
                        {
                            var injector = new FaultInjector(kind, FaultTrigger, cts);
                            var caught = false;
                            try
                            {
                                CreateZeroByteFiles(dataRoot, FaultFiles, Layout.Flat, cts?.Token ?? CancellationToken.None, injector);
                            }
                            catch (Exception ex) when (IsExpectedFault(kind, ex))
                            {
                                caught = true;
                            }

                            if (!caught)
                                throw new InvalidOperationException($"Fault injection {FaultKindName(kind)} during create did not raise the expected failure.");

                            var created = CountStreamingFiles(dataRoot, false, CancellationToken.None);
                            var expectedCreated = (int)(FaultTrigger - 1);
                            if (created != expectedCreated)
                                throw new InvalidOperationException($"Fault {FaultKindName(kind)} create expected {expectedCreated} partial files, found {created}.");
                            VerifyCanary(canaryPath, canaryContent);
                            Console.WriteLine($"PASS fault={FaultKindName(kind)} phase=create partialFiles={created} canary=intact");
                        }
                        else
                        {
                            var created = CreateZeroByteFiles(dataRoot, FaultFiles, Layout.Flat, CancellationToken.None, null);
                            if (created != FaultFiles)
                                throw new InvalidOperationException($"Fault {FaultKindName(kind)} delete setup failed to create files.");

                            var injector = new FaultInjector(kind, FaultTrigger, cts);
                            var deleted = 0;
                            var caught = false;
                            try
                            {
                                DeleteStreamingFiles(
                                    dataRoot,
                                    false,
                                    cts?.Token ?? CancellationToken.None,
                                    injector,
                                    null,
                                    _ => deleted++);
                            }
                            catch (Exception ex) when (IsExpectedFault(kind, ex))
                            {
                                caught = true;
                            }

                            if (!caught)
                                throw new InvalidOperationException($"Fault injection {FaultKindName(kind)} during delete did not raise the expected failure.");

                            var expectedDeleted = (int)(FaultTrigger - 1);
                            if (deleted != expectedDeleted)
                                throw new InvalidOperationException($"Fault {FaultKindName(kind)} delete expected {expectedDeleted} deletions, observed {deleted}.");
                            var remaining = CountStreamingFiles(dataRoot, false, CancellationToken.None);
                            if (remaining != FaultFiles - deleted)
                                throw new InvalidOperationException($"Fault {FaultKindName(kind)} delete expected {FaultFiles - deleted} remaining files, found {remaining}.");
                            VerifyCanary(canaryPath, canaryContent);
                            Console.WriteLine($"PASS fault={FaultKindName(kind)} phase=delete deleted={deleted} remaining={remaining} canary=intact");
                        }
                    }
                    finally
                    {
                        cts?.Dispose();
                    }
                }
            }

            VerifyCanary(canaryPath, canaryContent);
        }

        private static bool IsExpectedFault(FaultKind kind, Exception ex)
        {
            switch (kind)
            {
                case FaultKind.PermissionDenied:
                    return ex is UnauthorizedAccessException;
                case FaultKind.DiskFull:
                    return ex is IOException && ex.Message.Contains("Injected disk full", StringComparison.Ordinal);
                case FaultKind.Cancellation:
                    return ex is OperationCanceledException;
                default:
                    return false;
            }
        }

        private static void VerifyCanary(string canaryPath, byte[] expected)
        {
            if (!File.Exists(canaryPath))
                throw new InvalidOperationException($"Existing canary data was removed: {canaryPath}");
            var actual = File.ReadAllBytes(canaryPath);
            if (actual.Length != expected.Length)
                throw new InvalidOperationException($"Existing canary data was modified: {canaryPath}");
            for (var i = 0; i < expected.Length; i++)
            {
                if (actual[i] != expected[i])
                    throw new InvalidOperationException($"Existing canary data was modified: {canaryPath}");
            }
        }

        private static void WriteSentinel(string root, string tempRoot, string token)
        {
            EnsureGeneratedRootShape(root, tempRoot);
            var sentinelPath = Path.Combine(root, SentinelFileName);
            using (var stream = new FileStream(sentinelPath, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                var bytes = Encoding.UTF8.GetBytes(token);
                stream.Write(bytes, 0, bytes.Length);
                stream.Flush();
            }

            ValidateGeneratedRoot(root, tempRoot, token);
        }

        private static string EnsureGeneratedRootShape(string root, string tempRoot)
        {
            var full = Path.TrimEndingDirectorySeparator(Path.GetFullPath(root));
            if (!string.Equals(Path.GetDirectoryName(full), tempRoot, PathComparison))
                throw new InvalidOperationException("Generated root is not a direct child of the system temp path.");
            if (!Path.GetFileName(full).StartsWith(RootPrefix, StringComparison.Ordinal))
                throw new InvalidOperationException("Generated root does not use the expected prefix.");
            if (!Directory.Exists(full))
                throw new InvalidOperationException($"Generated root does not exist: {full}");
            if (IsLink(full))
                throw new InvalidOperationException($"Generated root is a link or reparse point: {full}");
            return full;
        }

        private static string ValidateGeneratedRoot(string root, string tempRoot, string token)
        {
            var full = EnsureGeneratedRootShape(root, tempRoot);
            var sentinelPath = Path.Combine(full, SentinelFileName);
            if (!File.Exists(sentinelPath))
                throw new InvalidOperationException($"Generated root sentinel is missing: {sentinelPath}");
            if (IsLink(sentinelPath))
                throw new InvalidOperationException($"Generated root sentinel is a link or reparse point: {sentinelPath}");
            if (!string.Equals(File.ReadAllText(sentinelPath, Encoding.UTF8), token, StringComparison.Ordinal))
                throw new InvalidOperationException($"Generated root sentinel token does not match: {sentinelPath}");
            return full;
        }

        private static void CleanupGeneratedRoot(string root, string tempRoot, string token)
        {
            var full = ValidateGeneratedRoot(root, tempRoot, token);
            EnsureNoLinksRecursive(full);
            ValidateGeneratedRoot(full, tempRoot, token);
            Directory.Delete(full, recursive: true);
            if (Directory.Exists(full))
                throw new InvalidOperationException($"Failed to remove generated root: {full}");
        }

        private static void EnsureNoLinksRecursive(string root)
        {
            var pending = new Stack<string>();
            pending.Push(root);
            while (pending.Count > 0)
            {
                var directory = pending.Pop();
                if (IsLink(directory))
                    throw new InvalidOperationException($"Refusing to clean generated root containing link: {directory}");

                var options = new EnumerationOptions
                {
                    RecurseSubdirectories = false,
                    AttributesToSkip = 0,
                    IgnoreInaccessible = false,
                };
                foreach (var entry in Directory.EnumerateFileSystemEntries(directory, "*", options))
                {
                    var attributes = File.GetAttributes(entry);
                    if ((attributes & FileAttributes.ReparsePoint) != 0)
                        throw new InvalidOperationException($"Refusing to clean generated root containing link: {entry}");
                    if ((attributes & FileAttributes.Directory) != 0)
                    {
                        if (new DirectoryInfo(entry).LinkTarget != null)
                            throw new InvalidOperationException($"Refusing to clean generated root containing link: {entry}");
                        pending.Push(entry);
                    }
                    else if (new FileInfo(entry).LinkTarget != null)
                    {
                        throw new InvalidOperationException($"Refusing to clean generated root containing link: {entry}");
                    }
                }
            }
        }

        private static bool IsLink(string path)
        {
            FileAttributes attributes;
            try
            {
                attributes = File.GetAttributes(path);
            }
            catch (FileNotFoundException)
            {
                return false;
            }
            catch (DirectoryNotFoundException)
            {
                return false;
            }

            if ((attributes & FileAttributes.ReparsePoint) != 0)
                return true;
            if ((attributes & FileAttributes.Directory) != 0)
                return new DirectoryInfo(path).LinkTarget != null;
            return new FileInfo(path).LinkTarget != null;
        }

        private static string FormatShard(int index)
        {
            return "shard-" + index.ToString("D3", CultureInfo.InvariantCulture);
        }

        private static string LayoutName(Layout layout)
        {
            return layout == Layout.Sharded ? "sharded" : "flat";
        }

        private static string FaultKindName(FaultKind kind)
        {
            switch (kind)
            {
                case FaultKind.PermissionDenied:
                    return "permission-denied";
                case FaultKind.DiskFull:
                    return "disk-full";
                case FaultKind.Cancellation:
                    return "cancellation";
                default:
                    return "none";
            }
        }

        private static QueueEventJournalOptions CreateJournalOptions(string queueDirectory)
        {
            return new QueueEventJournalOptions
            {
                QueueDirectory = queueDirectory,
                Enabled = true,
                EnableProjection = true,
                StateFlushDebounce = TimeSpan.Zero,
                EnableAutomaticSnapshots = false,
                MaxRecordsPerTenantPerCycle = 16,
                MaxTenantsPerCycle = 4,
                BusyCycleDelay = TimeSpan.FromMilliseconds(10),
                IdleCycleDelay = TimeSpan.FromMilliseconds(10),
                MaxProjectionTimePerCycle = TimeSpan.FromSeconds(5),
            };
        }

        [DllImport("libc", EntryPoint = "statvfs", SetLastError = true)]
        private static extern int StatVfsLibc(string path, out StatVfsBuffer buffer);

        [DllImport("libc.so.6", EntryPoint = "statvfs", SetLastError = true)]
        private static extern int StatVfsGlibc(string path, out StatVfsBuffer buffer);

        [DllImport("libc.so", EntryPoint = "statvfs", SetLastError = true)]
        private static extern int StatVfsLibcSo(string path, out StatVfsBuffer buffer);

        [DllImport("libc", EntryPoint = "statfs", SetLastError = true)]
        private static extern int StatFsLibc(string path, out StatFsBuffer buffer);

        [DllImport("libc.so.6", EntryPoint = "statfs", SetLastError = true)]
        private static extern int StatFsGlibc(string path, out StatFsBuffer buffer);

        [DllImport("libc.so", EntryPoint = "statfs", SetLastError = true)]
        private static extern int StatFsLibcSo(string path, out StatFsBuffer buffer);

        [StructLayout(LayoutKind.Explicit, Size = 128)]
        private struct StatFsBuffer
        {
            [FieldOffset(0)]
            public uint FType;
        }

        [StructLayout(LayoutKind.Sequential)]
        private struct StatVfsBuffer
        {
            public nuint Bsize;
            public nuint Frsize;
            public nuint Blocks;
            public nuint Bfree;
            public nuint Bavail;
            public nuint Files;
            public nuint Ffree;
            public nuint Favail;
            public nuint Reserved0;
            public nuint Reserved1;
            public nuint Reserved2;
            public nuint Reserved3;
            public nuint Reserved4;
            public nuint Reserved5;
            public nuint Reserved6;
            public nuint Reserved7;
            public nuint Reserved8;
            public nuint Reserved9;
            public nuint Reserved10;
            public nuint Reserved11;
            public nuint Reserved12;
            public nuint Reserved13;
            public nuint Reserved14;
            public nuint Reserved15;
        }

        private enum Layout
        {
            Flat,
            Sharded,
        }

        private enum FaultKind
        {
            None,
            PermissionDenied,
            DiskFull,
            Cancellation,
        }

        private sealed class Options
        {
            public int Files { get; set; } = DefaultFiles;

            public Layout Layout { get; set; } = Layout.Flat;
        }

        private sealed class FaultInjector
        {
            private readonly FaultKind _kind;
            private readonly long _trigger;
            private readonly CancellationTokenSource? _cancellation;
            private long _operations;

            public FaultInjector(FaultKind kind, long trigger, CancellationTokenSource? cancellation)
            {
                _kind = kind;
                _trigger = trigger;
                _cancellation = cancellation;
            }

            public void Check(CancellationToken ct)
            {
                _operations++;
                if (_kind == FaultKind.None || _operations != _trigger)
                {
                    ct.ThrowIfCancellationRequested();
                    return;
                }

                switch (_kind)
                {
                    case FaultKind.PermissionDenied:
                        throw new UnauthorizedAccessException($"Injected permission denied at operation {_operations}.");
                    case FaultKind.DiskFull:
                        throw new IOException($"Injected disk full (no data written) at operation {_operations}.");
                    case FaultKind.Cancellation:
                        _cancellation?.Cancel();
                        ct.ThrowIfCancellationRequested();
                        throw new OperationCanceledException($"Injected cancellation at operation {_operations}.", ct);
                    default:
                        throw new InvalidOperationException("Unknown fault kind.");
                }
            }
        }

        private sealed class ReplayContext : IDisposable
        {
            private readonly IFileSystem _fileSystem = new System.IO.Abstractions.FileSystem();

            public ReplayContext(string replayRoot)
            {
                var metadataDirectory = Path.Combine(replayRoot, "metadata");
                var quotaDirectory = Path.Combine(replayRoot, "quota");
                var queueDirectory = Path.Combine(replayRoot, "queue");
                Directory.CreateDirectory(metadataDirectory);
                Directory.CreateDirectory(quotaDirectory);
                Directory.CreateDirectory(queueDirectory);
                var options = CreateJournalOptions(queueDirectory);
                Repository = new MetadataRepository(
                    _fileSystem,
                    NullLogger<MetadataRepository>.Instance,
                    metadataDirectory,
                    enableBackgroundPersistence: false);
                QuotaRepository = new DirectoryQuotaRepository(
                    _fileSystem,
                    NullLogger<DirectoryQuotaRepository>.Instance,
                    quotaDirectory,
                    enableBackgroundFlush: false);
                TenantQuotaManager = new TenantQuotaManager(
                    QuotaRepository,
                    NullLogger<TenantQuotaManager>.Instance);
                DirectoryQuotaManager = new DirectoryQuotaManager(
                    QuotaRepository,
                    NullLogger<DirectoryQuotaManager>.Instance);
                Journal = new FileQueueEventJournal(
                    _fileSystem,
                    NullLogger<FileQueueEventJournal>.Instance,
                    options);
                Service = new QueueEventProjectionService(
                    Journal,
                    Repository,
                    TenantQuotaManager,
                    DirectoryQuotaManager,
                    _fileSystem,
                    options,
                    NullLogger<QueueEventProjectionService>.Instance,
                    quotaMaintenanceStore: new DirectoryQuotaRepositoryProjectionMaintenanceStore(QuotaRepository));
            }

            public MetadataRepository Repository { get; }

            public DirectoryQuotaRepository QuotaRepository { get; }

            public TenantQuotaManager TenantQuotaManager { get; }

            public DirectoryQuotaManager DirectoryQuotaManager { get; }

            public FileQueueEventJournal Journal { get; }

            public QueueEventProjectionService Service { get; }

            public void Dispose()
            {
                Service.Dispose();
                Journal.Dispose();
                QuotaRepository.Dispose();
                Repository.Dispose();
            }
        }
    }
}
