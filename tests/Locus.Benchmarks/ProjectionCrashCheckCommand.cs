#nullable enable
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Abstractions;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;

namespace Locus.Benchmarks
{
    internal static class ProjectionCrashCheckCommand
    {
        private const string ScenarioName = "projection-crash-check";
        private const string TenantId = "crash-tenant";
        private const string FileKey = "crash-file-001";
        private const string DirectoryPath = "/incoming";
        private const string RootPrefix = "locus-bench-projection-crash-";
        private const int MaxChildSeconds = 30;

        private static readonly string[] TargetMarkers =
        {
            "before-commit",
            "after-commit",
            "after-quota",
            "after-cursor",
            "after-ack",
        };

        private static readonly StringComparison PathComparison =
            OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;

        public static bool ShouldRun(string[] args)
        {
            if (args.Length == 0)
                return false;

            if (string.Equals(args[0], ScenarioName, StringComparison.OrdinalIgnoreCase))
                return true;

            for (var i = 0; i < args.Length - 1; i++)
            {
                if (string.Equals(args[i], "--scenario", StringComparison.OrdinalIgnoreCase)
                    && string.Equals(args[i + 1], ScenarioName, StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }
            }

            return false;
        }

        public static async Task<int> RunAsync(string[] args)
        {
            if (IsChildInvocation(args))
                return await RunChildAsync(args).ConfigureAwait(false);

            if (!IsParentInvocation(args))
            {
                PrintUsage();
                return 1;
            }

            try
            {
                await RunParentAsync().ConfigureAwait(false);
                return 0;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"FAILED: {ex.Message}");
                return 2;
            }
        }

        private static bool IsChildInvocation(string[] args)
        {
            return args.Length >= 3
                && string.Equals(args[0], ScenarioName, StringComparison.OrdinalIgnoreCase)
                && string.Equals(args[1], "--child", StringComparison.Ordinal);
        }

        private static bool IsParentInvocation(string[] args)
        {
            if (args.Length == 1)
                return string.Equals(args[0], ScenarioName, StringComparison.OrdinalIgnoreCase);

            return args.Length == 2
                && string.Equals(args[0], "--scenario", StringComparison.OrdinalIgnoreCase)
                && string.Equals(args[1], ScenarioName, StringComparison.OrdinalIgnoreCase);
        }

        private static void PrintUsage()
        {
            Console.WriteLine("Usage:");
            Console.WriteLine("  dotnet run -c Release --project tests/Locus.Benchmarks -- projection-crash-check");
        }

        private static async Task RunParentAsync()
        {
            Console.WriteLine($"Running {ScenarioName}: markers={string.Join(",", TargetMarkers)}");
            var tempRoot = Path.GetFullPath(Path.GetTempPath())
                .TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);

            foreach (var marker in TargetMarkers)
            {
                var root = Path.Combine(tempRoot, RootPrefix + marker + "-" + Guid.NewGuid().ToString("N"));
                try
                {
                    Directory.CreateDirectory(root);
                    var tailOffset = await SeedWorkspaceAsync(root).ConfigureAwait(false);

                    await RunProbeChildAsync(root, marker).ConfigureAwait(false);
                    AssertCrashState(root, marker, tailOffset);

                    for (var attempt = 1; attempt <= 2; attempt++)
                    {
                        await RunRecoveryChildAsync(root, marker, attempt).ConfigureAwait(false);
                        var disk = ValidateFinalState(root, tailOffset, $"{marker} recover-{attempt}");
                        Console.WriteLine(
                            $"PASS [{marker}] recover-{attempt}: files={disk.Files} expectedFile={disk.ExpectedFile} pending={disk.Pending} quota={disk.TenantQuota}/{disk.DirectoryQuota} cursor={FormatCursor(disk.Cursor)} lag=0");
                    }
                }
                finally
                {
                    CleanupGeneratedRoot(root);
                }
            }

            Console.WriteLine(
                $"PASS: {ScenarioName} validated {TargetMarkers.Length} crash markers with 2 fresh recovery child processes each.");
        }

        private static async Task<long> SeedWorkspaceAsync(string root)
        {
            var fileSystem = new System.IO.Abstractions.FileSystem();
            var queueDirectory = Path.Combine(root, "queue");
            Directory.CreateDirectory(Path.Combine(root, "metadata"));
            Directory.CreateDirectory(Path.Combine(root, "quota"));
            Directory.CreateDirectory(queueDirectory);
            Directory.CreateDirectory(Path.Combine(root, "volume"));

            var physicalPath = Path.Combine(root, "volume", TenantId, "incoming", FileKey + ".dcm");
            Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3, 4 });

            var options = CreateJournalOptions(queueDirectory);
            using var journal = new FileQueueEventJournal(
                fileSystem,
                NullLogger<FileQueueEventJournal>.Instance,
                options);
            await journal.AppendAsync(new QueueEventRecord
            {
                TenantId = TenantId,
                FileKey = FileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = DirectoryPath,
                FileSize = 4,
                Status = FileProcessingStatus.Pending,
                RetryCount = 0,
                OriginalFileName = FileKey + ".dcm",
                FileExtension = ".dcm",
            }, CancellationToken.None).ConfigureAwait(false);

            var tailOffset = await journal.GetTailOffsetAsync(TenantId, CancellationToken.None).ConfigureAwait(false);
            if (tailOffset <= 0)
                throw new InvalidOperationException("Seeded journal tail offset must be nonzero.");
            return tailOffset;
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
                MaxProjectionTimePerCycle = TimeSpan.FromSeconds(1),
            };
        }

        private static async Task RunProbeChildAsync(string root, string marker)
        {
            var readyPath = Path.Combine(root, "probe.ready");
            using var child = StartChild(root, "--child", root, "probe", marker);
            var stopwatch = Stopwatch.StartNew();
            try
            {
                while (true)
                {
                    if (child.HasExited)
                    {
                        child.WaitForExit();
                        throw new InvalidOperationException(
                            $"Probe child for '{marker}' exited before signaling ready (exit {child.ExitCode}).");
                    }

                    if (TryReadReadyMarker(readyPath, marker))
                        break;

                    if (stopwatch.Elapsed >= TimeSpan.FromSeconds(MaxChildSeconds))
                    {
                        KillAndWait(child);
                        throw new TimeoutException(
                            $"Probe child for '{marker}' did not signal ready within {MaxChildSeconds}s.");
                    }

                    await Task.Delay(20).ConfigureAwait(false);
                }

                if (child.HasExited)
                    throw new InvalidOperationException(
                        $"Probe child for '{marker}' exited before hard kill.");

                try
                {
                    child.Kill(entireProcessTree: true);
                }
                catch (InvalidOperationException)
                {
                    child.WaitForExit();
                    throw new InvalidOperationException(
                        $"Probe child for '{marker}' could not be hard-killed because it exited first (exit {child.ExitCode}).");
                }

                if (!child.WaitForExit(MaxChildSeconds * 1000))
                {
                    KillAndWait(child);
                    throw new TimeoutException($"Probe child for '{marker}' did not terminate after hard kill.");
                }

                if (child.ExitCode == 0)
                    throw new InvalidOperationException($"Probe child for '{marker}' exited cleanly instead of being hard-killed.");

                child.WaitForExit();
            }
            finally
            {
                if (!child.HasExited)
                    KillAndWait(child);
            }
        }

        private static async Task RunRecoveryChildAsync(string root, string marker, int attempt)
        {
            using var child = StartChild(root, "--child", root, "recover");
            try
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(MaxChildSeconds));
                try
                {
                    await child.WaitForExitAsync(timeout.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (timeout.IsCancellationRequested)
                {
                    KillAndWait(child);
                    throw new TimeoutException(
                        $"Recovery child {attempt} for '{marker}' did not exit within {MaxChildSeconds}s.");
                }

                if (child.ExitCode != 0)
                {
                    throw new InvalidOperationException(
                        $"Recovery child {attempt} for '{marker}' failed (exit {child.ExitCode}).");
                }
            }
            finally
            {
                if (!child.HasExited)
                    KillAndWait(child);
            }
        }

        private static Process StartChild(string root, params string[] childArgs)
        {
            var processPath = Environment.ProcessPath;
            if (string.IsNullOrWhiteSpace(processPath))
                throw new InvalidOperationException("Unable to determine the current process path for child launch.");

            var startInfo = new ProcessStartInfo
            {
                FileName = processPath,
                UseShellExecute = false,
                CreateNoWindow = true,
                WorkingDirectory = root,
            };

            if (string.Equals(
                Path.GetFileNameWithoutExtension(processPath),
                "dotnet",
                StringComparison.OrdinalIgnoreCase))
            {
                startInfo.ArgumentList.Add(typeof(ProjectionCrashCheckCommand).Assembly.Location);
            }

            startInfo.ArgumentList.Add(ScenarioName);
            foreach (var argument in childArgs)
                startInfo.ArgumentList.Add(argument);

            var process = new Process { StartInfo = startInfo };
            if (!process.Start())
                throw new InvalidOperationException("Failed to start projection-crash-check child process.");
            return process;
        }

        private static bool TryReadReadyMarker(string readyPath, string marker)
        {
            try
            {
                return File.Exists(readyPath)
                    && string.Equals(File.ReadAllText(readyPath), marker, StringComparison.Ordinal);
            }
            catch (IOException)
            {
                return false;
            }
            catch (UnauthorizedAccessException)
            {
                return false;
            }
        }

        private static void KillAndWait(Process child)
        {
            try
            {
                if (!child.HasExited)
                    child.Kill(entireProcessTree: true);
            }
            catch (InvalidOperationException)
            {
            }

            try
            {
                if (!child.WaitForExit(MaxChildSeconds * 1000))
                {
                    if (!child.HasExited)
                        child.Kill(entireProcessTree: false);
                    child.WaitForExit();
                }
            }
            catch (InvalidOperationException)
            {
            }
        }

        private static async Task<int> RunChildAsync(string[] args)
        {
            try
            {
                var root = ValidateIsolatedRoot(args[2]);
                if (args.Length == 5
                    && string.Equals(args[3], "probe", StringComparison.Ordinal)
                    && Array.IndexOf(TargetMarkers, args[4]) >= 0)
                {
                    return await RunProbeChildModeAsync(root, args[4]).ConfigureAwait(false);
                }

                if (args.Length == 4 && string.Equals(args[3], "recover", StringComparison.Ordinal))
                    return await RunRecoveryChildModeAsync(root).ConfigureAwait(false);

                throw new ArgumentException("Invalid guarded child invocation.");
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"FAILED child: {ex.Message}");
                return 2;
            }
        }

        private static async Task<int> RunProbeChildModeAsync(string root, string marker)
        {
            using var context = new ProjectionContext(root);
            context.Repository.ProjectionProbe = observedMarker =>
            {
                if (!string.Equals(observedMarker, marker, StringComparison.Ordinal))
                    return;

                File.WriteAllText(Path.Combine(root, "probe.ready"), marker);
                Thread.Sleep(Timeout.Infinite);
            };

            await context.Service.RebuildTenantAsync(TenantId, CancellationToken.None).ConfigureAwait(false);
            throw new InvalidOperationException($"Probe marker '{marker}' was not reached during rebuild.");
        }

        private static async Task<int> RunRecoveryChildModeAsync(string root)
        {
            using var context = new ProjectionContext(root);
            var state = await context.Service.ReplayTenantAsync(TenantId, CancellationToken.None).ConfigureAwait(false);
            var tailOffset = await context.Journal.GetTailOffsetAsync(TenantId, CancellationToken.None).ConfigureAwait(false);
            if (tailOffset <= 0)
                throw new InvalidOperationException("Expected a nonzero journal tail after recovery.");
            if (state.CursorOffset != tailOffset)
                throw new InvalidOperationException(
                    $"Expected recovered cursor {tailOffset}, got {state.CursorOffset}.");
            if (state.LagBytes != 0)
                throw new InvalidOperationException($"Expected zero lag after recovery, got {state.LagBytes}.");

            ValidateFinalState(root, tailOffset, "recovery child");

            var tenantCount = await context.TenantQuotaManager
                .GetFileCountAsync(TenantId, CancellationToken.None)
                .ConfigureAwait(false);
            var directoryCount = await context.DirectoryQuotaManager
                .GetFileCountAsync(TenantId, DirectoryPath, CancellationToken.None)
                .ConfigureAwait(false);
            if (tenantCount != 1 || directoryCount != 1)
                throw new InvalidOperationException(
                    $"Expected tenant and directory quota counts 1, got {tenantCount}/{directoryCount}.");

            var expectedFile = await context.Repository
                .GetAsync(TenantId, FileKey, CancellationToken.None)
                .ConfigureAwait(false);
            if (expectedFile == null)
                throw new InvalidOperationException($"Expected file '{FileKey}' after recovery.");
            return 0;
        }

        private static string ValidateIsolatedRoot(string rawRoot)
        {
            if (string.IsNullOrWhiteSpace(rawRoot))
                throw new ArgumentException("Child root is required.", nameof(rawRoot));

            var full = Path.GetFullPath(rawRoot)
                .TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            var tempRoot = Path.GetFullPath(Path.GetTempPath())
                .TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            var parent = Path.GetDirectoryName(full)
                ?.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);

            if (!string.Equals(parent, tempRoot, PathComparison))
                throw new InvalidOperationException("Child root must be an isolated directory directly under the temp directory.");
            if (!Path.GetFileName(full).StartsWith(RootPrefix, StringComparison.Ordinal))
                throw new InvalidOperationException("Child root is not a generated projection-crash-check directory.");
            if (!Directory.Exists(full))
                throw new InvalidOperationException("Child root does not exist.");

            return full;
        }

        private static void CleanupGeneratedRoot(string root)
        {
            try
            {
                if (!Directory.Exists(root))
                    return;

                var full = ValidateIsolatedRoot(root);
                Directory.Delete(full, recursive: true);
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"Warning: failed to delete generated temp root '{root}': {ex.Message}");
            }
        }

        private static void AssertCrashState(string root, string marker, long tailOffset)
        {
            var disk = ReadOnDiskState(root);
            int expectedFiles;
            bool expectedPending;
            int expectedQuota;
            bool expectedCursor;
            switch (marker)
            {
                case "before-commit":
                    expectedFiles = 0;
                    expectedPending = false;
                    expectedQuota = 0;
                    expectedCursor = false;
                    break;
                case "after-commit":
                    expectedFiles = 1;
                    expectedPending = true;
                    expectedQuota = 0;
                    expectedCursor = false;
                    break;
                case "after-quota":
                    expectedFiles = 1;
                    expectedPending = true;
                    expectedQuota = 1;
                    expectedCursor = false;
                    break;
                case "after-cursor":
                    expectedFiles = 1;
                    expectedPending = true;
                    expectedQuota = 1;
                    expectedCursor = true;
                    break;
                case "after-ack":
                    expectedFiles = 1;
                    expectedPending = false;
                    expectedQuota = 1;
                    expectedCursor = true;
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(marker), marker, "Unknown crash marker.");
            }

            var filesMatch = expectedFiles == 0
                ? disk.Files == 0 && !disk.ExpectedFile
                : disk.Files == 1 && disk.ExpectedFile;
            if (!filesMatch)
                throw new InvalidOperationException(
                    $"{marker}: expected committed files={expectedFiles}, found files={disk.Files}, expectedFile={disk.ExpectedFile}.");
            if (disk.Pending != expectedPending)
                throw new InvalidOperationException(
                    $"{marker}: expected pending={expectedPending}, found {disk.Pending}.");
            if (disk.TenantQuota != expectedQuota || disk.DirectoryQuota != expectedQuota)
                throw new InvalidOperationException(
                    $"{marker}: expected quota={expectedQuota}/{expectedQuota}, found {disk.TenantQuota}/{disk.DirectoryQuota}.");
            if (expectedCursor)
            {
                if (tailOffset <= 0 || !disk.Cursor.HasValue || disk.Cursor.Value != tailOffset)
                    throw new InvalidOperationException(
                        $"{marker}: expected cursor on disk equal to tail {tailOffset}, found {FormatCursor(disk.Cursor)}.");
            }
            else if (disk.Cursor.HasValue)
            {
                throw new InvalidOperationException(
                    $"{marker}: expected no cursor on disk, found offset {disk.Cursor.Value}.");
            }

            Console.WriteLine(
                $"PASS [{marker}] crash: files={disk.Files} expectedFile={disk.ExpectedFile} pending={disk.Pending} quota={disk.TenantQuota}/{disk.DirectoryQuota} cursor={FormatCursor(disk.Cursor)}");
        }

        private static (int Files, bool ExpectedFile, bool Pending, int TenantQuota, int DirectoryQuota, long? Cursor) ValidateFinalState(
            string root,
            long tailOffset,
            string context)
        {
            var disk = ReadOnDiskState(root);
            if (disk.Files != 1 || !disk.ExpectedFile)
                throw new InvalidOperationException(
                    $"{context}: expected exactly 1 expected file, found files={disk.Files}, expectedFile={disk.ExpectedFile}.");
            if (disk.Pending)
                throw new InvalidOperationException($"{context}: expected no pending projection completion.");
            if (disk.TenantQuota != 1 || disk.DirectoryQuota != 1)
                throw new InvalidOperationException(
                    $"{context}: expected tenant and directory quota counts 1, found {disk.TenantQuota}/{disk.DirectoryQuota}.");
            if (tailOffset <= 0 || !disk.Cursor.HasValue || disk.Cursor.Value != tailOffset)
                throw new InvalidOperationException(
                    $"{context}: expected cursor on disk equal to nonzero tail {tailOffset}, found {FormatCursor(disk.Cursor)}.");
            return disk;
        }

        private static (int Files, bool ExpectedFile, bool Pending, int TenantQuota, int DirectoryQuota, long? Cursor) ReadOnDiskState(string root)
        {
            var files = 0;
            var expectedFile = false;
            var pending = false;
            var metadataPath = Path.Combine(root, "metadata", TenantId, "metadata.db");
            if (File.Exists(metadataPath))
            {
                using var connection = OpenReadOnly(metadataPath);
                if (TableExists(connection, "files"))
                {
                    files = checked((int)QueryLong(
                        connection,
                        "SELECT COUNT(*) FROM main.files WHERE tenant_id = @tenantId;",
                        ("@tenantId", TenantId)));
                    expectedFile = QueryLong(
                        connection,
                        "SELECT COUNT(*) FROM main.files WHERE tenant_id = @tenantId AND file_key = @fileKey;",
                        ("@tenantId", TenantId),
                        ("@fileKey", FileKey)) == 1;
                }

                if (TableExists(connection, "projection_pending"))
                {
                    pending = QueryLong(
                        connection,
                        "SELECT COUNT(*) FROM main.projection_pending WHERE slot = 1;") > 0;
                }
            }

            var tenantQuota = 0;
            var directoryQuota = 0;
            var quotaPath = Path.Combine(root, "quota", TenantId, "quotas.db");
            if (File.Exists(quotaPath))
            {
                using var connection = OpenReadOnly(quotaPath);
                if (TableExists(connection, "quotas"))
                {
                    tenantQuota = checked((int)QueryLong(
                        connection,
                        "SELECT COALESCE(SUM(current_count), 0) FROM main.quotas WHERE directory_path = @path;",
                        ("@path", TenantId)));
                    directoryQuota = checked((int)QueryLong(
                        connection,
                        "SELECT COALESCE(SUM(current_count), 0) FROM main.quotas WHERE directory_path = @path;",
                        ("@path", DirectoryPath)));
                }
            }

            long? cursor = null;
            var cursorPath = Path.Combine(root, "queue", TenantId, "projector.cursor.json");
            if (File.Exists(cursorPath))
            {
                using var document = JsonDocument.Parse(File.ReadAllText(cursorPath));
                if (!document.RootElement.TryGetProperty("offset", out var offsetElement)
                    || !offsetElement.TryGetInt64(out var offset))
                {
                    throw new InvalidDataException($"Projection cursor on disk is invalid: {cursorPath}");
                }

                cursor = offset;
            }

            return (files, expectedFile, pending, tenantQuota, directoryQuota, cursor);
        }

        private static SqliteConnection OpenReadOnly(string path)
        {
            var connectionString = new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Mode = SqliteOpenMode.ReadOnly,
                Cache = SqliteCacheMode.Private,
                Pooling = false,
            }.ToString();
            var connection = new SqliteConnection(connectionString);
            connection.Open();
            return connection;
        }

        private static bool TableExists(SqliteConnection connection, string tableName)
        {
            using var command = connection.CreateCommand();
            command.CommandText =
                "SELECT 1 FROM main.sqlite_master WHERE type = 'table' AND name = @name LIMIT 1;";
            command.Parameters.AddWithValue("@name", tableName);
            return command.ExecuteScalar() != null;
        }

        private static long QueryLong(
            SqliteConnection connection,
            string sql,
            params (string Name, object Value)[] parameters)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            foreach (var parameter in parameters)
                command.Parameters.AddWithValue(parameter.Name, parameter.Value);
            return Convert.ToInt64(command.ExecuteScalar() ?? 0L, CultureInfo.InvariantCulture);
        }

        private static string FormatCursor(long? cursor)
        {
            return cursor.HasValue
                ? cursor.Value.ToString(CultureInfo.InvariantCulture)
                : "none";
        }

        private sealed class ProjectionContext : IDisposable
        {
            private readonly IFileSystem _fileSystem = new System.IO.Abstractions.FileSystem();

            public ProjectionContext(string root)
            {
                var options = CreateJournalOptions(Path.Combine(root, "queue"));
                Repository = new MetadataRepository(
                    _fileSystem,
                    NullLogger<MetadataRepository>.Instance,
                    Path.Combine(root, "metadata"),
                    enableBackgroundPersistence: false);
                QuotaRepository = new DirectoryQuotaRepository(
                    _fileSystem,
                    NullLogger<DirectoryQuotaRepository>.Instance,
                    Path.Combine(root, "quota"),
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
