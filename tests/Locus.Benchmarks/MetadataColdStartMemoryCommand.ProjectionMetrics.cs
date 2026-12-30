#nullable enable
using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;

namespace Locus.Benchmarks
{
    internal static partial class MetadataColdStartMemoryCommand
    {
        private sealed class ProjectionRebuildMeasurement
        {
            private readonly string _label;
            private readonly MetadataRepository _repository;
            private readonly ProjectionFileSizeProbe _fileSizes;
            private readonly ProjectionMarkerRecorder _recorder;
            private readonly Action<string> _handler;
            private readonly bool _ioTrace;
            private readonly long _stageTicksBefore;
            private readonly long _stageRowsBefore;
            private readonly bool _cpuBeforeOk;
            private readonly TimeSpan _cpuBefore;
            private readonly bool _writeBeforeOk;
            private readonly long _writeBefore;
            private long _stageTicks;
            private long _stageRows;
            private bool _cpuAfterOk;
            private TimeSpan _cpuAfter;
            private bool _writeAfterOk;
            private long _writeAfter;
            private long _peakTempBytes;
            private TimeSpan _traceCpu;
            private long _traceWriteBytes;

            internal ProjectionRebuildMeasurement(
                string label,
                MetadataRepository repository,
                string dbPath,
                string quotaDirectory,
                string snapshotPath,
                string tenantId)
            {
                _label = label;
                _repository = repository;
                _fileSizes = new ProjectionFileSizeProbe(dbPath, quotaDirectory, snapshotPath, tenantId);
                _recorder = new ProjectionMarkerRecorder(_fileSizes, SampleTemp);
                _handler = OnProjectionMarker;
                _ioTrace = string.Equals(Environment.GetEnvironmentVariable("LOCUS_PROJECTION_IO_TRACE"), "1", StringComparison.Ordinal);
                _stageTicksBefore = repository.ProjectionStageTicks;
                _stageRowsBefore = repository.ProjectionStageRows;
                _cpuBeforeOk = TryGetProcessCpuTime(out _cpuBefore);
                _writeBeforeOk = TryReadProcessWriteProxyBytes(out _writeBefore);
            }

            internal Stopwatch Start()
            {
                _repository.ProjectionProbe = _handler;
                if (_ioTrace)
                    TraceIo("begin");
                return Stopwatch.StartNew();
            }

            internal void Stop(Stopwatch watch)
            {
                watch.Stop();
                if (ReferenceEquals(_repository.ProjectionProbe, _handler))
                    _repository.ProjectionProbe = null;
                SampleTemp();
                _stageTicks = _repository.ProjectionStageTicks - _stageTicksBefore;
                _stageRows = _repository.ProjectionStageRows - _stageRowsBefore;
                _cpuAfterOk = TryGetProcessCpuTime(out _cpuAfter);
                _writeAfterOk = TryReadProcessWriteProxyBytes(out _writeAfter);
                if (_ioTrace)
                    Console.Error.WriteLine("LOCUS_IO " + _label + " end");
            }

            internal bool HasMarker(string marker)
            {
                return _recorder.HasMarker(marker);
            }

            private void OnProjectionMarker(string marker)
            {
                _recorder.OnMarker(marker);
                if (_ioTrace)
                    TraceIo(marker);
            }

            private void TraceIo(string marker)
            {
                try
                {
                    var cpuOk = TryGetProcessCpuTime(out var cpuBefore);
                    var writeOk = TryReadProcessWriteProxyBytes(out var writeBefore);
                    Console.Error.WriteLine("LOCUS_IO " + _label + " " + marker);
                    if (cpuOk && TryGetProcessCpuTime(out var cpuAfter) && cpuAfter >= cpuBefore)
                        _traceCpu += cpuAfter - cpuBefore;
                    if (writeOk && TryReadProcessWriteProxyBytes(out var writeAfter) && writeAfter >= writeBefore)
                        _traceWriteBytes += writeAfter - writeBefore;
                }
                catch
                {
                }
            }

            private void SampleTemp()
            {
                try
                {
                    var tempBytes = _repository.ProjectionTempBytes;
                    if (tempBytes > _peakTempBytes)
                        _peakTempBytes = tempBytes;
                }
                catch
                {
                }
            }

            internal bool TryGetProcessWriteProxyDelta(out long bytes)
            {
                bytes = 0;
                if (!_writeBeforeOk || !_writeAfterOk || _writeAfter < _writeBefore)
                    return false;
                var delta = _writeAfter - _writeBefore - _traceWriteBytes;
                if (delta < 0)
                    return false;
                bytes = delta;
                return true;
            }

            internal void Print(double validationElapsedMs)
            {
                var snapshotReadVerify = "unavailable";
                var snapshotSql = "unavailable";
                if (_recorder.TryPhaseTicks("stage-start", "snapshot-loaded", out var snapshotTicks))
                {
                    var netTicks = snapshotTicks - _stageTicks;
                    if (netTicks >= 0)
                    {
                        snapshotReadVerify = FormatTicksMs(netTicks);
                        snapshotSql = _stageTicks > 0 ? FormatTicksMs(_stageTicks) : "unavailable";
                    }
                }

                var cpuDelta = _cpuAfter - _cpuBefore - _traceCpu;
                var cpu = _cpuBeforeOk && _cpuAfterOk && _cpuAfter >= _cpuBefore && cpuDelta >= TimeSpan.Zero
                    ? cpuDelta.TotalMilliseconds.ToString("F3", CultureInfo.InvariantCulture)
                    : "unavailable";
                var writeProxy = TryGetProcessWriteProxyDelta(out var writeBytes)
                    ? writeBytes.ToString(CultureInfo.InvariantCulture)
                    : "unknown";
                var peaks = _fileSizes.Sampled
                    ? $"DbPeakBytes={_fileSizes.PeakDbBytes} WalPeakBytes={_fileSizes.PeakWalBytes} SnapshotPeakBytes={_fileSizes.PeakSnapshotBytes} QuotaPeakBytes={_fileSizes.PeakQuotaBytes} SimultaneousSumPeakBytes={_fileSizes.PeakTotalBytes}"
                    : "unavailable";

                var replay = _recorder.PhaseMs("snapshot-loaded", "replay-end");
                var diff = _recorder.PhaseMs("replay-end", "diff-end");
                var prepare = _recorder.PhaseMs("diff-end", "publish-start");
                var publish = _recorder.PhaseMs("publish-start", "before-commit");
                var index = _recorder.PhaseMs("before-index", "after-index");
                var indexValidation = _recorder.PhaseMs("after-index", "after-index-validation");
                var commit = _recorder.PhaseMs("before-commit", "after-commit");
                var cache = _recorder.PhaseMs("after-commit", "publish-end");
                var quota = _recorder.PhaseMs("publish-end", "after-quota");
                var cursor = _recorder.PhaseMs("after-quota", "after-cursor");
                var ack = _recorder.PhaseMs("after-cursor", "after-ack");
                Console.WriteLine(
                    $"{_label}ProbePhasesMs snapshotReadVerifyNet={snapshotReadVerify} snapshotStageSql={snapshotSql} journalReplay={replay} projectionDiff={diff} preparePublish={prepare} publishBeforeCommit={publish} index={index} indexValidation={indexValidation} commit={commit} cacheRehydrate={cache} quotaReconcile={quota} cursorPersist={cursor} ack={ack}");
                Console.WriteLine(
                    $"{_label}ObservedStageRows={_stageRows} {_label}ProjectionTempBytes={_peakTempBytes} {_label}TotalCpuMs={cpu} {_label}ValidationElapsedMs={validationElapsedMs.ToString("F3", CultureInfo.InvariantCulture)}");
                Console.WriteLine(
                    $"{_label}PeakRegularFileBytes {peaks} (marker points only; explicit regular paths DB, WAL, snapshot, quota; excludes SQLite -shm, SQLite TEMP files, and directories)");
                Console.WriteLine(
                    $"{_label}ProcessWriteProxyBytes={writeProxy} (process write proxy, not physical I/O; unknown when unavailable)");
            }
        }

        private readonly struct ProjectionMarkerSample
        {
            internal ProjectionMarkerSample(long timestamp, long sampleTicks)
            {
                Timestamp = timestamp;
                SampleTicks = sampleTicks;
            }

            internal long Timestamp { get; }
            internal long SampleTicks { get; }
        }

        private sealed class ProjectionMarkerRecorder
        {
            private readonly ProjectionFileSizeProbe _fileSizes;
            private readonly Action _sampleTemp;
            private readonly Dictionary<string, ProjectionMarkerSample> _markers = new Dictionary<string, ProjectionMarkerSample>(StringComparer.Ordinal);

            internal ProjectionMarkerRecorder(ProjectionFileSizeProbe fileSizes, Action sampleTemp)
            {
                _fileSizes = fileSizes;
                _sampleTemp = sampleTemp;
            }

            internal bool HasMarker(string marker)
            {
                return _markers.ContainsKey(marker);
            }

            internal void OnMarker(string marker)
            {
                try
                {
                    var timestamp = Stopwatch.GetTimestamp();
                    try
                    {
                        _fileSizes.Sample();
                    }
                    catch
                    {
                    }

                    _sampleTemp();

                    var sampleTicks = Stopwatch.GetTimestamp() - timestamp;
                    if (!_markers.ContainsKey(marker))
                        _markers[marker] = new ProjectionMarkerSample(timestamp, sampleTicks);
                }
                catch
                {
                }
            }

            internal bool TryPhaseTicks(string from, string to, out long ticks)
            {
                ticks = 0;
                if (!_markers.TryGetValue(from, out var start) || !_markers.TryGetValue(to, out var end))
                    return false;
                var delta = end.Timestamp - start.Timestamp - start.SampleTicks;
                if (delta < 0)
                    return false;
                ticks = delta;
                return true;
            }

            internal string PhaseMs(string from, string to)
            {
                return TryPhaseTicks(from, to, out var ticks)
                    ? FormatTicksMs(ticks)
                    : "unavailable";
            }
        }

        private sealed class ProjectionFileSizeProbe
        {
            private readonly string _dbPath;
            private readonly string _walPath;
            private readonly string _snapshotPath;
            private readonly string _quotaPath;
            private readonly string _quotaWalPath;

            internal ProjectionFileSizeProbe(string dbPath, string quotaDirectory, string snapshotPath, string tenantId)
            {
                _dbPath = dbPath;
                _walPath = dbPath + "-wal";
                _snapshotPath = snapshotPath;
                _quotaPath = Path.Combine(quotaDirectory, tenantId, "quotas.db");
                _quotaWalPath = _quotaPath + "-wal";
            }

            internal bool Sampled { get; private set; }
            internal long PeakDbBytes { get; private set; }
            internal long PeakWalBytes { get; private set; }
            internal long PeakSnapshotBytes { get; private set; }
            internal long PeakQuotaBytes { get; private set; }
            internal long PeakTotalBytes { get; private set; }

            internal void Sample()
            {
                var db = GetFileLength(_dbPath);
                var wal = GetFileLength(_walPath);
                var snapshot = GetFileLength(_snapshotPath);
                var quota = GetFileLength(_quotaPath) + GetFileLength(_quotaWalPath);
                var total = db + wal + snapshot + quota;
                Sampled = true;
                if (db > PeakDbBytes)
                    PeakDbBytes = db;
                if (wal > PeakWalBytes)
                    PeakWalBytes = wal;
                if (snapshot > PeakSnapshotBytes)
                    PeakSnapshotBytes = snapshot;
                if (quota > PeakQuotaBytes)
                    PeakQuotaBytes = quota;
                if (total > PeakTotalBytes)
                    PeakTotalBytes = total;
            }

            private static long GetFileLength(string path)
            {
                try
                {
                    var info = new FileInfo(path);
                    if (!info.Exists
                        || (info.Attributes & FileAttributes.Directory) != 0)
                        return 0;
                    return info.Length;
                }
                catch
                {
                    return 0;
                }
            }
        }

        private sealed class ProjectionLogicalDigest
        {
            internal ProjectionLogicalDigest(string sha256, long rowCount, long encodedBytes)
            {
                Sha256 = sha256;
                RowCount = rowCount;
                EncodedBytes = encodedBytes;
            }

            internal string Sha256 { get; }
            internal long RowCount { get; }
            internal long EncodedBytes { get; }
        }

        private static ProjectionLogicalDigest ComputeProjectionLogicalDigest(string dbPath, string tenantId)
        {
            const string sql = @"SELECT file_key, tenant_id, volume_id, physical_path, directory_path, file_size,
    created_at, status, retry_count, last_failed_at, last_error,
    processing_start_time, completed_at, delete_succeeded_at, dead_lettered_at, available_for_processing_at,
    original_file_name, file_extension, metadata_json
FROM files
WHERE tenant_id = @tenantId
ORDER BY file_key;";

            using var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = dbPath,
                Mode = SqliteOpenMode.ReadOnly,
                Pooling = false,
            }.ToString());
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.Parameters.AddWithValue("@tenantId", tenantId);
            using var reader = command.ExecuteReader();
            using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            Span<byte> frame = stackalloc byte[16];
            Span<byte> scratch = stackalloc byte[4096];
            long encodedBytes = 0;
            long rowCount = 0;
            while (reader.Read())
            {
                rowCount++;
                HashText(reader, 0, hash, frame, scratch, ref encodedBytes);
                HashText(reader, 1, hash, frame, scratch, ref encodedBytes);
                HashText(reader, 2, hash, frame, scratch, ref encodedBytes);
                HashText(reader, 3, hash, frame, scratch, ref encodedBytes);
                HashText(reader, 4, hash, frame, scratch, ref encodedBytes);
                HashInt64(reader, 5, hash, frame, ref encodedBytes);
                HashTimestamp(reader, 6, hash, frame, scratch, ref encodedBytes);
                HashInt32(reader, 7, hash, frame, ref encodedBytes);
                HashInt32(reader, 8, hash, frame, ref encodedBytes);
                HashTimestamp(reader, 9, hash, frame, scratch, ref encodedBytes);
                HashText(reader, 10, hash, frame, scratch, ref encodedBytes);
                HashTimestamp(reader, 11, hash, frame, scratch, ref encodedBytes);
                HashTimestamp(reader, 12, hash, frame, scratch, ref encodedBytes);
                HashTimestamp(reader, 13, hash, frame, scratch, ref encodedBytes);
                HashTimestamp(reader, 14, hash, frame, scratch, ref encodedBytes);
                HashTimestamp(reader, 15, hash, frame, scratch, ref encodedBytes);
                HashText(reader, 16, hash, frame, scratch, ref encodedBytes);
                HashText(reader, 17, hash, frame, scratch, ref encodedBytes);
                HashText(reader, 18, hash, frame, scratch, ref encodedBytes);
            }

            var digest = hash.GetHashAndReset();
            return new ProjectionLogicalDigest(Convert.ToHexString(digest), rowCount, encodedBytes);
        }

        private static void ValidateProjectionLogicalDigest(
            string phase,
            ProjectionLogicalDigest expected,
            ProjectionLogicalDigest actual,
            List<string> errors)
        {
            if (actual.RowCount == expected.RowCount
                && actual.EncodedBytes == expected.EncodedBytes
                && string.Equals(actual.Sha256, expected.Sha256, StringComparison.Ordinal))
            {
                return;
            }

            AddProjectionError(
                errors,
                $"{phase}: logical persisted fields mismatch: expected sha256={expected.Sha256}, rows={expected.RowCount}, encodedBytes={expected.EncodedBytes}; actual sha256={actual.Sha256}, rows={actual.RowCount}, encodedBytes={actual.EncodedBytes}.");
        }

        private static void HashText(
            SqliteDataReader reader,
            int ordinal,
            IncrementalHash hash,
            Span<byte> frame,
            Span<byte> scratch,
            ref long encodedBytes)
        {
            if (reader.IsDBNull(ordinal))
            {
                frame[0] = 0;
                hash.AppendData(frame.Slice(0, 1));
                encodedBytes++;
                return;
            }

            frame[0] = 1;
            hash.AppendData(frame.Slice(0, 1));
            encodedBytes++;
            HashStringPayload(reader.GetString(ordinal), hash, frame, scratch, ref encodedBytes);
        }

        private static void HashStringPayload(
            string value,
            IncrementalHash hash,
            Span<byte> frame,
            Span<byte> scratch,
            ref long encodedBytes)
        {
            var byteCount = Encoding.UTF8.GetByteCount(value);
            BinaryPrimitives.WriteInt32LittleEndian(frame.Slice(0, 4), byteCount);
            hash.AppendData(frame.Slice(0, 4));
            encodedBytes += 4;

            var position = 0;
            while (position < value.Length)
            {
                var take = Math.Min(value.Length - position, scratch.Length / 3);
                if (take < 1)
                    take = 1;
                if (position + take < value.Length && char.IsHighSurrogate(value[position + take - 1]))
                    take--;
                if (take <= 0)
                    take = Math.Min(value.Length - position, 2);

                var written = Encoding.UTF8.GetBytes(value.AsSpan(position, take), scratch);
                hash.AppendData(scratch.Slice(0, written));
                encodedBytes += written;
                position += take;
            }
        }

        private static void HashInt64(
            SqliteDataReader reader,
            int ordinal,
            IncrementalHash hash,
            Span<byte> frame,
            ref long encodedBytes)
        {
            BinaryPrimitives.WriteInt64LittleEndian(frame.Slice(0, 8), reader.GetInt64(ordinal));
            hash.AppendData(frame.Slice(0, 8));
            encodedBytes += 8;
        }

        private static void HashInt32(
            SqliteDataReader reader,
            int ordinal,
            IncrementalHash hash,
            Span<byte> frame,
            ref long encodedBytes)
        {
            BinaryPrimitives.WriteInt32LittleEndian(frame.Slice(0, 4), reader.GetInt32(ordinal));
            hash.AppendData(frame.Slice(0, 4));
            encodedBytes += 4;
        }

        private static void HashTimestamp(
            SqliteDataReader reader,
            int ordinal,
            IncrementalHash hash,
            Span<byte> frame,
            Span<byte> scratch,
            ref long encodedBytes)
        {
            if (reader.IsDBNull(ordinal))
            {
                frame[0] = 0;
                hash.AppendData(frame.Slice(0, 1));
                encodedBytes++;
                return;
            }

            var raw = reader.GetString(ordinal);
            if (TryParseCanonicalTimestamp(raw, out var ticks))
            {
                frame[0] = 1;
                BinaryPrimitives.WriteInt64LittleEndian(frame.Slice(1, 8), ticks);
                hash.AppendData(frame.Slice(0, 9));
                encodedBytes += 9;
                return;
            }

            frame[0] = 2;
            hash.AppendData(frame.Slice(0, 1));
            encodedBytes++;
            HashStringPayload(raw, hash, frame, scratch, ref encodedBytes);
        }

        private static bool TryParseCanonicalTimestamp(string value, out long ticks)
        {
            ticks = 0;
            if (string.IsNullOrEmpty(value))
                return false;
            if (!DateTime.TryParse(value, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed)
                && !DateTime.TryParse(
                    value,
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal,
                    out parsed))
            {
                return false;
            }

            var utc = parsed.Kind == DateTimeKind.Utc
                ? parsed
                : parsed.Kind == DateTimeKind.Local
                    ? parsed.ToUniversalTime()
                    : DateTime.SpecifyKind(parsed, DateTimeKind.Utc);
            ticks = utc.Ticks;
            return true;
        }

        private static string FormatTicksMs(long ticks)
        {
            return (ticks * 1000.0 / Stopwatch.Frequency).ToString("F3", CultureInfo.InvariantCulture);
        }

        private static bool TryGetProcessCpuTime(out TimeSpan cpuTime)
        {
            cpuTime = default;
            try
            {
                using var process = Process.GetCurrentProcess();
                cpuTime = process.TotalProcessorTime;
                return true;
            }
            catch
            {
                return false;
            }
        }

        private static bool TryReadProcessWriteProxyBytes(out long bytes)
        {
            bytes = 0;
            try
            {
                if (OperatingSystem.IsLinux())
                {
                    foreach (var line in File.ReadLines("/proc/self/io"))
                    {
                        if (!line.StartsWith("wchar:", StringComparison.Ordinal))
                            continue;
                        var value = line.Substring("wchar:".Length).Trim();
                        return long.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out bytes);
                    }

                    return false;
                }

                if (OperatingSystem.IsWindows())
                {
                    if (!GetProcessIoCounters(GetCurrentProcess(), out var counters)
                        || counters.WriteTransferCount > long.MaxValue)
                    {
                        return false;
                    }

                    bytes = (long)counters.WriteTransferCount;
                    return true;
                }

                return false;
            }
            catch
            {
                return false;
            }
        }

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern bool GetProcessIoCounters(IntPtr processHandle, out ProcessIoCounters counters);

        [DllImport("kernel32.dll")]
        private static extern IntPtr GetCurrentProcess();

        [StructLayout(LayoutKind.Sequential)]
        private struct ProcessIoCounters
        {
            internal ulong ReadOperationCount;
            internal ulong WriteOperationCount;
            internal ulong OtherOperationCount;
            internal ulong ReadTransferCount;
            internal ulong WriteTransferCount;
            internal ulong OtherTransferCount;
        }
    }
}
