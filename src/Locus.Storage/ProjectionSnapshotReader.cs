using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Locus.Storage.Data;

namespace Locus.Storage
{
    internal sealed class ProjectionSnapshotSummary
    {
        internal ProjectionSnapshotSummary(string tenantId, DateTime createdAtUtc, long cursorOffset, int fileCount)
        {
            TenantId = tenantId;
            CreatedAtUtc = createdAtUtc;
            CursorOffset = cursorOffset;
            FileCount = fileCount;
        }

        public string TenantId { get; }

        public DateTime CreatedAtUtc { get; }

        public long CursorOffset { get; }

        public int FileCount { get; }
    }

    internal static class ProjectionSnapshotReader
    {
        private const int InitialBufferSize = 65536;
        private const int RowFramingAllowanceBytes = 65536;

        internal const int MaxRowBytes = 16 * 1024 * 1024;

        internal static Task<ProjectionSnapshotSummary> ReadAsync(
            Stream stream,
            JsonSerializerOptions options,
            Action<FileMetadata>? onFile,
            CancellationToken ct)
        {
            return ReadAsync(stream, options, onFile, ct, MaxRowBytes, RowFramingAllowanceBytes);
        }

        internal static async Task<ProjectionSnapshotSummary> ReadAsync(
            Stream stream,
            JsonSerializerOptions options,
            Action<FileMetadata>? onFile,
            CancellationToken ct,
            int maxRowBytes,
            int framingAllowanceBytes)
        {
            if (stream is null)
                throw new ArgumentNullException(nameof(stream));
            if (options is null)
                throw new ArgumentNullException(nameof(options));
            var bufferLimit = GetBufferLimit(maxRowBytes, framingAllowanceBytes);

            ct.ThrowIfCancellationRequested();

            var buffer = new byte[Math.Min(InitialBufferSize, bufferLimit)];
            var length = 0;
            var endOfStream = false;

            // Read enough bytes to recognize an optional UTF-8 BOM even when reads are short.
            while (!endOfStream && length < 3 && (length == 0 || buffer[0] == 0xEF))
            {
                var read = await ReadChunkAsync(stream, buffer, length, buffer.Length - length, ct).ConfigureAwait(false);
                if (read == 0)
                {
                    endOfStream = true;
                    break;
                }

                length += read;
            }

            if (length >= 3 && buffer[0] == 0xEF && buffer[1] == 0xBB && buffer[2] == 0xBF)
            {
                var remaining = length - 3;
                if (remaining > 0)
                    Buffer.BlockCopy(buffer, 3, buffer, 0, remaining);
                length = remaining;
            }

            var readerState = new JsonReaderState(new JsonReaderOptions());
            var state = new SnapshotState();

            while (true)
            {
                while (!endOfStream && length < buffer.Length)
                {
                    var read = await ReadChunkAsync(stream, buffer, length, buffer.Length - length, ct).ConfigureAwait(false);
                    if (read == 0)
                    {
                        endOfStream = true;
                        break;
                    }

                    length += read;
                }

                var result = ParseChunk(
                    ref readerState,
                    new ReadOnlySpan<byte>(buffer, 0, length),
                    endOfStream,
                    state,
                    options,
                    onFile,
                    maxRowBytes,
                    ct);

                if (result.Complete)
                    return state.CreateSummary();

                if (result.Consumed > 0)
                {
                    var remaining = length - result.Consumed;
                    if (remaining > 0)
                        Buffer.BlockCopy(buffer, result.Consumed, buffer, 0, remaining);
                    length = remaining;
                }

                if (endOfStream)
                    throw new JsonException("Unexpected end of projection snapshot JSON.");

                if (result.Consumed == 0)
                {
                    if (length >= bufferLimit)
                        throw new JsonException("Projection snapshot token exceeds the maximum supported size.");

                    var nextSize = (int)Math.Min((long)buffer.Length * 2, bufferLimit);
                    Array.Resize(ref buffer, nextSize);
                }
            }
        }

        private static int GetBufferLimit(int maxRowBytes, int framingAllowanceBytes)
        {
            if (maxRowBytes <= 0)
                throw new ArgumentOutOfRangeException(nameof(maxRowBytes));
            if (framingAllowanceBytes < 0 || framingAllowanceBytes > int.MaxValue - maxRowBytes)
                throw new ArgumentOutOfRangeException(nameof(framingAllowanceBytes));

            return maxRowBytes + framingAllowanceBytes;
        }

        private static async Task<int> ReadChunkAsync(
            Stream stream,
            byte[] buffer,
            int offset,
            int count,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            var read = await stream.ReadAsync(buffer, offset, count, ct).ConfigureAwait(false);
            ct.ThrowIfCancellationRequested();
            return read;
        }

        private static ParseChunkResult ParseChunk(
            ref JsonReaderState readerState,
            ReadOnlySpan<byte> data,
            bool isFinalBlock,
            SnapshotState state,
            JsonSerializerOptions options,
            Action<FileMetadata>? onFile,
            int maxRowBytes,
            CancellationToken ct)
        {
            var reader = new Utf8JsonReader(data, isFinalBlock, readerState);

            while (true)
            {
                ct.ThrowIfCancellationRequested();

                var beforeReadState = reader.CurrentState;
                var consumedBeforeRead = reader.BytesConsumed;

                if (!reader.Read())
                {
                    if (!isFinalBlock)
                    {
                        readerState = reader.CurrentState;
                        return new ParseChunkResult(ToConsumed(reader.BytesConsumed), false);
                    }

                    if (state.Stage == ParseStage.AfterRoot)
                    {
                        readerState = reader.CurrentState;
                        return new ParseChunkResult(ToConsumed(reader.BytesConsumed), true);
                    }

                    throw new JsonException("Unexpected end of projection snapshot JSON.");
                }

                var token = reader.TokenType;
                var tokenStart = reader.TokenStartIndex;

                switch (state.Stage)
                {
                    case ParseStage.BeforeRoot:
                        if (token != JsonTokenType.StartObject)
                            throw new JsonException("Projection snapshot root must be a JSON object.");
                        state.Stage = ParseStage.InRoot;
                        break;

                    case ParseStage.InRoot:
                        if (state.Pending != RootProperty.None)
                        {
                            if (!HandleRootValue(ref reader, token, state, options, isFinalBlock))
                            {
                                readerState = beforeReadState;
                                return new ParseChunkResult(ToConsumed(consumedBeforeRead), false);
                            }

                            state.Pending = RootProperty.None;
                            break;
                        }

                        if (token == JsonTokenType.EndObject)
                        {
                            if (!state.SeenTenantId)
                                throw new JsonException("Projection snapshot is missing 'tenantId'.");
                            if (!state.SeenCursorOffset)
                                throw new JsonException("Projection snapshot is missing 'cursorOffset'.");
                            if (!state.SeenFiles)
                                throw new JsonException("Projection snapshot is missing 'files'.");

                            state.Stage = ParseStage.AfterRoot;
                        }
                        else if (token == JsonTokenType.PropertyName)
                        {
                            SetPendingRootProperty(reader.GetString(), state);
                        }
                        else
                        {
                            throw new JsonException("Projection snapshot root must contain properties.");
                        }
                        break;

                    case ParseStage.InFiles:
                        if (token == JsonTokenType.EndArray)
                        {
                            state.Stage = ParseStage.InRoot;
                        }
                        else if (token == JsonTokenType.StartObject)
                        {
                            if (!reader.TrySkip())
                            {
                                if (isFinalBlock)
                                    throw new JsonException("Unexpected end of projection snapshot file row.");

                                readerState = beforeReadState;
                                return new ParseChunkResult(ToConsumed(consumedBeforeRead), false);
                            }

                            ct.ThrowIfCancellationRequested();

                            var rowLength = reader.BytesConsumed - tokenStart;
                            if (rowLength > maxRowBytes)
                                throw new JsonException("Projection snapshot file row exceeds the maximum supported size.");

                            if (onFile is not null)
                            {
                                var rowStart = checked((int)tokenStart);
                                var file = JsonSerializer.Deserialize<FileMetadata>(data.Slice(rowStart, checked((int)rowLength)), options);
                                if (file is null)
                                    throw new JsonException("Projection snapshot file row must be an object.");
                                onFile(file);
                            }

                            state.FileCount = checked(state.FileCount + 1);
                        }
                        else
                        {
                            throw new JsonException("Projection snapshot 'files' must contain objects.");
                        }
                        break;

                    case ParseStage.AfterRoot:
                        throw new JsonException("Projection snapshot contains trailing data.");

                    default:
                        throw new JsonException("Invalid projection snapshot parser state.");
                }
            }
        }

        private static bool HandleRootValue(
            ref Utf8JsonReader reader,
            JsonTokenType token,
            SnapshotState state,
            JsonSerializerOptions options,
            bool isFinalBlock)
        {
            switch (state.Pending)
            {
                case RootProperty.TenantId:
                    if (token != JsonTokenType.String)
                        throw new JsonException("Projection snapshot 'tenantId' must be a string.");
                    state.TenantId = reader.GetString() ?? throw new JsonException("Projection snapshot 'tenantId' must not be null.");
                    return true;

                case RootProperty.CreatedAtUtc:
                    state.CreatedAtUtc = JsonSerializer.Deserialize<DateTime>(ref reader, options);
                    return true;

                case RootProperty.CursorOffset:
                    state.CursorOffset = JsonSerializer.Deserialize<long>(ref reader, options);
                    return true;

                case RootProperty.Files:
                    if (token != JsonTokenType.StartArray)
                        throw new JsonException("Projection snapshot 'files' must be a JSON array.");
                    state.Stage = ParseStage.InFiles;
                    return true;

                case RootProperty.Unknown:
                    if (token == JsonTokenType.StartObject || token == JsonTokenType.StartArray)
                    {
                        if (!reader.TrySkip())
                        {
                            if (isFinalBlock)
                                throw new JsonException("Unexpected end of projection snapshot JSON.");
                            return false;
                        }
                    }
                    return true;

                default:
                    throw new JsonException("Invalid projection snapshot parser state.");
            }
        }

        private static void SetPendingRootProperty(string? name, SnapshotState state)
        {
            switch (name)
            {
                case "tenantId":
                    if (state.SeenTenantId)
                        throw new JsonException("Projection snapshot contains duplicate 'tenantId'.");
                    state.SeenTenantId = true;
                    state.Pending = RootProperty.TenantId;
                    break;

                case "createdAtUtc":
                    if (state.SeenCreatedAtUtc)
                        throw new JsonException("Projection snapshot contains duplicate 'createdAtUtc'.");
                    state.SeenCreatedAtUtc = true;
                    state.Pending = RootProperty.CreatedAtUtc;
                    break;

                case "cursorOffset":
                    if (state.SeenCursorOffset)
                        throw new JsonException("Projection snapshot contains duplicate 'cursorOffset'.");
                    state.SeenCursorOffset = true;
                    state.Pending = RootProperty.CursorOffset;
                    break;

                case "files":
                    if (state.SeenFiles)
                        throw new JsonException("Projection snapshot contains duplicate 'files'.");
                    state.SeenFiles = true;
                    state.Pending = RootProperty.Files;
                    break;

                default:
                    state.Pending = RootProperty.Unknown;
                    break;
            }
        }

        private static int ToConsumed(long bytesConsumed) => checked((int)bytesConsumed);

        private sealed class SnapshotState
        {
            public ParseStage Stage { get; set; } = ParseStage.BeforeRoot;

            public RootProperty Pending { get; set; }

            public bool SeenTenantId { get; set; }

            public bool SeenCreatedAtUtc { get; set; }

            public bool SeenCursorOffset { get; set; }

            public bool SeenFiles { get; set; }

            public string? TenantId { get; set; }

            public DateTime CreatedAtUtc { get; set; }

            public long CursorOffset { get; set; }

            public int FileCount { get; set; }

            public ProjectionSnapshotSummary CreateSummary()
            {
                return new ProjectionSnapshotSummary(
                    TenantId ?? throw new JsonException("Projection snapshot is missing 'tenantId'."),
                    CreatedAtUtc,
                    CursorOffset,
                    FileCount);
            }
        }

        private enum ParseStage
        {
            BeforeRoot,
            InRoot,
            InFiles,
            AfterRoot
        }

        private enum RootProperty
        {
            None,
            TenantId,
            CreatedAtUtc,
            CursorOffset,
            Files,
            Unknown
        }

        private readonly struct ParseChunkResult
        {
            public ParseChunkResult(int consumed, bool complete)
            {
                Consumed = consumed;
                Complete = complete;
            }

            public int Consumed { get; }

            public bool Complete { get; }
        }
    }
}
