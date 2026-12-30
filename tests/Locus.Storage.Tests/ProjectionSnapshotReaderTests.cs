using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Locus.Storage.Data;
using Xunit;

namespace Locus.Storage.Tests;

public sealed class ProjectionSnapshotReaderTests
{
    private static readonly JsonSerializerOptions DefaultOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    [Fact]
    public async Task ReadAsync_WhenShortReadsAndBomAndFilesFirst_StreamsRowsAndSummary()
    {
        var first = CreateFile("file-1");
        var second = CreateFile("file-2");
        var json = "{\"ignored\":{\"nested\":[1,2,3]},\"files\":["
            + JsonSerializer.Serialize(first, DefaultOptions) + ","
            + JsonSerializer.Serialize(second, DefaultOptions)
            + "],\"cursorOffset\":1234567890123,\"tenantId\":\"tenant-a\",\"createdAtUtc\":\"2026-01-02T03:04:05Z\"}";

        var payload = WithBom(Encoding.UTF8.GetBytes(json));
        var rows = new List<FileMetadata>();
        using var stream = new ChunkedReadStream(payload, chunkSize: 1);

        var summary = await ProjectionSnapshotReader.ReadAsync(stream, DefaultOptions, rows.Add, CancellationToken.None);

        Assert.Equal("tenant-a", summary.TenantId);
        Assert.Equal(1234567890123L, summary.CursorOffset);
        Assert.Equal(new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc), summary.CreatedAtUtc);
        Assert.Equal(2, summary.FileCount);
        Assert.Equal(2, rows.Count);
        Assert.Equal("file-1", rows[0].FileKey);
        Assert.Equal("file-2", rows[1].FileKey);
    }

    [Fact]
    public async Task ReadAsync_WhenLargeUnicodeRowSpansBuffers_DeserializesCompleteRow()
    {
        var unicodeText = string.Concat(Enumerable.Repeat("汉字😀", 20000));
        var options = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        };
        var file = CreateFile("unicode-row", unicodeText);
        var json = CreateSnapshotJson("tenant-unicode", 9876543210L, new[] { file }, new DateTime(2026, 5, 6, 7, 8, 9, DateTimeKind.Utc), options);
        Assert.True(Encoding.UTF8.GetByteCount(json) > 64 * 1024);

        var rows = new List<FileMetadata>();
        using var stream = new ChunkedReadStream(Encoding.UTF8.GetBytes(json), chunkSize: 257);

        var summary = await ProjectionSnapshotReader.ReadAsync(stream, options, rows.Add, CancellationToken.None);

        var row = Assert.Single(rows);
        Assert.Equal("unicode-row", row.FileKey);
        Assert.Equal(unicodeText, row.PhysicalPath);
        Assert.Equal("tenant-unicode", summary.TenantId);
        Assert.Equal(9876543210L, summary.CursorOffset);
        Assert.Equal(1, summary.FileCount);
    }

    [Fact]
    public async Task ReadAsync_WhenCallbackNull_CountsRowsWithoutDeserializingRowDto()
    {
        const string json = "{\"files\":[{\"fileKey\":{\"nested\":true}},{\"fileKey\":\"file-2\"}],\"tenantId\":\"tenant-summary\",\"cursorOffset\":77,\"createdAtUtc\":\"2026-02-03T04:05:06Z\"}";
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));

        var summary = await ProjectionSnapshotReader.ReadAsync(stream, DefaultOptions, null, CancellationToken.None);

        Assert.Equal("tenant-summary", summary.TenantId);
        Assert.Equal(77L, summary.CursorOffset);
        Assert.Equal(2, summary.FileCount);
        Assert.Equal(new DateTime(2026, 2, 3, 4, 5, 6, DateTimeKind.Utc), summary.CreatedAtUtc);
    }

    [Fact]
    public async Task ReadAsync_WhenFilesEmptyAndCreatedAtMissing_ReturnsDefaults()
    {
        const string json = "{\"tenantId\":\"tenant-empty\",\"cursorOffset\":0,\"files\":[]}";
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));

        var summary = await ProjectionSnapshotReader.ReadAsync(stream, DefaultOptions, null, CancellationToken.None);

        Assert.Equal("tenant-empty", summary.TenantId);
        Assert.Equal(0L, summary.CursorOffset);
        Assert.Equal(0, summary.FileCount);
        Assert.Equal(default, summary.CreatedAtUtc);
    }

    [Fact]
    public async Task ReadAsync_WhenStreamIsEmpty_ThrowsJsonException()
    {
        using var stream = new MemoryStream(Array.Empty<byte>());

        await Assert.ThrowsAnyAsync<JsonException>(async () =>
            await ProjectionSnapshotReader.ReadAsync(stream, DefaultOptions, null, CancellationToken.None));
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("\uFEFF")]
    [InlineData("null")]
    [InlineData("[]")]
    [InlineData("42")]
    [InlineData("{")]
    [InlineData("{}")]
    [InlineData("{\"cursorOffset\":1,\"files\":[]}")]
    [InlineData("{\"tenantId\":\"t\",\"files\":[]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1}")]
    [InlineData("{\"tenantId\":\"a\",\"tenantId\":\"b\",\"cursorOffset\":1,\"files\":[]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"cursorOffset\":2,\"files\":[]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":[],\"files\":[]}")]
    [InlineData("{\"tenantId\":\"t\",\"createdAtUtc\":\"2026-01-01T00:00:00Z\",\"createdAtUtc\":\"2026-01-02T00:00:00Z\",\"cursorOffset\":1,\"files\":[]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":null}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":{}}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":[null]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":[1]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":[[]]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":[\"x\"]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":[{\"fileKey\":}]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":[{\"fileKey\":\"a\"}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":[]} {}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":[]} 1")]
    [InlineData("{\"tenantId\":1,\"cursorOffset\":1,\"files\":[]}")]
    [InlineData("{\"tenantId\":null,\"cursorOffset\":1,\"files\":[]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":\"1\",\"files\":[]}")]
    [InlineData("{\"tenantId\":\"t\",\"createdAtUtc\":null,\"cursorOffset\":1,\"files\":[]}")]
    [InlineData("{\"tenantId\":\"t\",\"createdAtUtc\":\"not-a-date\",\"cursorOffset\":1,\"files\":[]}")]
    [InlineData("{\"tenantId\":\"t\",\"cursorOffset\":1,\"files\":[],}")]
    [InlineData("{\"tenantId\":\"t")]
    public async Task ReadAsync_WhenInputMalformedOrInvalid_ThrowsJsonException(string json)
    {
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));

        await Assert.ThrowsAnyAsync<JsonException>(async () =>
            await ProjectionSnapshotReader.ReadAsync(stream, DefaultOptions, null, CancellationToken.None));
    }

    [Fact]
    public async Task ReadAsync_WhenTokenAlreadyCancelled_ThrowsOperationCanceledException()
    {
        var json = CreateSnapshotJson("tenant-cancel", 1L, Array.Empty<FileMetadata>());
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await ProjectionSnapshotReader.ReadAsync(stream, DefaultOptions, null, cts.Token));
    }

    [Fact]
    public async Task ReadAsync_WhenCancellationOccursDuringRead_PropagatesCancellation()
    {
        var json = CreateSnapshotJson("tenant-cancel", 1L, Array.Empty<FileMetadata>());
        using var cts = new CancellationTokenSource();
        using var stream = new ChunkedReadStream(Encoding.UTF8.GetBytes(json), chunkSize: 4, cts);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await ProjectionSnapshotReader.ReadAsync(stream, DefaultOptions, null, cts.Token));
    }

    [Fact]
    public async Task ReadAsync_WhenCallbackThrows_PropagatesCallbackException()
    {
        var json = CreateSnapshotJson("tenant-sink", 1L, new[] { CreateFile("file-1") });
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await ProjectionSnapshotReader.ReadAsync(
                stream,
                DefaultOptions,
                _ => throw new InvalidOperationException("callback failed"),
                CancellationToken.None));

        Assert.Equal("callback failed", exception.Message);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReadAsync_WhenCompleteRowExceedsRowLimit_ThrowsBeforeCallback(bool invokeCallback)
    {
        var file = CreateFile("oversized", new string('a', 512));
        var json = CreateSnapshotJson("tenant-row-limit", 1L, new[] { file });
        var callbackCalls = 0;
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));

        await Assert.ThrowsAnyAsync<JsonException>(async () =>
            await ProjectionSnapshotReader.ReadAsync(
                stream,
                DefaultOptions,
                invokeCallback ? _ => callbackCalls++ : null,
                CancellationToken.None,
                maxRowBytes: 256,
                framingAllowanceBytes: 4096));

        Assert.Equal(0, callbackCalls);
    }

    [Fact]
    public async Task ReadAsync_WhenUnterminatedTokenExceedsBufferLimit_ThrowsJsonException()
    {
        var json = "{\"files\":[{\"fileKey\":\"" + new string('a', 4096);
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));

        await Assert.ThrowsAnyAsync<JsonException>(async () =>
            await ProjectionSnapshotReader.ReadAsync(
                stream,
                DefaultOptions,
                null,
                CancellationToken.None,
                maxRowBytes: 256,
                framingAllowanceBytes: 64));
    }

    private static FileMetadata CreateFile(string fileKey, string? physicalPath = null)
    {
        return new FileMetadata
        {
            FileKey = fileKey,
            TenantId = "tenant-a",
            VolumeId = "volume-1",
            PhysicalPath = physicalPath ?? "/data/" + fileKey,
            DirectoryPath = "/data",
            FileSize = 1234,
            CreatedAt = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc),
            RetryCount = 0,
        };
    }

    private static string CreateSnapshotJson(
        string tenantId,
        long cursorOffset,
        FileMetadata[] files,
        DateTime? createdAtUtc = null,
        JsonSerializerOptions? options = null)
    {
        var jsonOptions = options ?? DefaultOptions;
        var fileJson = new List<string>(files.Length);
        foreach (var file in files)
            fileJson.Add(JsonSerializer.Serialize(file, jsonOptions));

        var createdAtJson = createdAtUtc.HasValue
            ? "\"createdAtUtc\":" + JsonSerializer.Serialize(createdAtUtc.Value, jsonOptions) + ","
            : string.Empty;

        return "{\"tenantId\":" + JsonSerializer.Serialize(tenantId, jsonOptions)
            + ",\"cursorOffset\":" + cursorOffset.ToString(CultureInfo.InvariantCulture)
            + "," + createdAtJson
            + "\"files\":[" + string.Join(",", fileJson) + "]}";
    }

    private static byte[] WithBom(byte[] payload)
    {
        var result = new byte[payload.Length + 3];
        result[0] = 0xEF;
        result[1] = 0xBB;
        result[2] = 0xBF;
        Buffer.BlockCopy(payload, 0, result, 3, payload.Length);
        return result;
    }

    private sealed class ChunkedReadStream : Stream
    {
        private readonly byte[] _data;
        private readonly int _chunkSize;
        private readonly CancellationTokenSource? _cancelAfterFirstRead;
        private int _position;
        private bool _cancelled;

        public ChunkedReadStream(byte[] data, int chunkSize, CancellationTokenSource? cancelAfterFirstRead = null)
        {
            _data = data;
            _chunkSize = chunkSize;
            _cancelAfterFirstRead = cancelAfterFirstRead;
        }

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => _position;
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            var remaining = _data.Length - _position;
            if (remaining <= 0)
                return 0;

            var toCopy = Math.Min(Math.Min(count, _chunkSize), remaining);
            Buffer.BlockCopy(_data, _position, buffer, offset, toCopy);
            _position += toCopy;
            return toCopy;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var read = Read(buffer, offset, count);
            if (_cancelAfterFirstRead is not null && !_cancelled)
            {
                _cancelled = true;
                _cancelAfterFirstRead.Cancel();
            }

            return Task.FromResult(read);
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
