using System;
using System.Buffers.Binary;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using Xunit;

namespace Locus.Storage.Tests;

public sealed class ProjectionSnapshotBlocksTests
{
    private const int BlockSize = 1024 * 1024;
    private const int HeaderSize = 16;
    private const int BlockHeaderSize = 48;
    private const int ManifestPrefixSize = 16;
    private const int ManifestFixedSize = 64;
    private const int FooterPrefixSize = 28;
    private const int FooterSize = 60;
    private const int DigestSize = 32;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EncodeDecode_WhenMultipleBlocksAndCompressible_RoundTrips(bool compress)
    {
        var payload = CreatePayload(BlockSize * 2 + 123);
        var encoded = EncodeContainer(payload, compress: compress);

        var decoded = DecodeContainer(encoded);

        Assert.Equal(payload.Length, decoded.Length);
        Assert.True(payload.AsSpan().SequenceEqual(decoded));
        if (compress)
            Assert.True(encoded.Length < payload.Length);
        else
            Assert.True(encoded.Length > payload.Length);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EncodeDecode_WhenEmpty_RoundTrips(bool compress)
    {
        var encoded = EncodeContainer(Array.Empty<byte>(), compress: compress);

        Assert.Empty(DecodeContainer(encoded));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EncodeDecode_WhenCompressionModeVaries_ReturnsExpectedLogicalDigestAndMetadata(bool compress)
    {
        const string tenantId = "tenant-a";
        const long generation = 7;
        const long cursorOffset = 1234567890123L;
        const int fileCount = 11;
        var payload = CreatePayload(BlockSize + 333);
        using var sha = SHA256.Create();
        var expectedDigest = sha.ComputeHash(payload);

        using var input = new MemoryStream(payload, writable: false);
        using var output = new MemoryStream();
        var encoded = ProjectionSnapshotBlocks.Encode(
            input, output, tenantId, generation, cursorOffset, fileCount, compress, CancellationToken.None);

        Assert.Equal(generation, encoded.Generation);
        Assert.Equal(cursorOffset, encoded.CursorOffset);
        Assert.Equal(fileCount, encoded.FileCount);
        Assert.Equal(payload.Length, encoded.UncompressedLength);
        Assert.True(expectedDigest.AsSpan().SequenceEqual(encoded.FullDigest));

        using var source = new MemoryStream(output.ToArray(), writable: false);
        using var decodedOutput = new MemoryStream();
        var decoded = ProjectionSnapshotBlocks.Decode(source, decodedOutput, tenantId, CancellationToken.None);

        Assert.Equal(generation, decoded.Generation);
        Assert.Equal(cursorOffset, decoded.CursorOffset);
        Assert.Equal(fileCount, decoded.FileCount);
        Assert.Equal(payload.Length, decoded.UncompressedLength);
        Assert.True(expectedDigest.AsSpan().SequenceEqual(decoded.FullDigest));
        Assert.True(payload.AsSpan().SequenceEqual(decodedOutput.ToArray()));
    }

    [Fact]
    public void Decode_WhenTenantDiffers_ThrowsInvalidDataException()
    {
        var encoded = EncodeContainer(CreatePayload(1024), tenantId: "tenant-a");

        Assert.Throws<InvalidDataException>(() => DecodeContainer(encoded, tenantId: "tenant-b"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Decode_WhenContainerIsCorrupted_ThrowsInvalidDataException(bool compress)
    {
        var encoded = EncodeContainer(CreatePayload(4096), compress: compress);
        var layout = ReadLayout(encoded);
        var offsets = new[]
        {
            0,
            HeaderSize + 6,
            HeaderSize + 8,
            HeaderSize + 16,
            HeaderSize + BlockHeaderSize + 4,
            layout.ManifestOffset + 1,
            layout.ManifestOffset + 20,
            layout.FooterOffset,
            layout.FooterOffset + FooterPrefixSize,
            encoded.Length - 1,
        };

        foreach (var offset in offsets)
        {
            var tampered = (byte[])encoded.Clone();
            tampered[offset] ^= 0x5A;
            Assert.Throws<InvalidDataException>(() => DecodeContainer(tampered));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Decode_WhenContainerIsTruncated_ThrowsInvalidDataException(bool compress)
    {
        var encoded = EncodeContainer(CreatePayload(4096), compress: compress);
        var layout = ReadLayout(encoded);
        var lengths = new[]
        {
            0,
            1,
            HeaderSize - 1,
            HeaderSize,
            HeaderSize + BlockHeaderSize,
            encoded.Length / 2,
            layout.ManifestOffset - 1,
            layout.ManifestOffset,
            layout.ManifestOffset + layout.ManifestLength - 1,
            layout.FooterOffset,
            layout.FooterOffset + FooterPrefixSize,
            encoded.Length - 1,
        };

        foreach (var length in lengths)
        {
            var truncated = new byte[length];
            Buffer.BlockCopy(encoded, 0, truncated, 0, length);
            Assert.Throws<InvalidDataException>(() => DecodeContainer(truncated));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Decode_WhenContainerHasTrailingData_ThrowsInvalidDataException(bool compress)
    {
        var encoded = EncodeContainer(CreatePayload(1024), compress: compress);
        var extended = new byte[encoded.Length + 1];
        Buffer.BlockCopy(encoded, 0, extended, 0, encoded.Length);
        extended[encoded.Length] = 0x42;

        Assert.Throws<InvalidDataException>(() => DecodeContainer(extended));
    }

    [Fact]
    public void Decode_WhenCompressedBlockLastStoredByteHighBitFlipped_ThrowsInvalidDataException()
    {
        var encoded = EncodeContainer(CreatePayload(4096), compress: true);
        var layout = ReadLayout(encoded);
        Assert.True(layout.ManifestOffset > HeaderSize + BlockHeaderSize);

        var tampered = Clone(encoded);
        tampered[layout.ManifestOffset - 1] ^= 0x80;

        Assert.Throws<InvalidDataException>(() => DecodeContainer(tampered));
    }

    [Fact]
    public void Decode_WhenBlockOrManifestLengthsOverflow_ThrowsInvalidDataException()
    {
        const string tenantId = "tenant-a";
        var encoded = EncodeContainer(CreatePayload(2048), tenantId: tenantId);
        var layout = ReadLayout(encoded);
        var tenantLength = Encoding.UTF8.GetByteCount(tenantId);
        var manifest = layout.ManifestOffset;

        var badHeader = Clone(encoded);
        WriteInt32(badHeader, HeaderSize + 8, int.MaxValue);
        Assert.Throws<InvalidDataException>(() => DecodeContainer(badHeader));

        var badStored = Clone(encoded);
        WriteInt32(badStored, HeaderSize + 12, int.MaxValue);
        Assert.Throws<InvalidDataException>(() => DecodeContainer(badStored));

        AssertResealedMutationThrows(encoded, layout, manifest + 12, 4, int.MaxValue);

        var fixedOffset = manifest + ManifestPrefixSize + tenantLength;
        AssertResealedMutationThrows(encoded, layout, fixedOffset + 20, 4, int.MaxValue);
        AssertResealedMutationThrows(encoded, layout, fixedOffset + 24, 8, long.MaxValue);
        AssertResealedMutationThrows(encoded, layout, fixedOffset + ManifestFixedSize + 4, 4, int.MaxValue);
        AssertResealedMutationThrows(encoded, layout, layout.FooterOffset + 12, 8, long.MaxValue);
        AssertResealedMutationThrows(encoded, layout, layout.FooterOffset + 20, 8, long.MaxValue);
    }

    [Fact]
    public void Decode_WhenManifestMetadataIsInvalid_ThrowsInvalidDataException()
    {
        const string tenantId = "tenant-a";
        var encoded = EncodeContainer(CreatePayload(512), tenantId: tenantId);
        var layout = ReadLayout(encoded);
        var tenantLength = Encoding.UTF8.GetByteCount(tenantId);
        var manifest = layout.ManifestOffset;
        var fixedOffset = manifest + ManifestPrefixSize + tenantLength;

        var mutations = new (int Offset, int Size, long Value)[]
        {
            (fixedOffset, 8, 0),
            (fixedOffset + 8, 8, -1),
            (fixedOffset + 16, 4, -1),
            (fixedOffset + 20, 4, -1),
            (fixedOffset + 24, 8, -1),
        };
        foreach (var mutation in mutations)
            AssertResealedMutationThrows(encoded, layout, mutation.Offset, mutation.Size, mutation.Value);

        var badTenant = Clone(encoded);
        badTenant[manifest + ManifestPrefixSize] = 0xFF;
        Reseal(badTenant, layout.ManifestOffset, layout.ManifestLength);
        Assert.Throws<InvalidDataException>(() => DecodeContainer(badTenant));
    }

    [Fact]
    public void Encode_WhenDestinationFailsMidWrite_LeavesUndecodablePartialOutput()
    {
        var payload = CreatePayload(BlockSize * 2 + 7);
        using var input = new MemoryStream(payload, writable: false);
        var failing = new FailingWriteStream(4096);

        Assert.Throws<IOException>(() =>
            ProjectionSnapshotBlocks.Encode(input, failing, "tenant-a", 3, 99, 5, false, CancellationToken.None));

        var partial = failing.GetWrittenBytes();
        Assert.NotEmpty(partial);
        Assert.Throws<InvalidDataException>(() => DecodeContainer(partial));
    }

    [Fact]
    public void EncodeDecode_WhenCancellationRequested_ThrowsOperationCanceledException()
    {
        var payload = CreatePayload(128);
        var encoded = EncodeContainer(payload);
        var canceled = new CancellationToken(canceled: true);

        using (var input = new MemoryStream(payload, writable: false))
        using (var output = new MemoryStream())
        {
            Assert.Throws<OperationCanceledException>(() =>
                ProjectionSnapshotBlocks.Encode(input, output, "tenant-a", 1, 0, 0, false, canceled));
            Assert.Equal(0, output.Length);
        }

        using (var source = new MemoryStream(encoded, writable: false))
        using (var output = new MemoryStream())
        {
            Assert.Throws<OperationCanceledException>(() =>
                ProjectionSnapshotBlocks.Decode(source, output, "tenant-a", canceled));
            Assert.Equal(0, output.Length);
        }
    }

    private static byte[] EncodeContainer(
        byte[] json,
        string tenantId = "tenant-a",
        bool compress = false,
        CancellationToken ct = default)
    {
        using var input = new MemoryStream(json, writable: false);
        using var output = new MemoryStream();
        ProjectionSnapshotBlocks.Encode(input, output, tenantId, 7, 1234567890123L, 11, compress, ct);
        return output.ToArray();
    }

    private static byte[] DecodeContainer(
        byte[] container,
        string tenantId = "tenant-a",
        CancellationToken ct = default)
    {
        using var source = new MemoryStream(container, writable: false);
        using var output = new MemoryStream();
        ProjectionSnapshotBlocks.Decode(source, output, tenantId, ct);
        return output.ToArray();
    }

    private static byte[] CreatePayload(int length)
    {
        var payload = new byte[length];
        for (var i = 0; i < payload.Length; i++)
            payload[i] = (byte)('a' + (i % 7));
        return payload;
    }

    private static byte[] Clone(byte[] container)
    {
        return (byte[])container.Clone();
    }

    private static (int FooterOffset, int ManifestOffset, int ManifestLength) ReadLayout(byte[] container)
    {
        var footerOffset = container.Length - FooterSize;
        var manifestOffset = checked((int)BinaryPrimitives.ReadInt64LittleEndian(container.AsSpan(footerOffset + 12, 8)));
        var manifestLength = checked((int)BinaryPrimitives.ReadInt64LittleEndian(container.AsSpan(footerOffset + 20, 8)));
        return (footerOffset, manifestOffset, manifestLength);
    }

    private static void AssertResealedMutationThrows(
        byte[] encoded,
        (int FooterOffset, int ManifestOffset, int ManifestLength) layout,
        int offset,
        int size,
        long value)
    {
        var mutated = Clone(encoded);
        if (size == 4)
            WriteInt32(mutated, offset, checked((int)value));
        else
            WriteInt64(mutated, offset, value);
        Reseal(mutated, layout.ManifestOffset, layout.ManifestLength);
        Assert.Throws<InvalidDataException>(() => DecodeContainer(mutated));
    }

    private static void Reseal(byte[] container, int manifestOffset, int manifestLength)
    {
        var footerOffset = container.Length - FooterSize;
        using var hash = SHA256.Create();
        hash.TransformBlock(container, 0, HeaderSize, null, 0);
        var offset = HeaderSize;
        while (offset < manifestOffset)
        {
            var storedLength = BinaryPrimitives.ReadInt32LittleEndian(container.AsSpan(offset + 12, 4));
            hash.TransformBlock(container, offset, BlockHeaderSize + storedLength, null, 0);
            offset = checked(offset + BlockHeaderSize + storedLength);
        }
        hash.TransformBlock(container, manifestOffset, manifestLength, null, 0);
        hash.TransformBlock(container, footerOffset, FooterPrefixSize, null, 0);
        hash.TransformFinalBlock(Array.Empty<byte>(), 0, 0);
        var digest = hash.Hash ?? throw new InvalidOperationException("Hash unavailable.");
        Buffer.BlockCopy(digest, 0, container, footerOffset + FooterPrefixSize, DigestSize);
    }

    private static void WriteInt32(byte[] buffer, int offset, int value)
    {
        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(offset, 4), value);
    }

    private static void WriteInt64(byte[] buffer, int offset, long value)
    {
        BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(offset, 8), value);
    }

    private sealed class FailingWriteStream : Stream
    {
        private readonly MemoryStream _inner = new MemoryStream();
        private int _remaining;

        internal FailingWriteStream(int failAfterBytes)
        {
            _remaining = failAfterBytes;
        }

        internal byte[] GetWrittenBytes() => _inner.ToArray();

        public override bool CanRead => false;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override long Length => _inner.Length;

        public override long Position
        {
            get => _inner.Position;
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            throw new NotSupportedException();
        }

        public override long Seek(long offset, SeekOrigin origin)
        {
            throw new NotSupportedException();
        }

        public override void SetLength(long value)
        {
            throw new NotSupportedException();
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
            if (_remaining <= 0)
                throw new IOException("Simulated write failure.");
            if (count > _remaining)
            {
                _inner.Write(buffer, offset, _remaining);
                _remaining = 0;
                throw new IOException("Simulated write failure.");
            }

            _inner.Write(buffer, offset, count);
            _remaining -= count;
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
                _inner.Dispose();
            base.Dispose(disposing);
        }
    }
}
