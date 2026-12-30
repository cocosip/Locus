using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using Locus.Core.Validation;

namespace Locus.Storage
{
    internal static class ProjectionSnapshotBlocks
    {
        private const int BlockSize = 1024 * 1024;
        private const int MaxCompressedBlockSize = BlockSize + 64 * 1024;
        private const int MaxTenantIdBytes = 4096;
        private const ushort SchemaVersion = 2;
        private const ushort FlagCompressed = 1;
        private const ushort KnownFlags = FlagCompressed;
        private const int HeaderSize = 16;
        private const int BlockHeaderSize = 48;
        private const int ManifestPrefixSize = 16;
        private const int ManifestFixedSize = 64;
        private const int ManifestEntrySize = 40;
        // Hard cap: 262,144 entries * 40 bytes = 10 MiB, supporting 256 GiB of 1 MiB blocks while bounding manifest buffers.
        private const int MaxManifestEntries = 262144;
        private const int MaxManifestBytes = MaxManifestEntries * ManifestEntrySize;
        private const int FooterPrefixSize = 28;
        private const int FooterSize = 60;
        private const int DigestSize = 32;
        private const int CopyBufferSize = 64 * 1024;

        // Little-endian ASCII magics: "LSPB2HDR", "LSPB2MAN", "LSPB2END", "BLK2".
        private const ulong HeaderMagic = 0x524448324250534CUL;
        private const ulong ManifestMagic = 0x4E414D324250534CUL;
        private const ulong FooterMagic = 0x444E45324250534CUL;
        private const uint BlockMagic = 0x324B4C42U;

        private static readonly byte[] EmptyBytes = Array.Empty<byte>();
        private static readonly Encoding StrictUtf8 = new UTF8Encoding(false, true);

        internal sealed class SnapshotBlockResult
        {
            internal SnapshotBlockResult(
                long generation,
                long cursorOffset,
                int fileCount,
                long uncompressedLength,
                byte[] fullDigest)
            {
                Generation = generation;
                CursorOffset = cursorOffset;
                FileCount = fileCount;
                UncompressedLength = uncompressedLength;
                FullDigest = fullDigest;
            }

            internal long Generation { get; }

            internal long CursorOffset { get; }

            internal int FileCount { get; }

            internal long UncompressedLength { get; }

            internal byte[] FullDigest { get; }
        }

        internal static SnapshotBlockResult Encode(
            Stream json,
            Stream destination,
            string tenantId,
            long generation,
            long cursorOffset,
            int fileCount,
            bool compress,
            CancellationToken ct)
        {
            if (json is null)
                throw new ArgumentNullException(nameof(json));
            if (destination is null)
                throw new ArgumentNullException(nameof(destination));

            TenantIdValidator.Validate(tenantId, nameof(tenantId));
            if (generation <= 0)
                throw new ArgumentOutOfRangeException(nameof(generation), "Generation must be positive.");
            if (cursorOffset < 0)
                throw new ArgumentOutOfRangeException(nameof(cursorOffset), "Cursor offset cannot be negative.");
            if (fileCount < 0)
                throw new ArgumentOutOfRangeException(nameof(fileCount), "File count cannot be negative.");

            var tenantBytes = StrictUtf8.GetBytes(tenantId);
            if (tenantBytes.Length == 0 || tenantBytes.Length > MaxTenantIdBytes)
                throw new ArgumentException($"Tenant id must be between 1 and {MaxTenantIdBytes} UTF-8 bytes.", nameof(tenantId));

            ct.ThrowIfCancellationRequested();

            var flags = compress ? FlagCompressed : (ushort)0;
            long bytesWritten = 0;
            var blockBuffer = ArrayPool<byte>.Shared.Rent(BlockSize);
            var header = new byte[HeaderSize];
            var blockHeader = new byte[BlockHeaderSize];
            var entry = new byte[ManifestEntrySize];
            var blockDigest = new byte[DigestSize];
            var fullDigest = new byte[DigestSize];
            var manifestPrefix = new byte[ManifestPrefixSize];
            var manifestFixed = new byte[ManifestFixedSize];
            var footer = new byte[FooterSize];
            var entries = new MemoryStream();
            MemoryStream? compressed = null;
            SHA256? fullHash = null;
            SHA256? blockHash = null;
            SHA256? footerHash = null;

            try
            {
                fullHash = SHA256.Create();
                blockHash = SHA256.Create();
                footerHash = SHA256.Create();

                WriteUInt64(header, 0, HeaderMagic);
                WriteUInt16(header, 8, SchemaVersion);
                WriteUInt16(header, 10, flags);
                WriteUInt32(header, 12, 0);
                WriteEncoded(destination, header, 0, HeaderSize, ref bytesWritten, ct);
                footerHash.TransformBlock(header, 0, HeaderSize, null, 0);

                var totalUncompressedLength = 0L;
                var blockCount = 0;

                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    var uncompressedLength = ReadBlock(json, blockBuffer, BlockSize, ct);
                    if (uncompressedLength == 0)
                        break;

                    ComputeHash(blockHash, blockBuffer, uncompressedLength, blockDigest);

                    int storedLength;
                    byte[] storedBuffer;
                    if (compress)
                    {
                        if (compressed == null)
                            compressed = new MemoryStream();
                        compressed.SetLength(0);
                        compressed.Position = 0;

                        using (var deflate = new DeflateStream(compressed, CompressionLevel.Optimal, leaveOpen: true))
                        {
                            var offset = 0;
                            while (offset < uncompressedLength)
                            {
                                ct.ThrowIfCancellationRequested();
                                var count = Math.Min(CopyBufferSize, uncompressedLength - offset);
                                deflate.Write(blockBuffer, offset, count);
                                offset += count;
                            }
                        }

                        storedLength = checked((int)compressed.Length);
                        if (storedLength <= 0 || storedLength > MaxCompressedBlockSize)
                            throw new InvalidDataException("Compressed projection snapshot block exceeds the supported size.");
                        storedBuffer = compressed.GetBuffer();
                    }
                    else
                    {
                        storedLength = uncompressedLength;
                        storedBuffer = blockBuffer;
                    }

                    WriteBlockHeader(blockHeader, flags, uncompressedLength, storedLength, blockDigest);
                    WriteEncoded(destination, blockHeader, 0, BlockHeaderSize, ref bytesWritten, ct);
                    footerHash.TransformBlock(blockHeader, 0, BlockHeaderSize, null, 0);
                    WriteEncoded(destination, storedBuffer, 0, storedLength, ref bytesWritten, ct);
                    footerHash.TransformBlock(storedBuffer, 0, storedLength, null, 0);

                    fullHash.TransformBlock(blockBuffer, 0, uncompressedLength, null, 0);
                    totalUncompressedLength = AddLength(totalUncompressedLength, uncompressedLength, "uncompressed length");
                    blockCount = AddCount(blockCount, 1, "block count");

                    WriteEntry(entry, uncompressedLength, storedLength, blockDigest);
                    if (blockCount > MaxManifestEntries || entries.Length + ManifestEntrySize > MaxManifestBytes)
                        throw new InvalidDataException("Projection snapshot block manifest exceeds the maximum supported entry count.");
                    entries.Write(entry, 0, ManifestEntrySize);
                }

                fullHash.TransformFinalBlock(EmptyBytes, 0, 0);
                CopyHash(fullHash, fullDigest, 0);

                var manifestOffset = bytesWritten;
                var manifestLength = 0L;

                WriteUInt64(manifestPrefix, 0, ManifestMagic);
                WriteUInt16(manifestPrefix, 8, SchemaVersion);
                WriteUInt16(manifestPrefix, 10, flags);
                WriteInt32(manifestPrefix, 12, tenantBytes.Length);
                WriteManifestEncoded(destination, manifestPrefix, 0, ManifestPrefixSize, footerHash, ref bytesWritten, ref manifestLength, ct);
                WriteManifestEncoded(destination, tenantBytes, 0, tenantBytes.Length, footerHash, ref bytesWritten, ref manifestLength, ct);

                WriteInt64(manifestFixed, 0, generation);
                WriteInt64(manifestFixed, 8, cursorOffset);
                WriteInt32(manifestFixed, 16, fileCount);
                WriteInt32(manifestFixed, 20, blockCount);
                WriteInt64(manifestFixed, 24, totalUncompressedLength);
                Buffer.BlockCopy(fullDigest, 0, manifestFixed, 32, DigestSize);
                WriteManifestEncoded(destination, manifestFixed, 0, ManifestFixedSize, footerHash, ref bytesWritten, ref manifestLength, ct);

                var entryBuffer = entries.GetBuffer();
                var entryBytes = checked((int)entries.Length);
                var entryOffset = 0;
                while (entryOffset < entryBytes)
                {
                    var count = Math.Min(CopyBufferSize, entryBytes - entryOffset);
                    WriteManifestEncoded(destination, entryBuffer, entryOffset, count, footerHash, ref bytesWritten, ref manifestLength, ct);
                    entryOffset += count;
                }

                WriteUInt64(footer, 0, FooterMagic);
                WriteUInt16(footer, 8, SchemaVersion);
                WriteUInt16(footer, 10, 0);
                WriteInt64(footer, 12, manifestOffset);
                WriteInt64(footer, 20, manifestLength);
                footerHash.TransformBlock(footer, 0, FooterPrefixSize, null, 0);
                footerHash.TransformFinalBlock(EmptyBytes, 0, 0);
                CopyHash(footerHash, footer, FooterPrefixSize);
                WriteEncoded(destination, footer, 0, FooterSize, ref bytesWritten, ct);

                return new SnapshotBlockResult(
                    generation,
                    cursorOffset,
                    fileCount,
                    totalUncompressedLength,
                    fullDigest);
            }
            finally
            {
                entries.Dispose();
                compressed?.Dispose();
                fullHash?.Dispose();
                blockHash?.Dispose();
                footerHash?.Dispose();
                ArrayPool<byte>.Shared.Return(blockBuffer);
            }
        }

        internal static SnapshotBlockResult Decode(
            Stream source,
            Stream jsonDestination,
            string tenantId,
            CancellationToken ct)
        {
            if (source is null)
                throw new ArgumentNullException(nameof(source));
            if (jsonDestination is null)
                throw new ArgumentNullException(nameof(jsonDestination));

            TenantIdValidator.Validate(tenantId, nameof(tenantId));
            ct.ThrowIfCancellationRequested();

            var blockBuffer = ArrayPool<byte>.Shared.Rent(BlockSize);
            var header = new byte[HeaderSize];
            var prefix = new byte[8];
            var blockHeader = new byte[BlockHeaderSize];
            var blockDigest = new byte[DigestSize];
            var entry = new byte[ManifestEntrySize];
            var manifestEntry = new byte[ManifestEntrySize];
            var recordedEntry = new byte[ManifestEntrySize];
            var manifestRest = new byte[8];
            var manifestFixed = new byte[ManifestFixedSize];
            var fullDigest = new byte[DigestSize];
            var footerPrefix = new byte[FooterPrefixSize];
            var expectedFooterHash = new byte[DigestSize];
            var extraByte = new byte[1];
            var trailingByte = new byte[1];
            var recordedEntries = new MemoryStream();
            SHA256? fullHash = null;
            SHA256? blockHash = null;
            SHA256? footerHash = null;

            try
            {
                fullHash = SHA256.Create();
                blockHash = SHA256.Create();
                footerHash = SHA256.Create();

                ReadExact(source, header, 0, HeaderSize, ct);
                footerHash.TransformBlock(header, 0, HeaderSize, null, 0);
                if (ReadUInt64(header, 0) != HeaderMagic
                    || ReadUInt16(header, 8) != SchemaVersion
                    || ReadUInt32(header, 12) != 0)
                {
                    throw new InvalidDataException("Projection snapshot block container header is invalid or unsupported.");
                }

                var flags = ReadUInt16(header, 10);
                if ((flags & ~KnownFlags) != 0)
                    throw new InvalidDataException("Projection snapshot block container flags are invalid.");
                var compressedContainer = (flags & FlagCompressed) != 0;

                var expectedManifestOffset = (long)HeaderSize;
                var totalUncompressedLength = 0L;
                var blockCount = 0;
                var manifestBytesRead = 8L;

                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    ReadExact(source, prefix, 0, prefix.Length, ct);

                    if (ReadUInt64(prefix, 0) == ManifestMagic)
                    {
                        footerHash.TransformBlock(prefix, 0, prefix.Length, null, 0);
                        break;
                    }

                    if (ReadUInt32(prefix, 0) != BlockMagic
                        || ReadUInt16(prefix, 4) != SchemaVersion
                        || ReadUInt16(prefix, 6) != flags)
                    {
                        throw new InvalidDataException("Projection snapshot block frame header is invalid.");
                    }

                    Buffer.BlockCopy(prefix, 0, blockHeader, 0, prefix.Length);
                    ReadExact(source, blockHeader, prefix.Length, BlockHeaderSize - prefix.Length, ct);
                    footerHash.TransformBlock(blockHeader, 0, BlockHeaderSize, null, 0);

                    var uncompressedLength = ReadInt32(blockHeader, 8);
                    var storedLength = ReadInt32(blockHeader, 12);
                    if (uncompressedLength <= 0 || uncompressedLength > BlockSize)
                        throw new InvalidDataException("Projection snapshot block uncompressed length is out of bounds.");
                    if (storedLength <= 0 || storedLength > MaxCompressedBlockSize)
                        throw new InvalidDataException("Projection snapshot block stored length is out of bounds.");
                    if (!compressedContainer && storedLength != uncompressedLength)
                        throw new InvalidDataException("Uncompressed projection snapshot block length does not match its stored length.");

                    if (compressedContainer)
                    {
                        var bounded = new BoundedReadStream(source, storedLength, footerHash, ct);
                        using (var deflate = new DeflateStream(bounded, CompressionMode.Decompress, leaveOpen: true))
                        {
                            var total = 0;
                            while (total < uncompressedLength)
                            {
                                ct.ThrowIfCancellationRequested();
                                var read = deflate.Read(blockBuffer, total, uncompressedLength - total);
                                if (read <= 0)
                                    break;
                                total += read;
                            }

                            if (total != uncompressedLength)
                                throw new InvalidDataException("Compressed projection snapshot block length does not match its declared length.");

                            ct.ThrowIfCancellationRequested();
                            if (deflate.Read(extraByte, 0, 1) != 0)
                                throw new InvalidDataException("Compressed projection snapshot block exceeds its declared length.");
                        }

                        if (bounded.Remaining != 0)
                            throw new InvalidDataException("Compressed projection snapshot block has trailing or truncated bytes.");
                    }
                    else
                    {
                        ReadHashedExact(source, blockBuffer, 0, uncompressedLength, footerHash, ct);
                    }

                    ComputeHash(blockHash, blockBuffer, uncompressedLength, blockDigest);
                    if (!FixedEquals(blockDigest, 0, blockHeader, 16, DigestSize))
                        throw new InvalidDataException("Projection snapshot block hash mismatch.");

                    fullHash.TransformBlock(blockBuffer, 0, uncompressedLength, null, 0);
                    WriteOutput(jsonDestination, blockBuffer, 0, uncompressedLength, ct);

                    WriteEntry(entry, uncompressedLength, storedLength, blockDigest);
                    if (blockCount >= MaxManifestEntries || recordedEntries.Length + ManifestEntrySize > MaxManifestBytes)
                        throw new InvalidDataException("Projection snapshot block manifest exceeds the maximum supported entry count.");
                    recordedEntries.Write(entry, 0, ManifestEntrySize);

                    totalUncompressedLength = AddLength(totalUncompressedLength, uncompressedLength, "uncompressed length");
                    blockCount = AddCount(blockCount, 1, "block count");
                    expectedManifestOffset = AddLength(expectedManifestOffset, BlockHeaderSize + (long)storedLength, "manifest offset");
                }

                ReadManifestExact(source, manifestRest, 0, manifestRest.Length, footerHash, ref manifestBytesRead, ct);
                if (ReadUInt16(manifestRest, 0) != SchemaVersion)
                    throw new InvalidDataException("Projection snapshot block manifest version is unsupported.");
                if (ReadUInt16(manifestRest, 2) != flags)
                    throw new InvalidDataException("Projection snapshot block manifest flags do not match the container.");
                var tenantByteLength = ReadInt32(manifestRest, 4);
                if (tenantByteLength <= 0 || tenantByteLength > MaxTenantIdBytes)
                    throw new InvalidDataException("Projection snapshot block manifest tenant length is out of bounds.");

                var tenantBytes = new byte[tenantByteLength];
                ReadManifestExact(source, tenantBytes, 0, tenantBytes.Length, footerHash, ref manifestBytesRead, ct);
                string manifestTenantId;
                try
                {
                    manifestTenantId = StrictUtf8.GetString(tenantBytes);
                }
                catch (DecoderFallbackException ex)
                {
                    throw new InvalidDataException("Projection snapshot block manifest tenant is not valid UTF-8.", ex);
                }

                if (!string.Equals(manifestTenantId, tenantId, StringComparison.Ordinal))
                    throw new InvalidDataException("Projection snapshot block manifest tenant does not match the expected tenant.");

                ReadManifestExact(source, manifestFixed, 0, manifestFixed.Length, footerHash, ref manifestBytesRead, ct);
                var manifestGeneration = ReadInt64(manifestFixed, 0);
                var manifestCursorOffset = ReadInt64(manifestFixed, 8);
                var manifestFileCount = ReadInt32(manifestFixed, 16);
                if (manifestGeneration <= 0)
                    throw new InvalidDataException("Projection snapshot block manifest generation must be positive.");
                if (manifestCursorOffset < 0)
                    throw new InvalidDataException("Projection snapshot block manifest cursor cannot be negative.");
                if (manifestFileCount < 0)
                    throw new InvalidDataException("Projection snapshot block manifest file count cannot be negative.");
                var manifestBlockCount = ReadInt32(manifestFixed, 20);
                if (manifestBlockCount < 0)
                    throw new InvalidDataException("Projection snapshot block manifest block count cannot be negative.");
                if (manifestBlockCount > MaxManifestEntries)
                    throw new InvalidDataException("Projection snapshot block manifest block count exceeds the maximum supported entry count.");
                var manifestTotalLength = ReadInt64(manifestFixed, 24);
                if (manifestTotalLength < 0)
                    throw new InvalidDataException("Projection snapshot block manifest total length cannot be negative.");

                fullHash.TransformFinalBlock(EmptyBytes, 0, 0);
                CopyHash(fullHash, fullDigest, 0);
                if (!FixedEquals(fullDigest, 0, manifestFixed, 32, DigestSize))
                    throw new InvalidDataException("Projection snapshot block full digest mismatch.");
                if (manifestBlockCount != blockCount)
                    throw new InvalidDataException("Projection snapshot block manifest count does not match the container.");
                if (manifestTotalLength != totalUncompressedLength)
                    throw new InvalidDataException("Projection snapshot block manifest total length does not match the container.");

                long expectedManifestLength;
                try
                {
                    expectedManifestLength = checked(
                        (long)ManifestPrefixSize
                        + tenantByteLength
                        + ManifestFixedSize
                        + (long)manifestBlockCount * ManifestEntrySize);
                }
                catch (OverflowException ex)
                {
                    throw new InvalidDataException("Projection snapshot block manifest length overflowed.", ex);
                }

                recordedEntries.Position = 0;
                for (var i = 0; i < manifestBlockCount; i++)
                {
                    ct.ThrowIfCancellationRequested();
                    ReadManifestExact(source, manifestEntry, 0, ManifestEntrySize, footerHash, ref manifestBytesRead, ct);
                    ReadExact(recordedEntries, recordedEntry, 0, ManifestEntrySize, ct);
                    if (!FixedEquals(manifestEntry, 0, recordedEntry, 0, ManifestEntrySize))
                        throw new InvalidDataException("Projection snapshot block manifest entry does not match the container.");
                }

                if (manifestBytesRead != expectedManifestLength)
                    throw new InvalidDataException("Projection snapshot block manifest length mismatch.");

                ReadExact(source, footerPrefix, 0, footerPrefix.Length, ct);
                ReadExact(source, expectedFooterHash, 0, expectedFooterHash.Length, ct);
                if (ReadUInt64(footerPrefix, 0) != FooterMagic
                    || ReadUInt16(footerPrefix, 8) != SchemaVersion
                    || ReadUInt16(footerPrefix, 10) != 0)
                {
                    throw new InvalidDataException("Projection snapshot block container footer is invalid.");
                }

                var manifestOffset = ReadInt64(footerPrefix, 12);
                var manifestLength = ReadInt64(footerPrefix, 20);
                if (manifestOffset != expectedManifestOffset)
                    throw new InvalidDataException("Projection snapshot block manifest offset does not match the container layout.");
                if (manifestLength != manifestBytesRead)
                    throw new InvalidDataException("Projection snapshot block manifest length does not match the footer.");

                footerHash.TransformBlock(footerPrefix, 0, footerPrefix.Length, null, 0);
                footerHash.TransformFinalBlock(EmptyBytes, 0, 0);
                CopyHash(footerHash, blockDigest, 0);
                if (!FixedEquals(blockDigest, 0, expectedFooterHash, 0, DigestSize))
                    throw new InvalidDataException("Projection snapshot block footer hash mismatch.");

                ct.ThrowIfCancellationRequested();
                if (source.Read(trailingByte, 0, 1) != 0)
                    throw new InvalidDataException("Projection snapshot block container has trailing bytes.");
                ct.ThrowIfCancellationRequested();

                return new SnapshotBlockResult(
                    manifestGeneration,
                    manifestCursorOffset,
                    manifestFileCount,
                    manifestTotalLength,
                    fullDigest);
            }
            finally
            {
                recordedEntries.Dispose();
                fullHash?.Dispose();
                blockHash?.Dispose();
                footerHash?.Dispose();
                ArrayPool<byte>.Shared.Return(blockBuffer);
            }
        }

        private static int ReadBlock(Stream stream, byte[] buffer, int maxBytes, CancellationToken ct)
        {
            var offset = 0;
            while (offset < maxBytes)
            {
                ct.ThrowIfCancellationRequested();
                var read = stream.Read(buffer, offset, maxBytes - offset);
                if (read <= 0)
                    break;
                offset += read;
            }

            ct.ThrowIfCancellationRequested();
            return offset;
        }

        private static void ReadExact(Stream stream, byte[] buffer, int offset, int count, CancellationToken ct)
        {
            while (count > 0)
            {
                ct.ThrowIfCancellationRequested();
                var read = stream.Read(buffer, offset, count);
                if (read <= 0)
                    throw new InvalidDataException("Projection snapshot block container is truncated.");
                offset += read;
                count -= read;
            }

            ct.ThrowIfCancellationRequested();
        }

        private static void ReadManifestExact(
            Stream source,
            byte[] buffer,
            int offset,
            int count,
            HashAlgorithm hash,
            ref long manifestBytesRead,
            CancellationToken ct)
        {
            ReadExact(source, buffer, offset, count, ct);
            hash.TransformBlock(buffer, offset, count, null, 0);
            manifestBytesRead = AddLength(manifestBytesRead, count, "manifest length");
        }

        private static void ReadHashedExact(
            Stream source,
            byte[] buffer,
            int offset,
            int count,
            HashAlgorithm hash,
            CancellationToken ct)
        {
            ReadExact(source, buffer, offset, count, ct);
            hash.TransformBlock(buffer, offset, count, null, 0);
        }

        private static void WriteEncoded(
            Stream destination,
            byte[] buffer,
            int offset,
            int count,
            ref long bytesWritten,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            destination.Write(buffer, offset, count);
            bytesWritten = AddLength(bytesWritten, count, "container length");
            ct.ThrowIfCancellationRequested();
        }

        private static void WriteManifestEncoded(
            Stream destination,
            byte[] buffer,
            int offset,
            int count,
            HashAlgorithm hash,
            ref long bytesWritten,
            ref long manifestLength,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            destination.Write(buffer, offset, count);
            bytesWritten = AddLength(bytesWritten, count, "container length");
            manifestLength = AddLength(manifestLength, count, "manifest length");
            hash.TransformBlock(buffer, offset, count, null, 0);
            ct.ThrowIfCancellationRequested();
        }

        private static void WriteOutput(Stream destination, byte[] buffer, int offset, int count, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            destination.Write(buffer, offset, count);
            ct.ThrowIfCancellationRequested();
        }

        private static void ComputeHash(HashAlgorithm hash, byte[] data, int count, byte[] destination)
        {
            hash.Initialize();
            hash.TransformBlock(data, 0, count, null, 0);
            hash.TransformFinalBlock(EmptyBytes, 0, 0);
            CopyHash(hash, destination, 0);
        }

        private static void CopyHash(HashAlgorithm hash, byte[] destination, int offset)
        {
            var digest = hash.Hash;
            if (digest == null || digest.Length != DigestSize)
                throw new CryptographicException("Projection snapshot digest could not be finalized.");
            Buffer.BlockCopy(digest, 0, destination, offset, DigestSize);
        }

        private static long AddLength(long value, long increment, string name)
        {
            try
            {
                return checked(value + increment);
            }
            catch (OverflowException ex)
            {
                throw new InvalidDataException($"Projection snapshot block container {name} overflowed.", ex);
            }
        }

        private static int AddCount(int value, int increment, string name)
        {
            try
            {
                return checked(value + increment);
            }
            catch (OverflowException ex)
            {
                throw new InvalidDataException($"Projection snapshot block container {name} overflowed.", ex);
            }
        }

        private static bool FixedEquals(byte[] left, int leftOffset, byte[] right, int rightOffset, int count)
        {
            var diff = 0;
            for (var i = 0; i < count; i++)
                diff |= left[leftOffset + i] ^ right[rightOffset + i];
            return diff == 0;
        }

        private static void WriteBlockHeader(
            byte[] buffer,
            ushort flags,
            int uncompressedLength,
            int storedLength,
            byte[] digest)
        {
            WriteUInt32(buffer, 0, BlockMagic);
            WriteUInt16(buffer, 4, SchemaVersion);
            WriteUInt16(buffer, 6, flags);
            WriteInt32(buffer, 8, uncompressedLength);
            WriteInt32(buffer, 12, storedLength);
            Buffer.BlockCopy(digest, 0, buffer, 16, DigestSize);
        }

        private static void WriteEntry(byte[] buffer, int uncompressedLength, int storedLength, byte[] digest)
        {
            WriteInt32(buffer, 0, uncompressedLength);
            WriteInt32(buffer, 4, storedLength);
            Buffer.BlockCopy(digest, 0, buffer, 8, DigestSize);
        }

        private static void WriteUInt16(byte[] buffer, int offset, ushort value)
        {
            BinaryPrimitives.WriteUInt16LittleEndian(new Span<byte>(buffer, offset, 2), value);
        }

        private static void WriteUInt32(byte[] buffer, int offset, uint value)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(new Span<byte>(buffer, offset, 4), value);
        }

        private static void WriteUInt64(byte[] buffer, int offset, ulong value)
        {
            BinaryPrimitives.WriteUInt64LittleEndian(new Span<byte>(buffer, offset, 8), value);
        }

        private static void WriteInt32(byte[] buffer, int offset, int value)
        {
            BinaryPrimitives.WriteInt32LittleEndian(new Span<byte>(buffer, offset, 4), value);
        }

        private static void WriteInt64(byte[] buffer, int offset, long value)
        {
            BinaryPrimitives.WriteInt64LittleEndian(new Span<byte>(buffer, offset, 8), value);
        }

        private static ushort ReadUInt16(byte[] buffer, int offset)
        {
            return BinaryPrimitives.ReadUInt16LittleEndian(new ReadOnlySpan<byte>(buffer, offset, 2));
        }

        private static uint ReadUInt32(byte[] buffer, int offset)
        {
            return BinaryPrimitives.ReadUInt32LittleEndian(new ReadOnlySpan<byte>(buffer, offset, 4));
        }

        private static ulong ReadUInt64(byte[] buffer, int offset)
        {
            return BinaryPrimitives.ReadUInt64LittleEndian(new ReadOnlySpan<byte>(buffer, offset, 8));
        }

        private static int ReadInt32(byte[] buffer, int offset)
        {
            return BinaryPrimitives.ReadInt32LittleEndian(new ReadOnlySpan<byte>(buffer, offset, 4));
        }

        private static long ReadInt64(byte[] buffer, int offset)
        {
            return BinaryPrimitives.ReadInt64LittleEndian(new ReadOnlySpan<byte>(buffer, offset, 8));
        }

        private sealed class BoundedReadStream : Stream
        {
            private readonly Stream _source;
            private readonly HashAlgorithm _hash;
            private readonly CancellationToken _ct;
            private long _remaining;

            internal BoundedReadStream(Stream source, int length, HashAlgorithm hash, CancellationToken ct)
            {
                _source = source;
                _hash = hash;
                _remaining = length;
                _ct = ct;
            }

            internal long Remaining => _remaining;

            public override bool CanRead => true;

            public override bool CanSeek => false;

            public override bool CanWrite => false;

            public override long Length => throw new NotSupportedException();

            public override long Position
            {
                get => throw new NotSupportedException();
                set => throw new NotSupportedException();
            }

            public override void Flush()
            {
            }

            public override int Read(byte[] buffer, int offset, int count)
            {
                if (count <= 0 || _remaining <= 0)
                    return 0;

                _ct.ThrowIfCancellationRequested();
                var toRead = (int)Math.Min(count, _remaining);
                var read = _source.Read(buffer, offset, toRead);
                if (read <= 0)
                    throw new InvalidDataException("Projection snapshot block container is truncated.");
                _hash.TransformBlock(buffer, offset, read, null, 0);
                _remaining -= read;
                _ct.ThrowIfCancellationRequested();
                return read;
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
                throw new NotSupportedException();
            }
        }
    }
}
