using System;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;

namespace Locus.Storage
{
    public partial class QueueEventProjectionService
    {
        private const int SnapshotDigestBufferSize = 64 * 1024;
        private const int SnapshotBaselineMaxDirectoryCounts = 4096;
        private const int SnapshotBaselineMaxDirectoryPathChars = 262144;

        private sealed class SnapshotHashingWriteStream : IDisposable
        {
            private readonly CryptoStream _cryptoStream;
            private readonly SHA256 _hash;
            private bool _disposed;

            public SnapshotHashingWriteStream(Stream target)
            {
                _hash = SHA256.Create();
                _cryptoStream = new CryptoStream(target, _hash, CryptoStreamMode.Write);
            }

            public Stream Stream => _cryptoStream;

            public byte[] CompleteHash()
            {
                if (_disposed)
                    throw new ObjectDisposedException(nameof(SnapshotHashingWriteStream));

                _cryptoStream.FlushFinalBlock();
                var hash = _hash.Hash;
                if (hash == null)
                    throw new CryptographicException("Snapshot digest could not be finalized.");

                var digest = new byte[hash.Length];
                Buffer.BlockCopy(hash, 0, digest, 0, hash.Length);
                return digest;
            }

            public void Dispose()
            {
                if (_disposed)
                    return;

                _disposed = true;
                _cryptoStream.Dispose();
                _hash.Dispose();
            }
        }

        private sealed class SnapshotBaselineDirectoryCounts
        {
            private Dictionary<string, int>? _counts = new Dictionary<string, int>(StringComparer.Ordinal);
            private string? _lastRawDirectoryPath;
            private string? _lastNormalizedDirectoryPath;
            private int _normalizedPathChars;

            public IReadOnlyDictionary<string, int>? Counts => _counts;

            public void Add(string? directoryPath)
            {
                var counts = _counts;
                if (counts == null)
                    return;

                var normalized = _lastNormalizedDirectoryPath;
                if (normalized == null
                    || !string.Equals(directoryPath, _lastRawDirectoryPath, StringComparison.Ordinal))
                {
                    _lastRawDirectoryPath = directoryPath;
                    normalized = NormalizeDirectoryPath(directoryPath);
                    _lastNormalizedDirectoryPath = normalized;
                }

                if (counts.TryGetValue(normalized, out var existingCount))
                {
                    counts[normalized] = checked(existingCount + 1);
                    return;
                }

                if (counts.Count >= SnapshotBaselineMaxDirectoryCounts
                    || _normalizedPathChars + normalized.Length > SnapshotBaselineMaxDirectoryPathChars)
                {
                    _counts = null;
                    _lastRawDirectoryPath = null;
                    _lastNormalizedDirectoryPath = null;
                    _normalizedPathChars = 0;
                    return;
                }

                _normalizedPathChars += normalized.Length;
                counts.Add(normalized, 1);
            }
        }

        private static async Task<byte[]> ComputeSnapshotDigestAsync(Stream stream, CancellationToken ct)
        {
            if (stream == null)
                throw new ArgumentNullException(nameof(stream));

            ct.ThrowIfCancellationRequested();
            var buffer = new byte[SnapshotDigestBufferSize];

            using (var sha256 = SHA256.Create())
            {
                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    var read = await stream.ReadAsync(buffer, 0, buffer.Length, ct).ConfigureAwait(false);
                    if (read == 0)
                        break;

                    ct.ThrowIfCancellationRequested();
                    sha256.TransformBlock(buffer, 0, read, null, 0);
                }

                ct.ThrowIfCancellationRequested();
                sha256.TransformFinalBlock(Array.Empty<byte>(), 0, 0);
                var hash = sha256.Hash;
                if (hash == null)
                    throw new CryptographicException("Snapshot digest could not be finalized.");

                var digest = new byte[hash.Length];
                Buffer.BlockCopy(hash, 0, digest, 0, hash.Length);
                return digest;
            }
        }
    }
}
