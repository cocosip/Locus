using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.IO;

namespace Locus.Storage
{
    public partial class QueueEventProjectionService
    {
        private const string SnapshotBlockSidecarSuffix = ".v2";
        private const string SnapshotBlockShadowModeRaw = "raw";
        private const string SnapshotBlockShadowModeDeflate = "deflate";

        internal string GetSnapshotBlockPath(string tenantId)
        {
            return GetSnapshotPath(tenantId) + SnapshotBlockSidecarSuffix;
        }

        private bool IsSnapshotBlockShadowEnabled()
        {
            return _options.SnapshotBlockShadowMode != null;
        }

        private bool GetSnapshotBlockShadowCompress()
        {
            var mode = _options.SnapshotBlockShadowMode;
            if (mode == null)
                return false;
            if (string.Equals(mode, SnapshotBlockShadowModeRaw, StringComparison.Ordinal))
                return false;
            if (string.Equals(mode, SnapshotBlockShadowModeDeflate, StringComparison.Ordinal))
                return true;

            throw new InvalidOperationException(
                $"QueueEventJournal.SnapshotBlockShadowMode '{mode}' is invalid. Supported values are 'raw', 'deflate', or null.");
        }

        private async Task<long> ResolveSnapshotBlockGenerationAsync(string tenantId, CancellationToken ct)
        {
            if (_cursorCache.TryGetValue(tenantId, out var cached) && cached.Cursor.Generation > 0)
                return cached.Cursor.Generation;

            var cursor = await LoadCursorStateAsync(tenantId, ct).ConfigureAwait(false);
            return cursor.Generation > 0 ? cursor.Generation : 1L;
        }

        private async Task<string> PrepareSnapshotBlockShadowAsync(
            string tenantId,
            string snapshotJsonTempPath,
            long generation,
            long cursorOffset,
            int fileCount,
            bool compress,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();

            var sidecarPath = GetSnapshotBlockPath(tenantId);
            var tempPath = sidecarPath + "." + Guid.NewGuid().ToString("N") + ".tmp";
            try
            {
                ProjectionSnapshotBlocks.SnapshotBlockResult encoded;
                using (var sourceFile = _fileSystem.File.Open(
                    snapshotJsonTempPath,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.Read))
                using (var destination = _fileSystem.File.Open(
                    tempPath,
                    FileMode.CreateNew,
                    FileAccess.Write,
                    FileShare.None))
                {
                    encoded = ProjectionSnapshotBlocks.Encode(
                        sourceFile,
                        destination,
                        tenantId,
                        generation,
                        cursorOffset,
                        fileCount,
                        compress,
                        ct);
                    await DurableFileWrite.FlushToDiskAsync(destination, ct).ConfigureAwait(false);
                }

                using (var sidecar = _fileSystem.File.Open(
                    tempPath,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.Read))
                {
                    var decoded = ProjectionSnapshotBlocks.Decode(sidecar, Stream.Null, tenantId, ct);
                    if (decoded.Generation != generation
                        || decoded.CursorOffset != cursorOffset
                        || decoded.FileCount != fileCount
                        || decoded.UncompressedLength != encoded.UncompressedLength
                        || !SnapshotBytesEqual(decoded.FullDigest, encoded.FullDigest))
                    {
                        throw new InvalidDataException(
                            $"Projection snapshot shadow sidecar for tenant '{tenantId}' does not match the JSON snapshot bytes.");
                    }
                }

                return tempPath;
            }
            catch
            {
                TryDeleteSnapshotTempFile(tempPath);
                throw;
            }
        }

        private static bool SnapshotBytesEqual(byte[] left, byte[] right)
        {
            if (left.Length != right.Length)
                return false;

            var diff = 0;
            for (var index = 0; index < left.Length; index++)
                diff |= left[index] ^ right[index];
            return diff == 0;
        }
    }
}
