using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Dapper;
using Locus.Storage;

namespace Locus.Storage.Data
{
    public partial class MetadataRepository : IOrphanPhysicalPathLookupStore
    {
        // Keep each SQL IN clause comfortably below SQLite's historical 999-parameter limit.
        private const int PhysicalPathLookupQueryBatchSize = 400;

        Task<IReadOnlyCollection<string>> IOrphanPhysicalPathLookupStore.FindKnownPhysicalPathsAsync(
            string tenantId,
            IReadOnlyCollection<string> physicalPaths,
            CancellationToken ct)
        {
            if (string.IsNullOrWhiteSpace(tenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(tenantId));
            if (physicalPaths == null)
                throw new ArgumentNullException(nameof(physicalPaths));

            ct.ThrowIfCancellationRequested();
            if (physicalPaths.Count == 0)
                return Task.FromResult<IReadOnlyCollection<string>>(Array.Empty<string>());

            var candidates = new List<OrphanPhysicalPathCandidate>(physicalPaths.Count);
            var seenNormalizedPaths = new HashSet<string>(_pathComparer);
            foreach (var originalPath in physicalPaths)
            {
                if (string.IsNullOrWhiteSpace(originalPath))
                    continue;

                var normalizedPath = NormalizePhysicalPath(originalPath);
                if (normalizedPath == null || !seenNormalizedPaths.Add(normalizedPath))
                    continue;

                candidates.Add(new OrphanPhysicalPathCandidate(normalizedPath, originalPath));
            }

            if (candidates.Count == 0)
                return Task.FromResult<IReadOnlyCollection<string>>(Array.Empty<string>());

            var knownNormalizedPaths = new HashSet<string>(_pathComparer);
            var unresolved = new List<OrphanPhysicalPathCandidate>(candidates.Count);
            _activeFiles.TryGetValue(tenantId, out var activeCache);
            _physicalPathIndex.TryGetValue(tenantId, out var tenantPathIndex);

            foreach (var candidate in candidates)
            {
                if (IsKnownHotPhysicalPath(candidate, activeCache, tenantPathIndex))
                {
                    knownNormalizedPaths.Add(candidate.NormalizedPath);
                    continue;
                }

                unresolved.Add(candidate);
            }

            if (unresolved.Count > 0)
            {
                // Cold rows are read from SQLite. Flush queued write-behind operations for this
                // tenant first so a just-transitioned cold row is not mistaken for an orphan.
                if (_enableBackgroundPersistence)
                    DrainPersistenceQueueForTenant(tenantId);

                for (var offset = 0; offset < unresolved.Count; offset += PhysicalPathLookupQueryBatchSize)
                {
                    ct.ThrowIfCancellationRequested();
                    var count = Math.Min(PhysicalPathLookupQueryBatchSize, unresolved.Count - offset);
                    var pathChunk = new string[count];
                    for (var i = 0; i < count; i++)
                        pathChunk[i] = unresolved[offset + i].NormalizedPath;

                    IReadOnlyList<string> matchedPaths;
                    lock (GetDatabaseLock(tenantId))
                    {
                        var conn = GetDatabase(tenantId);
                        // Uses idx_files_tenant_physical_path. All statuses are included so a
                        // legacy/temporarily stale cold row still protects the physical file.
                        matchedPaths = conn.Query<string>(
                            @"SELECT physical_path
                              FROM files
                              WHERE tenant_id = @tenantId
                                AND physical_path IN @paths;",
                            new { tenantId, paths = pathChunk },
                            buffered: true).ToList();
                    }

                    foreach (var matchedPath in matchedPaths)
                    {
                        var normalizedMatchedPath = NormalizePhysicalPath(matchedPath);
                        if (normalizedMatchedPath != null)
                            knownNormalizedPaths.Add(normalizedMatchedPath);
                    }
                }

                // Re-check hot state and outstanding write-behind candidates after the drain.
                // A cold status transition removes the hot index entry before SQLite commits, so
                // the outstanding operation is the only remaining signal for that short window.
                _activeFiles.TryGetValue(tenantId, out activeCache);
                _physicalPathIndex.TryGetValue(tenantId, out tenantPathIndex);
                foreach (var candidate in unresolved)
                {
                    if (knownNormalizedPaths.Contains(candidate.NormalizedPath))
                        continue;

                    if (IsKnownHotPhysicalPath(candidate, activeCache, tenantPathIndex)
                        || IsOutstandingPhysicalPathCandidate(tenantId, candidate.NormalizedPath, activeCache))
                    {
                        knownNormalizedPaths.Add(candidate.NormalizedPath);
                    }
                }
            }

            var results = new List<string>(knownNormalizedPaths.Count);
            foreach (var candidate in candidates)
            {
                if (knownNormalizedPaths.Contains(candidate.NormalizedPath))
                    results.Add(candidate.OriginalPath);
            }

            return Task.FromResult<IReadOnlyCollection<string>>(results);
        }

        private bool IsKnownHotPhysicalPath(
            OrphanPhysicalPathCandidate candidate,
            ConcurrentDictionary<string, FileMetadata>? activeCache,
            ConcurrentDictionary<string, string>? tenantPathIndex)
        {
            if (tenantPathIndex != null
                && tenantPathIndex.TryGetValue(candidate.NormalizedPath, out var indexedFileKey))
            {
                if (activeCache != null
                    && activeCache.TryGetValue(indexedFileKey, out var indexedMetadata)
                    && PhysicalPathMatches(indexedMetadata.PhysicalPath, candidate.NormalizedPath))
                {
                    return true;
                }

                // Stale hot index entry (e.g. a file key now points at another path).
                if (activeCache != null)
                    tenantPathIndex.TryRemove(candidate.NormalizedPath, out _);
            }

            if (activeCache != null)
            {
                var fileKey = _fileSystem.Path.GetFileNameWithoutExtension(candidate.NormalizedPath);
                if (!string.IsNullOrEmpty(fileKey)
                    && activeCache.TryGetValue(fileKey, out var metadata)
                    && PhysicalPathMatches(metadata.PhysicalPath, candidate.NormalizedPath))
                {
                    return true;
                }
            }

            return false;
        }

        private bool IsOutstandingPhysicalPathCandidate(
            string tenantId,
            string normalizedPath,
            ConcurrentDictionary<string, FileMetadata>? activeCache)
        {
            var fileKey = _fileSystem.Path.GetFileNameWithoutExtension(normalizedPath);
            if (string.IsNullOrEmpty(fileKey))
                return false;

            if (activeCache != null && activeCache.TryGetValue(fileKey, out var metadata))
                return PhysicalPathMatches(metadata.PhysicalPath, normalizedPath);

            lock (_persistenceOrderLock)
                return _persistenceOrder.ContainsKey((tenantId, fileKey));
        }

        private bool PhysicalPathMatches(string? metadataPhysicalPath, string normalizedPath)
        {
            var normalizedMetadataPath = NormalizePhysicalPath(metadataPhysicalPath);
            return normalizedMetadataPath != null
                && _pathComparer.Equals(normalizedMetadataPath, normalizedPath);
        }

        private readonly struct OrphanPhysicalPathCandidate
        {
            public OrphanPhysicalPathCandidate(string normalizedPath, string originalPath)
            {
                NormalizedPath = normalizedPath;
                OriginalPath = originalPath;
            }

            public string NormalizedPath { get; }

            public string OriginalPath { get; }
        }
    }
}
