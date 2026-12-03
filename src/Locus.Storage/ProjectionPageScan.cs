using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Locus.Storage.Data;

namespace Locus.Storage
{
    /// <summary>
    /// Streams a tenant's projected metadata in <c>created_at, file_key</c> order one page at a time,
    /// so callers that must look at every record never materialize the whole tenant at once.
    /// </summary>
    internal static class ProjectionPageScan
    {
        /// <summary>
        /// Default rows per page. Matches the page size the cleanup scans already used.
        /// </summary>
        public const int DefaultPageSize = 500;

        /// <summary>
        /// Enumerates every projected file of a tenant, paging as it goes.
        /// </summary>
        /// <remarks>
        /// Uses keyset pagination when the store supports it. That covers the built-in SQLite store,
        /// where offset paging would re-read every skipped row (<c>OFFSET n</c> is O(n)) and could
        /// skip records when a concurrent delete shifts the offsets.
        /// </remarks>
        public static async IAsyncEnumerable<IReadOnlyList<FileMetadata>> EnumerateAsync(
            IQueueProjectionStore store,
            string tenantId,
            int pageSize,
            [EnumeratorCancellation] CancellationToken ct = default)
        {
            if (pageSize <= 0)
                pageSize = DefaultPageSize;

            if (store is IQueueProjectionKeysetStore keysetStore)
            {
                string? afterCreatedAt = null;
                string? afterFileKey = null;

                while (true)
                {
                    ct.ThrowIfCancellationRequested();

                    var page = await keysetStore.GetProjectedFilesAfterKeyAsync(
                        tenantId,
                        afterCreatedAt,
                        afterFileKey,
                        pageSize,
                        ct).ConfigureAwait(false);

                    if (page.Files.Count == 0)
                        yield break;

                    yield return page.Files;

                    if (page.Files.Count < pageSize)
                        yield break;

                    afterCreatedAt = page.NextCreatedAt;
                    afterFileKey = page.NextFileKey;
                }
            }

            var skip = 0;
            while (true)
            {
                ct.ThrowIfCancellationRequested();

                var files = await store
                    .GetProjectedFilesAsync(tenantId, skip, pageSize, ct)
                    .ConfigureAwait(false);

                if (files.Count == 0)
                    yield break;

                yield return files;

                if (files.Count < pageSize)
                    yield break;

                skip += files.Count;
            }
        }
    }
}
