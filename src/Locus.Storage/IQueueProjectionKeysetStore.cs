using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Locus.Storage.Data;

namespace Locus.Storage
{
    /// <summary>
    /// One keyset page: the rows read, plus the cursor to pass to the next call.
    /// </summary>
    /// <remarks>
    /// A plain class rather than a record struct because this assembly also targets netstandard2.0,
    /// where <c>init</c> accessors need an <c>IsExternalInit</c> polyfill that the project does not ship.
    /// </remarks>
    internal sealed class ProjectedFilesPage
    {
        /// <summary>
        /// The page returned when a tenant has no rows left to read.
        /// </summary>
        public static ProjectedFilesPage Empty { get; } =
            new ProjectedFilesPage(Array.Empty<FileMetadata>(), null, null);

        /// <summary>
        /// Initializes a new instance of the <see cref="ProjectedFilesPage"/> class.
        /// </summary>
        public ProjectedFilesPage(
            IReadOnlyList<FileMetadata> files,
            string? nextCreatedAt,
            string? nextFileKey)
        {
            Files = files;
            NextCreatedAt = nextCreatedAt;
            NextFileKey = nextFileKey;
        }

        /// <summary>
        /// Gets rows of this page, ordered by <c>created_at, file_key</c>.
        /// </summary>
        public IReadOnlyList<FileMetadata> Files { get; }

        /// <summary>
        /// Gets the raw <c>created_at</c> value of the last row, or <c>null</c> when the page was empty.
        /// </summary>
        /// <remarks>
        /// This is deliberately the stored string, not a re-formatted timestamp: SQLite orders by that
        /// exact string, so re-serializing a legacy non-ISO value could sort it on the wrong side of
        /// the bound and make the scan re-read the same row forever.
        /// </remarks>
        public string? NextCreatedAt { get; }

        /// <summary>
        /// Gets the raw <c>file_key</c> of the last row, or <c>null</c> when the page was empty.
        /// </summary>
        public string? NextFileKey { get; }
    }

    /// <summary>
    /// Optional extension over <see cref="IQueueProjectionStore"/> for keyset ("seek") pagination
    /// over a tenant's metadata in <c>created_at, file_key</c> order.
    /// </summary>
    /// <remarks>
    /// Cleanup scans walk a whole tenant table while deleting rows as they go. Offset pagination
    /// re-reads every skipped row per page (<c>OFFSET n</c> is O(n) even with a covering index) and,
    /// worse, silently skips rows whenever a concurrent delete shifts the offsets. Keyset pagination
    /// is O(1) per page and stable across concurrent deletes because it resumes strictly after the
    /// last key that was read.
    ///
    /// This is a separate interface so existing third-party <see cref="IQueueProjectionStore"/>
    /// implementations keep compiling; callers feature-detect it with an <c>is</c> check and fall
    /// back to <see cref="IQueueProjectionStore.GetProjectedFilesAsync(string, int, int, CancellationToken)"/>.
    /// </remarks>
    internal interface IQueueProjectionKeysetStore
    {
        /// <summary>
        /// Returns the next page of a tenant's metadata ordered by <c>created_at, file_key</c>,
        /// starting strictly after the supplied cursor.
        /// </summary>
        /// <param name="tenantId">Tenant whose metadata is paged.</param>
        /// <param name="afterCreatedAt">
        /// Exclusive lower bound for <c>created_at</c>, as raw stored text. Pass <c>null</c> together
        /// with a null <paramref name="afterFileKey"/> to read the first page.
        /// </param>
        /// <param name="afterFileKey">Exclusive lower bound for <c>file_key</c> at <paramref name="afterCreatedAt"/>.</param>
        /// <param name="take">Maximum number of rows to return.</param>
        /// <param name="ct">Cancellation token.</param>
        Task<ProjectedFilesPage> GetProjectedFilesAfterKeyAsync(
            string tenantId,
            string? afterCreatedAt,
            string? afterFileKey,
            int take,
            CancellationToken ct = default);
    }
}
