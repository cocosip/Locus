using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Locus.Storage
{
    /// <summary>
    /// Resolves physical paths that already have metadata in a single bounded lookup so orphan
    /// recovery does not need to materialize a tenant's complete physical-path set in memory.
    /// </summary>
    internal interface IOrphanPhysicalPathLookupStore
    {
        /// <summary>
        /// Returns the subset of <paramref name="physicalPaths"/> that already have metadata for
        /// <paramref name="tenantId"/>. Paths are normalized and compared using platform semantics.
        /// </summary>
        Task<IReadOnlyCollection<string>> FindKnownPhysicalPathsAsync(
            string tenantId,
            IReadOnlyCollection<string> physicalPaths,
            CancellationToken ct = default);
    }
}
