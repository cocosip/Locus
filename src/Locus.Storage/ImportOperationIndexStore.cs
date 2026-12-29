using System.Threading;
using System.Threading.Tasks;

namespace Locus.Storage
{
    /// <summary>
    /// Optional storage capability that resolves import operation identifiers without
    /// enumerating every projected metadata row or keeping an unbounded process-local map.
    /// </summary>
    internal interface IImportOperationIndexStore
    {
        /// <summary>
        /// Returns the oldest file key associated with an import operation identifier.
        /// </summary>
        Task<string?> FindImportOperationFileKeyAsync(
            string tenantId,
            string operationId,
            CancellationToken ct = default);
    }
}
