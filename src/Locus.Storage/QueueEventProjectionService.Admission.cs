using System;
using System.Threading;
using System.Threading.Tasks;

namespace Locus.Storage
{
    public partial class QueueEventProjectionService
    {
        private void ConfigureQuotaAdmission()
        {
            if (!UsesBuiltInProjectionAdmission())
                return;

            Func<string, CancellationToken, Task> guard = EnsureProjectionCompletionAsync;
            ((TenantQuotaManager)_tenantQuotaManager).SetQuotaAdmissionGuard(guard);
            ((DirectoryQuotaManager)_directoryQuotaManager).SetQuotaAdmissionGuard(guard);
        }

        internal Task EnsureQuotaAdmissionAsync(string tenantId, CancellationToken ct)
        {
            return UsesBuiltInProjectionAdmission()
                ? EnsureProjectionCompletionAsync(tenantId, ct)
                : Task.CompletedTask;
        }

        private bool UsesBuiltInProjectionAdmission()
        {
            if (_tenantQuotaManager is not TenantQuotaManager tenantQuotaManager
                || _directoryQuotaManager is not DirectoryQuotaManager directoryQuotaManager
                || _projectionStore is not MetadataRepositoryQueueProjectionStore
                || _quotaMaintenanceStore is not DirectoryQuotaRepositoryProjectionMaintenanceStore maintenance)
            {
                return false;
            }

            var repository = tenantQuotaManager.BuiltInRepository;
            return repository != null
                && ReferenceEquals(repository, directoryQuotaManager.BuiltInRepository)
                && ReferenceEquals(repository, maintenance.Repository);
        }
    }
}
