using System;
using System.Collections.Generic;
using Locus.Core.Models;
using Locus.Storage;

namespace Locus
{
    /// <summary>
    /// Configuration options for the Locus storage system.
    /// </summary>
    public class LocusOptions
    {
        /// <summary>
        /// Gets or sets the directory where metadata will be stored.
        /// Default: "./locus-metadata"
        /// </summary>
        public string MetadataDirectory { get; set; } = "./locus-metadata";

        /// <summary>
        /// Gets or sets the directory where quota information will be stored.
        /// Default: "./locus-quota"
        /// </summary>
        public string QuotaDirectory { get; set; } = "./locus-quota";

        /// <summary>
        /// Gets or sets the file retry policy.
        /// </summary>
        public FileRetryPolicy RetryPolicy { get; set; } = new FileRetryPolicy
        {
            MaxRetryCount = 3,
            InitialRetryDelay = TimeSpan.FromSeconds(5),
            UseExponentialBackoff = true,
            MaxRetryDelay = TimeSpan.FromMinutes(5)
        };

        /// <summary>
        /// Gets the list of storage volumes to mount.
        /// </summary>
        public List<VolumeConfiguration> Volumes { get; } = [];

        /// <summary>
        /// Gets or sets the cleanup options.
        /// </summary>
        public Storage.CleanupOptions CleanupOptions { get; set; } = new Storage.CleanupOptions();

        /// <summary>
        /// Backward-compatible alias for CleanupOptions.Enabled.
        /// Prefer using CleanupOptions.Enabled.
        /// </summary>
        [Obsolete("Use CleanupOptions.Enabled instead.")]
        public bool EnableBackgroundCleanup
        {
            get => CleanupOptions.Enabled;
            set => CleanupOptions.Enabled = value;
        }

        /// <summary>
        /// Gets or sets the orphan file recovery options.
        /// </summary>
        public OrphanRecoveryOptions OrphanRecoveryOptions { get; set; } = new OrphanRecoveryOptions();

        /// <summary>
        /// Gets or sets whether to enable database health check on startup.
        /// When enabled, all databases will be checked for corruption on application startup.
        /// Corrupted databases will be logged with instructions for recovery.
        /// Default: true
        /// </summary>
        public bool EnableDatabaseHealthCheck { get; set; } = true;

        /// <summary>
        /// Gets or sets whether startup health check should automatically rebuild corrupted databases.
        /// When enabled, corrupted metadata/quota databases detected at startup will be rebuilt before
        /// the application begins serving requests.
        /// Default: true.
        /// </summary>
        public bool AutoRecoverCorruptedDatabasesOnStartup { get; set; } = true;

        /// <summary>
        /// Gets or sets whether startup should fail if automatic database recovery fails.
        /// When true, startup throws after recovery attempts still leave corrupted databases.
        /// Default: false.
        /// </summary>
        public bool FailFastOnStartupRecoveryFailure { get; set; } = false;

        /// <summary>
        /// Gets the list of pre-configured tenants to initialize on startup.
        /// If empty, tenants can still be created dynamically if AutoCreateTenants is true.
        /// </summary>
        public List<TenantConfiguration> Tenants { get; } = [];

        /// <summary>
        /// Gets or sets whether to automatically create tenants on first use.
        /// If true, when a file operation is attempted for a non-existent tenant,
        /// the tenant will be automatically created with default settings.
        /// If false, tenants must be pre-configured or created manually before use.
        /// Default: true
        /// </summary>
        public bool AutoCreateTenants { get; set; } = true;

        /// <summary>
        /// Gets or sets the default file count quota for all tenants.
        /// This is used as the global quota limit for tenants that don't have a specific quota set.
        /// Null (default) = leave the persisted global limit untouched.
        /// 0 = unlimited.
        /// </summary>
        public int? DefaultTenantQuota { get; set; }

        /// <summary>
        /// Gets the list of file watcher configurations.
        /// File watchers automatically monitor directories and import files into the storage pool.
        /// </summary>
        public List<FileWatcherConfiguration> FileWatchers { get; } = [];

        /// <summary>
        /// Gets or sets the directory where file watcher configurations will be stored.
        /// Default: "./locus-watchers"
        /// </summary>
        public string FileWatcherConfigurationDirectory { get; set; } = "./locus-watchers";

        /// <summary>
        /// Gets or sets global file watcher scheduling options.
        /// These values seed the runtime options file when it does not yet exist.
        /// </summary>
        public FileWatcherOptions FileWatcherOptions { get; set; } = new FileWatcherOptions();

        /// <summary>
        /// Gets or sets the independent source-file cleanup worker options.
        /// </summary>
        public SourceCleanupOptions SourceCleanup { get; set; } = new SourceCleanupOptions();

        /// <summary>
        /// Gets or sets the SQLite configuration options.
        /// Controls journal mode, synchronous level, cache size and checkpoint behavior.
        /// </summary>
        public SqliteOptions Sqlite { get; set; } = new SqliteOptions();

        /// <summary>
        /// Gets or sets MetadataRepository tuning options.
        /// Supports appsettings binding under "Locus:MetadataRepository".
        /// </summary>
        public MetadataRepositoryOptions MetadataRepository { get; set; } = new MetadataRepositoryOptions();

        /// <summary>
        /// Gets or sets StoragePool tuning options.
        /// Supports appsettings binding under "Locus:StoragePool".
        /// </summary>
        public StoragePoolOptions StoragePool { get; set; } = new StoragePoolOptions();

        /// <summary>
        /// Gets or sets in-process statistics options.
        /// Supports appsettings binding under "Locus:Statistics".
        /// </summary>
        public LocusStatisticsOptions Statistics { get; set; } = new LocusStatisticsOptions();

        /// <summary>
        /// Gets or sets durable queue journal options.
        /// Supports appsettings binding under "Locus:QueueEventJournal".
        /// </summary>
        public QueueEventJournalOptions QueueEventJournal { get; set; } = new QueueEventJournalOptions();

        /// <summary>
        /// Backward-compatible alias for MetadataRepository.DrainBatchSize.
        /// </summary>
        [Obsolete("Configure LocusOptions.MetadataRepository.DrainBatchSize instead.")]
        public int PersistenceDrainBatchSize { get; set; } = MetadataRepositoryOptions.DefaultDrainBatchSize;

        /// <summary>
        /// Validates the option values that are consumed during service registration.
        /// </summary>
        /// <exception cref="InvalidOperationException">Thrown when a required value is missing or invalid.</exception>
        public void Validate()
        {
            if (string.IsNullOrWhiteSpace(MetadataDirectory))
            {
                throw new InvalidOperationException(
                    "LocusOptions.MetadataDirectory cannot be empty. Set it to the directory that stores tenant metadata (for example \"./locus-metadata\").");
            }

            if (string.IsNullOrWhiteSpace(QuotaDirectory))
            {
                throw new InvalidOperationException(
                    "LocusOptions.QuotaDirectory cannot be empty. Set it to the directory that stores quota databases (for example \"./locus-quota\").");
            }

            if (string.IsNullOrWhiteSpace(FileWatcherConfigurationDirectory))
            {
                throw new InvalidOperationException(
                    "LocusOptions.FileWatcherConfigurationDirectory cannot be empty. Set it to the directory that stores file watcher configurations (for example \"./locus-watchers\").");
            }

            if (DefaultTenantQuota.HasValue && DefaultTenantQuota.Value < 0)
            {
                throw new InvalidOperationException(
                    "LocusOptions.DefaultTenantQuota cannot be negative. Use 0 for unlimited, or leave it unset (null) to keep the persisted global limit.");
            }

            ValidateUniqueVolumes();
        }

        private void ValidateUniqueVolumes()
        {
            var volumeIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var mountPaths = new HashSet<string>(StringComparer.Ordinal);

            foreach (var volume in Volumes)
            {
                var volumeId = (volume.VolumeId ?? string.Empty).Trim();
                if (volumeId.Length == 0)
                {
                    throw new InvalidOperationException(
                        "LocusOptions.Volumes contains a volume with an empty VolumeId. Give every volume a non-empty, unique VolumeId.");
                }

                if (!volumeIds.Add(volumeId))
                {
                    throw new InvalidOperationException(
                        $"LocusOptions.Volumes contains duplicate VolumeId '{volumeId}'. VolumeId values must be unique (case-insensitive).");
                }

                var mountPath = (volume.MountPath ?? string.Empty).Trim();
                if (mountPath.Length == 0)
                {
                    throw new InvalidOperationException(
                        $"LocusOptions.Volumes entry '{volumeId}' has an empty MountPath. Set MountPath to the directory that backs the volume.");
                }

                if (!mountPaths.Add(mountPath))
                {
                    throw new InvalidOperationException(
                        $"LocusOptions.Volumes contains duplicate MountPath '{mountPath}'. Each volume must mount a distinct path.");
                }
            }
        }
    }

    /// <summary>
    /// Configuration for a storage volume.
    /// </summary>
    public class VolumeConfiguration
    {
        /// <summary>
        /// Gets or sets the unique volume identifier.
        /// </summary>
        public string VolumeId { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the mount path for this volume.
        /// </summary>
        public string MountPath { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the volume type.
        /// Default: "LocalFileSystem"
        /// </summary>
        public string VolumeType { get; set; } = "LocalFileSystem";

        /// <summary>
        /// Gets or sets the sharding depth for automatic directory sharding.
        /// Uses 2-character hex format (00-FF) similar to FastDFS.
        /// 0 = No sharding (all files in tenant root)
        /// 1 = Single level (256 directories: 00-ff)
        /// 2 = Two levels (65,536 directories: 00/00 to ff/ff) - RECOMMENDED
        /// 3 = Three levels (16,777,216 directories: 00/00/00 to ff/ff/ff)
        /// Example with depth=2: {volume}/{tenant}/a1/b2/{fileKey}
        /// Default: 2
        /// </summary>
        public int ShardingDepth { get; set; } = 2;

        /// <summary>
        /// Gets or sets the initial delay in milliseconds before health checks begin.
        /// Allows time for network-attached volumes (e.g., K8s PVCs) to become ready.
        /// Set to 0 for local volumes or in test environments.
        /// Default: 2000ms.
        /// </summary>
        public int InitialDelayMs { get; set; } = 2000;

        /// <summary>
        /// Gets or sets the delay in milliseconds between health check attempts.
        /// Default: 500ms.
        /// </summary>
        public int HealthCheckDelayMs { get; set; } = 500;

        /// <summary>
        /// Gets or sets the internal FileStream buffer size for write operations (bytes).
        /// Default: 128 KB.
        /// </summary>
        public int WriteBufferSize { get; set; } = 128 * 1024;

        /// <summary>
        /// Gets or sets the pooled copy buffer size used while streaming content (bytes).
        /// Default: 256 KB.
        /// </summary>
        public int CopyBufferSize { get; set; } = 256 * 1024;

        /// <summary>
        /// Gets or sets whether each write should force a flush to disk.
        /// Default: true.
        /// </summary>
        public bool ForceFlushAfterWrite { get; set; } = true;

        /// <summary>
        /// Validates the volume configuration.
        /// </summary>
        public void Validate()
        {
            if (string.IsNullOrWhiteSpace(VolumeId))
                throw new InvalidOperationException("VolumeId cannot be empty");

            if (string.IsNullOrWhiteSpace(MountPath))
                throw new InvalidOperationException("MountPath cannot be empty");

            if (string.IsNullOrWhiteSpace(VolumeType))
                throw new InvalidOperationException("VolumeType cannot be empty");

            if (!string.Equals(VolumeType.Trim(), "LocalFileSystem", StringComparison.OrdinalIgnoreCase)
                && !string.Equals(VolumeType.Trim(), "local", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException(
                    $"VolumeType '{VolumeType}' is not supported. Supported values: LocalFileSystem, local.");
            }

            if (ShardingDepth < 0 || ShardingDepth > 3)
                throw new InvalidOperationException("ShardingDepth must be between 0 and 3");

            if (WriteBufferSize <= 0)
                throw new InvalidOperationException("WriteBufferSize must be greater than zero");

            if (CopyBufferSize <= 0)
                throw new InvalidOperationException("CopyBufferSize must be greater than zero");
        }
    }

    /// <summary>
    /// Configuration for a tenant.
    /// </summary>
    public class TenantConfiguration
    {
        /// <summary>
        /// Gets or sets the unique tenant identifier.
        /// </summary>
        public string TenantId { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the file count quota for this specific tenant.
        /// If null, the global DefaultTenantQuota will be used.
        /// If set to 0, this tenant has unlimited quota.
        /// </summary>
        public int? Quota { get; set; }

        /// <summary>
        /// Gets or sets whether this tenant is enabled.
        /// Default: true
        /// </summary>
        public bool Enabled { get; set; } = true;

        /// <summary>
        /// Validates the tenant configuration.
        /// </summary>
        public void Validate()
        {
            if (string.IsNullOrWhiteSpace(TenantId))
                throw new InvalidOperationException("TenantId cannot be empty");

            if (Quota.HasValue && Quota.Value < 0)
                throw new InvalidOperationException("Quota cannot be negative");
        }
    }
}
