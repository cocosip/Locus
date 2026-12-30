using System;
using System.IO.Abstractions;
using System.Linq;
using Locus.Core.Abstractions;
using Locus.FileSystem;
using Locus.MultiTenant;
using Locus.Storage;
using Locus.Storage.Data;
using Locus.Storage.Statistics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace Locus
{
    /// <summary>
    /// Extension methods for configuring Locus services.
    /// </summary>
    public static class ServiceCollectionExtensions
    {
        /// <summary>
        /// Adds Locus file storage services to the service collection.
        /// </summary>
        /// <param name="services">The service collection.</param>
        /// <param name="configure">Configuration action for Locus options.</param>
        /// <returns>The service collection for chaining.</returns>
        public static IServiceCollection AddLocus(
            this IServiceCollection services,
            Action<LocusOptions> configure)
        {
            if (services == null)
                throw new ArgumentNullException(nameof(services));

            if (configure == null)
                throw new ArgumentNullException(nameof(configure));

            var options = new LocusOptions();
            configure(options);

            return services.AddLocus(options);
        }

        /// <summary>
        /// Adds Locus file storage services from configuration.
        /// Binds from section "Locus" by default.
        /// </summary>
        /// <param name="services">The service collection.</param>
        /// <param name="configuration">Application configuration root.</param>
        /// <param name="sectionName">Configuration section name. Default: "Locus".</param>
        /// <returns>The service collection for chaining.</returns>
        public static IServiceCollection AddLocus(
            this IServiceCollection services,
            IConfiguration configuration,
            string sectionName = "Locus")
        {
            if (services == null)
                throw new ArgumentNullException(nameof(services));

            if (configuration == null)
                throw new ArgumentNullException(nameof(configuration));

            var options = new LocusOptions();
            configuration.GetSection(sectionName).Bind(options);
            return services.AddLocus(options);
        }

        /// <summary>
        /// Adds Locus file storage services to the service collection.
        /// </summary>
        /// <param name="services">The service collection.</param>
        /// <param name="options">The Locus configuration options.</param>
        /// <returns>The service collection for chaining.</returns>
        public static IServiceCollection AddLocus(
            this IServiceCollection services,
            LocusOptions options)
        {
            if (services == null)
                throw new ArgumentNullException(nameof(services));

            if (options == null)
                throw new ArgumentNullException(nameof(options));

            if (services.Any(d => d.ServiceType == typeof(LocusRegistrationMarker)))
                throw new InvalidOperationException("AddLocus has already been called for this service collection; register Locus once.");

            // Mark first and roll the registration back if anything below throws, so a failed
            // AddLocus call does not leave half-registered services behind for a retry.
            var initialCount = services.Count;
            services.AddSingleton<LocusRegistrationMarker>();

            try
            {
                return AddLocusCore(services, options);
            }
            catch
            {
                RemoveDescriptorsAddedAfter(services, initialCount);
                throw;
            }
        }

        private static void RemoveDescriptorsAddedAfter(IServiceCollection services, int count)
        {
            try
            {
                while (services.Count > count)
                    services.RemoveAt(services.Count - 1);
            }
            catch (NotSupportedException)
            {
                // Registration is already failing; a read-only custom collection cannot be rolled back.
            }
        }

        private static IServiceCollection AddLocusCore(IServiceCollection services, LocusOptions options)
        {
            // Validate options
            if (options.Volumes.Count == 0)
                throw new InvalidOperationException("At least one storage volume must be configured");

            foreach (var volume in options.Volumes)
            {
                volume.Validate();
            }

            foreach (var tenant in options.Tenants)
            {
                tenant.Validate();
            }

#pragma warning disable CS0618 // Backward-compatible alias, still honored when the new key is unset.
            if (options.PersistenceDrainBatchSize != MetadataRepositoryOptions.DefaultDrainBatchSize
                && options.MetadataRepository.DrainBatchSize == MetadataRepositoryOptions.DefaultDrainBatchSize)
            {
                options.MetadataRepository.DrainBatchSize = options.PersistenceDrainBatchSize;
            }
#pragma warning restore CS0618

            options.Validate();
            options.MetadataRepository.Validate();
            options.StoragePool.Validate();
            options.QueueEventJournal.Validate();
            options.Statistics.Validate();
            options.SourceCleanup.Validate();
            options.CleanupOptions.Validate();
            options.OrphanRecoveryOptions.Validate();

            // Register file system abstraction
            // TryAdd keeps a host-provided IFileSystem (for example a test double) instead of
        // overwriting it with the default implementation.
        services.TryAddSingleton<IFileSystem, System.IO.Abstractions.FileSystem>();
            services.AddSingleton<StorageVolumeRegistry>();
            services.AddSingleton(_ =>
            {
                var startupCoordinator = new LocusStartupCoordinator();
                if (!options.EnableDatabaseHealthCheck)
                    startupCoordinator.MarkDatabaseHealthReady();

                return startupCoordinator;
            });

            if (options.Statistics.Enabled)
            {
                services.AddSingleton<InMemoryLocusStatisticsRecorder>(_ => new InMemoryLocusStatisticsRecorder(options.Statistics));
                services.AddSingleton<ILocusStatisticsRecorder>(sp => sp.GetRequiredService<InMemoryLocusStatisticsRecorder>());
                services.AddSingleton<ILocusStatisticsReader>(sp => sp.GetRequiredService<InMemoryLocusStatisticsRecorder>());
            }
            else
            {
                services.AddSingleton<ILocusStatisticsRecorder>(NoopLocusStatisticsRecorder.Instance);
                services.AddSingleton<ILocusStatisticsReader>(NoopLocusStatisticsRecorder.Instance);
            }

            if (options.Statistics.Enabled && options.Statistics.Output.Enabled)
            {
                services.AddHostedService(sp => new LocusStatisticsOutputService(
                    sp.GetRequiredService<ILocusStatisticsReader>(),
                    options.Statistics,
                    sp.GetRequiredService<ILogger<LocusStatisticsOutputService>>()));
            }

            // Register repositories as singletons (they manage their own state)
            services.AddSingleton(sp =>
            {
                var fileSystem = sp.GetRequiredService<IFileSystem>();
                var logger = sp.GetRequiredService<ILogger<MetadataRepository>>();
                return new MetadataRepository(
                    fileSystem,
                    logger,
                    options.MetadataDirectory,
                    options.Sqlite,
                    enableBackgroundPersistence: options.MetadataRepository.EnableBackgroundPersistence,
                    maxDrainBatchSize: options.MetadataRepository.DrainBatchSize,
                    persistenceQueueSoftMergeThresholdPercent: options.MetadataRepository.SoftMergeThresholdPercent,
                    maxPersistenceQueueSize: options.MetadataRepository.MaxQueueSize,
                    startupLoadBatchSize: options.MetadataRepository.StartupLoadBatchSize,
                    shutdownDrainTimeoutSeconds: options.MetadataRepository.ShutdownDrainTimeoutSeconds,
                    persistenceIntervalSeconds: options.MetadataRepository.PersistenceIntervalSeconds,
                    statisticsRecorder: sp.GetRequiredService<ILocusStatisticsRecorder>());
            });

            services.AddSingleton<IQueueProjectionStore>(sp =>
            {
                var repository = sp.GetRequiredService<MetadataRepository>();
                return new MetadataRepositoryQueueProjectionStore(repository);
            });

            services.AddSingleton<IQueueProjectionWriteStore>(sp =>
            {
                var repository = sp.GetRequiredService<MetadataRepository>();
                return new MetadataRepositoryQueueProjectionWriteStore(repository);
            });

            services.AddSingleton<IQueueProjectionCleanupStore>(sp =>
            {
                var repository = sp.GetRequiredService<MetadataRepository>();
                return new MetadataRepositoryQueueProjectionCleanupStore(repository);
            });

            services.AddSingleton<IProcessingTimeoutRecoveryCoordinator, ProcessingTimeoutRecoveryCoordinator>();
            services.AddSingleton<IProcessingTimeoutRecoveryService>(sp =>
            {
                var projectionCleanupStore = sp.GetRequiredService<IQueueProjectionCleanupStore>();
                var coordinator = sp.GetRequiredService<IProcessingTimeoutRecoveryCoordinator>();
                var logger = sp.GetRequiredService<ILogger<ProcessingTimeoutRecoveryService>>();
                var queueEventJournal = sp.GetService<IQueueEventJournal>();
                return new ProcessingTimeoutRecoveryService(
                    projectionCleanupStore,
                    coordinator,
                    logger,
                    queueEventJournal);
            });

            services.AddSingleton<IMetadataProjectionMaintenanceStore>(sp =>
            {
                var repository = sp.GetRequiredService<MetadataRepository>();
                return new MetadataRepositoryProjectionMaintenanceStore(repository);
            });

            services.AddSingleton<IQuotaProjectionStore>(sp =>
            {
                var repository = sp.GetRequiredService<DirectoryQuotaRepository>();
                return new DirectoryQuotaRepositoryProjectionStore(repository);
            });

            services.AddSingleton<IQuotaProjectionMaintenanceStore>(sp =>
            {
                var repository = sp.GetRequiredService<DirectoryQuotaRepository>();
                return new DirectoryQuotaRepositoryProjectionMaintenanceStore(repository);
            });

            services.AddSingleton(sp =>
            {
                var fileSystem = sp.GetRequiredService<IFileSystem>();
                var logger = sp.GetRequiredService<ILogger<DirectoryQuotaRepository>>();
                return new DirectoryQuotaRepository(fileSystem, logger, options.QuotaDirectory, options.Sqlite);
            });

            // Register tenant manager
            services.AddSingleton<ITenantManager>(sp =>
            {
                var fileSystem = sp.GetRequiredService<IFileSystem>();
                var logger = sp.GetRequiredService<ILogger<TenantManager>>();
                return new TenantManager(fileSystem, logger, options.MetadataDirectory, autoCreateTenants: options.AutoCreateTenants);
            });

            services.AddSingleton<DirectoryQuotaManager>(sp =>
            {
                var quotaStore = sp.GetRequiredService<IQuotaProjectionStore>();
                var logger = sp.GetRequiredService<ILogger<DirectoryQuotaManager>>();
                var manager = new DirectoryQuotaManager(quotaStore, logger);
                if (options.QueueEventJournal.Enabled && quotaStore is DirectoryQuotaRepositoryProjectionStore)
                {
                    manager.SetQuotaAdmissionGuard((tenantId, ct) =>
                        sp.GetRequiredService<QueueEventProjectionService>().EnsureQuotaAdmissionAsync(tenantId, ct));
                }
                return manager;
            });
            services.AddSingleton<IDirectoryQuotaManager>(sp => sp.GetRequiredService<DirectoryQuotaManager>());

            services.AddSingleton<TenantQuotaManager>(sp =>
            {
                var quotaStore = sp.GetRequiredService<IQuotaProjectionStore>();
                var logger = sp.GetRequiredService<ILogger<TenantQuotaManager>>();
                var manager = new TenantQuotaManager(quotaStore, logger);
                if (options.QueueEventJournal.Enabled && quotaStore is DirectoryQuotaRepositoryProjectionStore)
                {
                    manager.SetQuotaAdmissionGuard((tenantId, ct) =>
                        sp.GetRequiredService<QueueEventProjectionService>().EnsureQuotaAdmissionAsync(tenantId, ct));
                }
                return manager;
            });
            services.AddSingleton<ITenantQuotaManager>(sp => sp.GetRequiredService<TenantQuotaManager>());

            services.AddSingleton<ISourceFileRelocator>(sp =>
                new SourceFileRelocator(sp.GetRequiredService<IFileSystem>()));

            // Register file watcher
            services.AddSingleton<IFileWatcher>(sp =>
            {
                var fileSystem = sp.GetRequiredService<IFileSystem>();
                var storagePool = sp.GetRequiredService<IStoragePool>();
                var tenantManager = sp.GetRequiredService<ITenantManager>();
                var logger = sp.GetRequiredService<ILogger<FileWatcher>>();
                var statisticsRecorder = sp.GetRequiredService<ILocusStatisticsRecorder>();
                return new FileWatcher(
                    fileSystem,
                    storagePool,
                    tenantManager,
                    logger,
                    options.FileWatcherConfigurationDirectory,
                    statisticsRecorder,
                    sp.GetService<ISourceCleanupStore>(),
                    options.SourceCleanup,
                    sp.GetRequiredService<ISourceFileRelocator>());
            });
            services.AddSingleton<IFileWatcherOptionsManager>(sp =>
            {
                var fileSystem = sp.GetRequiredService<IFileSystem>();
                var logger = sp.GetRequiredService<ILogger<FileWatcherOptionsManager>>();
                var configurationRoot = fileSystem.Path.Combine(
                    options.FileWatcherConfigurationDirectory,
                    ".service");
                return new FileWatcherOptionsManager(
                    fileSystem,
                    logger,
                    configurationRoot,
                    options.FileWatcherOptions);
            });
            services.AddSingleton<IFileWatcherAutoManager>(sp =>
            {
                var fileSystem = sp.GetRequiredService<IFileSystem>();
                var locusOptions = sp.GetRequiredService<LocusOptions>();
                var configurationRoot = fileSystem.Path.Combine(
                    locusOptions.FileWatcherConfigurationDirectory,
                    "auto-manager");

                return new FileWatcherAutoManager(
                    fileSystem,
                    sp.GetRequiredService<IFileWatcher>(),
                    sp.GetRequiredService<ITenantManager>(),
                    sp.GetRequiredService<ILogger<FileWatcherAutoManager>>(),
                    configurationRoot);
            });

            // Register file scheduler
            services.AddSingleton<IFileScheduler>(sp =>
            {
                var fileSystem = sp.GetRequiredService<IFileSystem>();
                var logger = sp.GetRequiredService<ILogger<FileScheduler>>();
                var volumeRegistry = sp.GetRequiredService<StorageVolumeRegistry>();
                var tenantQuotaManager = sp.GetRequiredService<ITenantQuotaManager>();
                var directoryQuotaManager = sp.GetRequiredService<IDirectoryQuotaManager>();
                var queueEventJournal = sp.GetService<IQueueEventJournal>();
                var projectionStore = sp.GetRequiredService<IQueueProjectionStore>();
                var processingTimeoutRecoveryService = sp.GetRequiredService<IProcessingTimeoutRecoveryService>();
                var projectionMaintenanceService = sp.GetService<IQueueProjectionMaintenanceService>();
                return new FileScheduler(
                    projectionStore,
                    fileSystem,
                    logger,
                    options.RetryPolicy,
                    volumeRegistry,
                    tenantQuotaManager,
                    directoryQuotaManager,
                    queueEventJournal,
                    options.QueueEventJournal.AllowLegacyNonJournalMode,
                    processingTimeoutRecoveryService,
                    options.CleanupOptions.ProcessingTimeout,
                    options.StoragePool.EmptyQueueTimedOutReclaimBatchSize,
                    options.StoragePool.BackgroundTimedOutReclaimBatchSize,
                    options.StoragePool.TimedOutReclaimCooldown,
                    options.StoragePool.EnableBackgroundTimedOutReclaim,
                    projectionMaintenanceService,
                    options.CleanupOptions.MaxOrphanMetadataScanPerRun);
            });

            // Register StoragePool as its concrete type so StorageVolumeInitializationService
            // can call AddVolumeAsync directly. IStoragePool forwards to the same instance.
            services.AddSingleton<StoragePool>(sp =>
            {
                var metadataRepo = sp.GetRequiredService<MetadataRepository>();
                var tenantQuotaManager = sp.GetRequiredService<ITenantQuotaManager>();
                var directoryQuotaManager = sp.GetRequiredService<IDirectoryQuotaManager>();
                var tenantManager = sp.GetRequiredService<ITenantManager>();
                var fileScheduler = sp.GetRequiredService<IFileScheduler>();
                var logger = sp.GetRequiredService<ILogger<StoragePool>>();
                var volumeRegistry = sp.GetRequiredService<StorageVolumeRegistry>();
                var queueEventJournal = sp.GetService<IQueueEventJournal>();
                var projectionStore = sp.GetRequiredService<IQueueProjectionStore>();
                var projectionWriteStore = sp.GetRequiredService<IQueueProjectionWriteStore>();
                var statisticsRecorder = sp.GetRequiredService<ILocusStatisticsRecorder>();

                // Volumes are NOT mounted here. StorageVolumeInitializationService mounts
                // them asynchronously in StartAsync, before requests are accepted.
                return new StoragePool(
                    metadataRepo,
                    tenantQuotaManager,
                    directoryQuotaManager,
                    tenantManager,
                    fileScheduler,
                    logger,
                    options.StoragePool.CompletionGuardStripeCount,
                    volumeRegistry,
                    queueEventJournal,
                    projectionStore,
                    projectionWriteStore,
                    options.QueueEventJournal.AllowLegacyNonJournalMode,
                    statisticsRecorder);
            });
            services.AddSingleton<IStoragePool>(sp => sp.GetRequiredService<StoragePool>());

            // Register StorageCleanupService as its concrete type so volumes can be registered
            // by StorageVolumeInitializationService. IStorageCleanupService forwards to the same instance.
            services.AddSingleton<StorageCleanupService>(sp =>
            {
                var metadataRepo = sp.GetRequiredService<MetadataRepository>();
                var quotaRepo = sp.GetRequiredService<DirectoryQuotaRepository>();
                var tenantQuotaManager = sp.GetRequiredService<ITenantQuotaManager>();
                var tenantManager = sp.GetRequiredService<ITenantManager>();
                var directoryQuotaManager = sp.GetRequiredService<IDirectoryQuotaManager>();
                var projectionStore = sp.GetRequiredService<IQueueProjectionStore>();
                var projectionCleanupStore = sp.GetRequiredService<IQueueProjectionCleanupStore>();
                var metadataMaintenanceStore = sp.GetRequiredService<IMetadataProjectionMaintenanceStore>();
                var quotaMaintenanceStore = sp.GetRequiredService<IQuotaProjectionMaintenanceStore>();
                var fileSystem = sp.GetRequiredService<IFileSystem>();
                var logger = sp.GetRequiredService<ILogger<StorageCleanupService>>();
                var volumeRegistry = sp.GetRequiredService<StorageVolumeRegistry>();
                var queueEventJournal = sp.GetService<IQueueEventJournal>();
                var processingTimeoutRecoveryService = sp.GetRequiredService<IProcessingTimeoutRecoveryService>();

                // Volumes are registered by StorageVolumeInitializationService after async mount.
                return new StorageCleanupService(
                    metadataRepo,
                    quotaRepo,
                    tenantQuotaManager,
                    fileSystem,
                    logger,
                    options.MetadataDirectory,
                    options.QuotaDirectory,
                    options.CleanupOptions,
                    volumeRegistry,
                    tenantManager,
                    queueEventJournal,
                    directoryQuotaManager,
                    projectionStore,
                    projectionCleanupStore,
                    metadataMaintenanceStore,
                    quotaMaintenanceStore,
                    options.QueueEventJournal.AllowLegacyNonJournalMode,
                    processingTimeoutRecoveryService);
            });
            services.AddSingleton<IStorageCleanupService>(sp => sp.GetRequiredService<StorageCleanupService>());

            // Mount volumes asynchronously at startup to avoid blocking Thread.Sleep calls.
            services.AddHostedService(sp => new StorageVolumeInitializationService(
                sp.GetRequiredService<StoragePool>(),
                sp.GetRequiredService<StorageCleanupService>(),
                sp.GetRequiredService<IFileSystem>(),
                sp.GetRequiredService<ILogger<StorageVolumeInitializationService>>(),
                options.Volumes,
                sp,
                sp.GetRequiredService<LocusStartupCoordinator>()));

            // Register database recovery service
            services.AddSingleton<IDatabaseRecoveryService, Locus.Storage.Data.DatabaseRecoveryService>(sp =>
            {
                var metadataRepo = sp.GetRequiredService<MetadataRepository>();
                var quotaRepo = sp.GetRequiredService<DirectoryQuotaRepository>();
                var fileSystem = sp.GetRequiredService<IFileSystem>();
                var logger = sp.GetRequiredService<ILogger<Locus.Storage.Data.DatabaseRecoveryService>>();
                var queueProjectionMaintenanceService = sp.GetService<IQueueProjectionMaintenanceService>();
                var storageCleanupService = sp.GetService<IStorageCleanupService>();
                var projectionStore = sp.GetRequiredService<IQueueProjectionStore>();
                var metadataMaintenanceStore = sp.GetRequiredService<IMetadataProjectionMaintenanceStore>();
                var quotaMaintenanceStore = sp.GetRequiredService<IQuotaProjectionMaintenanceStore>();

                return new Locus.Storage.Data.DatabaseRecoveryService(
                    metadataRepo,
                    quotaRepo,
                    fileSystem,
                    logger,
                    options.MetadataDirectory,
                    options.QuotaDirectory,
                    options.Volumes.ToDictionary(v => v.MountPath, v => v.VolumeId),
                    queueProjectionMaintenanceService,
                    storageCleanupService,
                    projectionStore,
                    metadataMaintenanceStore,
                    quotaMaintenanceStore);
            });

            if (options.QueueEventJournal.Enabled)
            {
                services.AddSingleton<IQueueEventJournal>(sp =>
                {
                    var fileSystem = sp.GetRequiredService<IFileSystem>();
                    var logger = sp.GetRequiredService<ILogger<FileQueueEventJournal>>();
                    return new FileQueueEventJournal(
                        fileSystem,
                        logger,
                        options.QueueEventJournal);
                });

                services.AddSingleton<QueueEventProjectionService>(sp =>
                {
                    var journal = sp.GetRequiredService<IQueueEventJournal>();
                    var metadataRepository = sp.GetRequiredService<MetadataRepository>();
                    var tenantQuotaManager = sp.GetRequiredService<ITenantQuotaManager>();
                    var directoryQuotaManager = sp.GetRequiredService<IDirectoryQuotaManager>();
                    var fileSystem = sp.GetRequiredService<IFileSystem>();
                    var logger = sp.GetRequiredService<ILogger<QueueEventProjectionService>>();
                    var storageCleanupService = sp.GetRequiredService<IStorageCleanupService>();
                    var projectionStore = sp.GetRequiredService<IQueueProjectionStore>();
                    var quotaMaintenanceStore = sp.GetRequiredService<IQuotaProjectionMaintenanceStore>();

                    return new QueueEventProjectionService(
                        journal,
                        metadataRepository,
                        tenantQuotaManager,
                        directoryQuotaManager,
                        fileSystem,
                        options.QueueEventJournal,
                        logger,
                        storageCleanupService,
                        projectionStore,
                        quotaMaintenanceStore,
                        sp.GetRequiredService<LocusStartupCoordinator>());
                });
                services.AddSingleton<IQueueProjectionMaintenanceService>(sp => sp.GetRequiredService<QueueEventProjectionService>());

                if (options.QueueEventJournal.EnableProjection)
                    services.AddHostedService(sp => sp.GetRequiredService<QueueEventProjectionService>());
            }

            if (options.SourceCleanup.Enabled)
            {
                services.AddSingleton<ISourceCleanupStore>(sp =>
                    new SourceCleanupStore(options.SourceCleanup.DatabasePath));
                services.AddHostedService(sp => new SourceCleanupWorker(
                    sp.GetRequiredService<ISourceCleanupStore>(),
                    sp.GetRequiredService<IFileSystem>(),
                    options.SourceCleanup,
                    sp.GetRequiredService<ILogger<SourceCleanupWorker>>(),
                    sp.GetRequiredService<LocusStartupCoordinator>(),
                    sp.GetRequiredService<IFileWatcher>(),
                    sp.GetRequiredService<IFileWatcherOptionsManager>(),
                    sp.GetRequiredService<ISourceFileRelocator>()));
            }

            // Register background cleanup service if enabled
            if (options.CleanupOptions.Enabled)
            {
                services.AddHostedService(sp => new BackgroundCleanupService(
                    sp.GetRequiredService<IStorageCleanupService>(),
                    options.CleanupOptions,
                    sp.GetRequiredService<ILogger<BackgroundCleanupService>>(),
                    sp.GetRequiredService<LocusStartupCoordinator>()));
            }

            // Orphaned-metadata reconciliation is a full-tenant walk, so it runs on its own schedule
            // instead of inside the deletion loop it used to block. It is registered outside the
            // CleanupOptions.Enabled guard on purpose: disabling physical deletion must not silently
            // disable metadata reconciliation. Set OrphanMetadataCleanupInterval to 00:00:00 to turn
            // this pass off on its own.
            if (options.CleanupOptions.OrphanMetadataCleanupInterval > TimeSpan.Zero)
            {
                services.AddHostedService(sp => new OrphanedMetadataCleanupService(
                    sp.GetRequiredService<IFileScheduler>(),
                    options.CleanupOptions,
                    sp.GetRequiredService<ILogger<OrphanedMetadataCleanupService>>(),
                    sp.GetRequiredService<LocusStartupCoordinator>()));
            }

            // Register orphan file recovery service if enabled
            if (options.OrphanRecoveryOptions.Enabled)
            {
                services.AddHostedService(sp => new OrphanFileRecoveryService(
                    sp.GetRequiredService<IStorageCleanupService>(),
                    options.OrphanRecoveryOptions,
                    sp.GetRequiredService<ILogger<OrphanFileRecoveryService>>(),
                    sp.GetRequiredService<LocusStartupCoordinator>()));
            }

            // Register database health check service if enabled
            if (options.EnableDatabaseHealthCheck)
            {
                var volumePaths = options.Volumes.Select(v => v.MountPath).ToList();
                services.AddHostedService(sp => new DatabaseHealthCheckService(
                    sp.GetRequiredService<IDatabaseRecoveryService>(),
                    sp.GetRequiredService<IFileSystem>(),
                    sp.GetRequiredService<ILogger<DatabaseHealthCheckService>>(),
                    options.MetadataDirectory,
                    volumePaths,
                    options.AutoRecoverCorruptedDatabasesOnStartup,
                    options.FailFastOnStartupRecoveryFailure,
                    startupCoordinator: sp.GetRequiredService<LocusStartupCoordinator>()));
            }

            // Store LocusOptions for runtime access (e.g., AutoCreateTenants)
            services.AddSingleton(options);

            // Initialize pre-configured tenants on startup
            services.AddHostedService(sp => new TenantInitializationService(
                sp.GetRequiredService<ITenantManager>(),
                sp.GetRequiredService<ITenantQuotaManager>(),
                sp.GetRequiredService<ILogger<TenantInitializationService>>(),
                options,
                sp.GetRequiredService<LocusStartupCoordinator>()));

            // Initialize pre-configured file watchers on startup
            if (options.FileWatchers.Count > 0)
            {
                services.AddHostedService(sp => new FileWatcherInitializationService(
                    sp.GetRequiredService<IFileWatcher>(),
                    sp.GetRequiredService<ILogger<FileWatcherInitializationService>>(),
                    options,
                    sp.GetRequiredService<LocusStartupCoordinator>()));
            }

            // Periodically scan persisted and dynamically registered watchers. The hosted service
            // asynchronously waits for runtime readiness and never performs work inside AddLocus.
            services.AddHostedService<BackgroundFileWatcherService>();

            return services;
        }
    }

    /// <summary>
    /// Marker service type used to detect a second <see cref="ServiceCollectionExtensions.AddLocus(IServiceCollection, LocusOptions)"/> call.
    /// </summary>
    internal sealed class LocusRegistrationMarker
    {
    }
}
