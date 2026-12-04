using System;
using System.IO;
using System.IO.Abstractions;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// Manages global file watcher service configuration with file-based persistence.
    /// </summary>
    public class FileWatcherOptionsManager : IFileWatcherOptionsManager
    {
        private readonly IFileSystem _fileSystem;
        private readonly ILogger<FileWatcherOptionsManager> _logger;
        private readonly string _configurationRoot;
        private readonly FileWatcherOptions _configuredDefaults;
        private readonly SemaphoreSlim _lock;
        private FileWatcherOptions? _cachedOptions;

        private static readonly JsonSerializerOptions JsonOptions = new JsonSerializerOptions
        {
            WriteIndented = true,
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase
        };

        /// <summary>
        /// Initializes a new instance of the <see cref="FileWatcherOptionsManager"/> class.
        /// </summary>
        public FileWatcherOptionsManager(
            IFileSystem fileSystem,
            ILogger<FileWatcherOptionsManager> logger,
            string? configurationRoot = null,
            FileWatcherOptions? configuredDefaults = null)
        {
            _fileSystem = fileSystem ?? throw new ArgumentNullException(nameof(fileSystem));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _configurationRoot = configurationRoot ?? Path.Combine(".locus", "config");
            _configuredDefaults = CloneOptions(configuredDefaults ?? new FileWatcherOptions());
            _lock = new SemaphoreSlim(1, 1);

            // Ensure configuration directory exists
            if (!_fileSystem.Directory.Exists(_configurationRoot))
            {
                _fileSystem.Directory.CreateDirectory(_configurationRoot);
            }
        }

        /// <inheritdoc/>
        public async Task<FileWatcherOptions> GetOptionsAsync(CancellationToken ct = default)
        {
            // Return cached options if available
            if (_cachedOptions != null)
            {
                return _cachedOptions;
            }

            await _lock.WaitAsync(ct);
            try
            {
                // Double-check after acquiring lock
                if (_cachedOptions != null)
                {
                    return _cachedOptions;
                }

                var options = await LoadOptionsAsync(ct);
                _cachedOptions = options;
                return options;
            }
            finally
            {
                _lock.Release();
            }
        }

        /// <inheritdoc/>
        public async Task UpdateOptionsAsync(FileWatcherOptions options, CancellationToken ct = default)
        {
            if (options == null)
                throw new ArgumentNullException(nameof(options));

            // Validate intervals
            if (options.DefaultPollingInterval < options.MinimumPollingInterval)
            {
                throw new ArgumentException(
                    $"DefaultPollingInterval ({options.DefaultPollingInterval}) cannot be less than MinimumPollingInterval ({options.MinimumPollingInterval})");
            }

            if (options.DefaultPollingInterval > options.MaximumPollingInterval)
            {
                throw new ArgumentException(
                    $"DefaultPollingInterval ({options.DefaultPollingInterval}) cannot be greater than MaximumPollingInterval ({options.MaximumPollingInterval})");
            }

            if (options.MaxParallelWatcherScans <= 0)
            {
                throw new ArgumentException(
                    $"MaxParallelWatcherScans ({options.MaxParallelWatcherScans}) must be greater than zero.");
            }

            // Store a snapshot, never the caller's live reference: later mutations of the caller's
            // object must not silently change the cached configuration.
            var snapshot = CloneOptions(options);

            await _lock.WaitAsync(ct);
            try
            {
                await SaveOptionsAsync(snapshot, ct);
                _cachedOptions = snapshot;
                _logger.LogInformation("File watcher options updated. Enabled: {Enabled}", snapshot.Enabled);
            }
            finally
            {
                _lock.Release();
            }
        }

        /// <inheritdoc/>
        public async Task EnableServiceAsync(CancellationToken ct = default)
        {
            var options = await GetOptionsAsync(ct);
            if (options.Enabled)
            {
                _logger.LogDebug("File watcher service is already enabled");
                return;
            }

            // Mutate a clone so a failed save cannot leave the cached instance disagreeing with disk.
            var updated = CloneOptions(options);
            updated.Enabled = true;
            await UpdateOptionsAsync(updated, ct);
            _logger.LogInformation("File watcher service enabled");
        }

        /// <inheritdoc/>
        public async Task DisableServiceAsync(CancellationToken ct = default)
        {
            var options = await GetOptionsAsync(ct);
            if (!options.Enabled)
            {
                _logger.LogDebug("File watcher service is already disabled");
                return;
            }

            // Mutate a clone so a failed save cannot leave the cached instance disagreeing with disk.
            var updated = CloneOptions(options);
            updated.Enabled = false;
            await UpdateOptionsAsync(updated, ct);
            _logger.LogInformation("File watcher service disabled");
        }

        /// <inheritdoc/>
        public async Task<bool> IsServiceEnabledAsync(CancellationToken ct = default)
        {
            var options = await GetOptionsAsync(ct);
            return options.Enabled;
        }

        private async Task<FileWatcherOptions> LoadOptionsAsync(CancellationToken ct = default)
        {
            var configPath = GetConfigurationPath();

            if (!_fileSystem.File.Exists(configPath))
            {
                _logger.LogDebug("File watcher options file not found, creating default configuration");
                var defaultOptions = CloneOptions(_configuredDefaults);
                await SaveOptionsAsync(defaultOptions, ct);
                return defaultOptions;
            }

            try
            {
                using (var stream = _fileSystem.File.OpenRead(configPath))
                {
                    var options = await JsonSerializer.DeserializeAsync<FileWatcherOptions>(stream, JsonOptions, ct);
                    return options ?? CloneOptions(_configuredDefaults);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to load file watcher options, using configured defaults");
                return CloneOptions(_configuredDefaults);
            }
        }

        private async Task SaveOptionsAsync(FileWatcherOptions options, CancellationToken ct = default)
        {
            var configPath = GetConfigurationPath();

            // Serialize to a temporary file first: a cancellation (typically a host shutdown during
            // the write) must not leave an empty or truncated options file behind, which the next
            // start would have to treat as corrupt.
            var tempPath = configPath + ".tmp." + Guid.NewGuid().ToString("N");

            try
            {
                using (var stream = _fileSystem.File.Create(tempPath))
                {
                    await JsonSerializer.SerializeAsync(stream, options, JsonOptions, ct);
                    await stream.FlushAsync(ct);
                }

                if (_fileSystem.File.Exists(configPath))
                    _fileSystem.File.Replace(tempPath, configPath, null);
                else
                    _fileSystem.File.Move(tempPath, configPath);
            }
            catch
            {
                try
                {
                    if (_fileSystem.File.Exists(tempPath))
                        _fileSystem.File.Delete(tempPath);
                }
                catch
                {
                    // Best-effort cleanup only.
                }

                throw;
            }
        }

        private string GetConfigurationPath()
        {
            return _fileSystem.Path.Combine(_configurationRoot, "file-watcher-options.json");
        }

        private static FileWatcherOptions CloneOptions(FileWatcherOptions source)
        {
            return new FileWatcherOptions
            {
                Enabled = source.Enabled,
                DefaultPollingInterval = source.DefaultPollingInterval,
                MinimumPollingInterval = source.MinimumPollingInterval,
                MaximumPollingInterval = source.MaximumPollingInterval,
                DisabledCheckInterval = source.DisabledCheckInterval,
                MaxParallelWatcherScans = source.MaxParallelWatcherScans
            };
        }
    }
}
