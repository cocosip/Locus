using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.FileSystem;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Locus.Benchmarks
{
    /// <summary>
    /// Benchmarks for concurrent operations
    /// Tests multi-threaded read/write performance
    /// </summary>
    [MemoryDiagnoser]
    [SimpleJob(warmupCount: 3, iterationCount: 10)]
    public class ConcurrentOperationsBenchmarks : IDisposable
    {
        private IFileSystem _fileSystem = null!;
        private MetadataRepository _metadataRepository = null!;
        private DirectoryQuotaRepository _quotaRepository = null!;
        private StoragePool _storagePool = null!;
        private IStorageVolume _volume = null!;
        private ITenantContext _tenant = null!;
        private List<string> _readBenchmarkFileKeys = new List<string>();
        private List<string> _mixedOperationsSeedKeys = new List<string>();
        private string _testDirectory = null!;
        private string _volumePath = null!;
        private byte[][] _writePayloads = Array.Empty<byte[]>();

        [GlobalSetup]
        public async Task Setup()
        {
            _fileSystem = new System.IO.Abstractions.FileSystem();
            var testId = Guid.NewGuid().ToString("N").Substring(0, 8);
            _testDirectory = Path.Combine(Path.GetTempPath(), $"locus-concurrent-bench-{testId}");
            _volumePath = Path.Combine(_testDirectory, "volume");
            _fileSystem.Directory.CreateDirectory(_testDirectory);
            _fileSystem.Directory.CreateDirectory(_volumePath);

            // Setup repositories
            var metadataLogger = NullLogger<MetadataRepository>.Instance;
            _metadataRepository = new MetadataRepository(_fileSystem, metadataLogger, Path.Combine(_testDirectory, "metadata"));

            var quotaLogger = NullLogger<DirectoryQuotaRepository>.Instance;
            _quotaRepository = new DirectoryQuotaRepository(_fileSystem, quotaLogger, Path.Combine(_testDirectory, "quota"));

            // Setup mocks
            var tenantQuotaManager = new Mock<ITenantQuotaManager>();
            tenantQuotaManager.Setup(m => m.CanAddFileAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(true);
            tenantQuotaManager.Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            tenantQuotaManager.Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);

            var directoryQuotaManager = new Mock<IDirectoryQuotaManager>();
            directoryQuotaManager.Setup(m => m.CanAddFileAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(true);
            directoryQuotaManager.Setup(m => m.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
            directoryQuotaManager.Setup(m => m.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);

            var tenantManager = new Mock<ITenantManager>();
            var tenantContext = new Mock<ITenantContext>();
            tenantContext.Setup(t => t.TenantId).Returns("benchmark-tenant");
            tenantContext.Setup(t => t.Status).Returns(TenantStatus.Enabled);
            tenantManager.Setup(m => m.GetTenantAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(tenantContext.Object);
            tenantManager.Setup(m => m.IsTenantEnabledAsync(It.IsAny<string>(), It.IsAny<CancellationToken>())).ReturnsAsync(true);

            var fileScheduler = new Mock<IFileScheduler>();

            var poolLogger = NullLogger<StoragePool>.Instance;
            _storagePool = new StoragePool(
                _metadataRepository,
                tenantQuotaManager.Object,
                directoryQuotaManager.Object,
                tenantManager.Object,
                fileScheduler.Object,
                poolLogger,
                allowLegacyNonJournalMode: true);

            // Local filesystem — skip startup delays (no K8s PVC synchronization needed).
            var volumeLogger = NullLogger<LocalFileSystemVolume>.Instance;
            _volume = new LocalFileSystemVolume(_fileSystem, volumeLogger, "vol-001", _volumePath);
            await _storagePool.AddVolumeAsync(_volume, initialDelayMs: 0, healthCheckDelayMs: 0);

            _tenant = tenantContext.Object;

            _writePayloads = Enumerable.Range(0, 256)
                .Select(i => Encoding.UTF8.GetBytes($"Payload-{i:D4}"))
                .ToArray();

            // Pre-populate stable read corpus for pure-read benchmark (no write cost mixed in).
            _readBenchmarkFileKeys = new List<string>(capacity: 10);
            for (int i = 0; i < 10; i++)
            {
                var content = new MemoryStream(Encoding.UTF8.GetBytes($"Read seed {i}"));
                var key = await _storagePool.WriteFileAsync(_tenant, content, null, CancellationToken.None);
                _readBenchmarkFileKeys.Add(key);
            }
        }

        [GlobalCleanup]
        public void Cleanup()
        {
            _metadataRepository?.Dispose();
            _quotaRepository?.Dispose();
            try
            {
                if (_fileSystem.Directory.Exists(_testDirectory))
                    _fileSystem.Directory.Delete(_testDirectory, recursive: true);
            }
            catch { }
        }

        [Benchmark(Description = "10 concurrent writes")]
        [Arguments(10)]
        public async Task ConcurrentWrites(int threadCount)
        {
            var tasks = new List<Task>();
            for (int i = 0; i < threadCount; i++)
            {
                int index = i;
                tasks.Add(Task.Run(() => WritePayloadAsync(_writePayloads[index % _writePayloads.Length])));
            }
            await Task.WhenAll(tasks);
        }

        [Benchmark(Description = "Core path: 100 concurrent writes (no Task.Run)")]
        public async Task ConcurrentWrites_100_CorePath()
        {
            var tasks = new Task[100];
            for (int i = 0; i < tasks.Length; i++)
            {
                tasks[i] = WritePayloadAsync(_writePayloads[i % _writePayloads.Length]);
            }

            await Task.WhenAll(tasks);
        }

        [Benchmark(Description = "50 concurrent writes")]
        [Arguments(50)]
        public async Task ConcurrentWrites_50(int threadCount)
        {
            await ConcurrentWrites(threadCount);
        }

        [Benchmark(Description = "100 concurrent writes")]
        [Arguments(100)]
        public async Task ConcurrentWrites_100(int threadCount)
        {
            await ConcurrentWrites(threadCount);
        }

        [Benchmark(Description = "10 concurrent reads (pure read)")]
        public async Task ConcurrentReads_PureRead()
        {
            var tasks = _readBenchmarkFileKeys.Select(key => Task.Run(async () =>
            {
                using var stream = await _storagePool.ReadFileAsync(_tenant, key, CancellationToken.None);
                using var reader = new StreamReader(stream);
                await reader.ReadToEndAsync();
            }));

            await Task.WhenAll(tasks);
        }

        [Benchmark(Description = "Core path: 10 concurrent reads (no Task.Run)")]
        public async Task ConcurrentReads_PureRead_CorePath()
        {
            var tasks = _readBenchmarkFileKeys.Select(ReadAsyncNoTaskRun);
            await Task.WhenAll(tasks);
        }

        [Benchmark(Description = "10 concurrent reads (write+read)")]
        public async Task ConcurrentReads_WriteThenRead()
        {
            // Keep this benchmark to show end-to-end "prepare + read" cost separately from pure reads.
            var fileKeys = new List<string>(capacity: 10);
            for (int i = 0; i < 10; i++)
            {
                var content = new MemoryStream(Encoding.UTF8.GetBytes($"Read content {i}"));
                var key = await _storagePool.WriteFileAsync(_tenant, content, null, CancellationToken.None);
                fileKeys.Add(key);
            }

            var tasks = fileKeys.Select(key => Task.Run(async () =>
            {
                using var stream = await _storagePool.ReadFileAsync(_tenant, key, CancellationToken.None);
                using var reader = new StreamReader(stream);
                await reader.ReadToEndAsync();
            }));

            await Task.WhenAll(tasks);
        }

        private async Task WritePayloadAsync(byte[] payload)
        {
            using var content = new MemoryStream(payload, writable: false);
            await _storagePool.WriteFileAsync(_tenant, content, null, CancellationToken.None);
        }

        private async Task ReadAsyncNoTaskRun(string key)
        {
            using var stream = await _storagePool.ReadFileAsync(_tenant, key, CancellationToken.None);
            using var reader = new StreamReader(stream);
            await reader.ReadToEndAsync();
        }

        /// <summary>
        /// Seeds the per-iteration read corpus for <see cref="MixedOperations"/> so the measured body
        /// contains only the 20 operations the benchmark name promises.
        /// </summary>
        [IterationSetup(Target = nameof(MixedOperations))]
        public async Task SeedMixedOperationsAsync()
        {
            _mixedOperationsSeedKeys = new List<string>(capacity: 5);
            for (int i = 0; i < 5; i++)
            {
                var content = new MemoryStream(Encoding.UTF8.GetBytes($"Existing {i}"));
                var key = await _storagePool.WriteFileAsync(_tenant, content, null, CancellationToken.None);
                _mixedOperationsSeedKeys.Add(key);
            }
        }

        [Benchmark(Description = "Mixed read/write operations (20 ops)")]
        public async Task MixedOperations()
        {
            // The read corpus is seeded in SeedMixedOperationsAsync, outside the measured body.
            var fileKeys = _mixedOperationsSeedKeys;

            // Benchmark: 10 writes + 10 reads
            var tasks = new List<Task>();

            // 10 concurrent writes
            for (int i = 0; i < 10; i++)
            {
                int index = i;
                tasks.Add(Task.Run(async () =>
                {
                    var content = new MemoryStream(Encoding.UTF8.GetBytes($"New {index}"));
                    await _storagePool.WriteFileAsync(_tenant, content, null, CancellationToken.None);
                }));
            }

            // 10 concurrent reads
            for (int i = 0; i < 10; i++)
            {
                int index = i % fileKeys.Count;
                tasks.Add(Task.Run(async () =>
                {
                    using var stream = await _storagePool.ReadFileAsync(_tenant, fileKeys[index], CancellationToken.None);
                    using var reader = new StreamReader(stream);
                    await reader.ReadToEndAsync();
                }));
            }

            await Task.WhenAll(tasks);
        }

        public void Dispose()
        {
            Cleanup();
        }
    }
}
