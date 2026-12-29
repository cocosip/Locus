using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    public class QueueEventProjectionConcurrencyTests : IDisposable
    {
        private readonly IFileSystem _fileSystem;
        private readonly string _rootDirectory;
        private readonly string _queueDirectory;
        private readonly string _volumeDirectory;

        public QueueEventProjectionConcurrencyTests()
        {
            _fileSystem = new System.IO.Abstractions.FileSystem();
            _rootDirectory = Path.Combine(Path.GetTempPath(), $"locus-test-projection-concurrency-{Guid.NewGuid():N}");
            _queueDirectory = Path.Combine(_rootDirectory, "queue");
            _volumeDirectory = Path.Combine(_rootDirectory, "volume");
            _fileSystem.Directory.CreateDirectory(_queueDirectory);
            _fileSystem.Directory.CreateDirectory(_volumeDirectory);
        }

        public void Dispose()
        {
            try
            {
                if (_fileSystem.Directory.Exists(_rootDirectory))
                    _fileSystem.Directory.Delete(_rootDirectory, recursive: true);
            }
            catch
            {
            }
        }

        [Fact]
        public void Validate_DefaultMaxConcurrentTenantProjections_IsSequential()
        {
            var options = new QueueEventJournalOptions();

            Assert.Equal(1, options.MaxConcurrentTenantProjections);
            options.Validate();
        }

        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        public void Validate_NonPositiveMaxConcurrentTenantProjections_Throws(int value)
        {
            var options = new QueueEventJournalOptions
            {
                MaxConcurrentTenantProjections = value
            };

            var ex = Assert.Throws<InvalidOperationException>(() => options.Validate());
            Assert.Contains("MaxConcurrentTenantProjections", ex.Message);
        }

        [Fact]
        public async Task ExecuteAsync_DefaultConcurrency_KeepsTenantProjectionSequential()
        {
            var gate = new ManualResetEventSlim(false);
            var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var store = new FakeProjectionStore();
            store.BatchUpsertHandler = async (tenantId, _, ct) =>
            {
                if (string.Equals(tenantId, "tenant-a", StringComparison.Ordinal))
                {
                    entered.TrySetResult(true);
                    await Task.Yield();
                    gate.Wait(ct);
                }
            };

            var journal = CreateSingleRecordJournal(("tenant-a", "file-a"), ("tenant-b", "file-b"));
            var options = CreateOptions(maxConcurrentTenantProjections: 1);
            var service = CreateService(journal, store, options);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => Task.FromResult(entered.Task.IsCompleted), TimeSpan.FromSeconds(10));
                await Task.Delay(200, TestContext.Current.CancellationToken);
                Assert.False(store.Contains("tenant-b", "file-b"));

                gate.Set();
                await WaitUntilAsync(() => Task.FromResult(store.Contains("tenant-b", "file-b")), TimeSpan.FromSeconds(10));

                Assert.True(store.Contains("tenant-a", "file-a"));
                Assert.Equal(0, store.TenantMismatches);
            }
            finally
            {
                gate.Set();
                await service.StopAsync(CancellationToken.None);
                service.Dispose();
            }
        }

        [Fact]
        public async Task ExecuteAsync_ConcurrentTenantProjections_DoNotBlockIndependentTenantOnSynchronousCall()
        {
            var gate = new ManualResetEventSlim(false);
            var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var store = new FakeProjectionStore();
            store.BatchUpsertHandler = (tenantId, _, ct) =>
            {
                if (string.Equals(tenantId, "tenant-a", StringComparison.Ordinal))
                {
                    entered.TrySetResult(true);
                    gate.Wait(ct);
                }

                return Task.CompletedTask;
            };

            var journal = CreateSingleRecordJournal(("tenant-a", "file-a"), ("tenant-b", "file-b"));
            var options = CreateOptions(maxConcurrentTenantProjections: 2);
            var service = CreateService(journal, store, options);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => Task.FromResult(entered.Task.IsCompleted), TimeSpan.FromSeconds(10));
                await WaitUntilAsync(() => Task.FromResult(store.Contains("tenant-b", "file-b")), TimeSpan.FromSeconds(10));
                Assert.False(gate.IsSet);

                gate.Set();
                await WaitUntilAsync(() => Task.FromResult(store.Contains("tenant-a", "file-a")), TimeSpan.FromSeconds(10));

                Assert.True(store.Contains("tenant-b", "file-b"));
                Assert.Equal(0, store.TenantMismatches);
            }
            finally
            {
                gate.Set();
                await service.StopAsync(CancellationToken.None);
                service.Dispose();
            }
        }

        [Fact]
        public async Task ExecuteAsync_ConcurrentTenantProjections_RespectsBoundAndProcessesAllTenants()
        {
            var tenants = Enumerable.Range(1, 5)
                .Select(index => ($"tenant-{index:000}", $"file-{index:000}"))
                .ToArray();
            var store = new FakeProjectionStore();
            var active = 0;
            var maxActive = 0;
            store.BatchUpsertHandler = async (_, _, ct) =>
            {
                var current = Interlocked.Increment(ref active);
                int observed;
                do
                {
                    observed = Volatile.Read(ref maxActive);
                }
                while (current > observed && Interlocked.CompareExchange(ref maxActive, current, observed) != observed);

                try
                {
                    await Task.Delay(30, ct).ConfigureAwait(false);
                }
                finally
                {
                    Interlocked.Decrement(ref active);
                }
            };

            var journal = CreateSingleRecordJournal(tenants);
            var options = CreateOptions(maxConcurrentTenantProjections: 2);
            options.MaxTenantsPerCycle = 3;
            var service = CreateService(journal, store, options);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () => Task.FromResult(tenants.All(tenant => store.Contains(tenant.Item1, tenant.Item2))),
                    TimeSpan.FromSeconds(10));

                Assert.InRange(maxActive, 1, 2);
                Assert.Equal(0, store.TenantMismatches);
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
                service.Dispose();
            }
        }

        [Fact]
        public async Task ExecuteAsync_MaintenanceFailure_IsIsolatedToFailingTenant()
        {
            var store = new FakeProjectionStore();
            var goodRecord = CreateAcceptedRecord("tenant-good", "file-good");
            var journal = new TestQueueEventJournal(
                new[] { "tenant-failing", "tenant-good" },
                (tenantId, offset, _) =>
                {
                    if (string.Equals(tenantId, "tenant-failing", StringComparison.Ordinal))
                    {
                        var record = new QueueEventRecord
                        {
                            TenantId = tenantId,
                            FileKey = "file-failing",
                            EventType = QueueEventType.DeleteSucceeded,
                            OccurredAtUtc = DateTime.UtcNow,
                        };
                        return Task.FromResult(new QueueEventReadBatch(new[] { record }, offset + 50, reachedEndOfFile: true));
                    }

                    if (offset == 0)
                    {
                        return Task.FromResult(new QueueEventReadBatch(new[] { goodRecord }, 50, reachedEndOfFile: true));
                    }

                    return Task.FromResult(new QueueEventReadBatch(Array.Empty<QueueEventRecord>(), offset, reachedEndOfFile: true));
                },
                compact: (tenantId, _) => string.Equals(tenantId, "tenant-failing", StringComparison.Ordinal)
                    ? Task.FromException<long>(new IOException("Simulated projection compaction failure."))
                    : Task.FromResult(0L),
                tail: (_, _) => Task.FromResult(1_000_000L));

            var options = CreateOptions(maxConcurrentTenantProjections: 1);
            options.EnableCompaction = true;
            options.MinBytesBeforeCompaction = 0;
            options.EnableAutomaticSnapshots = false;
            var service = CreateService(journal, store, options);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () => Task.FromResult(store.Contains("tenant-good", "file-good")),
                    TimeSpan.FromSeconds(10));

                Assert.True(store.Contains("tenant-good", "file-good"));
                Assert.Equal(0, store.TenantMismatches);
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
                service.Dispose();
            }
        }

        private QueueEventProjectionService CreateService(
            IQueueEventJournal journal,
            FakeProjectionStore store,
            QueueEventJournalOptions options)
        {
            return new QueueEventProjectionService(
                journal,
                metadataRepository: null,
                CreateTenantQuotaManager(),
                CreateDirectoryQuotaManager(),
                _fileSystem,
                options,
                new Mock<ILogger<QueueEventProjectionService>>().Object,
                projectionStore: store);
        }

        private QueueEventJournalOptions CreateOptions(int maxConcurrentTenantProjections)
        {
            return new QueueEventJournalOptions
            {
                QueueDirectory = _queueDirectory,
                Enabled = true,
                EnableProjection = true,
                MaxRecordsPerTenantPerCycle = 16,
                MaxTenantsPerCycle = 4,
                MaxConcurrentTenantProjections = maxConcurrentTenantProjections,
                BusyCycleDelay = TimeSpan.FromMilliseconds(5),
                IdleCycleDelay = TimeSpan.FromMilliseconds(5),
                MaxProjectionTimePerCycle = TimeSpan.FromSeconds(5),
                EnableAutomaticSnapshots = false,
                EnableCompaction = false,
            };
        }

        private TestQueueEventJournal CreateSingleRecordJournal(
            params (string TenantId, string FileKey)[] tenants)
        {
            var records = tenants.ToDictionary(
                tenant => tenant.TenantId,
                tenant => CreateAcceptedRecord(tenant.TenantId, tenant.FileKey),
                StringComparer.Ordinal);
            var tenantIds = tenants.Select(tenant => tenant.TenantId).ToArray();

            return new TestQueueEventJournal(
                tenantIds,
                (tenantId, offset, _) =>
                {
                    if (offset == 0 && records.TryGetValue(tenantId, out var record))
                    {
                        return Task.FromResult(new QueueEventReadBatch(new[] { record }, 50, reachedEndOfFile: true));
                    }

                    return Task.FromResult(new QueueEventReadBatch(Array.Empty<QueueEventRecord>(), offset, reachedEndOfFile: true));
                });
        }

        private QueueEventRecord CreateAcceptedRecord(string tenantId, string fileKey)
        {
            var physicalPath = Path.Combine(_volumeDirectory, tenantId, fileKey + ".dcm");
            _fileSystem.Directory.CreateDirectory(Path.GetDirectoryName(physicalPath)!);
            _fileSystem.File.WriteAllBytes(physicalPath, new byte[] { 1, 2, 3 });

            return new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                OccurredAtUtc = DateTime.UtcNow,
                VolumeId = "vol-001",
                PhysicalPath = physicalPath,
                DirectoryPath = "/incoming",
                FileSize = 3,
                Status = FileProcessingStatus.Pending,
                RetryCount = 0,
                OriginalFileName = fileKey + ".dcm",
                FileExtension = ".dcm",
            };
        }

        private static ITenantQuotaManager CreateTenantQuotaManager()
        {
            var mock = new Mock<ITenantQuotaManager>();
            mock.Setup(manager => manager.IncrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            mock.Setup(manager => manager.DecrementFileCountAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            return mock.Object;
        }

        private static IDirectoryQuotaManager CreateDirectoryQuotaManager()
        {
            var mock = new Mock<IDirectoryQuotaManager>();
            mock.Setup(manager => manager.IncrementFileCountAsync(
                    It.IsAny<string>(),
                    It.IsAny<string>(),
                    It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            mock.Setup(manager => manager.DecrementFileCountAsync(
                    It.IsAny<string>(),
                    It.IsAny<string>(),
                    It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            return mock.Object;
        }

        private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan timeout)
        {
            var stopwatch = Stopwatch.StartNew();
            while (stopwatch.Elapsed < timeout)
            {
                if (await condition().ConfigureAwait(false))
                    return;

                await Task.Delay(10).ConfigureAwait(false);
            }

            Assert.True(await condition().ConfigureAwait(false), "Condition was not satisfied before the timeout.");
        }

        private sealed class TestQueueEventJournal : IQueueEventJournal
        {
            private readonly IReadOnlyList<string> _tenantIds;
            private readonly Func<string, long, CancellationToken, Task<QueueEventReadBatch>> _readBatch;
            private readonly Func<string, CancellationToken, Task<long>>? _compact;
            private readonly Func<string, CancellationToken, Task<long>>? _tail;

            public TestQueueEventJournal(
                IReadOnlyList<string> tenantIds,
                Func<string, long, CancellationToken, Task<QueueEventReadBatch>> readBatch,
                Func<string, CancellationToken, Task<long>>? compact = null,
                Func<string, CancellationToken, Task<long>>? tail = null)
            {
                _tenantIds = tenantIds;
                _readBatch = readBatch;
                _compact = compact;
                _tail = tail;
            }

            public Task AppendAsync(QueueEventRecord record, CancellationToken ct = default)
                => throw new NotSupportedException();

            public Task AppendBatchAsync(IReadOnlyList<QueueEventRecord> records, CancellationToken ct = default)
                => throw new NotSupportedException();

            public Task<QueueEventReadBatch> ReadBatchAsync(
                string tenantId,
                long offset,
                int maxRecords,
                CancellationToken ct = default)
                => _readBatch(tenantId, offset, ct);

            public Task<long> CompactAsync(string tenantId, long processedOffset, CancellationToken ct = default)
                => _compact != null ? _compact(tenantId, ct) : Task.FromResult(processedOffset);

            public Task<long> GetTailOffsetAsync(string tenantId, CancellationToken ct = default)
                => _tail != null ? _tail(tenantId, ct) : Task.FromResult(0L);

            public Task<long> GetBaseOffsetAsync(string tenantId, CancellationToken ct = default)
                => Task.FromResult(0L);

            public Task<IReadOnlyList<string>> GetTenantIdsAsync(CancellationToken ct = default)
                => Task.FromResult(_tenantIds);
        }

        private sealed class FakeProjectionStore : IQueueProjectionStore, IQueueProjectionBatchStore
        {
            private readonly object _sync = new();
            private readonly Dictionary<(string TenantId, string FileKey), FileMetadata> _files = new();
            private int _tenantMismatches;

            public Func<string, FileMetadata, CancellationToken, Task>? BatchUpsertHandler { get; set; }

            public int TenantMismatches => Volatile.Read(ref _tenantMismatches);

            public bool Contains(string tenantId, string fileKey)
            {
                lock (_sync)
                {
                    return _files.ContainsKey((tenantId, fileKey));
                }
            }

            public IQueueProjectionBatch BeginBatch(string tenantId) => new FakeProjectionBatch(this, tenantId);

            public void RecordTenantMismatch() => Interlocked.Increment(ref _tenantMismatches);

            public Task<IReadOnlyList<string>> GetProjectedTenantIdsAsync(CancellationToken ct = default)
            {
                lock (_sync)
                {
                    return Task.FromResult<IReadOnlyList<string>>(
                        _files.Keys.Select(key => key.TenantId).Distinct(StringComparer.Ordinal).ToArray());
                }
            }

            public Task<FileMetadata?> LeaseNextPendingFileAsync(string tenantId, CancellationToken ct = default)
                => Task.FromResult<FileMetadata?>(null);

            public Task<IReadOnlyList<FileMetadata>> LeaseNextPendingBatchAsync(
                string tenantId,
                int batchSize,
                CancellationToken ct = default)
                => Task.FromResult<IReadOnlyList<FileMetadata>>(Array.Empty<FileMetadata>());

            public Task<FileMetadata?> GetProjectedFileAsync(
                string tenantId,
                string fileKey,
                CancellationToken ct = default)
            {
                lock (_sync)
                {
                    return Task.FromResult(
                        _files.TryGetValue((tenantId, fileKey), out var metadata) ? metadata.Clone() : null);
                }
            }

            public Task<FileMetadata?> TryUpdateProjectedProcessingFileAsync(
                string tenantId,
                string fileKey,
                DateTime expectedProcessingStartTimeUtc,
                Func<FileMetadata, FileMetadata> updateFactory,
                CancellationToken ct = default)
                => Task.FromResult<FileMetadata?>(null);

            public Task<FileMetadata?> TryMarkProjectedPendingFileAsProcessingAsync(
                string tenantId,
                string fileKey,
                DateTime processingStartTimeUtc,
                CancellationToken ct = default)
                => Task.FromResult<FileMetadata?>(null);

            public Task<FileMetadata?> TryResetProjectedFileToPendingAsync(
                string tenantId,
                string fileKey,
                CancellationToken ct = default)
                => Task.FromResult<FileMetadata?>(null);

            public Task UpsertProjectedFileAsync(FileMetadata metadata, CancellationToken ct = default)
            {
                lock (_sync)
                {
                    _files[(metadata.TenantId, metadata.FileKey)] = metadata.Clone();
                }

                return Task.CompletedTask;
            }

            public Task<bool> RemoveProjectedFileAsync(
                string tenantId,
                string fileKey,
                CancellationToken ct = default)
            {
                lock (_sync)
                {
                    return Task.FromResult(_files.Remove((tenantId, fileKey)));
                }
            }

            public Task<IReadOnlyList<FileMetadata>> GetProjectedFilesAsync(
                string tenantId,
                CancellationToken ct = default)
            {
                lock (_sync)
                {
                    return Task.FromResult<IReadOnlyList<FileMetadata>>(
                        _files
                            .Where(pair => string.Equals(pair.Key.TenantId, tenantId, StringComparison.Ordinal))
                            .Select(pair => pair.Value.Clone())
                            .ToArray());
                }
            }

            public Task<IReadOnlyList<FileMetadata>> GetProjectedFilesAsync(
                string tenantId,
                int skip,
                int take,
                CancellationToken ct = default)
            {
                lock (_sync)
                {
                    return Task.FromResult<IReadOnlyList<FileMetadata>>(
                        _files
                            .Where(pair => string.Equals(pair.Key.TenantId, tenantId, StringComparison.Ordinal))
                            .Select(pair => pair.Value.Clone())
                            .Skip(skip)
                            .Take(take)
                            .ToArray());
                }
            }
        }

        private sealed class FakeProjectionBatch : IQueueProjectionBatch, IDisposable
        {
            private readonly object _sync = new();
            private readonly FakeProjectionStore _store;
            private readonly Dictionary<string, FileMetadata> _staged = new(StringComparer.Ordinal);

            public FakeProjectionBatch(FakeProjectionStore store, string tenantId)
            {
                _store = store;
                TenantId = tenantId;
            }

            public string TenantId { get; }

            public async Task UpsertProjectedFileAsync(FileMetadata metadata, CancellationToken ct = default)
            {
                if (!string.Equals(metadata.TenantId, TenantId, StringComparison.Ordinal))
                    _store.RecordTenantMismatch();

                var handler = _store.BatchUpsertHandler;
                if (handler != null)
                    await handler(TenantId, metadata, ct).ConfigureAwait(false);

                lock (_sync)
                {
                    _staged[metadata.FileKey] = metadata.Clone();
                }
            }

            public Task<bool> RemoveProjectedFileAsync(string fileKey, CancellationToken ct = default)
            {
                lock (_sync)
                {
                    return Task.FromResult(_staged.Remove(fileKey));
                }
            }

            public Task<FileMetadata?> TryGetProjectedFileAsync(string fileKey, CancellationToken ct = default)
            {
                lock (_sync)
                {
                    if (_staged.TryGetValue(fileKey, out var metadata))
                        return Task.FromResult<FileMetadata?>(metadata.Clone());
                }

                return _store.GetProjectedFileAsync(TenantId, fileKey, ct);
            }

            public Task FlushAsync(CancellationToken ct = default)
            {
                FileMetadata[] staged;
                lock (_sync)
                {
                    staged = _staged.Values.Select(metadata => metadata.Clone()).ToArray();
                    _staged.Clear();
                }

                return Task.WhenAll(staged.Select(metadata => _store.UpsertProjectedFileAsync(metadata, ct)));
            }

            public void Dispose()
            {
            }
        }
    }
}
