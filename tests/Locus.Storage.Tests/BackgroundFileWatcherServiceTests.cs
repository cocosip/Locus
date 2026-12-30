using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    public class BackgroundFileWatcherServiceTests
    {
        [Fact]
        public async Task StartAsync_WhenRuntimeIsNotReady_ReturnsWithoutScanning()
        {
            var fileWatcher = new Mock<IFileWatcher>(MockBehavior.Strict);
            var optionsManager = new Mock<IFileWatcherOptionsManager>(MockBehavior.Strict);
            var startupCoordinator = new LocusStartupCoordinator();
            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                NullLogger<BackgroundFileWatcherService>.Instance,
                startupCoordinator);

            var startTask = service.StartAsync(CancellationToken.None);
            var completed = await Task.WhenAny(startTask, Task.Delay(TimeSpan.FromSeconds(1)));

            Assert.Same(startTask, completed);
            Assert.True(startTask.IsCompletedSuccessfully);
            optionsManager.Verify(
                manager => manager.GetOptionsAsync(It.IsAny<CancellationToken>()),
                Times.Never);

            await service.StopAsync(CancellationToken.None);
        }

        [Fact]
        public async Task StopAsync_FlushesFileWatcherState()
        {
            var fileWatcher = new Mock<IFileWatcher>(MockBehavior.Strict);
            var stateFlusher = fileWatcher.As<IFileWatcherStateFlusher>();
            var optionsManager = new Mock<IFileWatcherOptionsManager>(MockBehavior.Strict);
            var optionsRead = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            optionsManager
                .Setup(manager => manager.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(() =>
                {
                    optionsRead.TrySetResult(true);
                    return new FileWatcherOptions
                    {
                        Enabled = false,
                        DisabledCheckInterval = TimeSpan.FromMinutes(1)
                    };
                });
            stateFlusher
                .Setup(flusher => flusher.FlushStateAsync(It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                NullLogger<BackgroundFileWatcherService>.Instance);

            await service.StartAsync(CancellationToken.None);
            await optionsRead.Task.WaitAsync(TimeSpan.FromSeconds(1));
            await service.StopAsync(CancellationToken.None);

            stateFlusher.Verify(
                flusher => flusher.FlushStateAsync(It.IsAny<CancellationToken>()),
                Times.Once);
        }

        [Fact]
        public async Task ExecuteAsync_WhenScanExceedsPollingInterval_DoesNotOverlapSameWatcher()
        {
            var options = new FileWatcherOptions
            {
                Enabled = true,
                DefaultPollingInterval = TimeSpan.FromMilliseconds(10),
                MinimumPollingInterval = TimeSpan.FromMilliseconds(10),
                MaximumPollingInterval = TimeSpan.FromSeconds(5),
                DisabledCheckInterval = TimeSpan.FromMilliseconds(100),
                MaxParallelWatcherScans = 4
            };
            var watcher = new FileWatcherConfiguration
            {
                WatcherId = "slow-scan",
                Enabled = true,
                PollingInterval = TimeSpan.FromMilliseconds(10),
                WatchPath = "/watch/slow-scan"
            };
            var fileWatcher = new Mock<IFileWatcher>();
            var optionsManager = new Mock<IFileWatcherOptionsManager>();
            var scanCount = 0;
            var inFlight = 0;
            var maxInFlight = 0;

            optionsManager
                .Setup(manager => manager.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options);
            fileWatcher
                .Setup(w => w.GetAllWatchersAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { watcher });
            fileWatcher
                .Setup(w => w.ScanNowAsync(watcher, It.IsAny<CancellationToken>()))
                .Returns<FileWatcherConfiguration, CancellationToken>(async (_, token) =>
                {
                    Interlocked.Increment(ref scanCount);
                    var current = Interlocked.Increment(ref inFlight);
                    UpdateMax(ref maxInFlight, current);
                    try
                    {
                        await Task.Delay(TimeSpan.FromMilliseconds(100), token);
                        return new FileWatcherScanResult();
                    }
                    finally
                    {
                        Interlocked.Decrement(ref inFlight);
                    }
                });

            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                NullLogger<BackgroundFileWatcherService>.Instance);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () => Volatile.Read(ref scanCount) >= 2,
                    TimeSpan.FromSeconds(2),
                    "Timed out waiting for two completed scan starts.");
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            Assert.Equal(1, maxInFlight);
        }

        [Fact]
        public async Task ExecuteAsync_WithMultipleSlowWatchers_RunsWatchersInParallelWithoutSelfOverlap()
        {
            var options = new FileWatcherOptions
            {
                Enabled = true,
                DefaultPollingInterval = TimeSpan.FromMilliseconds(10),
                MinimumPollingInterval = TimeSpan.FromMilliseconds(10),
                MaximumPollingInterval = TimeSpan.FromSeconds(5),
                DisabledCheckInterval = TimeSpan.FromMilliseconds(100),
                MaxParallelWatcherScans = 2
            };
            var watchers = new[]
            {
                new FileWatcherConfiguration
                {
                    WatcherId = "slow-a",
                    Enabled = true,
                    PollingInterval = TimeSpan.FromMilliseconds(10),
                    WatchPath = "/watch/slow-a"
                },
                new FileWatcherConfiguration
                {
                    WatcherId = "slow-b",
                    Enabled = true,
                    PollingInterval = TimeSpan.FromMilliseconds(10),
                    WatchPath = "/watch/slow-b"
                }
            };
            var fileWatcher = new Mock<IFileWatcher>();
            var optionsManager = new Mock<IFileWatcherOptionsManager>();
            var scanCounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
            var inFlightByWatcher = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
            var maxInFlightByWatcher = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
            var globalInFlight = 0;
            var maxGlobalInFlight = 0;

            optionsManager
                .Setup(manager => manager.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options);
            fileWatcher
                .Setup(w => w.GetAllWatchersAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(watchers);
            fileWatcher
                .Setup(w => w.ScanNowAsync(It.IsAny<FileWatcherConfiguration>(), It.IsAny<CancellationToken>()))
                .Returns<FileWatcherConfiguration, CancellationToken>(async (watcher, token) =>
                {
                    scanCounts.AddOrUpdate(watcher.WatcherId, 1, (_, current) => current + 1);
                    var watcherInFlight = inFlightByWatcher.AddOrUpdate(
                        watcher.WatcherId,
                        1,
                        (_, current) => current + 1);
                    maxInFlightByWatcher.AddOrUpdate(
                        watcher.WatcherId,
                        watcherInFlight,
                        (_, current) => Math.Max(current, watcherInFlight));
                    var currentGlobalInFlight = Interlocked.Increment(ref globalInFlight);
                    UpdateMax(ref maxGlobalInFlight, currentGlobalInFlight);

                    try
                    {
                        await Task.Delay(TimeSpan.FromMilliseconds(100), token);
                        return new FileWatcherScanResult();
                    }
                    finally
                    {
                        inFlightByWatcher.AddOrUpdate(watcher.WatcherId, 0, (_, current) => current - 1);
                        Interlocked.Decrement(ref globalInFlight);
                    }
                });

            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                NullLogger<BackgroundFileWatcherService>.Instance);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () => watchers.All(w => GetCount(scanCounts, w.WatcherId) >= 2),
                    TimeSpan.FromSeconds(2),
                    "Timed out waiting for both watchers to start twice.");
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            Assert.Equal(2, maxGlobalInFlight);
            Assert.All(watchers, watcher =>
                Assert.Equal(1, GetCount(maxInFlightByWatcher, watcher.WatcherId)));
        }

        [Fact]
        public async Task ExecuteAsync_FastWatcherIsNotSlowedBySlowWatcher()
        {
            var options = new FileWatcherOptions
            {
                Enabled = true,
                DefaultPollingInterval = TimeSpan.FromMilliseconds(100),
                MinimumPollingInterval = TimeSpan.FromMilliseconds(10),
                MaximumPollingInterval = TimeSpan.FromSeconds(5),
                DisabledCheckInterval = TimeSpan.FromMilliseconds(100),
                MaxParallelWatcherScans = 4
            };

            var fastWatcher = new FileWatcherConfiguration
            {
                WatcherId = "fast",
                Enabled = true,
                PollingInterval = TimeSpan.FromMilliseconds(30),
                WatchPath = "/watch/fast"
            };
            var slowWatcher = new FileWatcherConfiguration
            {
                WatcherId = "slow",
                Enabled = true,
                PollingInterval = TimeSpan.FromSeconds(5),
                WatchPath = "/watch/slow"
            };

            var service = CreateService(options, new[] { fastWatcher, slowWatcher }, out var scanCounts);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () => GetCount(scanCounts, "fast") >= 1 && GetCount(scanCounts, "slow") >= 1,
                    TimeSpan.FromSeconds(2),
                    "Timed out waiting for initial watcher scan.");

                // The 2s deadline must stay before the second slow scan even under load.
                await WaitUntilAsync(
                    () => GetCount(scanCounts, "fast") >= 4,
                    TimeSpan.FromSeconds(2),
                    "Timed out waiting for fast watcher to scan repeatedly.");
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var fastCount = GetCount(scanCounts, "fast");
            var slowCount = GetCount(scanCounts, "slow");

            Assert.True(fastCount >= 4, $"Fast watcher should scan repeatedly; actual count={fastCount}.");
            Assert.Equal(1, slowCount);
        }

        [Fact]
        public async Task ExecuteAsync_WhenSlowScanIsRunning_FastWatcherContinuesOnItsOwnSchedule()
        {
            var options = new FileWatcherOptions
            {
                Enabled = true,
                DefaultPollingInterval = TimeSpan.FromMilliseconds(100),
                MinimumPollingInterval = TimeSpan.FromMilliseconds(10),
                MaximumPollingInterval = TimeSpan.FromSeconds(10),
                DisabledCheckInterval = TimeSpan.FromMilliseconds(100),
                MaxParallelWatcherScans = 2
            };
            var fastWatcher = new FileWatcherConfiguration
            {
                WatcherId = "fast-running",
                Enabled = true,
                PollingInterval = TimeSpan.FromMilliseconds(20),
                WatchPath = "/watch/fast-running"
            };
            var slowWatcher = new FileWatcherConfiguration
            {
                WatcherId = "slow-running",
                Enabled = true,
                PollingInterval = TimeSpan.FromSeconds(5),
                WatchPath = "/watch/slow-running"
            };
            var fileWatcher = new Mock<IFileWatcher>();
            var optionsManager = new Mock<IFileWatcherOptionsManager>();
            var slowStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseSlow = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var fastScannedWhileSlowRunning = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var fastScanCount = 0;

            optionsManager
                .Setup(manager => manager.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options);
            fileWatcher
                .Setup(w => w.GetAllWatchersAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { fastWatcher, slowWatcher });
            fileWatcher
                .Setup(w => w.ScanNowAsync(It.IsAny<FileWatcherConfiguration>(), It.IsAny<CancellationToken>()))
                .Returns<FileWatcherConfiguration, CancellationToken>(async (watcher, token) =>
                {
                    if (watcher.WatcherId == slowWatcher.WatcherId)
                    {
                        slowStarted.TrySetResult(true);
                        await releaseSlow.Task;
                    }
                    else if (slowStarted.Task.IsCompleted && !releaseSlow.Task.IsCompleted)
                    {
                        if (Interlocked.Increment(ref fastScanCount) >= 10)
                        {
                            fastScannedWhileSlowRunning.TrySetResult(true);
                        }
                    }

                    return new FileWatcherScanResult();
                });

            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                NullLogger<BackgroundFileWatcherService>.Instance);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await slowStarted.Task.WaitAsync(TimeSpan.FromSeconds(15));
                await fastScannedWhileSlowRunning.Task.WaitAsync(TimeSpan.FromSeconds(15));
            }
            finally
            {
                releaseSlow.TrySetResult(true);
                await service.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public async Task ExecuteAsync_SlowWatcherIsNotOverScannedByFastWatcher()
        {
            var options = new FileWatcherOptions
            {
                Enabled = true,
                DefaultPollingInterval = TimeSpan.FromMilliseconds(100),
                MinimumPollingInterval = TimeSpan.FromMilliseconds(10),
                MaximumPollingInterval = TimeSpan.FromSeconds(5),
                DisabledCheckInterval = TimeSpan.FromMilliseconds(100),
                MaxParallelWatcherScans = 4
            };

            var fastWatcher = new FileWatcherConfiguration
            {
                WatcherId = "fast",
                Enabled = true,
                PollingInterval = TimeSpan.FromMilliseconds(40),
                WatchPath = "/watch/fast"
            };
            var slowWatcher = new FileWatcherConfiguration
            {
                WatcherId = "slow",
                Enabled = true,
                PollingInterval = TimeSpan.FromMilliseconds(250),
                WatchPath = "/watch/slow"
            };

            var fileWatcher = new Mock<IFileWatcher>();
            var optionsManager = new Mock<IFileWatcherOptionsManager>();
            var fastScanCount = 0;
            var slowScanStarts = new ConcurrentQueue<long>();

            optionsManager
                .Setup(manager => manager.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options);
            fileWatcher
                .Setup(w => w.GetAllWatchersAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { fastWatcher, slowWatcher });
            fileWatcher
                .Setup(w => w.ScanNowAsync(It.IsAny<FileWatcherConfiguration>(), It.IsAny<CancellationToken>()))
                .Returns<FileWatcherConfiguration, CancellationToken>((watcher, _) =>
                {
                    if (watcher.WatcherId == slowWatcher.WatcherId)
                        slowScanStarts.Enqueue(Stopwatch.GetTimestamp());
                    else
                        Interlocked.Increment(ref fastScanCount);

                    return Task.FromResult(new FileWatcherScanResult());
                });

            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                NullLogger<BackgroundFileWatcherService>.Instance);

            await service.StartAsync(CancellationToken.None);
            try
            {
                // Observe several slow scans instead of a fixed wall-clock window: under CI load the
                // scheduler loop may sleep past a due time and scan both watchers in the same wakeup,
                // which makes a fixed-window scan-count ratio flaky without indicating over-scanning.
                await WaitUntilAsync(
                    () => Volatile.Read(ref fastScanCount) >= 3 && slowScanStarts.Count >= 3,
                    TimeSpan.FromSeconds(10),
                    $"Timed out waiting for repeated watcher scans. Fast={Volatile.Read(ref fastScanCount)}, Slow={slowScanStarts.Count}.");
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var slowStarts = slowScanStarts.ToArray();
            var fastCount = Volatile.Read(ref fastScanCount);

            // Every scan of a due watcher is at least as likely for the fast watcher, so it must never
            // run less often than the slow one.
            Assert.True(
                fastCount >= slowStarts.Length,
                $"Fast watcher should not run less often than the slow watcher. Fast={fastCount}, Slow={slowStarts.Length}.");

            // The invariant that matters: the slow watcher is never scanned faster than its polling
            // interval. A scheduler that ignores per-watcher due times would rescan it every loop.
            for (var i = 1; i < slowStarts.Length; i++)
            {
                var gap = Stopwatch.GetElapsedTime(slowStarts[i - 1], slowStarts[i]);
                Assert.True(
                    gap >= TimeSpan.FromMilliseconds(150),
                    $"Slow watcher was rescanned after {gap.TotalMilliseconds:F0}ms, below its 250ms polling interval.");
            }
        }

        [Fact]
        public async Task ExecuteAsync_RespectsMaxParallelWatcherScans()
        {
            var options = new FileWatcherOptions
            {
                Enabled = true,
                DefaultPollingInterval = TimeSpan.FromMilliseconds(100),
                MinimumPollingInterval = TimeSpan.FromMilliseconds(10),
                MaximumPollingInterval = TimeSpan.FromSeconds(5),
                DisabledCheckInterval = TimeSpan.FromMilliseconds(100),
                MaxParallelWatcherScans = 2
            };

            var watchers = new[]
            {
                new FileWatcherConfiguration { WatcherId = "w1", Enabled = true, PollingInterval = TimeSpan.FromSeconds(5), WatchPath = "/watch/w1" },
                new FileWatcherConfiguration { WatcherId = "w2", Enabled = true, PollingInterval = TimeSpan.FromSeconds(5), WatchPath = "/watch/w2" },
                new FileWatcherConfiguration { WatcherId = "w3", Enabled = true, PollingInterval = TimeSpan.FromSeconds(5), WatchPath = "/watch/w3" },
                new FileWatcherConfiguration { WatcherId = "w4", Enabled = true, PollingInterval = TimeSpan.FromSeconds(5), WatchPath = "/watch/w4" }
            };

            var fileWatcher = new Mock<IFileWatcher>();
            var optionsManager = new Mock<IFileWatcherOptionsManager>();
            var scanCounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
            var inFlight = 0;
            var maxInFlight = 0;

            optionsManager
                .Setup(m => m.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options);
            optionsManager
                .Setup(m => m.IsServiceEnabledAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);

            fileWatcher
                .Setup(m => m.GetAllWatchersAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(watchers);

            fileWatcher
                .Setup(m => m.ScanNowAsync(It.IsAny<FileWatcherConfiguration>(), It.IsAny<CancellationToken>()))
                .Returns<FileWatcherConfiguration, CancellationToken>(async (watcher, token) =>
                {
                    scanCounts.AddOrUpdate(watcher.WatcherId, 1, (_, current) => current + 1);

                    var currentInFlight = Interlocked.Increment(ref inFlight);
                    UpdateMax(ref maxInFlight, currentInFlight);

                    try
                    {
                        await Task.Delay(120, token);
                        return new FileWatcherScanResult();
                    }
                    finally
                    {
                        Interlocked.Decrement(ref inFlight);
                    }
                });

            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                NullLogger<BackgroundFileWatcherService>.Instance);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(
                    () => watchers.All(w => GetCount(scanCounts, w.WatcherId) >= 1),
                    TimeSpan.FromSeconds(3),
                    "Timed out waiting for all watchers to be scanned at least once.");
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            Assert.InRange(maxInFlight, 2, 2);
        }

        private static BackgroundFileWatcherService CreateService(
            FileWatcherOptions options,
            IReadOnlyCollection<FileWatcherConfiguration> watchers,
            out ConcurrentDictionary<string, int> scanCounts)
        {
            var fileWatcher = new Mock<IFileWatcher>();
            var optionsManager = new Mock<IFileWatcherOptionsManager>();

            var localCounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
            scanCounts = localCounts;

            optionsManager
                .Setup(m => m.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options);
            optionsManager
                .Setup(m => m.IsServiceEnabledAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options.Enabled);

            fileWatcher
                .Setup(m => m.GetAllWatchersAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(watchers);

            fileWatcher
                .Setup(m => m.ScanNowAsync(It.IsAny<FileWatcherConfiguration>(), It.IsAny<CancellationToken>()))
                .Returns<FileWatcherConfiguration, CancellationToken>((watcher, _) =>
                {
                    localCounts.AddOrUpdate(watcher.WatcherId, 1, (_, current) => current + 1);
                    return Task.FromResult(new FileWatcherScanResult());
                });

            return new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                NullLogger<BackgroundFileWatcherService>.Instance);
        }

        [Fact]
        public async Task ExecuteAsync_UsesConfigurationScanOverload()
        {
            var options = new FileWatcherOptions
            {
                Enabled = true,
                DefaultPollingInterval = TimeSpan.FromMilliseconds(100),
                MinimumPollingInterval = TimeSpan.FromMilliseconds(10),
                MaximumPollingInterval = TimeSpan.FromSeconds(5),
                DisabledCheckInterval = TimeSpan.FromMilliseconds(100),
                MaxParallelWatcherScans = 1
            };

            var watcher = new FileWatcherConfiguration
            {
                WatcherId = "single",
                Enabled = true,
                PollingInterval = TimeSpan.FromSeconds(5),
                WatchPath = "/watch/single"
            };

            var fileWatcher = new Mock<IFileWatcher>(MockBehavior.Strict);
            var optionsManager = new Mock<IFileWatcherOptionsManager>(MockBehavior.Strict);
            var scanned = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            optionsManager
                .Setup(m => m.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options);
            optionsManager
                .Setup(m => m.IsServiceEnabledAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);

            fileWatcher
                .Setup(m => m.GetAllWatchersAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { watcher });
            fileWatcher
                .Setup(m => m.ScanNowAsync(It.IsAny<FileWatcherConfiguration>(), It.IsAny<CancellationToken>()))
                .Returns<FileWatcherConfiguration, CancellationToken>((cfg, _) =>
                {
                    scanned.TrySetResult(cfg == watcher);
                    return Task.FromResult(new FileWatcherScanResult());
                });
            fileWatcher
                .Setup(m => m.ScanNowAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
                .Throws(new InvalidOperationException("String-based overload should not be used by background service."));

            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                NullLogger<BackgroundFileWatcherService>.Instance);

            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await service.StartAsync(CancellationToken.None);
            try
            {
                await Task.WhenAny(scanned.Task, Task.Delay(Timeout.InfiniteTimeSpan, cts.Token));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            Assert.True(scanned.Task.IsCompletedSuccessfully);
            Assert.True(await scanned.Task);
            fileWatcher.Verify(m => m.ScanNowAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never);
        }

        private static int GetCount(ConcurrentDictionary<string, int> counts, string watcherId)
        {
            return counts.TryGetValue(watcherId, out var value) ? value : 0;
        }

        private static void UpdateMax(ref int target, int candidate)
        {
            while (true)
            {
                var current = Volatile.Read(ref target);
                if (candidate <= current)
                    return;

                if (Interlocked.CompareExchange(ref target, candidate, current) == current)
                    return;
            }
        }

        [Fact]
        public async Task ScanWatcher_SameErrorsAcrossScans_DeduplicatesToDebugLevel()
        {
            var options = new FileWatcherOptions
            {
                Enabled = true,
                DefaultPollingInterval = TimeSpan.FromMilliseconds(50),
                MinimumPollingInterval = TimeSpan.FromMilliseconds(10),
                MaximumPollingInterval = TimeSpan.FromSeconds(5),
                DisabledCheckInterval = TimeSpan.FromMilliseconds(100),
                MaxParallelWatcherScans = 1
            };

            var watcher = new FileWatcherConfiguration
            {
                WatcherId = "error-watcher",
                Enabled = true,
                PollingInterval = TimeSpan.FromMilliseconds(30),
                WatchPath = "/watch/errors"
            };

            var fileWatcher = new Mock<IFileWatcher>();
            var optionsManager = new Mock<IFileWatcherOptionsManager>();
            var logger = new InMemoryLogger<BackgroundFileWatcherService>();

            optionsManager
                .Setup(m => m.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options);
            optionsManager
                .Setup(m => m.IsServiceEnabledAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(true);

            fileWatcher
                .Setup(m => m.GetAllWatchersAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { watcher });

            var scanCount = 0;
            fileWatcher
                .Setup(m => m.ScanNowAsync(It.IsAny<FileWatcherConfiguration>(), It.IsAny<CancellationToken>()))
                .Returns<FileWatcherConfiguration, CancellationToken>((_, _) =>
                {
                    scanCount++;
                    return Task.FromResult(new FileWatcherScanResult
                    {
                        FilesDiscovered = 1,
                        FilesImported = 0,
                        FilesFailed = 1,
                        Errors = new List<string> { "disk full", "permission denied" }
                    });
                });

            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                logger);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => scanCount >= 2, TimeSpan.FromSeconds(2),
                    "Timed out waiting for at least two scan cycles.");
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var warnings = logger.Entries
                .Where(e => e.Level == LogLevel.Warning)
                .ToList();
            var debugs = logger.Entries
                .Where(e => e.Level == LogLevel.Debug)
                .ToList();

            Assert.Equal(2, warnings.Count);
            var errorDebugs = debugs
                .Where(e => e.Message.Contains("error:"))
                .ToList();
            Assert.True(errorDebugs.Count >= 2,
                $"Expected at least 2 debug-level error entries for repeat scan, got {errorDebugs.Count}.");
            Assert.All(warnings, e => Assert.Contains("error:", e.Message));
            Assert.All(warnings, e => Assert.Equal(watcher.WatcherId, e.Args?[0]));
        }

        [Fact]
        public async Task ScanWatcher_DifferentErrorsAcrossScans_EmitsWarningAgain()
        {
            var options = new FileWatcherOptions
            {
                Enabled = true,
                DefaultPollingInterval = TimeSpan.FromMilliseconds(50),
                MinimumPollingInterval = TimeSpan.FromMilliseconds(10),
                MaximumPollingInterval = TimeSpan.FromSeconds(5),
                DisabledCheckInterval = TimeSpan.FromMilliseconds(100),
                MaxParallelWatcherScans = 1
            };

            var watcher = new FileWatcherConfiguration
            {
                WatcherId = "changing-errors",
                Enabled = true,
                PollingInterval = TimeSpan.FromMilliseconds(30),
                WatchPath = "/watch/changing"
            };

            var fileWatcher = new Mock<IFileWatcher>();
            var optionsManager = new Mock<IFileWatcherOptionsManager>();
            var logger = new InMemoryLogger<BackgroundFileWatcherService>();

            optionsManager
                .Setup(m => m.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options);

            fileWatcher
                .Setup(m => m.GetAllWatchersAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { watcher });

            // Return different error sets on each scan
            var scanCount = 0;
            fileWatcher
                .Setup(m => m.ScanNowAsync(It.IsAny<FileWatcherConfiguration>(), It.IsAny<CancellationToken>()))
                .Returns<FileWatcherConfiguration, CancellationToken>((_, _) =>
                {
                    scanCount++;
                    var errors = scanCount == 1
                        ? new List<string> { "error A" }
                        : new List<string> { "error B" };
                    return Task.FromResult(new FileWatcherScanResult
                    {
                        FilesDiscovered = 1,
                        FilesFailed = 1,
                        Errors = errors
                    });
                });

            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                logger);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => scanCount >= 2, TimeSpan.FromSeconds(2),
                    "Timed out waiting for at least two scan cycles.");
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var warnings = logger.Entries
                .Where(e => e.Level == LogLevel.Warning)
                .ToList();

            Assert.True(warnings.Count >= 2,
                $"Expected at least 2 warnings for different error sets, got {warnings.Count}.");
        }

        [Fact]
        public async Task ScanWatcher_ErrorsInDifferentOrder_StillDeduplicates()
        {
            var options = new FileWatcherOptions
            {
                Enabled = true,
                DefaultPollingInterval = TimeSpan.FromMilliseconds(50),
                MinimumPollingInterval = TimeSpan.FromMilliseconds(10),
                MaximumPollingInterval = TimeSpan.FromSeconds(5),
                DisabledCheckInterval = TimeSpan.FromMilliseconds(100),
                MaxParallelWatcherScans = 1
            };

            var watcher = new FileWatcherConfiguration
            {
                WatcherId = "reorder-watcher",
                Enabled = true,
                PollingInterval = TimeSpan.FromMilliseconds(30),
                WatchPath = "/watch/reorder"
            };

            var fileWatcher = new Mock<IFileWatcher>();
            var optionsManager = new Mock<IFileWatcherOptionsManager>();
            var logger = new InMemoryLogger<BackgroundFileWatcherService>();

            optionsManager
                .Setup(m => m.GetOptionsAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(options);

            fileWatcher
                .Setup(m => m.GetAllWatchersAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(new[] { watcher });

            var scanCount = 0;
            fileWatcher
                .Setup(m => m.ScanNowAsync(It.IsAny<FileWatcherConfiguration>(), It.IsAny<CancellationToken>()))
                .Returns<FileWatcherConfiguration, CancellationToken>((_, _) =>
                {
                    scanCount++;
                    // Same errors, different order on each scan
                    var errors = scanCount % 2 == 1
                        ? new List<string> { "err1", "err2", "err3" }
                        : new List<string> { "err3", "err1", "err2" };
                    return Task.FromResult(new FileWatcherScanResult
                    {
                        FilesDiscovered = 1,
                        FilesFailed = 1,
                        Errors = errors
                    });
                });

            var service = new BackgroundFileWatcherService(
                fileWatcher.Object,
                optionsManager.Object,
                logger);

            await service.StartAsync(CancellationToken.None);
            try
            {
                await WaitUntilAsync(() => scanCount >= 2, TimeSpan.FromSeconds(2),
                    "Timed out waiting for at least two scan cycles.");
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            var warnings = logger.Entries
                .Where(e => e.Level == LogLevel.Warning)
                .ToList();

            Assert.Equal(3, warnings.Count);
            Assert.All(warnings, e => Assert.Contains("error:", e.Message));
        }

        private sealed class InMemoryLogger<T> : ILogger<T>
        {
            private readonly List<LogEntry> _entries = new List<LogEntry>();

            public IReadOnlyList<LogEntry> Entries => _entries;

            public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullDisposable.Instance;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                var message = formatter(state, exception);
                var args = (state as IReadOnlyList<KeyValuePair<string, object>>)
                    ?.Select(kv => kv.Value)
                    .ToArray();
                _entries.Add(new LogEntry(logLevel, message, args));
            }

            public sealed class LogEntry
            {
                public LogLevel Level { get; }
                public string Message { get; }
                public object?[]? Args { get; }

                public LogEntry(LogLevel level, string message, object?[]? args)
                {
                    Level = level;
                    Message = message;
                    Args = args;
                }
            }

            private sealed class NullDisposable : IDisposable
            {
                public static readonly NullDisposable Instance = new NullDisposable();
                public void Dispose() { }
            }
        }

        private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout, string timeoutMessage)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (DateTime.UtcNow < deadline)
            {
                if (condition())
                    return;

                await Task.Delay(10);
            }

            Assert.True(condition(), timeoutMessage);
        }
    }
}
