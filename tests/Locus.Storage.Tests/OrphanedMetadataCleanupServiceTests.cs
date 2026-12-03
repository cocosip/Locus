using System;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    /// <summary>
    /// Covers the hosted service that runs orphaned-metadata reconciliation on its own schedule.
    /// </summary>
    /// <remarks>
    /// This service was split out of <see cref="BackgroundCleanupService"/> so a full-tenant walk can
    /// no longer starve physical deletion. The split moved the orchestration (startup coordination,
    /// initial delay, error tolerance, cancellation) somewhere new, so it needs its own coverage:
    /// the tests that used to exercise this path through the old service were removed with it.
    /// </remarks>
    public class OrphanedMetadataCleanupServiceTests
    {
        private static OrphanedMetadataCleanupService CreateService(
            Mock<IFileScheduler>? scheduler,
            CleanupOptions options,
            LocusStartupCoordinator? startupCoordinator = null)
        {
            return new OrphanedMetadataCleanupService(
                (scheduler ?? new Mock<IFileScheduler>()).Object,
                options,
                new Mock<ILogger<OrphanedMetadataCleanupService>>().Object,
                startupCoordinator);
        }

        private static async Task<Task?> StartAndGetExecuteTaskAsync(OrphanedMetadataCleanupService service)
        {
            await service.StartAsync(CancellationToken.None);
            return (Task?)typeof(BackgroundService)
                .GetField("_executeTask", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(service);
        }

        private static void MarkRuntimeReady(LocusStartupCoordinator coordinator)
        {
            coordinator.MarkVolumesReady();
            coordinator.MarkTenantsReady();
            coordinator.MarkDatabaseHealthReady();
        }

        [Fact]
        public async Task ExecuteAsync_RunsOnePassBeforeWaitingForTheInterval()
        {
            var scheduler = new Mock<IFileScheduler>(MockBehavior.Strict);
            scheduler
                .Setup(s => s.CleanupOrphanedMetadataAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(3);

            var options = new CleanupOptions
            {
                InitialDelay = TimeSpan.Zero,
                OrphanMetadataCleanupInterval = TimeSpan.FromHours(1)
            };

            var service = CreateService(scheduler, options);

            var executeTask = await StartAndGetExecuteTaskAsync(service);
            Assert.NotNull(executeTask);

            // The first pass starts immediately; wait for it rather than guessing a fixed delay.
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (DateTime.UtcNow < deadline)
            {
                try
                {
                    scheduler.Verify(s => s.CleanupOrphanedMetadataAsync(It.IsAny<CancellationToken>()), Times.Once);
                    break;
                }
                catch (MockException)
                {
                    await Task.Delay(20);
                }
            }

            await service.StopAsync(CancellationToken.None);

            scheduler.Verify(s => s.CleanupOrphanedMetadataAsync(It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ExecuteAsync_WhenPassThrows_KeepsRunningInsteadOfFaulting()
        {
            var calls = 0;
            var scheduler = new Mock<IFileScheduler>(MockBehavior.Strict);
            scheduler
                .Setup(s => s.CleanupOrphanedMetadataAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(() =>
                {
                    calls++;
                    // Fail the first pass only, then succeed: a transient failure must not stop the loop.
                    if (calls == 1)
                        throw new InvalidOperationException("transient");
                    return 0;
                });

            var options = new CleanupOptions
            {
                InitialDelay = TimeSpan.Zero,
                OrphanMetadataCleanupInterval = TimeSpan.FromMilliseconds(20)
            };

            var service = CreateService(scheduler, options);
            await service.StartAsync(CancellationToken.None);
            var executeTask = (Task?)typeof(BackgroundService)
                .GetField("_executeTask", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(service);

            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (DateTime.UtcNow < deadline && calls < 2)
                await Task.Delay(20);

            await service.StopAsync(CancellationToken.None);

            Assert.True(calls >= 2, $"expected the loop to survive the first failure, saw {calls} pass(es)");
            Assert.NotNull(executeTask);
            Assert.True(executeTask!.IsCompleted == false || executeTask.Status == TaskStatus.RanToCompletion);
        }

        [Fact]
        public async Task ExecuteAsync_WhenIntervalIsZero_DisablesThePass()
        {
            var scheduler = new Mock<IFileScheduler>(MockBehavior.Strict);
            // Strict mock with no setup: any call to the scheduler fails the test.

            var options = new CleanupOptions
            {
                InitialDelay = TimeSpan.Zero,
                OrphanMetadataCleanupInterval = TimeSpan.Zero
            };

            var service = CreateService(scheduler, options);
            await service.StartAsync(CancellationToken.None);
            var executeTask = (Task?)typeof(BackgroundService)
                .GetField("_executeTask", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(service);

            // Zero is the documented opt-out: the pass must not run at all.
            if (executeTask != null)
                await executeTask.WaitAsync(TimeSpan.FromSeconds(10));

            await service.StopAsync(CancellationToken.None);

            scheduler.Verify(
                s => s.CleanupOrphanedMetadataAsync(It.IsAny<CancellationToken>()),
                Times.Never);
        }

        [Fact]
        public void Constructor_WhenIntervalIsNegative_Throws()
        {
            var options = new CleanupOptions { OrphanMetadataCleanupInterval = TimeSpan.FromSeconds(-1) };

            // A negative interval would make Task.Delay throw outside the loop's try/catch and fault
            // the hosted service, which the default host behaviour turns into a full host stop.
            var ex = Assert.Throws<ArgumentOutOfRangeException>(() => CreateService(null, options));

            Assert.Contains("OrphanMetadataCleanupInterval", ex.Message);
        }

        [Fact]
        public async Task ExecuteAsync_WaitsForStartupCoordinatorBeforeFirstPass()
        {
            var coordinator = new LocusStartupCoordinator();
            var calls = 0;
            var scheduler = new Mock<IFileScheduler>(MockBehavior.Strict);
            scheduler
                .Setup(s => s.CleanupOrphanedMetadataAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync(() =>
                {
                    Interlocked.Increment(ref calls);
                    return 0;
                });

            var options = new CleanupOptions
            {
                InitialDelay = TimeSpan.Zero,
                OrphanMetadataCleanupInterval = TimeSpan.FromMilliseconds(20)
            };

            var service = CreateService(scheduler, options, coordinator);
            await service.StartAsync(CancellationToken.None);

            try
            {
                // Not ready yet: the service must stay parked, not scan against a half-ready runtime.
                await Task.Delay(TimeSpan.FromMilliseconds(200));
                Assert.Equal(0, Volatile.Read(ref calls));

                MarkRuntimeReady(coordinator);

                var deadline = DateTime.UtcNow.AddSeconds(10);
                while (DateTime.UtcNow < deadline && Volatile.Read(ref calls) == 0)
                    await Task.Delay(20);

                Assert.True(Volatile.Read(ref calls) >= 1);
            }
            finally
            {
                MarkRuntimeReady(coordinator);
                await service.StopAsync(CancellationToken.None);
            }
        }
    }
}
