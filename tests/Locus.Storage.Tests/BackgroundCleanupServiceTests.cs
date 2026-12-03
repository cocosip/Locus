using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Models;
using Locus.Storage;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    public class BackgroundCleanupServiceTests
    {
        [Fact]
        public async Task ExecuteAsync_RunsCleanupTasks_WhenEnabled()
        {
            var cleanupService = new Mock<IStorageCleanupService>(MockBehavior.Strict);
            var logger = new Mock<ILogger<BackgroundCleanupService>>();
            using var cts = new CancellationTokenSource();

            cleanupService
                .Setup(s => s.CleanupAllEmptyDirectoriesAsync(It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            cleanupService
                .Setup(s => s.CleanupCompletedFilesAsync(It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            cleanupService
                .Setup(s => s.CleanupFilesByStatusAsync(null, null, It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            cleanupService
                .Setup(s => s.CleanupInvalidDatabaseFilesAsync(It.IsAny<CancellationToken>()))
                .ReturnsAsync((1, 1024L));
            cleanupService
                .Setup(s => s.GetCleanupStatisticsAsync(It.IsAny<CancellationToken>()))
                .Returns<CancellationToken>(ct =>
                {
                    cts.Cancel();
                    return Task.FromResult(new CleanupStatistics());
                });

            var service = new TestBackgroundCleanupService(
                cleanupService.Object,
                new CleanupOptions
                {
                    InitialDelay = TimeSpan.Zero,
                    CleanupInterval = TimeSpan.FromHours(1),
                    OptimizeDatabases = false,
                    CleanupTimedOutFiles = false,
                    PermanentlyFailedDisposition = PermanentlyFailedDisposition.Keep,
                    CleanupInvalidDatabaseBackups = true
                },
                logger.Object);

            await service.RunAsync(cts.Token);

            cleanupService.Verify(s => s.CleanupAllEmptyDirectoriesAsync(It.IsAny<CancellationToken>()), Times.Once);
            cleanupService.Verify(s => s.CleanupCompletedFilesAsync(It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()), Times.Once);
            cleanupService.Verify(s => s.CleanupFilesByStatusAsync(null, null, It.IsAny<CancellationToken>()), Times.Once);
            cleanupService.Verify(s => s.CleanupInvalidDatabaseFilesAsync(It.IsAny<CancellationToken>()), Times.Once);
            cleanupService.Verify(s => s.GetCleanupStatisticsAsync(It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ExecuteAsync_SkipsJunkCleanupUntilJunkIntervalElapses()
        {
            var cleanupService = new Mock<IStorageCleanupService>(MockBehavior.Strict);
            var logger = new Mock<ILogger<BackgroundCleanupService>>();
            using var cts = new CancellationTokenSource();
            var statsCalls = 0;

            cleanupService
                .Setup(s => s.CleanupAllEmptyDirectoriesAsync(It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            cleanupService
                .Setup(s => s.CleanupFilesByStatusAsync(null, null, It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);
            cleanupService
                .Setup(s => s.GetCleanupStatisticsAsync(It.IsAny<CancellationToken>()))
                .Returns<CancellationToken>(_ =>
                {
                    statsCalls++;
                    if (statsCalls >= 2)
                        cts.Cancel();

                    return Task.FromResult(new CleanupStatistics());
                });

            var service = new TestBackgroundCleanupService(
                cleanupService.Object,
                new CleanupOptions
                {
                    InitialDelay = TimeSpan.Zero,
                    CleanupInterval = TimeSpan.FromMilliseconds(1),
                    CleanupJunkFiles = true,
                    JunkFileCleanupInterval = TimeSpan.FromHours(1),
                    OptimizeDatabases = false,
                    CleanupTimedOutFiles = false,
                    CleanupCompletedFiles = false,
                    PermanentlyFailedDisposition = PermanentlyFailedDisposition.Keep,
                    CleanupInvalidDatabaseBackups = false
                },
                logger.Object);

            await service.RunAsync(cts.Token);

            cleanupService.Verify(s => s.CleanupAllEmptyDirectoriesAsync(It.IsAny<CancellationToken>()), Times.Once);
            cleanupService.Verify(s => s.CleanupFilesByStatusAsync(null, null, It.IsAny<CancellationToken>()), Times.Exactly(2));
            cleanupService.Verify(s => s.GetCleanupStatisticsAsync(It.IsAny<CancellationToken>()), Times.Exactly(2));
        }

        [Fact]
        public async Task CleanupAllJunkFilesAsync_DelegatesToLegacyEmptyDirectoryCleanup()
        {
            var cleanupService = new Mock<IStorageCleanupService>(MockBehavior.Strict);
            cleanupService
                .Setup(s => s.CleanupAllEmptyDirectoriesAsync(It.IsAny<CancellationToken>()))
                .Returns(Task.CompletedTask);

            await cleanupService.Object.CleanupAllJunkFilesAsync(CancellationToken.None);

            cleanupService.Verify(s => s.CleanupAllEmptyDirectoriesAsync(It.IsAny<CancellationToken>()), Times.Once);
        }

        [Fact]
        public async Task ExecuteAsync_SkipsCleanupTasks_WhenDisabled()
        {
            var cleanupService = new Mock<IStorageCleanupService>(MockBehavior.Strict);
            var logger = new Mock<ILogger<BackgroundCleanupService>>();

            var service = new TestBackgroundCleanupService(
                cleanupService.Object,
                new CleanupOptions
                {
                    Enabled = false,
                    InitialDelay = TimeSpan.Zero
                },
                logger.Object);

            await service.RunAsync(CancellationToken.None);

            cleanupService.VerifyNoOtherCalls();
        }

        private sealed class TestBackgroundCleanupService : BackgroundCleanupService
        {
            public TestBackgroundCleanupService(
                IStorageCleanupService cleanupService,
                CleanupOptions options,
                ILogger<BackgroundCleanupService> logger)
                : base(cleanupService, options, logger)
            {
            }

            public Task RunAsync(CancellationToken cancellationToken)
            {
                return ExecuteAsync(cancellationToken);
            }
        }
    }
}
