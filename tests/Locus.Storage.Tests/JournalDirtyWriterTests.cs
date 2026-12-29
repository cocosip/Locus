using System;
using System.IO;
using System.IO.Abstractions;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Models;
using Locus.Storage;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    [Collection("QueueJournalMetrics")]
    public class JournalDirtyWriterTests : IDisposable
    {
        private readonly IFileSystem _fileSystem;
        private readonly string _queueDirectory;

        public JournalDirtyWriterTests()
        {
            _fileSystem = new System.IO.Abstractions.FileSystem();
            _queueDirectory = Path.Combine(Path.GetTempPath(), $"locus-test-dirty-writer-{Guid.NewGuid():N}");
            _fileSystem.Directory.CreateDirectory(_queueDirectory);
        }

        [Fact]
        public async Task Dispose_WhenAnotherInstanceCompactedFirst_PersistsCompactedBaseOffset()
        {
            var options = new QueueEventJournalOptions
            {
                QueueDirectory = _queueDirectory,
                JournalFormat = JournalFormat.JsonLines,
                AckMode = QueueEventJournalAckMode.Durable,
                // Keep writer A's cached state dirty in memory until it is disposed.
                StateFlushDebounce = TimeSpan.FromMinutes(10),
            };

            var writerA = CreateJournal(options);
            var compactorB = CreateJournal(options);
            FileQueueEventJournal? readerC = null;

            try
            {
                await writerA.AppendAsync(CreateRecord("tenant-dirty", "file-001"), CancellationToken.None);
                await writerA.AppendAsync(CreateRecord("tenant-dirty", "file-002"), CancellationToken.None);

                var firstBatch = await compactorB.ReadBatchAsync("tenant-dirty", 0, 1, CancellationToken.None);
                var firstRecord = Assert.Single(firstBatch.Records);
                Assert.Equal("file-001", firstRecord.FileKey);
                var compactedOffset = firstBatch.NextOffset;

                var compactedBaseOffset = await compactorB.CompactAsync("tenant-dirty", compactedOffset, CancellationToken.None);
                Assert.Equal(compactedOffset, compactedBaseOffset);

                // Writer A still has dirty cached state and disposes without appending again. Its
                // shutdown flush must not overwrite the compacted base offset with the stale one.
                writerA.Dispose();

                readerC = CreateJournal(options);

                Assert.Equal(
                    compactedOffset,
                    await readerC.GetBaseOffsetAsync("tenant-dirty", CancellationToken.None));

                var remainingBatch = await readerC.ReadBatchAsync("tenant-dirty", compactedOffset, 10, CancellationToken.None);
                var secondRecord = Assert.Single(remainingBatch.Records);
                Assert.Equal("file-002", secondRecord.FileKey);
                Assert.Equal(2L, secondRecord.SequenceNumber);
                Assert.True(remainingBatch.NextOffset > compactedOffset);
                Assert.True(remainingBatch.ReachedEndOfFile);
            }
            finally
            {
                writerA.Dispose();
                compactorB.Dispose();
                readerC?.Dispose();
            }
        }

        private FileQueueEventJournal CreateJournal(QueueEventJournalOptions options)
        {
            return new FileQueueEventJournal(
                _fileSystem,
                new Mock<ILogger<FileQueueEventJournal>>().Object,
                options);
        }

        private static QueueEventRecord CreateRecord(string tenantId, string fileKey)
        {
            return new QueueEventRecord
            {
                TenantId = tenantId,
                FileKey = fileKey,
                EventType = QueueEventType.Accepted,
                DirectoryPath = "/inbox",
                PhysicalPath = $@"D:\volume\{tenantId}\inbox\{fileKey}.dcm",
                FileExtension = ".dcm",
            };
        }

        public void Dispose()
        {
            try
            {
                if (_fileSystem.Directory.Exists(_queueDirectory))
                    _fileSystem.Directory.Delete(_queueDirectory, recursive: true);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }
    }
}
