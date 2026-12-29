using System;
using System.Threading;
using System.Threading.Tasks;
using Locus.Core.Abstractions;
using Locus.Core.Exceptions;
using Locus.Core.Models;
using Locus.Storage.Data;

namespace Locus.Storage
{
    /// <summary>
    /// Shared lease validation and projection transition rules used by both the storage pool
    /// and the built-in file scheduler so completion/failure semantics cannot drift apart.
    /// </summary>
    internal static class FileLeaseTransitions
    {
        public static void ValidateLease(FileProcessingLease lease)
        {
            if (lease == null)
                throw new ArgumentNullException(nameof(lease));

            if (string.IsNullOrWhiteSpace(lease.TenantId))
                throw new ArgumentException("TenantId cannot be empty", nameof(lease));

            if (string.IsNullOrWhiteSpace(lease.FileKey))
                throw new ArgumentException("File key cannot be empty", nameof(lease));
        }

        public static bool MatchesProcessingLease(FileMetadata metadata, FileProcessingLease lease)
        {
            return metadata.Status == FileProcessingStatus.Processing
                && metadata.ProcessingStartTime.HasValue
                && metadata.ProcessingStartTime.Value == lease.ProcessingStartTimeUtc;
        }

        public static bool IsSameLeaseAlreadyFailed(FileMetadata metadata, DateTime processingStartTimeUtc)
        {
            if (metadata.ProcessingStartTime.HasValue)
                return false;

            if (metadata.Status != FileProcessingStatus.Pending
                && metadata.Status != FileProcessingStatus.PermanentlyFailed
                && metadata.Status != FileProcessingStatus.DeadLettered)
            {
                return false;
            }

            var releasedLeaseStart = QueueProjectionMetadataState.GetReleasedLeaseStartUtc(metadata);
            return releasedLeaseStart.HasValue
                && releasedLeaseStart.Value == processingStartTimeUtc;
        }

        public static bool IsSameLeaseAlreadyReleased(FileMetadata metadata, DateTime processingStartTimeUtc)
        {
            if (metadata.ProcessingStartTime.HasValue)
                return false;

            if (metadata.Status == FileProcessingStatus.Pending)
            {
                if (!(metadata.LastFailedAt.HasValue
                    || metadata.AvailableForProcessingAt.HasValue
                    || !string.IsNullOrEmpty(metadata.LastError)))
                {
                    return false;
                }

                var releasedLeaseStart = QueueProjectionMetadataState.GetReleasedLeaseStartUtc(metadata);
                return releasedLeaseStart.HasValue
                    && releasedLeaseStart.Value == processingStartTimeUtc;
            }

            if (metadata.Status == FileProcessingStatus.PermanentlyFailed
                || metadata.Status == FileProcessingStatus.DeadLettered)
            {
                var releasedLeaseStart = QueueProjectionMetadataState.GetReleasedLeaseStartUtc(metadata);
                return releasedLeaseStart.HasValue
                    && releasedLeaseStart.Value == processingStartTimeUtc;
            }

            return false;
        }

        public static bool IsSameLeaseAlreadyCompleted(FileMetadata metadata, DateTime processingStartTimeUtc)
        {
            if (metadata.ProcessingStartTime.HasValue)
                return false;

            if (!QueueEventRecordFactory.IsCompletionCommittedStatus(metadata.Status))
                return false;

            var releasedLeaseStart = QueueProjectionMetadataState.GetReleasedLeaseStartUtc(metadata);
            return releasedLeaseStart.HasValue
                && releasedLeaseStart.Value == processingStartTimeUtc;
        }

        public static FileMetadata CreateCompletedMetadata(
            FileMetadata metadata,
            DateTime processingStartTimeUtc,
            DateTime completedAtUtc)
        {
            var completed = metadata.Clone();
            ApplyCompletedTransition(completed, processingStartTimeUtc, completedAtUtc);
            return completed;
        }

        public static void ApplyCompletedTransition(
            FileMetadata metadata,
            DateTime processingStartTimeUtc,
            DateTime completedAtUtc)
        {
            metadata.Status = FileProcessingStatus.Completed;
            metadata.ProcessingStartTime = null;
            metadata.CompletedAt = completedAtUtc;
            metadata.DeleteSucceededAt = null;
            metadata.DeadLetteredAt = null;
            metadata.AvailableForProcessingAt = null;
            metadata.LastError = null;
            QueueProjectionMetadataState.ClearDeadLetterProjection(metadata);
            QueueProjectionMetadataState.MarkReleasedLease(metadata, processingStartTimeUtc);
        }

        public static FileMetadata CreateFailedMetadata(
            FileMetadata metadata,
            string errorMessage,
            DateTime processingStartTimeUtc,
            FileRetryPolicy retryPolicy,
            DateTime nowUtc)
        {
            var failed = metadata.Clone();
            ApplyFailedTransition(failed, errorMessage, processingStartTimeUtc, retryPolicy, nowUtc);
            return failed;
        }

        public static void ApplyFailedTransition(
            FileMetadata metadata,
            string errorMessage,
            DateTime processingStartTimeUtc,
            FileRetryPolicy retryPolicy,
            DateTime nowUtc)
        {
            metadata.RetryCount++;
            metadata.LastError = errorMessage;
            metadata.LastFailedAt = nowUtc;
            metadata.ProcessingStartTime = null;
            metadata.DeleteSucceededAt = null;
            metadata.DeadLetteredAt = null;
            QueueProjectionMetadataState.ClearDeadLetterProjection(metadata);
            QueueProjectionMetadataState.MarkReleasedLease(metadata, processingStartTimeUtc);

            if (metadata.RetryCount >= retryPolicy.MaxRetryCount)
            {
                metadata.Status = FileProcessingStatus.PermanentlyFailed;
                metadata.AvailableForProcessingAt = null;
            }
            else
            {
                metadata.Status = FileProcessingStatus.Pending;
                metadata.AvailableForProcessingAt = nowUtc.Add(CalculateRetryDelay(retryPolicy, metadata.RetryCount));
            }
        }

        public static TimeSpan CalculateRetryDelay(FileRetryPolicy retryPolicy, int retryCount)
        {
            if (!retryPolicy.UseExponentialBackoff)
                return retryPolicy.InitialRetryDelay;

            // Cap the exponent before computing to prevent double.PositiveInfinity.
            // 2^62 is about 4.6e18 ms - far above any practical MaxRetryDelay, so the clamp below
            // catches it. TimeSpan.FromMilliseconds(Infinity) throws OverflowException, which
            // would escape the caller without this guard.
            const int maxExponent = 62;
            var exponent = Math.Max(0, Math.Min(retryCount - 1, maxExponent));
            var delayMs = retryPolicy.InitialRetryDelay.TotalMilliseconds * Math.Pow(2, exponent);

            // Apply MaxRetryDelay cap using double comparison to stay safe before constructing TimeSpan.
            var maxMs = retryPolicy.MaxRetryDelay.TotalMilliseconds;
            return TimeSpan.FromMilliseconds(Math.Min(delayMs, maxMs));
        }

        public static FileProcessingLeaseMismatchException CreateLeaseMismatchException(
            string fileKey,
            DateTime expectedProcessingStartTimeUtc,
            FileMetadata? currentMetadata)
        {
            return new FileProcessingLeaseMismatchException(
                fileKey,
                expectedProcessingStartTimeUtc,
                currentMetadata?.Status == FileProcessingStatus.Processing
                    ? currentMetadata.ProcessingStartTime
                    : null,
                currentMetadata?.Status);
        }
    }

    /// <summary>
    /// Internal bridge that lets <see cref="StoragePool"/> delegate the built-in scheduler's
    /// completion/failure transition without repeating lease validation and projection lookups.
    /// </summary>
    internal interface IFileSchedulerLeaseTransitionHandler
    {
        bool UsesDefaultProjectionStore { get; }

        IQueueProjectionStore ProjectionStore { get; }

        IQueueEventJournal? QueueEventJournal { get; }

        Task<FileMetadata?> CompleteLeaseAsync(
            FileProcessingLease lease,
            IQueueProjectionWriteStore? releasedLeaseWriteStore,
            CancellationToken ct);

        Task FailLeaseAsync(
            FileProcessingLease lease,
            string errorMessage,
            CancellationToken ct);
    }
}
