using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using Locus.Core.Models;

namespace Locus.Storage.Data
{
    /// <summary>
    /// File metadata entity stored in the metadata repository.
    /// </summary>
    public class FileMetadata
    {
        // Holds either the raw metadata JSON string (lazy), a materialized dictionary, or null.
        private object? _metadata;

        /// <summary>
        /// Gets or sets the unique file key (identifier). Primary key in the database.
        /// </summary>
        public string FileKey { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the tenant ID that owns this file.
        /// </summary>
        public string TenantId { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the storage volume ID where the file is stored.
        /// </summary>
        public string VolumeId { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the physical path to the file on the storage volume.
        /// </summary>
        public string PhysicalPath { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the directory path (for quota management).
        /// </summary>
        public string DirectoryPath { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the file size in bytes.
        /// </summary>
        public long FileSize { get; set; }

        /// <summary>
        /// Gets or sets the timestamp when the file was created.
        /// </summary>
        public DateTime CreatedAt { get; set; }

        /// <summary>
        /// Gets or sets the current processing status of the file.
        /// </summary>
        public FileProcessingStatus Status { get; set; }

        /// <summary>
        /// Gets or sets the number of times this file has been retried after failure.
        /// </summary>
        public int RetryCount { get; set; }

        /// <summary>
        /// Gets or sets the timestamp when the file last failed processing.
        /// </summary>
        public DateTime? LastFailedAt { get; set; }

        /// <summary>
        /// Gets or sets the last error message when processing failed.
        /// </summary>
        public string? LastError { get; set; }

        /// <summary>
        /// Gets or sets the timestamp when processing started.
        /// </summary>
        public DateTime? ProcessingStartTime { get; set; }

        /// <summary>
        /// Gets or sets the timestamp when processing completed successfully.
        /// </summary>
        public DateTime? CompletedAt { get; set; }

        /// <summary>
        /// Gets or sets the timestamp when physical deletion succeeded and the final projection cleanup is pending.
        /// </summary>
        public DateTime? DeleteSucceededAt { get; set; }

        /// <summary>
        /// Gets or sets the timestamp when the file was moved to dead letter.
        /// </summary>
        public DateTime? DeadLetteredAt { get; set; }

        /// <summary>
        /// Gets or sets the earliest timestamp when this file is available for processing again.
        /// Used for delayed retry after failures.
        /// </summary>
        public DateTime? AvailableForProcessingAt { get; set; }

        /// <summary>
        /// Gets or sets the original file name (e.g., "invoice.pdf").
        /// This is the file name provided by the user when uploading or importing the file.
        /// </summary>
        public string? OriginalFileName { get; set; }

        /// <summary>
        /// Gets or sets the file extension (e.g., ".pdf", ".docx").
        /// Extracted from the original file name and applied to the physical file name.
        /// </summary>
        public string? FileExtension { get; set; }

        /// <summary>
        /// Gets or sets additional metadata as key-value pairs.
        /// </summary>
        public Dictionary<string, string>? Metadata
        {
            get
            {
                while (true)
                {
                    var state = Volatile.Read(ref _metadata);
                    if (state is Dictionary<string, string> metadata)
                        return metadata;

                    if (state is not string json)
                        return null;

                    var deserialized = JsonSerializer.Deserialize<Dictionary<string, string>>(json);

                    // Publish the materialized dictionary only if this exact lazy JSON is still
                    // current. If a concurrent setter won, reread and honor the winning value.
                    if (ReferenceEquals(Interlocked.CompareExchange(ref _metadata, deserialized, json), json))
                        return deserialized;
                }
            }
            set => Volatile.Write(ref _metadata, value);
        }

        /// <summary>
        /// Stores the raw metadata JSON without expanding it into a dictionary.
        /// </summary>
        internal void SetLazyMetadataJson(string? json)
        {
            Volatile.Write(ref _metadata, string.IsNullOrEmpty(json) ? null : json);
        }

        /// <summary>
        /// Creates a shallow clone of this instance.
        /// Used before mutating state so that concurrent lock-free readers always observe
        /// a fully-consistent object rather than a partially-written intermediate state.
        /// </summary>
        public FileMetadata Clone()
        {
            var clone = new FileMetadata
            {
                FileKey = FileKey,
                TenantId = TenantId,
                VolumeId = VolumeId,
                PhysicalPath = PhysicalPath,
                DirectoryPath = DirectoryPath,
                FileSize = FileSize,
                CreatedAt = CreatedAt,
                Status = Status,
                RetryCount = RetryCount,
                LastFailedAt = LastFailedAt,
                LastError = LastError,
                ProcessingStartTime = ProcessingStartTime,
                CompletedAt = CompletedAt,
                DeleteSucceededAt = DeleteSucceededAt,
                DeadLetteredAt = DeadLetteredAt,
                AvailableForProcessingAt = AvailableForProcessingAt,
                OriginalFileName = OriginalFileName,
                FileExtension = FileExtension
            };

            var state = Volatile.Read(ref _metadata);
            if (state is Dictionary<string, string> metadata)
            {
                clone._metadata = new Dictionary<string, string>(metadata, metadata.Comparer);
            }
            else if (state is string json)
            {
                // The raw JSON string is immutable, so the clone can share it lazily.
                clone._metadata = json;
            }

            return clone;
        }
    }
}
