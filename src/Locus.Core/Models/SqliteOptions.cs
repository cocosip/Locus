using System;
using System.Collections.Generic;

namespace Locus.Core.Models
{
    /// <summary>
    /// Configuration options for SQLite databases used by MetadataRepository and DirectoryQuotaRepository.
    /// </summary>
    public class SqliteOptions
    {
        /// <summary>
        /// Gets or sets the SQLite journal mode.
        /// WAL (Write-Ahead Logging) is strongly recommended: supports concurrent reads
        /// during writes, provides crash recovery, and avoids database-level locking.
        /// A configured OFF is mapped to DELETE for built-in quota and projection rebuild
        /// staging connections so transactions can roll back; ordinary metadata connections
        /// are not remapped.
        /// Options: WAL (default), DELETE, TRUNCATE, PERSIST, MEMORY, OFF
        /// Default: "WAL"
        /// </summary>
        public string JournalMode { get; set; } = "WAL";

        /// <summary>
        /// Gets or sets the SQLite synchronous mode.
        /// In WAL mode, NORMAL syncs the WAL at checkpoints rather than on every commit:
        ///   committed transactions survive process crashes, but a power failure or OS
        ///   crash may lose recent commits while preserving database consistency.
        /// FULL syncs the WAL on every commit, providing stronger durability after power
        /// loss at the cost of extra I/O.
        /// Recommended: NORMAL for most deployments; FULL for maximum durability.
        /// Default: "NORMAL"
        /// </summary>
        public string SynchronousMode { get; set; } = "NORMAL";

        /// <summary>
        /// Gets or sets the page cache size.
        /// Positive values specify a number of pages using the database-dependent page
        /// size; negative values specify kibibytes.
        /// Default: -4000 (approximately 4 MiB cache per connection).
        /// </summary>
        public int CacheSizeKb { get; set; } = -4000;

        /// <summary>
        /// Gets or sets the busy timeout in milliseconds.
        /// How long to wait when the database is locked by another writer before throwing.
        /// Default: 5000 ms.
        /// </summary>
        public int BusyTimeoutMs { get; set; } = 5000;

        /// <summary>
        /// Gets or sets whether to run a WAL checkpoint after every batch commit.
        /// When true, each write cycle calls PRAGMA wal_checkpoint(PASSIVE) after COMMIT,
        /// which merges committed WAL pages into the main database file. This can reduce WAL
        /// growth, but it also adds extra I/O and can reduce write throughput when commits are
        /// frequent. Prefer leaving this disabled for normal operation and trigger checkpoints
        /// from explicit maintenance workflows when needed.
        /// Default: false
        /// </summary>
        public bool CheckpointAfterBatch { get; set; } = false;

        /// <summary>
        /// Builds the SQLite connection string for the given database file path.
        /// </summary>
        /// <param name="databasePath">Absolute or relative path to the .db file.</param>
        /// <returns>A connection string suitable for <c>SqliteConnection</c>.</returns>
        public string BuildConnectionString(string databasePath)
        {
            if (string.IsNullOrWhiteSpace(databasePath))
                throw new ArgumentException("Database path cannot be empty", nameof(databasePath));

            // Mode=ReadWriteCreate creates the file if it does not yet exist.
            // Pooling=False is intentional: repositories keep one long-lived connection per tenant,
            // so pooling adds little value but makes tenant-scoped maintenance (VACUUM/rebuild/delete)
            // harder because disposed connections can retain pooled file handles.
            return $"Data Source={databasePath};Mode=ReadWriteCreate;Pooling=False";
        }

        // Whitelists for PRAGMA values that are user-configurable strings.
        // CacheSizeKb and BusyTimeoutMs are integers so no whitelist is needed there.
        private static readonly HashSet<string> ValidJournalModes = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
            { "DELETE", "TRUNCATE", "PERSIST", "MEMORY", "WAL", "OFF" };

        private static readonly HashSet<string> ValidSynchronousModes = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
            { "OFF", "NORMAL", "FULL", "EXTRA", "0", "1", "2", "3" };

        /// <summary>
        /// Builds the PRAGMA initialization SQL to run immediately after opening a connection.
        /// </summary>
        /// <returns>A SQL string containing all PRAGMA statements separated by semicolons.</returns>
        /// <exception cref="InvalidOperationException">
        /// Thrown when <see cref="JournalMode"/> or <see cref="SynchronousMode"/> contain values
        /// outside the known-safe whitelist, preventing PRAGMA SQL injection.
        /// </exception>
        public string BuildPragmaSql()
        {
            if (!ValidJournalModes.Contains(JournalMode))
                throw new InvalidOperationException(
                    $"Invalid SQLite journal mode '{JournalMode}'. Allowed values: {string.Join(", ", ValidJournalModes)}");

            if (!ValidSynchronousModes.Contains(SynchronousMode))
                throw new InvalidOperationException(
                    $"Invalid SQLite synchronous mode '{SynchronousMode}'. Allowed values: {string.Join(", ", ValidSynchronousModes)}");

            return
                $"PRAGMA journal_mode={JournalMode};" +
                $"PRAGMA synchronous={SynchronousMode};" +
                $"PRAGMA cache_size={CacheSizeKb};" +
                $"PRAGMA busy_timeout={BusyTimeoutMs};" +
                "PRAGMA foreign_keys=OFF;" +
                "PRAGMA temp_store=MEMORY;";
        }
    }
}
