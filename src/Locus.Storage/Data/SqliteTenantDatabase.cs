using System;
using System.IO;
using System.IO.Abstractions;
using System.Threading;
using Locus.Storage;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace Locus.Storage.Data
{
    /// <summary>
    /// File-level and connection-retry helpers shared by the tenant SQLite repositories.
    /// The repositories keep their own cache/state recovery flow; everything that only touches
    /// the database file (read-only attributes, WAL sidecars, corruption backup, transient retry)
    /// lives here so metadata.db and quotas.db cannot drift apart.
    /// </summary>
    internal static class SqliteTenantDatabase
    {
        private static readonly string[] SidecarSuffixes = { "-wal", "-shm" };
        private const int TransientRetryAttempts = 3;
        private const int TransientRetryBaseDelayMilliseconds = 50;

        public static void EnsureWritableArtifacts(IFileSystem fileSystem, ILogger logger, string dbPath)
        {
            ClearReadOnlyAttributeIfNeeded(fileSystem, logger, dbPath);
            ClearReadOnlyAttributeIfNeeded(fileSystem, logger, dbPath + "-wal");
            ClearReadOnlyAttributeIfNeeded(fileSystem, logger, dbPath + "-shm");
        }

        public static void ClearReadOnlyAttributeIfNeeded(IFileSystem fileSystem, ILogger logger, string path)
        {
            if (!fileSystem.File.Exists(path))
                return;

            try
            {
                var fileInfo = fileSystem.FileInfo.New(path);

                // SQLite -wal/-shm sidecars can disappear at any time. Use the same FileInfo's
                // cached stat for both checks so a vanished file cannot be read as FileAttributes(-1).
                if (!fileInfo.Exists || !fileInfo.IsReadOnly)
                    return;

                fileInfo.IsReadOnly = false;
                logger.LogWarning("Cleared read-only attribute from SQLite file: {Path}", path);
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException || ex is NotSupportedException || ex is ArgumentException)
            {
                // A sidecar disappearing before the attribute write is expected; only warn if
                // the path still exists and the failure may affect a real database file.
                if (fileSystem.File.Exists(path))
                    logger.LogWarning(ex, "Failed to clear read-only attribute from SQLite file: {Path}", path);
            }
        }

        public static void DeleteSidecarFiles(IFileSystem fileSystem, ILogger logger, string dbPath)
        {
            foreach (var suffix in SidecarSuffixes)
            {
                var sidecarPath = dbPath + suffix;
                if (!fileSystem.File.Exists(sidecarPath))
                    continue;

                try
                {
                    ClearReadOnlyAttributeIfNeeded(fileSystem, logger, sidecarPath);
                    fileSystem.File.Delete(sidecarPath);
                    logger.LogInformation("Deleted SQLite sidecar file: {Path}", sidecarPath);
                }
                catch (Exception ex)
                {
                    logger.LogWarning(ex, "Failed to delete SQLite sidecar file: {Path}", sidecarPath);
                }
            }
        }

        /// <summary>
        /// Backs up and deletes a corrupted database file, then removes its WAL/SHM sidecars so the
        /// recreated database starts clean. Must only be called while the caller owns the tenant's
        /// database lifecycle (inside the Lazy factory or under the rebuild lock).
        /// </summary>
        /// <returns>Backup file path, or null if no database file existed.</returns>
        public static string? BackupAndDeleteCorrupted(
            IFileSystem fileSystem,
            ILogger logger,
            string dbPath,
            string databaseLabel)
        {
            if (!fileSystem.File.Exists(dbPath))
                return null;

            // A read-only database cannot be replaced; clear the attribute before copying.
            EnsureWritableArtifacts(fileSystem, logger, dbPath);

            var backupPath = $"{dbPath}.corrupted.{DateTime.UtcNow:yyyyMMddHHmmss}";
            fileSystem.File.Copy(dbPath, backupPath, overwrite: true);
            logger.LogInformation("Backed up corrupted {DatabaseLabel}: {BackupPath}", databaseLabel, backupPath);

            fileSystem.File.Delete(dbPath);
            logger.LogInformation("Deleted corrupted {DatabaseLabel}: {DatabasePath}", databaseLabel, dbPath);

            DeleteSidecarFiles(fileSystem, logger, dbPath);
            return backupPath;
        }

        /// <summary>
        /// Opens and initializes a tenant database, retrying transient I/O failures before giving up.
        /// Corruption is not retried here; callers rebuild the file instead.
        /// </summary>
        public static SqliteConnection OpenWithTransientRetry(
            ILogger logger,
            string databaseLabel,
            string tenantId,
            Func<SqliteConnection> open)
        {
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    return open();
                }
                catch (Exception ex) when (SqliteFailureClassifier.IsTransient(ex) && attempt < TransientRetryAttempts)
                {
                    logger.LogWarning(
                        ex,
                        "Transient SQLite failure opening {DatabaseLabel} for tenant {TenantId} (attempt {Attempt}/{MaxAttempts}); retrying.",
                        databaseLabel,
                        tenantId,
                        attempt,
                        TransientRetryAttempts);
                    Thread.Sleep(TransientRetryBaseDelayMilliseconds * attempt);
                }
            }
        }

        public static void DisposeQuietly(
            ILogger logger,
            SqliteConnection? connection,
            string databaseLabel,
            string tenantId,
            string phase)
        {
            if (connection == null)
                return;

            try
            {
                connection.Dispose();
            }
            catch (Exception disposeEx)
            {
                logger.LogWarning(
                    disposeEx,
                    "Error disposing {DatabaseLabel} connection during {Phase} recovery for tenant {TenantId}",
                    databaseLabel,
                    phase,
                    tenantId);
            }
        }
    }
}
