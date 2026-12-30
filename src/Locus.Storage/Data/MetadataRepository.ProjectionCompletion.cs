using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using Locus.Core.Validation;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace Locus.Storage.Data
{
    public partial class MetadataRepository
    {
        private const string ProjectionPendingTableDdl =
            "CREATE TABLE IF NOT EXISTS main.projection_pending (" +
            "slot INTEGER PRIMARY KEY CHECK(slot = 1), " +
            "id TEXT NOT NULL, " +
            "payload TEXT NOT NULL);";

        private const string InsertProjectionPendingSql =
            "INSERT INTO main.projection_pending (slot, id, payload) VALUES (@slot, @id, @payload);";

        internal (string Id, string Payload)? ReadProjectionCompletion(string tenantId)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));

            lock (GetDatabaseLock(tenantId))
            {
                if (_disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));

                if (!_fileSystem.File.Exists(GetDatabasePath(tenantId)))
                    return null;

                var connection = GetDatabase(tenantId);
                if (!ProjectionPendingTableExists(connection, transaction: null))
                    return null;

                using var command = connection.CreateCommand();
                command.CommandText =
                    "SELECT id, payload FROM main.projection_pending WHERE slot = @slot LIMIT 1;";
                command.Parameters.AddWithValue("@slot", 1);
                using var reader = command.ExecuteReader();
                if (!reader.Read())
                    return null;

                return (reader.GetString(0), reader.GetString(1));
            }
        }

        internal void AcknowledgeProjectionCompletion(string tenantId, string id)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));
            if (string.IsNullOrWhiteSpace(id))
                throw new ArgumentException("Projection completion id cannot be empty.", nameof(id));

            lock (GetDatabaseLock(tenantId))
            {
                if (_disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));

                if (!_fileSystem.File.Exists(GetDatabasePath(tenantId)))
                    return;

                var connection = GetDatabase(tenantId);
                if (!ProjectionPendingTableExists(connection, transaction: null))
                    return;

                using (var deleteCommand = connection.CreateCommand())
                {
                    deleteCommand.CommandText =
                        "DELETE FROM main.projection_pending WHERE slot = @slot AND id = @id;";
                    deleteCommand.Parameters.AddWithValue("@slot", 1);
                    deleteCommand.Parameters.AddWithValue("@id", id);
                    if (deleteCommand.ExecuteNonQuery() > 0)
                        return;
                }

                using var currentCommand = connection.CreateCommand();
                currentCommand.CommandText =
                    "SELECT id FROM main.projection_pending WHERE slot = @slot LIMIT 1;";
                currentCommand.Parameters.AddWithValue("@slot", 1);
                var currentId = currentCommand.ExecuteScalar();
                if (currentId == null || currentId == DBNull.Value)
                    return;

                var current = Convert.ToString(currentId, CultureInfo.InvariantCulture);
                if (!string.Equals(current, id, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException(
                        $"Pending projection completion id '{current}' for tenant '{tenantId}' does not match acknowledged id '{id}'.");
                }
            }
        }

        internal IEnumerable<string> EnumeratePendingProjectionTenants(CancellationToken ct)
        {
            if (_disposed)
                throw new ObjectDisposedException(nameof(MetadataRepository));
            ct.ThrowIfCancellationRequested();
            return EnumeratePendingProjectionTenantsIterator(ct);
        }

        private IEnumerable<string> EnumeratePendingProjectionTenantsIterator(CancellationToken ct)
        {
            if (!_fileSystem.Directory.Exists(_metadataDirectory))
                yield break;

            IEnumerator<string>? directories = null;
            Exception? openError = null;
            try
            {
                directories = _fileSystem.Directory.EnumerateDirectories(_metadataDirectory).GetEnumerator();
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                openError = ex;
            }

            if (openError != null)
            {
                _logger.LogWarning(openError, "Failed to enumerate metadata tenant directories under {MetadataDirectory}", _metadataDirectory);
                yield break;
            }

            if (directories == null)
                yield break;

            using (directories)
            {
                Exception? enumerationError = null;
                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    var moved = MoveNextDirectory(directories, out var directory, out var stepError);
                    if (stepError != null)
                    {
                        enumerationError = stepError;
                        break;
                    }

                    if (!moved)
                        break;
                    if (directory == null)
                        continue;

                    var tenantId = _fileSystem.Path.GetFileName(directory);
                    try
                    {
                        TenantIdValidator.Validate(tenantId, nameof(tenantId));
                    }
                    catch (ArgumentException ex)
                    {
                        _logger.LogDebug(ex, "Skipping invalid tenant metadata directory {Directory}", directory);
                        continue;
                    }

                    if (TenantHasPendingProjectionCompletion(tenantId, ct))
                        yield return tenantId;
                }

                if (enumerationError != null)
                {
                    _logger.LogWarning(enumerationError, "Failed to continue enumerating metadata tenant directories under {MetadataDirectory}", _metadataDirectory);
                }
            }
        }

        private static bool MoveNextDirectory(
            IEnumerator<string> directories,
            out string? directory,
            out Exception? error)
        {
            directory = null;
            error = null;
            try
            {
                if (!directories.MoveNext())
                    return false;

                directory = directories.Current;
                return true;
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                error = ex;
                return false;
            }
        }

        private bool TenantHasPendingProjectionCompletion(string tenantId, CancellationToken ct)
        {
            var dbPath = GetDatabasePath(tenantId);
            try
            {
                if (!_fileSystem.File.Exists(dbPath))
                    return false;

                ct.ThrowIfCancellationRequested();
                var connectionString = new SqliteConnectionStringBuilder
                {
                    DataSource = dbPath,
                    Mode = SqliteOpenMode.ReadOnly,
                    Cache = SqliteCacheMode.Private,
                    Pooling = false
                }.ToString();

                using var connection = new SqliteConnection(connectionString);
                connection.Open();
                ct.ThrowIfCancellationRequested();
                if (!ProjectionPendingTableExists(connection, transaction: null))
                    return false;

                using var command = connection.CreateCommand();
                command.CommandText = "SELECT 1 FROM main.projection_pending WHERE slot = @slot LIMIT 1;";
                command.Parameters.AddWithValue("@slot", 1);
                ct.ThrowIfCancellationRequested();
                return command.ExecuteScalar() != null;
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "Skipping metadata database for tenant {TenantId} at {Path} while scanning pending projection completions",
                    tenantId,
                    dbPath);
                return false;
            }
        }

        private static bool ProjectionPendingTableExists(SqliteConnection connection, SqliteTransaction? transaction)
        {
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                "SELECT 1 FROM main.sqlite_master WHERE type = 'table' AND name = @name LIMIT 1;";
            command.Parameters.AddWithValue("@name", "projection_pending");
            return command.ExecuteScalar() != null;
        }

        internal sealed partial class ProjectionRebuild
        {
            private string? _completionId;
            private string? _completionPayload;

            internal void SetCompletion(string id, string payload, long generation, long cursorOffset)
            {
                if (string.IsNullOrWhiteSpace(id))
                    throw new ArgumentException("Projection completion id cannot be empty.", nameof(id));
                if (payload == null)
                    throw new ArgumentNullException(nameof(payload));
                if (generation <= 0)
                    throw new InvalidDataException($"Projection generation for tenant '{_tenantId}' must be positive.");
                if (cursorOffset < 0)
                    throw new InvalidDataException($"Projection cursor offset for tenant '{_tenantId}' cannot be negative.");

                _completionId = id;
                _completionPayload = payload;
                _completionGeneration = generation;
                _completionCursorOffset = cursorOffset;
            }

            private void WriteCompletion(SqliteTransaction transaction)
            {
                var id = _completionId;
                var payload = _completionPayload;
                if (id == null || payload == null)
                    return;
                if (string.IsNullOrWhiteSpace(id) || _completionGeneration <= 0 || _completionCursorOffset < 0)
                    throw new InvalidDataException($"Projection completion for tenant '{_tenantId}' is invalid.");

                var existing = ReadProjectionGeneration(_connection, transaction, _tenantId);
                var previousGeneration = existing?.Generation ?? 0L;
                if (previousGeneration != _completionGeneration - 1)
                {
                    throw new InvalidDataException(
                        $"Projection generation for tenant '{_tenantId}' changed before publish (expected previous generation {_completionGeneration - 1}, found {previousGeneration}); an explicit projection rebuild is required.");
                }

                WriteProjectionGeneration(transaction, id);

                using (var createCommand = _connection.CreateCommand())
                {
                    createCommand.Transaction = transaction;
                    createCommand.CommandText = ProjectionPendingTableDdl;
                    createCommand.ExecuteNonQuery();
                }

                using var insertCommand = _connection.CreateCommand();
                insertCommand.Transaction = transaction;
                insertCommand.CommandText = InsertProjectionPendingSql;
                insertCommand.Parameters.AddWithValue("@slot", 1);
                insertCommand.Parameters.AddWithValue("@id", id);
                insertCommand.Parameters.AddWithValue("@payload", payload);
                insertCommand.ExecuteNonQuery();
            }
        }
    }
}
