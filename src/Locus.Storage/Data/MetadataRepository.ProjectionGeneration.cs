using System;
using System.IO;
using System.Threading;
using Locus.Core.Validation;
using Microsoft.Data.Sqlite;

namespace Locus.Storage.Data
{
    public partial class MetadataRepository
    {
        private const string ProjectionGenerationTableDdl =
            "CREATE TABLE IF NOT EXISTS main.projection_generation (" +
            "slot INTEGER PRIMARY KEY CHECK(slot = 1), " +
            "generation INTEGER NOT NULL CHECK(generation > 0), " +
            "cursor_offset INTEGER NOT NULL CHECK(cursor_offset >= 0), " +
            "completion_id TEXT NOT NULL);";

        private const string InsertProjectionGenerationSql =
            "INSERT OR REPLACE INTO main.projection_generation " +
            "(slot, generation, cursor_offset, completion_id) " +
            "VALUES (1, @generation, @cursorOffset, @completionId);";

        private const string SelectProjectionGenerationSql =
            "SELECT slot, generation, cursor_offset, completion_id FROM main.projection_generation;";

        internal (long Generation, long CursorOffset, string CompletionId)? ReadProjectionGeneration(string tenantId)
        {
            TenantIdValidator.Validate(tenantId, nameof(tenantId));

            lock (GetDatabaseLock(tenantId))
            {
                if (_disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));

                if (!_fileSystem.File.Exists(GetDatabasePath(tenantId)))
                    return null;

                return ReadProjectionGeneration(GetDatabase(tenantId), transaction: null, tenantId);
            }
        }

        private static (long Generation, long CursorOffset, string CompletionId)? ReadProjectionGeneration(
            SqliteConnection connection,
            SqliteTransaction? transaction,
            string tenantId)
        {
            try
            {
                if (!ProjectionGenerationTableExists(connection, transaction))
                    return null;

                using var command = connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = SelectProjectionGenerationSql;
                using var reader = command.ExecuteReader();
                (long Generation, long CursorOffset, string CompletionId)? result = null;
                while (reader.Read())
                {
                    if (result.HasValue
                        || reader.GetValue(0) is not long slot
                        || slot != 1
                        || reader.GetValue(1) is not long generation
                        || generation <= 0
                        || reader.GetValue(2) is not long cursorOffset
                        || cursorOffset < 0
                        || reader.GetValue(3) is not string completionId
                        || string.IsNullOrWhiteSpace(completionId))
                    {
                        throw InvalidProjectionGeneration(tenantId);
                    }

                    result = (generation, cursorOffset, completionId);
                }

                if (!result.HasValue)
                    throw InvalidProjectionGeneration(tenantId);

                return result;
            }
            catch (Exception ex) when (
                (ex is SqliteException sqliteException && sqliteException.SqliteErrorCode == 1)
                || ex is InvalidCastException
                || ex is FormatException
                || ex is OverflowException)
            {
                throw InvalidProjectionGeneration(tenantId, ex);
            }
        }

        private static InvalidDataException InvalidProjectionGeneration(string tenantId, Exception? innerException = null)
        {
            return new InvalidDataException(
                $"Projection generation metadata for tenant '{tenantId}' is invalid; restore or repair the metadata database because an explicit projection rebuild alone cannot repair unreadable metadata.",
                innerException);
        }

        private static bool ProjectionGenerationTableExists(SqliteConnection connection, SqliteTransaction? transaction)
        {
            using var command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                "SELECT 1 FROM main.sqlite_master WHERE type = 'table' AND name = @name LIMIT 1;";
            command.Parameters.AddWithValue("@name", "projection_generation");
            return command.ExecuteScalar() != null;
        }

        internal sealed partial class ProjectionRebuild
        {
            private long _completionGeneration;
            private long _completionCursorOffset;

            internal long ReadDurableProjectionGeneration()
            {
                if (Volatile.Read(ref _disposed) != 0)
                    throw new ObjectDisposedException(nameof(ProjectionRebuild));
                if (_repository._disposed)
                    throw new ObjectDisposedException(nameof(MetadataRepository));
                if (_published)
                    throw new InvalidOperationException("Projection rebuild has already been published.");
                if (!_flushed)
                    throw new InvalidOperationException("Projection rebuild staging must be flushed before reading the durable projection generation.");

                var state = ReadProjectionGeneration(_connection, transaction: _stagingTransaction, _tenantId);
                return state?.Generation ?? 0L;
            }

            private void WriteProjectionGeneration(SqliteTransaction transaction, string completionId)
            {
                var generation = _completionGeneration;
                var cursorOffset = _completionCursorOffset;
                if (generation <= 0 || cursorOffset < 0 || string.IsNullOrWhiteSpace(completionId))
                    throw new InvalidDataException($"Projection generation for tenant '{_tenantId}' is invalid.");

                using (var createCommand = _connection.CreateCommand())
                {
                    createCommand.Transaction = transaction;
                    createCommand.CommandText = ProjectionGenerationTableDdl;
                    createCommand.ExecuteNonQuery();
                }

                using var insertCommand = _connection.CreateCommand();
                insertCommand.Transaction = transaction;
                insertCommand.CommandText = InsertProjectionGenerationSql;
                insertCommand.Parameters.AddWithValue("@generation", generation);
                insertCommand.Parameters.AddWithValue("@cursorOffset", cursorOffset);
                insertCommand.Parameters.AddWithValue("@completionId", completionId);
                insertCommand.ExecuteNonQuery();
            }
        }
    }
}
