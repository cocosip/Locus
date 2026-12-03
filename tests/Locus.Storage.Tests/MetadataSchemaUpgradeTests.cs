using System;
using System.IO;
using System.Threading.Tasks;
using Dapper;
using Locus.Core.Models;
using Locus.Storage.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Locus.Storage.Tests
{
    /// <summary>
    /// Guards the upgrade path for existing deployments: a metadata.db created by an older Locus
    /// (before idx_files_tenant_created_at_file_key existed) must be adopted as-is — same file, same
    /// rows, with the new index added in place and no rebuild.
    /// </summary>
    [Collection("sqlite-pool")]
    public class MetadataSchemaUpgradeTests : IDisposable
    {
        private readonly string _metadataDir;

        public MetadataSchemaUpgradeTests()
        {
            _metadataDir = Path.Combine(Path.GetTempPath(), $"locus-test-upgrade-{Guid.NewGuid():N}");
            Directory.CreateDirectory(_metadataDir);
        }

        public void Dispose()
        {
            SqliteConnection.ClearAllPools();
            try
            {
                if (Directory.Exists(_metadataDir))
                    Directory.Delete(_metadataDir, recursive: true);
            }
            catch
            {
                // Best effort cleanup.
            }
        }

        /// <summary>
        /// The schema as shipped before this change: identical table, but without the covering index.
        /// </summary>
        private const string LegacyDdl = @"
CREATE TABLE IF NOT EXISTS files (
    file_key TEXT PRIMARY KEY NOT NULL,
    tenant_id TEXT NOT NULL,
    volume_id TEXT NOT NULL,
    physical_path TEXT NOT NULL,
    directory_path TEXT NOT NULL,
    file_size INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    status INTEGER NOT NULL DEFAULT 0,
    retry_count INTEGER NOT NULL DEFAULT 0,
    last_failed_at TEXT, last_error TEXT, processing_start_time TEXT,
    completed_at TEXT, delete_succeeded_at TEXT, dead_lettered_at TEXT,
    available_for_processing_at TEXT, original_file_name TEXT,
    file_extension TEXT, metadata_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_files_status ON files(status);
CREATE INDEX IF NOT EXISTS idx_files_created_at ON files(created_at);
CREATE INDEX IF NOT EXISTS idx_files_available_at ON files(available_for_processing_at);
CREATE INDEX IF NOT EXISTS idx_files_completed_at ON files(completed_at);
CREATE INDEX IF NOT EXISTS idx_files_tenant_status_completed_at ON files(tenant_id, status, completed_at, file_key);
CREATE INDEX IF NOT EXISTS idx_files_tenant_status_last_failed_at ON files(tenant_id, status, last_failed_at, file_key);
CREATE INDEX IF NOT EXISTS idx_files_tenant_status_created_at ON files(tenant_id, status, created_at, file_key);
CREATE INDEX IF NOT EXISTS idx_files_tenant_physical_path ON files(tenant_id, physical_path);";

        /// <summary>
        /// The oldest supported schema: the table before <c>completed_at</c>,
        /// <c>delete_succeeded_at</c> and <c>dead_lettered_at</c> were added, and before any of the
        /// tenant-scoped indexes existed.
        /// </summary>
        private const string OldestDdl = @"
CREATE TABLE IF NOT EXISTS files (
    file_key TEXT PRIMARY KEY NOT NULL,
    tenant_id TEXT NOT NULL,
    volume_id TEXT NOT NULL,
    physical_path TEXT NOT NULL,
    directory_path TEXT NOT NULL,
    file_size INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    status INTEGER NOT NULL DEFAULT 0,
    retry_count INTEGER NOT NULL DEFAULT 0,
    last_failed_at TEXT, last_error TEXT, processing_start_time TEXT,
    available_for_processing_at TEXT, original_file_name TEXT,
    file_extension TEXT, metadata_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_files_status ON files(status);
CREATE INDEX IF NOT EXISTS idx_files_created_at ON files(created_at);";

        [Fact]
        public async Task FreshDeployment_CreatesCoveringIndexOnFirstOpen()
        {
            // No database file exists at all: the first metadata access must build both the table and
            // the covering index, so a brand-new install never depends on an upgrade step.
            var repository = new MetadataRepository(
                new System.IO.Abstractions.FileSystem(),
                NullLogger<MetadataRepository>.Instance,
                _metadataDir);

            await repository.AddOrUpdateAsync(new FileMetadata
            {
                FileKey = "fresh-0001",
                TenantId = "tenant-fresh",
                VolumeId = "default",
                PhysicalPath = "/data/fresh-0001.dcm",
                DirectoryPath = "/data",
                CreatedAt = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc),
                Status = FileProcessingStatus.Completed,
                CompletedAt = new DateTime(2026, 1, 1, 0, 1, 0, DateTimeKind.Utc)
            }, CancellationToken.None);

            using var connection = new SqliteConnection(
                $"Data Source={Path.Combine(_metadataDir, "tenant-fresh", "metadata.db")}");
            connection.Open();

            var indexes = connection.Query<string>(
                "SELECT name FROM sqlite_master WHERE type='index' ORDER BY name;");
            Assert.Contains("idx_files_tenant_created_at_file_key", indexes);

            var plan = connection.Query<string>(
                @"EXPLAIN QUERY PLAN
                  SELECT * FROM files WHERE tenant_id = 'tenant-fresh'
                  ORDER BY created_at ASC, file_key ASC LIMIT 500;");
            Assert.DoesNotContain(plan, step => step.Contains("TEMP B-TREE"));
        }

        [Fact]
        public async Task OldestSchemaDatabase_UpgradesColumnsAndIndex_InPlace_WithoutLosingRows()
        {
            const string tenantId = "tenant-oldest";
            var dbPath = Path.Combine(_metadataDir, tenantId, "metadata.db");
            Directory.CreateDirectory(Path.GetDirectoryName(dbPath)!);

            var baseTime = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

            using (var oldest = new SqliteConnection($"Data Source={dbPath}"))
            {
                oldest.Open();
                oldest.Execute(OldestDdl);

                for (var i = 0; i < 300; i++)
                {
                    oldest.Execute(
                        @"INSERT INTO files (file_key, tenant_id, volume_id, physical_path, directory_path,
                                             file_size, created_at, status)
                          VALUES (@fileKey, @tenantId, 'default', @physicalPath, '/data', 16, @createdAt, 5);",
                        new
                        {
                            fileKey = $"oldest-{i:D4}",
                            tenantId,
                            physicalPath = $"/data/oldest-{i:D4}.dcm",
                            createdAt = baseTime.AddSeconds(i).ToString("O")
                        });
                }
            }

            var repository = new MetadataRepository(
                new System.IO.Abstractions.FileSystem(),
                NullLogger<MetadataRepository>.Instance,
                _metadataDir);

            // Touching the tenant is what applies the idempotent DDL plus the column additions.
            var page = await repository.GetByTenantAsync(tenantId, 0, 300, default);
            Assert.Equal(300, page.Count);

            using var upgraded = new SqliteConnection($"Data Source={dbPath}");
            upgraded.Open();

            var columns = upgraded.Query<string>("SELECT name FROM pragma_table_info('files');")
                .ToArray();
            Assert.Contains("completed_at", columns);
            Assert.Contains("delete_succeeded_at", columns);
            Assert.Contains("dead_lettered_at", columns);

            var indexes = upgraded.Query<string>(
                "SELECT name FROM sqlite_master WHERE type='index' ORDER BY name;").ToArray();
            Assert.Contains("idx_files_tenant_created_at_file_key", indexes);
            Assert.Contains("idx_files_tenant_status_created_at", indexes);

            // Every pre-existing row survived the in-place schema upgrade.
            Assert.Equal(300, upgraded.ExecuteScalar<long>("SELECT COUNT(1) FROM files;"));
        }

        [Fact]
        public async Task ExistingDatabase_GainsNewIndexInPlace_AndKeepsEveryRow()
        {
            const string tenantId = "tenant-legacy";
            var dbPath = Path.Combine(_metadataDir, tenantId, "metadata.db");
            Directory.CreateDirectory(Path.GetDirectoryName(dbPath)!);

            var baseTime = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

            // 1. Build a database the way the previous release left it.
            using (var legacy = new SqliteConnection($"Data Source={dbPath}"))
            {
                legacy.Open();
                legacy.Execute(LegacyDdl);

                for (var i = 0; i < 1200; i++)
                {
                    legacy.Execute(
                        @"INSERT INTO files (file_key, tenant_id, volume_id, physical_path, directory_path,
                                             file_size, created_at, status)
                          VALUES (@fileKey, @tenantId, 'default', @physicalPath, '/data', 16, @createdAt, 5);",
                        new
                        {
                            fileKey = $"legacy-{i:D5}",
                            tenantId,
                            physicalPath = $"/data/legacy-{i:D5}.dcm",
                            createdAt = baseTime.AddSeconds(i).ToString("O")
                        });
                }
            }

            // The legacy database must not have the index yet.
            using (var verify = new SqliteConnection($"Data Source={dbPath}"))
            {
                verify.Open();
                var before = verify.Query<string>(
                    "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_files_tenant_created_at_file_key';");
                Assert.Empty(before);
            }

            using (var legacy = new SqliteConnection($"Data Source={dbPath}"))
            {
                legacy.Open();
                Assert.Equal(1200, legacy.ExecuteScalar<long>("SELECT COUNT(1) FROM files;"));
            }

            // 2. Open it through the current repository — the same code path an upgraded deployment hits.
            var repository = new MetadataRepository(
                new System.IO.Abstractions.FileSystem(),
                NullLogger<MetadataRepository>.Instance,
                _metadataDir);

            var files = await repository.GetByTenantAsync(tenantId, 0, 10, default);
            Assert.Equal(10, files.Count);

            // 3. The index is present, the table was not rebuilt, and every row survived.
            using (var upgraded = new SqliteConnection($"Data Source={dbPath}"))
            {
                upgraded.Open();

                var indexes = upgraded.Query<string>(
                    "SELECT name FROM sqlite_master WHERE type='index' ORDER BY name;");
                Assert.Contains("idx_files_tenant_created_at_file_key", indexes);

                Assert.Equal(1200, upgraded.ExecuteScalar<long>("SELECT COUNT(1) FROM files;"));

                var plan = upgraded.Query<string>(
                    @"EXPLAIN QUERY PLAN
                      SELECT * FROM files WHERE tenant_id = @tenantId
                      ORDER BY created_at ASC, file_key ASC LIMIT 500;",
                    new { tenantId });
                Assert.DoesNotContain(plan, step => step.Contains("TEMP B-TREE"));
            }

            // 4. Rows written before the upgrade still page correctly, with no gaps.
            var page = await repository.GetPageAfterKeyAsync(tenantId, null, null, 1200, default);
            Assert.Equal(1200, page.Files.Count);
        }

        [Fact]
        public async Task ExistingDatabase_WhoseRowsUseNonIsoCreatedAt_StillPagesWithoutRepeatingRows()
        {
            const string tenantId = "tenant-legacy-format";
            var dbPath = Path.Combine(_metadataDir, tenantId, "metadata.db");
            Directory.CreateDirectory(Path.GetDirectoryName(dbPath)!);

            using (var legacy = new SqliteConnection($"Data Source={dbPath}"))
            {
                legacy.Open();
                legacy.Execute(LegacyDdl);

                // Older tooling could leave a non-ISO timestamp behind. The keyset cursor must carry
                // the stored string verbatim, otherwise re-serializing it could place the bound on the
                // wrong side of the comparison and re-read the same row forever.
                for (var i = 0; i < 40; i++)
                {
                    var createdAt = i == 7
                        ? "2026-01-01 00:00:07"
                        : $"2026-01-01T00:00:{i:D2}.0000000Z";

                    legacy.Execute(
                        @"INSERT INTO files (file_key, tenant_id, volume_id, physical_path, directory_path,
                                             file_size, created_at, status)
                          VALUES (@fileKey, @tenantId, 'default', @physicalPath, '/data', 16, @createdAt, 5);",
                        new
                        {
                            fileKey = $"legacy-format-{i:D3}",
                            tenantId,
                            physicalPath = $"/data/legacy-format-{i:D3}.dcm",
                            createdAt
                        });
                }
            }

            var repository = new MetadataRepository(
                new System.IO.Abstractions.FileSystem(),
                NullLogger<MetadataRepository>.Instance,
                _metadataDir);

            var seen = new System.Collections.Generic.List<string>();
            string? afterCreatedAt = null;
            string? afterFileKey = null;

            for (var guard = 0; guard < 200; guard++)
            {
                var page = await repository.GetPageAfterKeyAsync(tenantId, afterCreatedAt, afterFileKey, 7, default);

                if (page.Files.Count == 0)
                    break;

                foreach (var file in page.Files)
                    seen.Add(file.FileKey);

                afterCreatedAt = page.NextCreatedAt;
                afterFileKey = page.NextFileKey;
            }

            Assert.Equal(40, seen.Count);
            Assert.Equal(40, new System.Collections.Generic.HashSet<string>(seen).Count);
        }
    }
}
