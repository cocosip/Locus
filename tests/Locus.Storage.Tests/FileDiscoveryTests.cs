using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions.TestingHelpers;
using System.Linq;
using System.Runtime.InteropServices;
using Locus.Storage;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Locus.Storage.Tests
{
    public class FileDiscoveryTests
    {
        private static readonly string WatchPath = Path.Combine(Path.GetTempPath(), "watch-discovery");

        [Fact]
        public void GetFiles_FiltersByAllNormalizedPatternsAndRespectsSubdirectories()
        {
            var fileSystem = new MockFileSystem();
            var nestedPath = fileSystem.Path.Combine(WatchPath, "nested");
            fileSystem.Directory.CreateDirectory(nestedPath);
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "a.txt"), "a");
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "b.csv"), "b");
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "c.log"), "c");
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(nestedPath, "d.txt"), "d");
            var discovery = CreateDiscovery(fileSystem);
            var patterns = new List<string> { "*.txt", "*.csv", "*.txt", "   " };

            var topLevel = discovery.GetFiles("watcher-1", WatchPath, patterns, includeSubdirectories: false)
                .OrderBy(path => path, StringComparer.Ordinal)
                .ToArray();
            var recursive = discovery.GetFiles("watcher-1", WatchPath, patterns, includeSubdirectories: true)
                .OrderBy(path => path, StringComparer.Ordinal)
                .ToArray();

            Assert.Equal(
                new[]
                {
                    fileSystem.Path.Combine(WatchPath, "a.txt"),
                    fileSystem.Path.Combine(WatchPath, "b.csv")
                },
                topLevel);
            Assert.Equal(
                new[]
                {
                    fileSystem.Path.Combine(WatchPath, "a.txt"),
                    fileSystem.Path.Combine(WatchPath, "b.csv"),
                    fileSystem.Path.Combine(nestedPath, "d.txt")
                },
                recursive);
        }

        [Fact]
        public void GetFiles_WildcardPattern_TrimsPatternEscapesLiteralsAndMatchesSingleCharacter()
        {
            var fileSystem = new MockFileSystem();
            var discovery = CreateDiscovery(fileSystem);
            fileSystem.Directory.CreateDirectory(WatchPath);
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "report-1.txt"), "1");
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "report-12.txt"), "12");
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "report-1.csv"), "csv");
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "a+b.txt"), "literal");

            var singleCharacter = discovery
                .GetFiles("watcher-2", WatchPath, new List<string> { " report-?.txt " }, false)
                .ToArray();
            var literal = discovery
                .GetFiles("watcher-2", WatchPath, new List<string> { "a+b.txt" }, false)
                .ToArray();

            Assert.Equal(new[] { fileSystem.Path.Combine(WatchPath, "report-1.txt") }, singleCharacter);
            Assert.Equal(new[] { fileSystem.Path.Combine(WatchPath, "a+b.txt") }, literal);
        }

        [Fact]
        public void GetFiles_NullOrBlankPatterns_ReturnsAllDiscoveredFiles()
        {
            var fileSystem = new MockFileSystem();
            var discovery = CreateDiscovery(fileSystem);
            fileSystem.Directory.CreateDirectory(WatchPath);
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "one.bin"), "1");
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "two.bin"), "2");

            var fromNull = discovery.GetFiles("watcher-3", WatchPath, null, false).ToArray();
            var fromBlank = discovery
                .GetFiles("watcher-3", WatchPath, new List<string> { "   " }, false)
                .ToArray();

            Assert.Equal(2, fromNull.Length);
            Assert.Equal(2, fromBlank.Length);
            Assert.False(discovery.HasCachedPatternMatcher("watcher-3"));
        }

        [Fact]
        public void GetFiles_MissingDirectory_ReturnsEmptyWithoutThrowing()
        {
            var fileSystem = new MockFileSystem();
            var discovery = CreateDiscovery(fileSystem);

            var files = discovery
                .GetFiles("watcher-4", fileSystem.Path.Combine(WatchPath, "missing"), new List<string> { "*.txt" }, true)
                .ToArray();

            Assert.Empty(files);
        }

        [Fact]
        public void PatternMatcherCache_RebuildsOnPatternChangeAndInvalidatesByWatcherId()
        {
            var fileSystem = new MockFileSystem();
            var discovery = CreateDiscovery(fileSystem);
            fileSystem.Directory.CreateDirectory(WatchPath);
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "file.txt"), "txt");
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "file.csv"), "csv");

            var txtFiles = discovery
                .GetFiles("watcher-5", WatchPath, new List<string> { "*.txt" }, false)
                .ToArray();
            Assert.True(discovery.HasCachedPatternMatcher("watcher-5"));
            Assert.Single(txtFiles);

            var csvFiles = discovery
                .GetFiles("watcher-5", WatchPath, new List<string> { "*.csv" }, false)
                .ToArray();
            Assert.Single(csvFiles);
            Assert.EndsWith(".csv", csvFiles[0], StringComparison.Ordinal);

            discovery.InvalidatePatternCache("watcher-5");
            Assert.False(discovery.HasCachedPatternMatcher("watcher-5"));

            discovery.GetFiles(string.Empty, WatchPath, new List<string> { "*.txt" }, false).ToArray();
            Assert.True(discovery.HasCachedPatternMatcher(WatchPath));
            discovery.InvalidatePatternCache(" ");
            Assert.True(discovery.HasCachedPatternMatcher(WatchPath));
        }

        [Fact]
        public void GetFiles_PatternCaseSensitivity_MatchesPlatform()
        {
            var fileSystem = new MockFileSystem();
            var discovery = CreateDiscovery(fileSystem);
            fileSystem.Directory.CreateDirectory(WatchPath);
            fileSystem.File.WriteAllText(fileSystem.Path.Combine(WatchPath, "file-a.TXT"), "txt");

            var files = discovery
                .GetFiles("watcher-6", WatchPath, new List<string> { "*.txt" }, false)
                .ToArray();

            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                Assert.Single(files);
            else
                Assert.Empty(files);
        }

        private static FileDiscovery CreateDiscovery(MockFileSystem fileSystem)
        {
            return new FileDiscovery(fileSystem, NullLogger<FileWatcher>.Instance);
        }
    }
}
