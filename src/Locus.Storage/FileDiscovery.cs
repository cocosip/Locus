using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.IO.Abstractions;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;

namespace Locus.Storage
{
    /// <summary>
    /// Enumerates watch-path files and caches compiled wildcard matchers per watcher.
    /// </summary>
    internal sealed class FileDiscovery
    {
        private readonly IFileSystem _fileSystem;
        private readonly ILogger _logger;
        private readonly ConcurrentDictionary<string, PatternMatcherCacheEntry> _patternMatcherCache;
        private readonly RegexOptions _patternRegexOptions;

        internal FileDiscovery(IFileSystem fileSystem, ILogger logger)
        {
            _fileSystem = fileSystem ?? throw new ArgumentNullException(nameof(fileSystem));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));

            _patternRegexOptions = RegexOptions.CultureInvariant | RegexOptions.Compiled;
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                _patternRegexOptions |= RegexOptions.IgnoreCase;

            _patternMatcherCache = new ConcurrentDictionary<string, PatternMatcherCacheEntry>(StringComparer.Ordinal);
        }

        internal IEnumerable<string> GetFiles(
            string watcherId,
            string path,
            IReadOnlyList<string>? patterns,
            bool includeSubdirectories)
        {
            List<string> normalizedPatterns;

            try
            {
                normalizedPatterns = (patterns ?? new List<string> { "*" })
                    .Where(p => !string.IsNullOrWhiteSpace(p))
                    .Distinct(StringComparer.OrdinalIgnoreCase)
                    .ToList();

                if (normalizedPatterns.Count == 0)
                    normalizedPatterns.Add("*");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error scanning directory {Path}", path);
                return Enumerable.Empty<string>();
            }

            var searchOption = includeSubdirectories ? SearchOption.AllDirectories : SearchOption.TopDirectoryOnly;
            if (normalizedPatterns.Count == 1 && normalizedPatterns[0] == "*")
                return EnumerateFiles(path, searchOption, matchers: null);

            var matcherCacheEntry = GetOrCreatePatternMatcherCacheEntry(
                ResolvePatternMatcherCacheKey(watcherId, path),
                normalizedPatterns);
            return EnumerateFiles(path, searchOption, matcherCacheEntry.Matchers);
        }

        internal void InvalidatePatternCache(string watcherId)
        {
            if (string.IsNullOrWhiteSpace(watcherId))
                return;

            _patternMatcherCache.TryRemove(watcherId, out _);
        }

        internal bool HasCachedPatternMatcher(string watcherId)
        {
            return !string.IsNullOrWhiteSpace(watcherId) && _patternMatcherCache.ContainsKey(watcherId);
        }

        private static string ResolvePatternMatcherCacheKey(string watcherId, string path)
        {
            if (!string.IsNullOrWhiteSpace(watcherId))
                return watcherId;

            // ScanNowAsync(configuration) may be called with an ad-hoc configuration that does
            // not have a persisted WatcherId yet. Use watch path as a stable in-memory cache key.
            return string.IsNullOrWhiteSpace(path) ? "<anonymous-watcher>" : path;
        }

        private IEnumerable<string> EnumerateFiles(string path, SearchOption searchOption, Regex[]? matchers)
        {
            IEnumerator<string> enumerator;
            try
            {
                enumerator = _fileSystem.Directory.EnumerateFiles(path, "*", searchOption).GetEnumerator();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error scanning directory {Path}", path);
                return Enumerable.Empty<string>();
            }

            return EnumerateFiles(path, enumerator, matchers);
        }

        private IEnumerable<string> EnumerateFiles(string path, IEnumerator<string> enumerator, Regex[]? matchers)
        {
            using (enumerator)
            {
                while (true)
                {
                    string file;
                    try
                    {
                        if (!enumerator.MoveNext())
                            yield break;

                        file = enumerator.Current;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Error scanning directory {Path}", path);
                        yield break;
                    }

                    if (matchers == null)
                    {
                        yield return file;
                        continue;
                    }

                    var fileName = _fileSystem.Path.GetFileName(file);
                    if (MatchesAnyPattern(fileName, matchers))
                        yield return file;
                }
            }
        }

        private static bool MatchesAnyPattern(string fileName, Regex[] matchers)
        {
            for (var i = 0; i < matchers.Length; i++)
            {
                if (matchers[i].IsMatch(fileName))
                    return true;
            }

            return false;
        }

        private Regex CreateWildcardMatcher(string pattern)
        {
            var normalized = string.IsNullOrWhiteSpace(pattern) ? "*" : pattern.Trim();
            var regexPattern = "^" + Regex.Escape(normalized)
                .Replace("\\*", ".*")
                .Replace("\\?", ".") + "$";

            return new Regex(regexPattern, _patternRegexOptions);
        }

        private PatternMatcherCacheEntry GetOrCreatePatternMatcherCacheEntry(
            string watcherId,
            List<string> normalizedPatterns)
        {
            var fingerprint = string.Join(
                "\u001F",
                normalizedPatterns.Select(p => p.Trim().ToUpperInvariant()));

            if (_patternMatcherCache.TryGetValue(watcherId, out var existing)
                && string.Equals(existing.PatternFingerprint, fingerprint, StringComparison.Ordinal))
            {
                return existing;
            }

            var matchers = normalizedPatterns
                .Select(CreateWildcardMatcher)
                .ToArray();
            var created = new PatternMatcherCacheEntry(fingerprint, matchers);
            _patternMatcherCache[watcherId] = created;
            return created;
        }

        private readonly struct PatternMatcherCacheEntry
        {
            public PatternMatcherCacheEntry(string patternFingerprint, Regex[] matchers)
            {
                PatternFingerprint = patternFingerprint;
                Matchers = matchers;
            }

            public string PatternFingerprint { get; }

            public Regex[] Matchers { get; }
        }
    }
}
