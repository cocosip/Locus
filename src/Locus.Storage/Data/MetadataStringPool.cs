using System;
using System.Collections.Generic;

namespace Locus.Storage.Data
{
    /// <summary>
    /// Tenant-scoped, capped pool that reuses instances of low-cardinality metadata strings
    /// (for example tenant, volume, directory and extension values) while hydrating rows.
    /// The cap prevents high-cardinality values from turning the pool into an unbounded cache.
    /// </summary>
    internal sealed class MetadataStringPool
    {
        internal const int DefaultCapacity = 256;

        private readonly Dictionary<string, string> _values = new Dictionary<string, string>(StringComparer.Ordinal);
        private readonly object _gate = new object();
        private readonly int _capacity;

        public MetadataStringPool(int capacity = DefaultCapacity)
        {
            if (capacity <= 0)
                throw new ArgumentOutOfRangeException(nameof(capacity));

            _capacity = capacity;
        }

        public string? Intern(string? value)
        {
            if (value == null)
                return null;

            lock (_gate)
            {
                if (_values.TryGetValue(value, out var pooled))
                    return pooled;

                if (_values.Count >= _capacity)
                    return value;

                _values.Add(value, value);
                return value;
            }
        }
    }
}
