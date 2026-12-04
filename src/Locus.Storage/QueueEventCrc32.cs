using System;

namespace Locus.Storage
{
    internal static class QueueEventCrc32
    {
        private static readonly uint[] Table = BuildTable();

        public static uint Compute(byte[] buffer, int offset, int count)
        {
            if (buffer == null)
                throw new ArgumentNullException(nameof(buffer));

            if (offset < 0 || offset > buffer.Length)
                throw new ArgumentOutOfRangeException(nameof(offset));

            if (count < 0 || offset + count > buffer.Length)
                throw new ArgumentOutOfRangeException(nameof(count));

            return Compute(new ReadOnlySpan<byte>(buffer, offset, count));
        }

        public static uint Compute(ReadOnlySpan<byte> buffer)
        {
            return ~Append(0xFFFFFFFFu, buffer);
        }

        /// <summary>
        /// Computes the checksum of the concatenation of three spans without materializing the
        /// combined buffer. Used to validate a serialized line in place.
        /// </summary>
        public static uint Compute(ReadOnlySpan<byte> first, ReadOnlySpan<byte> second, ReadOnlySpan<byte> third)
        {
            var crc = 0xFFFFFFFFu;
            crc = Append(crc, first);
            crc = Append(crc, second);
            crc = Append(crc, third);
            return ~crc;
        }

        private static uint Append(uint crc, ReadOnlySpan<byte> buffer)
        {
            for (var i = 0; i < buffer.Length; i++)
                crc = (crc >> 8) ^ Table[(crc ^ buffer[i]) & 0xFF];

            return crc;
        }

        private static uint[] BuildTable()
        {
            var table = new uint[256];
            for (uint i = 0; i < table.Length; i++)
            {
                var value = i;
                for (var bit = 0; bit < 8; bit++)
                {
                    value = (value & 1) == 1
                        ? (value >> 1) ^ 0xEDB88320u
                        : value >> 1;
                }

                table[i] = value;
            }

            return table;
        }
    }
}
