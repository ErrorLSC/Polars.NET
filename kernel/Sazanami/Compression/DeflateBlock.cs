using System.IO.Compression;

namespace Kaminari.Sazanami.Compression;

/// <summary>
/// Decompression of raw DEFLATE data (RFC 1951, no zlib or gzip framing) into a span, through the BCL's inflater: ORC's
/// ZLIB codec stores each compression chunk this way.
/// </summary>
internal static class DeflateBlock
{
    /// <summary>
    /// Decompresses <paramref name="source"/> (one complete DEFLATE stream) into <paramref name="destination"/>; returns
    /// the bytes written.
    /// </summary>
    /// <exception cref="InvalidDataException">The data is damaged, or decompresses to more than the destination holds.</exception>
    public static unsafe int Decompress(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        if (source.IsEmpty) throw new InvalidDataException("Damaged DEFLATE data: empty.");
        fixed (byte* p = source)
        {
            using var input = new UnmanagedMemoryStream(p, source.Length);
            using var inflater = new DeflateStream(input, CompressionMode.Decompress);
            int total = inflater.ReadAtLeast(destination, destination.Length, throwOnEndOfStream: false);
            if (total == destination.Length && inflater.Read(stackalloc byte[1]) != 0)
                throw new InvalidDataException($"DEFLATE data decompresses to more than the {destination.Length} bytes expected.");
            return total;
        }
    }
}
