using System.IO.Compression;

namespace Kaminari.Sazanami.Compression;

/// <summary>
/// The gzip format (RFC 1952) over spans, through the BCL's deflater: Parquet's GZIP codec stores each page this way.
/// Decompression reads every member of concatenated data, as some writers put several in one page.
/// </summary>
internal static class GzipBlock
{
    /// <summary>
    /// Decompresses <paramref name="source"/> (one or more gzip members) into <paramref name="destination"/>; returns
    /// the bytes written. Empty data writes nothing.
    /// </summary>
    /// <exception cref="InvalidDataException">The data is damaged, or decompresses to more than the destination holds.</exception>
    public static unsafe int Decompress(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        if (source.IsEmpty) return 0;
        fixed (byte* p = source)
        {
            using var input = new UnmanagedMemoryStream(p, source.Length);
            using var gzip = new GZipStream(input, CompressionMode.Decompress);
            int total = gzip.ReadAtLeast(destination, destination.Length, throwOnEndOfStream: false);
            if (total == destination.Length && gzip.Read(stackalloc byte[1]) != 0)
                throw new InvalidDataException($"Gzip data decompresses to more than the {destination.Length} bytes expected.");
            return total;
        }
    }

    /// <summary>
    /// Decompresses the start of <paramref name="source"/> into <paramref name="destination"/>: at least its first
    /// <paramref name="minimum"/> bytes when there are, perhaps more; returns the bytes written. The rest is not decoded.
    /// </summary>
    /// <exception cref="InvalidDataException">The part decoded is damaged.</exception>
    public static unsafe int DecompressPrefix(ReadOnlySpan<byte> source, Span<byte> destination, int minimum)
    {
        if (source.IsEmpty) return 0;
        fixed (byte* p = source)
        {
            using var input = new UnmanagedMemoryStream(p, source.Length);
            using var gzip = new GZipStream(input, CompressionMode.Decompress);
            return gzip.ReadAtLeast(destination, minimum, throwOnEndOfStream: false);
        }
    }

    /// <summary>
    /// An upper bound of the compressed size of <paramref name="length"/> bytes, at every level: the fastest one may
    /// write every byte as a 9-bit fixed-Huffman literal rather than fall back to stored blocks (zlib-ng's own bound
    /// grants it an eighth more), plus block headers and the gzip frame.
    /// </summary>
    public static int MaxCompressedLength(int length) => checked(length + length / 8 + 64);

    /// <summary>
    /// Compresses <paramref name="source"/> as one gzip member into <paramref name="destination"/> (at least
    /// <see cref="MaxCompressedLength"/> long) at a zlib-style <paramref name="level"/> (see <see cref="Level"/>);
    /// returns the compressed length.
    /// </summary>
    public static unsafe int Compress(ReadOnlySpan<byte> source, Span<byte> destination, int level = -1)
    {
        fixed (byte* p = destination)
        {
            using var output = new UnmanagedMemoryStream(p, 0, destination.Length, FileAccess.Write);
            using (var gzip = new GZipStream(output, Level(level), leaveOpen: true)) gzip.Write(source);
            return (int)output.Position;
        }
    }

    /// <summary>
    /// The runtime's level for a zlib-style one, which it offers in coarser steps: 0 stores, 1–3 is fastest, 4–6
    /// optimal, 7–9 smallest; negative takes the default (optimal).
    /// </summary>
    public static CompressionLevel Level(int level) => level switch
    {
        < 0 => CompressionLevel.Optimal,
        0 => CompressionLevel.NoCompression,
        <= 3 => CompressionLevel.Fastest,
        <= 6 => CompressionLevel.Optimal,
        _ => CompressionLevel.SmallestSize,
    };
}
