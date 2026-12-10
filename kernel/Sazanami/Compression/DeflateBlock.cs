using System.IO.Compression;

namespace Kaminari.Sazanami.Compression;

/// <summary>
/// Raw DEFLATE data (RFC 1951, no zlib or gzip framing) over spans, through the BCL's deflater and inflater: ORC's ZLIB
/// codec stores each compression chunk this way.
/// </summary>
internal static class DeflateBlock
{
    /// <summary>An upper bound of the compressed size of <paramref name="length"/> bytes.</summary>
    public static int MaxCompressedLength(int length) => GzipBlock.MaxCompressedLength(length);

    /// <summary>
    /// Compresses <paramref name="source"/> as one DEFLATE stream into <paramref name="destination"/> (at least
    /// <see cref="MaxCompressedLength"/> long) at a zlib-style <paramref name="level"/> (see <see cref="GzipBlock.Level"/>);
    /// returns the compressed length.
    /// </summary>
    public static unsafe int Compress(ReadOnlySpan<byte> source, Span<byte> destination, int level = -1)
    {
        fixed (byte* p = destination)
        {
            using var output = new UnmanagedMemoryStream(p, 0, destination.Length, FileAccess.Write);
            using (var deflater = new DeflateStream(output, GzipBlock.Level(level), leaveOpen: true)) deflater.Write(source);
            return (int)output.Position;
        }
    }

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
