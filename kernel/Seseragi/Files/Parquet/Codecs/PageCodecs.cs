using System.Buffers.Binary;
using System.IO.Compression;
using Kaminari.Sazanami.Compression;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Snappier;

namespace Kaminari.Seseragi.Files.Parquet.Codecs;

/// <summary>
/// The page codecs of Parquet. Pages carry their uncompressed size, so decompression writes into a destination of
/// exactly that size and must fill it. Compression is here too, for the writer.
/// </summary>
internal static class PageCodecs
{

    /// <summary>Whether this library reads pages compressed with <paramref name="codec"/>.</summary>
    public static bool CanDecompress(CompressionCodec codec) => codec is CompressionCodec.Uncompressed or CompressionCodec.Snappy
        or CompressionCodec.Gzip or CompressionCodec.Brotli or CompressionCodec.Zstd or CompressionCodec.Lz4Raw or CompressionCodec.Lz4;

    public static string Name(CompressionCodec codec) => codec switch
    {
        CompressionCodec.Uncompressed => "UNCOMPRESSED",
        CompressionCodec.Snappy => "SNAPPY",
        CompressionCodec.Gzip => "GZIP",
        CompressionCodec.Lzo => "LZO",
        CompressionCodec.Brotli => "BROTLI",
        CompressionCodec.Lz4 => "LZ4 (Hadoop)",
        CompressionCodec.Zstd => "ZSTD",
        CompressionCodec.Lz4Raw => "LZ4_RAW",
        _ => $"codec {(int)codec}",
    };

    /// <summary>Decompresses <paramref name="source"/> into all of <paramref name="destination"/>.</summary>
    /// <exception cref="ParquetFormatException">The data is damaged, has another size, or the codec is not supported.</exception>
    public static void Decompress(CompressionCodec codec, ReadOnlySpan<byte> source, Span<byte> destination)
    {
        int written;
        try
        {
            written = codec switch
            {
                CompressionCodec.Uncompressed => Copy(source, destination),
                CompressionCodec.Snappy => SnappyBlock.Decompress(source, destination),
                CompressionCodec.Gzip => Gzip(source, destination),
                CompressionCodec.Brotli => BrotliDecoder.TryDecompress(source, destination, out int n) ? n : throw Damaged(codec),
                CompressionCodec.Zstd => ZstdBlock.Decompress(source, destination),
                CompressionCodec.Lz4Raw => Lz4Block.Decompress(source, destination),
                CompressionCodec.Lz4 => Lz4Hadoop(source, destination),
                _ => throw new ParquetFormatException($"Pages compressed with {Name(codec)} are not supported."),
            };
        }
        catch (Exception e) when (e is InvalidDataException or ArgumentException or IndexOutOfRangeException)
        {
            throw new ParquetFormatException($"A {Name(codec)} page is damaged: {e.Message}", e);
        }
        if (written != destination.Length)
            throw new ParquetFormatException($"A {Name(codec)} page decompressed to {written} bytes; its header says {destination.Length}.");
    }

    /// <summary>
    /// Whether <see cref="DecompressPrefix"/> takes pages of <paramref name="codec"/>: those whose start decompresses
    /// alone for a part of the whole page's work. Zstandard decodes whole blocks of 128 KiB (measured on pyarrow's nested
    /// pages of 437 KiB: a page's levels cost 29 % of decompressing it whole; a row group's records counted so cost 23 %
    /// of what slicing it saves at 4 threads, which still reads it in 0.76 of its time whole, 0.92 at 16). Not Brotli
    /// (its first metablock is most of a page: slicing lost), nor the deprecated LZ4, whose framing is trusted only once
    /// all of it parses.
    /// </summary>
    public static bool CanDecompressPrefix(CompressionCodec codec) => codec is CompressionCodec.Uncompressed or CompressionCodec.Snappy
        or CompressionCodec.Gzip or CompressionCodec.Zstd or CompressionCodec.Lz4Raw;

    /// <summary>
    /// Decompresses the start of a page into <paramref name="destination"/> (as long as the whole page): at least its
    /// first <paramref name="minimum"/> bytes, perhaps more; returns the bytes written, the leading bytes of what
    /// <see cref="Decompress"/> writes. The rest of the page is neither decoded nor checked. Only codecs
    /// <see cref="CanDecompressPrefix"/> takes.
    /// </summary>
    /// <exception cref="ParquetFormatException">The part decoded is damaged, or the page ends early.</exception>
    public static int DecompressPrefix(CompressionCodec codec, ReadOnlySpan<byte> source, Span<byte> destination, int minimum)
    {
        int written;
        try
        {
            written = codec switch
            {
                CompressionCodec.Uncompressed => Copy(source[..Math.Min(source.Length, minimum)], destination[..Math.Min(source.Length, minimum)]),
                CompressionCodec.Snappy => SnappyBlock.DecompressPrefix(source, destination, minimum),
                CompressionCodec.Gzip => GzipPrefix(source, destination, minimum),
                CompressionCodec.Zstd => ZstdBlock.DecompressPrefix(source, destination, minimum),
                CompressionCodec.Lz4Raw => Lz4Block.DecompressPrefix(source, destination, minimum),
                _ => throw new ArgumentException($"The start of {Name(codec)} pages is not decompressed alone.", nameof(codec)),
            };
        }
        catch (Exception e) when (e is InvalidDataException or ArgumentException or IndexOutOfRangeException)
        {
            throw new ParquetFormatException($"A {Name(codec)} page is damaged: {e.Message}", e);
        }
        if (written < minimum) throw new ParquetFormatException($"A {Name(codec)} page decompressed to {written} bytes; its header says {destination.Length}.");
        return written;

        static unsafe int GzipPrefix(ReadOnlySpan<byte> source, Span<byte> destination, int minimum)
        {
            if (source.IsEmpty) return 0;
            fixed (byte* p = source)
            {
                using var input = new UnmanagedMemoryStream(p, source.Length);
                using var gzip = new GZipStream(input, CompressionMode.Decompress);
                return gzip.ReadAtLeast(destination, minimum, throwOnEndOfStream: false);
            }
        }
    }

    private static int Copy(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        if (source.Length != destination.Length) return source.Length;
        source.CopyTo(destination);
        return source.Length;
    }

    /// <summary>GZIP, reading every member (some writers concatenate several in one page).</summary>
    private static unsafe int Gzip(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        if (source.IsEmpty) return 0; // .NET writes nothing for empty input; the size check decides
        fixed (byte* p = source)
        {
            using var input = new UnmanagedMemoryStream(p, source.Length);
            using var gzip = new GZipStream(input, CompressionMode.Decompress);
            int total = gzip.ReadAtLeast(destination, destination.Length, throwOnEndOfStream: false);
            if (total == destination.Length && gzip.Read(stackalloc byte[1]) != 0) return total + 1; // more than declared
            return total;
        }
    }

    /// <summary>
    /// The deprecated LZ4 codec: Hadoop's framing (blocks of a big-endian decompressed size, a big-endian compressed
    /// size and an LZ4 block); files whose pages do not parse that way hold a bare LZ4 block, as old parquet-cpp
    /// wrote them.
    /// </summary>
    private static int Lz4Hadoop(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        if (TryHadoop(source, destination, out int written)) return written;
        return Lz4Block.Decompress(source, destination);

        static bool TryHadoop(ReadOnlySpan<byte> source, Span<byte> destination, out int written)
        {
            written = 0;
            while (source.Length > 0)
            {
                if (source.Length < 8) return false;
                uint expanded = BinaryPrimitives.ReadUInt32BigEndian(source);
                uint compressed = BinaryPrimitives.ReadUInt32BigEndian(source[4..]);
                source = source[8..];
                if (compressed > (uint)source.Length || expanded > (uint)(destination.Length - written)) return false;
                try
                {
                    if (Lz4Block.Decompress(source[..(int)compressed], destination.Slice(written, (int)expanded)) != expanded) return false;
                }
                catch (InvalidDataException)
                {
                    return false;
                }
                written += (int)expanded;
                source = source[(int)compressed..];
            }
            return written == destination.Length;
        }
    }

    private static ParquetFormatException Damaged(CompressionCodec codec) => new($"A {Name(codec)} page is damaged.");

    // ------------------------------------------------------------------
    // Compression (for the writer)
    // ------------------------------------------------------------------

    /// <summary>An upper bound of the compressed size of <paramref name="length"/> bytes.</summary>
    public static int MaxCompressedLength(CompressionCodec codec, int length) => codec switch
    {
        CompressionCodec.Uncompressed => length,
        CompressionCodec.Snappy => Snappy.GetMaxCompressedLength(length),
        CompressionCodec.Zstd => ZstdBlock.MaxCompressedLength(length),
        CompressionCodec.Brotli => BrotliEncoder.GetMaxCompressedLength(length),
        CompressionCodec.Lz4Raw => Lz4Block.MaxCompressedLength(length),
        CompressionCodec.Gzip => length + length / 1000 + 64,
        _ => throw new NotSupportedException($"This library does not write {Name(codec)} pages."),
    };

    /// <summary>
    /// Compresses <paramref name="source"/> into <paramref name="destination"/> (at least <see cref="MaxCompressedLength"/>
    /// long) at <paramref name="level"/> (Zstandard 1–22, Brotli 0–11, Gzip 1–9; negative: the codec's default).
    /// </summary>
    /// <returns>The compressed length.</returns>
    public static unsafe int Compress(CompressionCodec codec, ReadOnlySpan<byte> source, Span<byte> destination, int level = -1)
    {
        switch (codec)
        {
            case CompressionCodec.Uncompressed:
                source.CopyTo(destination);
                return source.Length;
            case CompressionCodec.Snappy:
                return Snappy.Compress(source, destination);
            case CompressionCodec.Zstd:
                return ZstdBlock.Compress(source, destination, level < 0 ? ZstdBlock.DefaultLevel : level);
            case CompressionCodec.Brotli:
                return BrotliEncoder.TryCompress(source, destination, out int n, level < 0 ? 4 : level, 22) ? n : throw new ArgumentException("The destination is too small.");
            case CompressionCodec.Lz4Raw:
                return Lz4Block.Compress(source, destination);
            case CompressionCodec.Gzip:
                fixed (byte* p = destination)
                {
                    using var output = new UnmanagedMemoryStream(p, 0, destination.Length, FileAccess.Write);
                    using (var gzip = new GZipStream(output, level switch
                    {
                        >= 1 and <= 3 => CompressionLevel.Fastest,
                        >= 7 => CompressionLevel.SmallestSize,
                        _ => CompressionLevel.Optimal,
                    }, leaveOpen: true))
                        gzip.Write(source);
                    return (int)output.Position;
                }
            default:
                throw new NotSupportedException($"This library does not write {Name(codec)} pages.");
        }
    }
}
