using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Compression;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// The compressed streams of an ORC file: a sequence of chunks, each behind a 3-byte little-endian header holding its
/// length times two plus one when the chunk is stored as it is (compressing it did not pay), each decompressing to at
/// most the postscript's compression block size. The codecs are Sazanami's (DEFLATE for ZLIB, Snappy, LZO1X, LZ4 blocks,
/// Zstandard frames).
/// </summary>
internal static class OrcCodec
{
    /// <summary>
    /// The bytes of a stream: the stream itself when the file is not compressed, else its chunks decompressed into
    /// <paramref name="scratch"/> (grown as needed; the span returned is valid until it next grows).
    /// </summary>
    /// <exception cref="OrcFormatException">A chunk is damaged, or decompresses to more than the block size.</exception>
    public static ReadOnlySpan<byte> Decompress(OrcCompression codec, int blockSize, ReadOnlySpan<byte> stream, NativeByteBuffer scratch, string what)
    {
        if (codec == OrcCompression.None) return stream;
        // At most a block per compressed chunk, the stored ones as they are.
        long bound = 0;
        for (int at = 0; at < stream.Length;)
        {
            var (length, original) = Header(stream, at, what);
            bound += original ? length : blockSize;
            at += 3 + length;
        }
        if (bound > Array.MaxLength) throw new OrcFormatException($"The ORC {what} decompresses to more than 2 GB.");
        scratch.EnsureCapacity(bound);
        Span<byte> output = scratch.Span;
        int written = 0;
        for (int at = 0; at < stream.Length;)
        {
            var (length, original) = Header(stream, at, what);
            written += Chunk(codec, blockSize, stream.Slice(at + 3, length), original, output[written..], what, at);
            at += 3 + length;
        }
        return output[..written];
    }

    /// <summary>
    /// The chunk of a stream that starts at byte <paramref name="at"/> (header read: <paramref name="chunk"/> its bytes,
    /// <paramref name="original"/> when stored as it is) decompressed into <paramref name="target"/>, of room for a
    /// block at least (else as much as there is); the bytes written.
    /// </summary>
    /// <exception cref="OrcFormatException">The chunk is damaged, or decompresses to more than the block size.</exception>
    public static int Chunk(OrcCompression codec, int blockSize, ReadOnlySpan<byte> chunk, bool original, Span<byte> target, string what, int at)
    {
        if (original)
        {
            chunk.CopyTo(target);
            return chunk.Length;
        }
        target = target[..Math.Min(blockSize, target.Length)];
        try
        {
            return codec switch
            {
                OrcCompression.Zlib => DeflateBlock.Decompress(chunk, target),
                OrcCompression.Snappy => SnappyBlock.UncompressedLength(chunk) is int n && n <= target.Length
                    ? SnappyBlock.Decompress(chunk, target[..n])
                    : throw new InvalidDataException($"a Snappy chunk declares more than the {blockSize}-byte block size"),
                OrcCompression.Lzo => LzoBlock.Decompress(chunk, target),
                OrcCompression.Lz4 => Lz4Block.Decompress(chunk, target),
                OrcCompression.Zstd => ZstdBlock.Decompress(chunk, target),
                _ => throw new OrcFormatException($"The ORC file is compressed with codec {(int)codec}, which this reader does not know."),
            };
        }
        catch (InvalidDataException e)
        {
            throw new OrcFormatException($"The ORC {what} is damaged ({codec} chunk at byte {at}): {e.Message}", e);
        }
    }

    /// <summary>
    /// The bytes of the whole chunks <paramref name="stored"/> (the stored bytes of a stream from a chunk on) begins
    /// with: all of them when <paramref name="toEnd"/> (the stream's end: its chunks are checked as they are
    /// decompressed), else a chunk the bytes hold only part of (bytes read up to a point within a stream) left out.
    /// </summary>
    public static int WholeChunks(ReadOnlySpan<byte> stored, bool toEnd)
    {
        if (toEnd) return stored.Length;
        int at = 0;
        while (stored.Length - at >= 3)
        {
            int length = (stored[at] | stored[at + 1] << 8 | stored[at + 2] << 16) >> 1;
            if (length > stored.Length - at - 3) break;
            at += 3 + length;
        }
        return at;
    }

    /// <summary>The chunk header at byte <paramref name="at"/> of a stream: the chunk's length, and whether it is stored as it is.</summary>
    /// <exception cref="OrcFormatException">The header, or the chunk, runs past the stream's end.</exception>
    public static (int Length, bool Original) Header(ReadOnlySpan<byte> stream, int at, string what)
    {
        if (stream.Length - at < 3) throw new OrcFormatException($"The ORC {what} ends inside a chunk header.");
        int header = stream[at] | stream[at + 1] << 8 | stream[at + 2] << 16;
        int length = header >> 1;
        if (length > stream.Length - at - 3)
            throw new OrcFormatException($"The ORC {what} has a {length}-byte chunk at byte {at} that runs past its end ({stream.Length} bytes).");
        return (length, (header & 1) != 0);
    }
}
