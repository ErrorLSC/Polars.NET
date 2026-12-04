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
            ReadOnlySpan<byte> chunk = stream.Slice(at + 3, length);
            at += 3 + length;
            if (original)
            {
                chunk.CopyTo(output[written..]);
                written += length;
                continue;
            }
            Span<byte> target = output.Slice(written, Math.Min(blockSize, output.Length - written));
            try
            {
                written += codec switch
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
                throw new OrcFormatException($"The ORC {what} is damaged ({codec} chunk at byte {at - 3 - length}): {e.Message}", e);
            }
        }
        return output[..written];
    }

    private static (int Length, bool Original) Header(ReadOnlySpan<byte> stream, int at, string what)
    {
        if (stream.Length - at < 3) throw new OrcFormatException($"The ORC {what} ends inside a chunk header.");
        int header = stream[at] | stream[at + 1] << 8 | stream[at + 2] << 16;
        int length = header >> 1;
        if (length > stream.Length - at - 3)
            throw new OrcFormatException($"The ORC {what} has a {length}-byte chunk at byte {at} that runs past its end ({stream.Length} bytes).");
        return (length, (header & 1) != 0);
    }
}
