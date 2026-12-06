using System.Buffers;
using System.IO.Compression;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Compression;
using Snappier;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// The bytes of one ORC stream (or a metadata message) as they go into the file: without compression as written;
/// with it, cut into chunks of the compression block size, each behind a 3-byte header (its length and whether it is
/// stored as it is: a chunk compression does not shrink is). A chunk is compressed when bytes come after it, as ORC
/// Java spills it: the bytes of the last chunk, full or not, wait in an open buffer (so a position at a chunk's end is
/// that chunk's, as ORC Java's row index gives it); <see cref="Finish"/> compresses them. Native memory only.
/// </summary>
internal sealed class OrcOutStream(OrcCompressor compressor) : IDisposable
{
    private readonly NativeBufferWriter _done = new(1024);
    private readonly NativeBufferWriter? _open = compressor.Codec == OrcCompression.None ? null : new(1024);

    /// <summary>The bytes the stream takes in the file so far (its chunk being gathered counted as it is: a bound).</summary>
    public long Length => _done.WrittenCount + (_open?.WrittenCount ?? 0);

    /// <summary>Whether nothing was written.</summary>
    public bool IsEmpty => Length == 0;

    /// <summary>The native memory it holds.</summary>
    public long HeldBytes => _done.Capacity + (_open?.Capacity ?? 0);

    /// <summary>The stream's bytes in the file; whole once <see cref="Finish"/> was called.</summary>
    public ReadOnlySpan<byte> Bytes => _done.WrittenSpan;

    /// <summary>Room for at least <paramref name="sizeHint"/> bytes, to <see cref="Advance"/> over.</summary>
    public Span<byte> GetSpan(int sizeHint) => (_open ?? _done).GetSpan(sizeHint);

    /// <summary>Takes <paramref name="count"/> bytes written into the span <see cref="GetSpan"/> gave.</summary>
    public void Advance(int count)
    {
        if (_open is null)
        {
            _done.Advance(count);
            return;
        }
        _open.Advance(count);
        if (_open.WrittenCount > compressor.BlockSize) Cut(whole: false);
    }

    /// <summary>
    /// Writes the stream's position into <paramref name="into"/> as ORC's row index keeps it, and returns the values
    /// written: without compression the bytes so far (1 value); with it, where the open chunk starts among the
    /// compressed bytes and the bytes in it so far (2 values).
    /// </summary>
    public int Position(Span<long> into)
    {
        into[0] = _done.WrittenCount;
        if (_open is null) return 1;
        into[1] = _open.WrittenCount;
        return 2;
    }

    /// <summary>Appends <paramref name="bytes"/>.</summary>
    public void Write(ReadOnlySpan<byte> bytes)
    {
        if (_open is null)
        {
            _done.Write(bytes);
            return;
        }
        while (!bytes.IsEmpty)
        {
            // At most a block at a time: the open buffer never grows past one (a full one goes out as more comes).
            if (_open.WrittenCount >= compressor.BlockSize) Cut(whole: true);
            int take = Math.Min(bytes.Length, compressor.BlockSize - _open.WrittenCount);
            bytes[..take].CopyTo(_open.GetSpan(take));
            _open.Advance(take);
            bytes = bytes[take..];
        }
    }

    /// <summary>Appends one byte.</summary>
    public void WriteByte(byte value)
    {
        GetSpan(1)[0] = value;
        Advance(1);
    }

    /// <summary>Compresses what is left open: <see cref="Bytes"/> is then the whole stream.</summary>
    public void Finish()
    {
        if (_open is { WrittenCount: > 0 }) Cut(whole: true);
    }

    /// <summary>Empties it for the next stripe, keeping its memory.</summary>
    public void Reset()
    {
        _done.ResetWrittenCount();
        _open?.ResetWrittenCount();
    }

    // Compresses the open bytes' blocks that have bytes after them (with whole: all of them), moving what is left to
    // the buffer's start.
    private void Cut(bool whole)
    {
        Span<byte> open = _open!.Written;
        int at = 0, block = compressor.BlockSize;
        while (open.Length - at > block || (whole && at < open.Length))
        {
            int length = Math.Min(block, open.Length - at);
            compressor.Chunk(open.Slice(at, length), _done);
            at += length;
        }
        open[at..].CopyTo(open);
        _open.Unwrite(at);
    }

    public void Dispose()
    {
        _done.Dispose();
        _open?.Dispose();
    }
}

/// <summary>
/// An ORC file's codec at a level, writing chunks: each behind its 3-byte header (length × 2, plus 1 when stored as
/// it is), the original bytes kept where compression does not make them smaller.
/// </summary>
internal sealed class OrcCompressor : IDisposable
{
    private NativeArray<long>? _runWork;

    /// <summary>The bytes of a chunk's header.</summary>
    public const int HeaderBytes = 3;

    /// <summary>The largest block a chunk header can describe (its length takes 23 bits).</summary>
    public const int MaxBlockSize = (1 << 23) - 1;

    public OrcCompressor(OrcCompression codec, int blockSize, int level)
    {
        if (codec == OrcCompression.Lzo)
            throw new NotSupportedException("ORC files are not written with LZO compression (no LZO compressor is available); use zlib, snappy, zstd or lz4.");
        if (codec is < OrcCompression.None or > OrcCompression.Zstd) throw new ArgumentOutOfRangeException(nameof(codec), $"{codec} is not an ORC compression codec.");
        if (blockSize is < 1024 or > MaxBlockSize)
            throw new ArgumentOutOfRangeException(nameof(blockSize), $"The compression block size of an ORC file must be 1 KiB to 8 MiB; {blockSize} bytes were given.");
        (Codec, BlockSize, Level) = (codec, blockSize, level);
    }

    public OrcCompression Codec { get; }

    /// <summary>The uncompressed bytes of a chunk (the last of a stream may be shorter).</summary>
    public int BlockSize { get; }

    /// <summary>The codec's level (zlib 1–9, zstd 1–22); negative: the codec's default.</summary>
    public int Level { get; }

    /// <summary>
    /// The working space the writer's integer run encoders share (<see cref="IntegerRleV2Writer.WorkLength"/> longs): they
    /// write runs one at a time, the writer's columns written one after another on one thread.
    /// </summary>
    public NativeArray<long> RunWork => _runWork ??= new NativeArray<long>(IntegerRleV2Writer.WorkLength);

    public void Dispose() => _runWork?.Dispose();

    /// <summary>Appends <paramref name="block"/> to <paramref name="output"/> as one chunk.</summary>
    public void Chunk(ReadOnlySpan<byte> block, NativeBufferWriter output)
    {
        Span<byte> target = output.GetSpan(HeaderBytes + Math.Max(block.Length, MaxCompressedLength(block.Length)));
        int compressed = Compress(block, target[HeaderBytes..]);
        bool original = compressed >= block.Length;
        if (original)
        {
            block.CopyTo(target[HeaderBytes..]);
            compressed = block.Length;
        }
        int header = compressed << 1 | (original ? 1 : 0);
        target[0] = (byte)header;
        target[1] = (byte)(header >> 8);
        target[2] = (byte)(header >> 16);
        output.Advance(HeaderBytes + compressed);
    }

    private int MaxCompressedLength(int length) => Codec switch
    {
        OrcCompression.Snappy => Snappy.GetMaxCompressedLength(length),
        OrcCompression.Zstd => ZstdBlock.MaxCompressedLength(length),
        OrcCompression.Lz4 => Lz4Block.MaxCompressedLength(length),
        _ => length + length / 1000 + 64,
    };

    // The compressed length of the block in the target (at least its own length: no smaller, stored as it is).
    private unsafe int Compress(ReadOnlySpan<byte> block, Span<byte> target)
    {
        switch (Codec)
        {
            case OrcCompression.Snappy:
                return Snappy.Compress(block, target);
            case OrcCompression.Zstd:
                return ZstdBlock.Compress(block, target, Level < 0 ? ZstdBlock.DefaultLevel : Level);
            case OrcCompression.Lz4:
                return Lz4Block.Compress(block, target);
            default:
                // zlib: raw DEFLATE (no zlib header). A deflater that would pass the target's end gives up: stored as it is.
                fixed (byte* p = target)
                {
                    using var output = new UnmanagedMemoryStream(p, 0, target.Length, FileAccess.Write);
                    try
                    {
                        using (var deflater = new DeflateStream(output, Level switch
                        {
                            < 0 or (>= 1 and <= 3) => CompressionLevel.Fastest,
                            >= 7 => CompressionLevel.SmallestSize,
                            _ => CompressionLevel.Optimal,
                        }, leaveOpen: true))
                            deflater.Write(block);
                    }
                    catch (NotSupportedException)
                    {
                        return int.MaxValue;
                    }
                    return (int)output.Position;
                }
        }
    }
}
