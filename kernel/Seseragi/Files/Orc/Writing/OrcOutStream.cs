using System.Buffers;
using System.IO.Compression;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Compression;
using Kaminari.Sazanami.Concurrency;
using Snappier;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// The bytes of one ORC stream (or a metadata message) as they go into the file: without compression as written;
/// with it, cut into chunks of the compression block size, each behind a 3-byte header (its length and whether it is
/// stored as it is: a chunk compression does not shrink is). A chunk is compressed when bytes come after it, as ORC
/// Java spills it: the bytes of the last chunk, full or not, wait in an open buffer (so a position at a chunk's end is
/// that chunk's, as ORC Java's row index gives it); <see cref="Finish"/> compresses them. The stream's kind (none for
/// the file's metadata messages) sets how hard its chunks are compressed (<see cref="OrcCompressor.Fastest"/>). Native
/// memory only.
/// </summary>
/// <remarks>
/// With the compressor's <see cref="OrcCompressor.Pipeline"/>, chunks are compressed off the thread writing the stream:
/// the chunks cut wait in order until done, the stream's <see cref="Length"/> counting those not done as they would be
/// stored at most (their bytes and a header), <see cref="Finish"/> waiting for all. Positions then name the chunk the
/// open one follows (<see cref="Provisional"/>: its compressed start is not known yet), told apart from other streams
/// of the column by <paramref name="tag"/> (its place among them); <see cref="Resolve"/> gives the offset once the
/// stream is finished. Either way the bytes are the same.
/// </remarks>
internal sealed class OrcOutStream(OrcCompressor compressor, OrcStreamKind? kind = null, int tag = 0) : IDisposable
{
    /// <summary>The streams of a column positions can tell apart (<see cref="Provisional"/>).</summary>
    public const int MaxTags = 16;

    private readonly bool _fastest = compressor.Fastest(kind);
    private readonly NativeBufferWriter _done = new(1024);
    private readonly NativeBufferWriter? _open = compressor.Codec == OrcCompression.None ? null : new(1024);
    private readonly OrcChunkPipeline? _pipeline = compressor.Codec == OrcCompression.None ? null : compressor.Pipeline;
    private readonly Queue<OrcChunk>? _pending = compressor.Codec == OrcCompression.None || compressor.Pipeline is null ? null : new();
    private readonly NativeArray<long>? _chunkEnds = compressor.Codec == OrcCompression.None || compressor.Pipeline is null ? null : new(0);
    private int _chunks, _ended; // chunks cut; those of them in _done (their ends in _chunkEnds)

    /// <summary>
    /// The bytes the stream takes in the file so far (its chunk being gathered counted as it is, and chunks being
    /// compressed as they would be stored at most: a bound).
    /// </summary>
    public long Length
    {
        get
        {
            long bytes = _done.WrittenCount + (_open?.WrittenCount ?? 0);
            if (_pending is not null)
            {
                foreach (OrcChunk chunk in _pending) bytes += chunk.IsDone ? chunk.Output.Length : OrcCompressor.HeaderBytes + chunk.RawLength;
            }
            return bytes;
        }
    }

    /// <summary>Whether nothing was written.</summary>
    public bool IsEmpty => Length == 0;

    /// <summary>The native memory it holds.</summary>
    public long HeldBytes
    {
        get
        {
            long bytes = _done.Capacity + (_open?.Capacity ?? 0) + 8L * (_chunkEnds?.Capacity ?? 0);
            if (_pending is not null)
            {
                foreach (OrcChunk chunk in _pending) bytes += chunk.HeldBytes;
            }
            return bytes;
        }
    }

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
        if (_open.WrittenCount > compressor.ChunkBytes) Cut(whole: false);
    }

    /// <summary>
    /// Writes the stream's position into <paramref name="into"/> as ORC's row index keeps it, and returns the values
    /// written: without compression the bytes so far (1 value); with it, where the open chunk starts among the
    /// compressed bytes (with a pipeline <see cref="Provisional"/>) and the bytes in it so far (2 values).
    /// </summary>
    public int Position(Span<long> into)
    {
        if (_open is null)
        {
            into[0] = _done.WrittenCount;
            return 1;
        }
        into[0] = _pending is null ? _done.WrittenCount : Provisional(_chunks, tag);
        into[1] = _open.WrittenCount;
        return 2;
    }

    /// <summary>
    /// A position's compressed offset not known yet: the start of the chunk after <paramref name="chunks"/> chunks of the
    /// stream tagged <paramref name="tag"/> (negative: offsets are not).
    /// </summary>
    public static long Provisional(int chunks, int tag) => -1 - ((long)chunks * MaxTags + tag);

    /// <summary>
    /// <paramref name="value"/> as a position keeps it: a <see cref="Provisional"/> offset made the offset of its chunk in
    /// the stream of <paramref name="streams"/> it names (finished), any other value as it is.
    /// </summary>
    public static long Resolve(long value, IReadOnlyList<OrcOutStream> streams)
    {
        if (value >= 0) return value;
        long named = -1 - value;
        return streams[(int)(named % MaxTags)].ChunkStart(named / MaxTags);
    }

    // Where the chunk after `chunks` chunks starts among the compressed bytes (those chunks in _done).
    private long ChunkStart(long chunks)
    {
        if (chunks > _ended) throw new InvalidOperationException($"A position names chunk {chunks} of an ORC stream whose first {_ended} chunks are written.");
        return chunks == 0 ? 0 : _chunkEnds![(int)chunks - 1];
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
            if (_open.WrittenCount >= compressor.ChunkBytes) Cut(whole: true);
            int take = Math.Min(bytes.Length, compressor.ChunkBytes - _open.WrittenCount);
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

    /// <summary>Compresses what is left open (waiting for the chunks being compressed): <see cref="Bytes"/> is then the whole stream.</summary>
    public void Finish()
    {
        if (_open is { WrittenCount: > 0 }) Cut(whole: true);
        if (_pending is null) return;
        foreach (OrcChunk chunk in _pending) _pipeline!.Complete(chunk);
        TakeDone();
    }

    /// <summary>Empties it for the next stripe, keeping its memory.</summary>
    public void Reset()
    {
        if (_pending is { Count: > 0 }) throw new InvalidOperationException("An ORC stream was emptied with chunks being compressed.");
        _done.ResetWrittenCount();
        _open?.ResetWrittenCount();
        _chunks = _ended = 0;
    }

    // Compresses the open bytes' blocks that have bytes after them (with whole: all of them), moving what is left to
    // the buffer's start; with a pipeline, hands them to it.
    private void Cut(bool whole)
    {
        Span<byte> open = _open!.Written;
        int at = 0, block = compressor.ChunkBytes;
        while (open.Length - at > block || (whole && at < open.Length))
        {
            int length = Math.Min(block, open.Length - at);
            if (_pending is null) compressor.Chunk(open.Slice(at, length), _done, _fastest);
            else
            {
                TakeDone();
                var chunk = new OrcChunk(compressor, open.Slice(at, length), _fastest);
                _pending.Enqueue(chunk);
                _pipeline!.Submit(chunk);
            }
            _chunks++;
            at += length;
        }
        open[at..].CopyTo(open);
        _open.Unwrite(at);
    }

    // The chunks compressed, from the oldest on, into the stream's bytes.
    private void TakeDone()
    {
        while (_pending!.TryPeek(out OrcChunk? chunk) && chunk.IsDone)
        {
            chunk.Work!.ThrowIfFailed();
            _done.Write(chunk.Output);
            if (_chunkEnds!.Capacity <= _ended) _chunkEnds.Grow(Math.Max(16, 2 * _ended), _ended);
            _chunkEnds[_ended++] = _done.WrittenCount;
            _pending.Dequeue().Dispose();
        }
    }

    public void Dispose()
    {
        if (_pending is not null)
        {
            // (a chunk being compressed is waited for: its memory is let go here)
            while (_pending.TryDequeue(out OrcChunk? chunk))
            {
                if (chunk.Work is { } work) WorkGroup.Drop(work);
                chunk.Dispose();
            }
        }
        _done.Dispose();
        _open?.Dispose();
        _chunkEnds?.Dispose();
    }
}

/// <summary>
/// An ORC file's codec, writing chunks: each behind its 3-byte header (length × 2, plus 1 when stored as it is), the
/// original bytes kept where compression does not make them smaller. zlib compresses at its fastest level, or with the
/// compression strategy the data streams (and metadata) at its default level; Zstandard at one level for all streams.
/// </summary>
internal sealed class OrcCompressor : IDisposable
{
    private NativeArray<long>? _runWork;
    private List<OrcCompressor>? _twins;

    /// <summary>The bytes of a chunk's header.</summary>
    public const int HeaderBytes = 3;

    /// <summary>The largest block a chunk header can describe (its length takes 23 bits).</summary>
    public const int MaxBlockSize = (1 << 23) - 1;

    public OrcCompressor(OrcCompression codec, int blockSize, OrcCompressionStrategy strategy = OrcCompressionStrategy.Speed, int zstdLevel = ZstdBlock.DefaultLevel)
    {
        if (codec == OrcCompression.Lzo)
            throw new NotSupportedException("ORC files are not written with LZO compression (no LZO compressor is available); use zlib, snappy, zstd or lz4.");
        if (codec is < OrcCompression.None or > OrcCompression.Zstd) throw new ArgumentOutOfRangeException(nameof(codec), $"{codec} is not an ORC compression codec.");
        if (blockSize is < 1024 or > MaxBlockSize)
            throw new ArgumentOutOfRangeException(nameof(blockSize), $"The compression block size of an ORC file must be 1 KiB to 8 MiB; {blockSize} bytes were given.");
        if (strategy is not (OrcCompressionStrategy.Speed or OrcCompressionStrategy.Compression))
            throw new ArgumentOutOfRangeException(nameof(strategy), $"{strategy} is not an ORC compression strategy.");
        if (zstdLevel is < 1 or > 22) throw new ArgumentOutOfRangeException(nameof(zstdLevel), zstdLevel, "A Zstandard level of ORC files lies from 1 to 22.");
        (Codec, BlockSize, Strategy, ZstdLevel) = (codec, blockSize, strategy, zstdLevel);
    }

    public OrcCompression Codec { get; }

    /// <summary>The uncompressed bytes of a chunk (the last of a stream may be shorter).</summary>
    public int BlockSize { get; }

    /// <summary>
    /// The uncompressed bytes of a chunk cut before a stream's end: the block size (0 given), or fewer for tests (a
    /// writer that leaves its chunks short of a block, as Trino's does).
    /// </summary>
    internal int ChunkBytes
    {
        get => field == 0 ? BlockSize : field;
        init => field = value >= 0 && value <= BlockSize ? value : throw new ArgumentOutOfRangeException(nameof(value), value, "A chunk holds at most a block.");
    }

    /// <summary>How hard zlib compresses.</summary>
    public OrcCompressionStrategy Strategy { get; }

    /// <summary>The Zstandard level (1–22).</summary>
    public int ZstdLevel { get; }

    /// <summary>
    /// Whether streams of <paramref name="kind"/> (null: the file's metadata messages) are compressed at zlib's fastest
    /// level: all of them with the speed strategy; with the compression strategy those of lengths, nulls, row indexes
    /// and secondary values (as ORC Java: small or barely compressible), the data, dictionary and Bloom filter streams
    /// and the metadata at its default level.
    /// </summary>
    public bool Fastest(OrcStreamKind? kind) => Strategy == OrcCompressionStrategy.Speed
                                                 || kind is OrcStreamKind.Length or OrcStreamKind.Present or OrcStreamKind.RowIndex
                                                     or OrcStreamKind.Secondary or OrcStreamKind.DictionaryCount;

    /// <summary>
    /// The working space the integer run encoders of the columns using this compressor share
    /// (<see cref="IntegerRleV2Writer.WorkLength"/> longs): they write runs one at a time, those columns written one after
    /// another on one thread (columns written on other threads use a <see cref="Twin"/>).
    /// </summary>
    public NativeArray<long> RunWork => _runWork ??= new NativeArray<long>(IntegerRleV2Writer.WorkLength);

    /// <summary>Where the chunks of streams using this compressor are compressed (null: on the thread cutting them).</summary>
    public OrcChunkPipeline? Pipeline { get; private init; }

    /// <summary>
    /// A compressor as this one with a <see cref="RunWork"/> of its own (for columns written on another thread), its
    /// chunks compressed by <paramref name="pipeline"/> (null: where they are cut), let go with this one.
    /// </summary>
    public OrcCompressor Twin(OrcChunkPipeline? pipeline = null)
    {
        var twin = new OrcCompressor(Codec, BlockSize, Strategy, ZstdLevel) { Pipeline = pipeline, ChunkBytes = ChunkBytes };
        (_twins ??= []).Add(twin);
        return twin;
    }

    /// <summary>The native memory the compressor and its twins hold.</summary>
    public long HeldBytes
    {
        get
        {
            long bytes = _runWork is null ? 0 : 8L * IntegerRleV2Writer.WorkLength;
            if (_twins is not null) foreach (OrcCompressor twin in _twins) bytes += twin.HeldBytes;
            return bytes;
        }
    }

    public void Dispose()
    {
        _runWork?.Dispose();
        if (_twins is not null) foreach (OrcCompressor twin in _twins) twin.Dispose();
    }

    /// <summary>Appends <paramref name="block"/> to <paramref name="output"/> as one chunk (zlib at its fastest level when <paramref name="fastest"/>).</summary>
    public void Chunk(ReadOnlySpan<byte> block, NativeBufferWriter output, bool fastest)
    {
        Span<byte> target = output.GetSpan(HeaderBytes + MaxChunkLength(block.Length));
        int compressed = Compress(block, target[HeaderBytes..], fastest);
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

    /// <summary>The most bytes a chunk of <paramref name="length"/> bytes takes, its header aside.</summary>
    public int MaxChunkLength(int length) => Math.Max(length, MaxCompressedLength(length));

    private int MaxCompressedLength(int length) => Codec switch
    {
        OrcCompression.Snappy => Snappy.GetMaxCompressedLength(length),
        OrcCompression.Zstd => ZstdBlock.MaxCompressedLength(length),
        OrcCompression.Lz4 => Lz4Block.MaxCompressedLength(length),
        _ => length + length / 1000 + 64,
    };

    // The compressed length of the block in the target (at least its own length: no smaller, stored as it is).
    private unsafe int Compress(ReadOnlySpan<byte> block, Span<byte> target, bool fastest)
    {
        switch (Codec)
        {
            case OrcCompression.Snappy:
                return Snappy.Compress(block, target);
            case OrcCompression.Zstd:
                return ZstdBlock.Compress(block, target, ZstdLevel);
            case OrcCompression.Lz4:
                return Lz4Block.Compress(block, target);
            default:
                // zlib: raw DEFLATE (no zlib header). A deflater that would pass the target's end gives up: stored as it is.
                fixed (byte* p = target)
                {
                    using var output = new UnmanagedMemoryStream(p, 0, target.Length, FileAccess.Write);
                    try
                    {
                        using (var deflater = new DeflateStream(output, fastest ? CompressionLevel.Fastest : CompressionLevel.Optimal, leaveOpen: true))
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
