using System.Runtime.ExceptionServices;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Rows;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// A stripe being decoded: its footer, and the bytes of its data streams (read from the file into native memory),
/// found by column and kind. Streams lie one after another from the stripe's start, its index streams first, in the
/// order its footer lists them.
/// </summary>
internal sealed class OrcStripe : IDisposable
{
    private readonly Dictionary<(int Column, OrcStreamKind Kind), (long Start, int Length)> _streams = [];
    private readonly NativeByteBuffer? _bytes; // read as one range
    private readonly long _bytesStart;
    private readonly CoalescedReads? _reads; // read as pieces
    private readonly Dictionary<(int Column, OrcStreamKind Kind), List<(long From, long To, int Range)>>? _pieces;

    /// <summary>
    /// Stripe <paramref name="index"/> of a file, at <paramref name="info"/>, with its <paramref name="footer"/>, and
    /// <paramref name="bytes"/> of the file from <paramref name="bytesStart"/>: those of the streams to read at least;
    /// of its rows only the row groups <paramref name="groups"/> holds are delivered (null: every row).
    /// </summary>
    public OrcStripe(int index, OrcStripeInfo info, OrcStripeFooter footer, NativeByteBuffer bytes, long bytesStart, OrcType[] types, OrcCompression codec, int blockSize,
        RowRanges? groups = null) : this(index, info, footer, types, codec, blockSize, groups)
    {
        _bytes = bytes;
        _bytesStart = bytesStart;
    }

    /// <summary>
    /// Stripe <paramref name="index"/> read as pieces of its streams: <paramref name="pieces"/> (bytes from and to,
    /// within a stream) found in <paramref name="reads"/> by their order (which it owns from then on); decoded from
    /// the row groups' positions in <paramref name="seek"/> (owned too) as <paramref name="runs"/>, when given.
    /// </summary>
    public OrcStripe(int index, OrcStripeInfo info, OrcStripeFooter footer, CoalescedReads reads, ReadOnlySpan<(int Column, OrcStreamKind Kind, long From, long To)> pieces,
        OrcType[] types, OrcCompression codec, int blockSize, RowRanges? groups = null, OrcSeekIndex? seek = null, OrcRun[]? runs = null)
        : this(index, info, footer, types, codec, blockSize, groups)
    {
        _reads = reads;
        _pieces = [];
        for (int i = 0; i < pieces.Length; i++)
        {
            var (column, kind, from, to) = pieces[i];
            if (!_pieces.TryGetValue((column, kind), out var list)) _pieces[(column, kind)] = list = [];
            list.Add((from, to, i));
        }
        Seek = seek;
        Runs = runs;
    }

    private OrcStripe(int index, OrcStripeInfo info, OrcStripeFooter footer, OrcType[] types, OrcCompression codec, int blockSize, RowRanges? groups)
    {
        Index = index;
        Groups = groups;
        Rows = (long)info.Rows;
        Footer = footer;
        Codec = codec;
        BlockSize = blockSize;
        if (footer.Encodings.Length < types.Length)
            throw new OrcFormatException($"ORC stripe {index}'s footer encodes {footer.Encodings.Length} columns of the file's {types.Length}.");
        for (int c = 0; c < types.Length; c++)
        {
            // Dictionaries for strings only; an encoding this reader does not know is refused, never decoded as another.
            OrcEncodingKind kind = footer.Encodings[c].Kind;
            bool strings = types[c].Kind is OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char;
            if (!Enum.IsDefined(kind) || kind is OrcEncodingKind.Dictionary or OrcEncodingKind.DictionaryV2 && !strings)
                throw new OrcFormatException($"ORC stripe {index} encodes column {c} ({types[c].Kind}) as {(Enum.IsDefined(kind) ? kind.ToString() : $"encoding {(int)kind}")}, which this reader does not read.");
        }
        foreach (var (stream, start) in Streams(index, info, footer, types.Length))
        {
            // The first stream of a kind for a column counts (writers write one).
            _streams.TryAdd((stream.Column, stream.Kind), (start, (int)stream.Length));
        }
    }

    /// <summary>
    /// The streams of a stripe's footer, each with the byte of the file it starts at (one after another from the
    /// stripe's start), checked: of a column of the file, within the stripe's index and data, under 2 GB.
    /// </summary>
    public static IEnumerable<(OrcStreamInfo Stream, long Start)> Streams(int index, OrcStripeInfo info, OrcStripeFooter footer, int columns)
    {
        long at = (long)info.Offset, end = (long)(info.Offset + info.IndexLength + info.DataLength);
        foreach (OrcStreamInfo stream in footer.Streams)
        {
            CheckColumn(index, stream, columns);
            if (stream.Length > (ulong)(end - at))
                throw new OrcFormatException($"ORC stripe {index}'s {stream.Kind} stream of column {stream.Column} ({stream.Length} bytes) runs past the stripe's data.");
            if (stream.Length > int.MaxValue)
                throw new OrcFormatException($"ORC stripe {index}'s {stream.Kind} stream of column {stream.Column} is larger than 2 GB.");
            yield return (stream, at);
            at += (long)stream.Length;
        }
    }

    public int Index { get; }

    public long Rows { get; }

    public OrcStripeFooter Footer { get; }

    public OrcCompression Codec { get; }

    public int BlockSize { get; }

    /// <summary>
    /// The rows of the stripe (numbered from its first) in the row groups the filter's row index does not rule out;
    /// null: every row. Empty: none, and no data stream was read.
    /// </summary>
    public RowRanges? Groups { get; }

    /// <summary>The encoding of <paramref name="column"/> in this stripe.</summary>
    public OrcEncodingKind Encoding(int column) => Footer.Encodings[column].Kind;

    /// <summary>The dictionary size of <paramref name="column"/> in this stripe.</summary>
    public uint DictionarySize(int column) => Footer.Encodings[column].DictionarySize;

    /// <summary>Whether the stripe has a stream of <paramref name="kind"/> for <paramref name="column"/>.</summary>
    public bool Has(int column, OrcStreamKind kind) => _streams.ContainsKey((column, kind));

    /// <summary>
    /// The bytes of a stream, decompressed into <paramref name="scratch"/> where the file is compressed; empty when the
    /// stripe has no such stream (a column without nulls has no PRESENT stream; an empty one may have no DATA).
    /// </summary>
    public ReadOnlySpan<byte> Stream(int column, OrcStreamKind kind, NativeByteBuffer scratch)
    {
        ReadOnlySpan<byte> raw = Raw(column, kind);
        return raw.IsEmpty ? default : OrcCodec.Decompress(Codec, BlockSize, raw, scratch, What(column, kind));
    }

    /// <summary>The bytes of a stream as stored (compressed where the file is); empty when the stripe has no such stream.</summary>
    public ReadOnlySpan<byte> Raw(int column, OrcStreamKind kind)
    {
        ReadOnlySpan<byte> raw = Raw(column, kind, 0, out bool toEnd);
        return toEnd ? raw : throw new InvalidOperationException($"ORC {What(column, kind)} was read in pieces, not whole.");
    }

    /// <summary>
    /// The bytes of a stream as stored from its byte <paramref name="from"/> to the end of the bytes read with it
    /// (<paramref name="toEnd"/>: the stream's end); empty from the stream's end, or when the stripe has no such stream.
    /// </summary>
    public ReadOnlySpan<byte> Raw(int column, OrcStreamKind kind, long from, out bool toEnd)
    {
        toEnd = true;
        // A stream without bytes holds nothing (it need not lie in the range read).
        if (!_streams.TryGetValue((column, kind), out var where) || where.Length == 0 || from == where.Length) return default;
        if (from < 0 || from > where.Length) throw new InvalidOperationException($"ORC {What(column, kind)} has no byte {from}.");
        if (_pieces is null)
        {
            long start = where.Start + from - _bytesStart;
            if (start < 0 || where.Start - _bytesStart + where.Length > _bytes!.Capacity)
                throw new InvalidOperationException($"ORC stripe {Index}'s {kind} stream of column {column} was not read.");
            return _bytes.Span.Slice((int)start, (int)(where.Length - from));
        }
        if (_pieces.TryGetValue((column, kind), out var pieces))
        {
            foreach (var (pieceFrom, to, range) in pieces)
            {
                if (from < pieceFrom || from > to) continue; // (a piece's end: no byte read from there)
                toEnd = to == where.Length;
                return _reads!.Span(range)[(int)(from - pieceFrom)..];
            }
        }
        throw new InvalidOperationException($"ORC {What(column, kind)}'s byte {from} was not read.");
    }

    /// <summary>The length of a stream (0 when the stripe has none).</summary>
    public long Length(int column, OrcStreamKind kind) => _streams.TryGetValue((column, kind), out var where) ? where.Length : 0;

    /// <summary>
    /// The positions of the row groups the stripe decodes from: as <see cref="Runs"/>, or, without runs, in slices of
    /// its groups side by side (null: decoded front to back, whole).
    /// </summary>
    public OrcSeekIndex? Seek { get; private set; }

    /// <summary>Whether the stripe, read to decode in slices, is decoded whole: its groups' positions doubtful or not read (for tests).</summary>
    public bool NotSliced { get; set; }

    /// <summary>Gives a stripe read whole (its streams' pieces) the positions it decodes slices from (owned from then on).</summary>
    public void Position(OrcSeekIndex seek)
    {
        if (Seek is not null || Runs is not null) throw new InvalidOperationException($"ORC stripe {Index} has its positions already.");
        Seek = seek;
    }

    private readonly object _lock = new();
    private Dictionary<int, SharedDictionary>? _dictionaries; // under _lock

    /// <summary>
    /// The dictionary of string <paramref name="column"/>, laid out once for every decode of the stripe (its runs, and
    /// its slices side by side) by the first to ask (<paramref name="load"/> with <paramref name="state"/>): the others
    /// wait for that load, which a running thread does; its failure reaches each of them. Valid until the stripe is
    /// disposed, after its decodes.
    /// </summary>
    public OrcDictionary Dictionary<TState>(int column, TState state, Func<TState, OrcDictionary> load)
    {
        SharedDictionary shared;
        lock (_lock)
        {
            _dictionaries ??= [];
            if (!_dictionaries.TryGetValue(column, out shared!)) _dictionaries[column] = shared = new SharedDictionary();
        }
        lock (shared.Gate)
        {
            if (shared.Entries is null && shared.Failure is null)
            {
                try
                {
                    shared.Entries = load(state);
                }
                catch (Exception e)
                {
                    shared.Failure = ExceptionDispatchInfo.Capture(e);
                }
            }
            shared.Failure?.Throw();
            return shared.Entries!;
        }
    }

    /// <summary>A dictionary of the stripe, loaded or failed under <see cref="Gate"/>.</summary>
    private sealed class SharedDictionary
    {
        public readonly object Gate = new();
        public OrcDictionary? Entries;
        public ExceptionDispatchInfo? Failure;
    }

    /// <summary>The runs of row groups decoded, each from its first group's positions (null: the stripe front to back).</summary>
    public OrcRun[]? Runs { get; }

    private int _chunksReused;

    /// <summary>The runs of groups whose start in a stream lay in a chunk decompressed for the run before (for tests).</summary>
    public int ChunksReused => Volatile.Read(ref _chunksReused);

    /// <summary>Counts a run started in a chunk decompressed before (<see cref="ChunksReused"/>).</summary>
    public void ChunkReused() => Interlocked.Increment(ref _chunksReused);

    /// <summary>A stream named in messages.</summary>
    public string What(int column, OrcStreamKind kind) => $"stripe {Index}'s {kind} stream of column {column}";

    /// <summary>The range of the file holding the data streams of the columns in <paramref name="needed"/>, or null when there is none.</summary>
    public static (long Start, long End)? Range(int index, OrcStripeInfo info, OrcStripeFooter footer, int columns, Func<int, bool> needed) =>
        Range(index, info, footer, columns, s => IsData(s.Kind) && needed(s.Column));

    /// <summary>Whether a stream of <paramref name="kind"/> holds a column's data (its values, lengths, nulls, dictionary), not an index.</summary>
    public static bool IsData(OrcStreamKind kind) =>
        kind is OrcStreamKind.Present or OrcStreamKind.Data or OrcStreamKind.Length or OrcStreamKind.DictionaryData or OrcStreamKind.Secondary;

    /// <summary>
    /// The index streams to read whole for a stripe's row groups: the row indexes (<c>ROW_INDEX</c>) of the columns in
    /// <paramref name="columns"/> and the UTF-8 Bloom filters (<c>BLOOM_FILTER_UTF8</c>) of those in
    /// <paramref name="blooms"/>; empty when there is none, null when one lies outside the stripe's index.
    /// </summary>
    public static (int Column, OrcStreamKind Kind, long From, long To)[]? IndexPieces(int index, OrcStripeInfo info, OrcStripeFooter footer, int types,
        Func<int, bool> columns, Func<int, bool> blooms)
    {
        List<(int, OrcStreamKind, long, long)> pieces = [];
        long indexEnd = (long)(info.Offset + info.IndexLength);
        foreach (var (stream, start) in Streams(index, info, footer, types))
        {
            if (stream.Length == 0 || !(stream.Kind == OrcStreamKind.RowIndex && columns(stream.Column) || stream.Kind == OrcStreamKind.BloomFilterUtf8 && blooms(stream.Column))) continue;
            if (start + (long)stream.Length > indexEnd) return null;
            // The first stream of a kind for a column counts (writers write one).
            if (!pieces.Exists(p => p.Item1 == stream.Column && p.Item2 == stream.Kind)) pieces.Add((stream.Column, stream.Kind, 0, (long)stream.Length));
        }
        return [.. pieces];
    }

    /// <summary>The range of the file holding the streams <paramref name="wanted"/> takes (with bytes), or null when there is none.</summary>
    private static (long Start, long End)? Range(int index, OrcStripeInfo info, OrcStripeFooter footer, int columns, Func<OrcStreamInfo, bool> wanted)
    {
        long at = (long)info.Offset, start = long.MaxValue, end = long.MinValue;
        foreach (OrcStreamInfo stream in footer.Streams)
        {
            CheckColumn(index, stream, columns);
            if (stream.Length > 0 && wanted(stream))
            {
                start = Math.Min(start, at);
                end = Math.Max(end, at + (long)stream.Length);
            }
            at += (long)stream.Length;
        }
        return start <= end ? (start, end) : null;
    }

    private static void CheckColumn(int index, OrcStreamInfo stream, int columns)
    {
        if ((uint)stream.Column >= (uint)columns)
            throw new OrcFormatException($"ORC stripe {index}'s footer lists a {stream.Kind} stream of column {stream.Column}, which the file's {columns} columns do not have.");
    }

    public void Dispose()
    {
        lock (_lock)
        {
            if (_dictionaries is not null)
            {
                foreach (SharedDictionary shared in _dictionaries.Values) shared.Entries?.Dispose();
                _dictionaries = null;
            }
        }
        _bytes?.Release();
        _reads?.Dispose();
        Seek?.Dispose();
    }
}

/// <summary>
/// A run of row groups decoded together from <see cref="Group"/>'s positions: the stripe's rows <see cref="Start"/>
/// to <see cref="End"/> (the groups', the last one's cut at the last row wanted); <see cref="Next"/> is the group
/// after its last (-1: none, the run goes to the stripe's end), where the bytes it needs end.
/// </summary>
internal readonly record struct OrcRun(int Group, long Start, long End, int Next)
{
    public int Rows => (int)(End - Start);
}
