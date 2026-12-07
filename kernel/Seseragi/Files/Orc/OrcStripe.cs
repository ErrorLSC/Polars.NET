using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Rows;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// A stripe being decoded: its footer, and the bytes of its data streams (read from the file into native memory),
/// found by column and kind. Streams lie one after another from the stripe's start, its index streams first, in the
/// order its footer lists them.
/// </summary>
internal sealed class OrcStripe : IDisposable
{
    private readonly Dictionary<(int Column, OrcStreamKind Kind), (long Start, int Length)> _streams = [];
    private readonly NativeByteBuffer _bytes;
    private readonly long _bytesStart;

    /// <summary>
    /// Stripe <paramref name="index"/> of a file, at <paramref name="info"/>, with its <paramref name="footer"/>, and
    /// <paramref name="bytes"/> of the file from <paramref name="bytesStart"/>: those of the streams to read at least;
    /// of its rows only the row groups <paramref name="groups"/> holds are delivered (null: every row).
    /// </summary>
    public OrcStripe(int index, OrcStripeInfo info, OrcStripeFooter footer, NativeByteBuffer bytes, long bytesStart, OrcType[] types, OrcCompression codec, int blockSize,
        RowRanges? groups = null)
    {
        Index = index;
        Groups = groups;
        Rows = (long)info.Rows;
        Footer = footer;
        Codec = codec;
        BlockSize = blockSize;
        _bytes = bytes;
        _bytesStart = bytesStart;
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
        int columns = types.Length;
        long at = (long)info.Offset, end = (long)(info.Offset + info.IndexLength + info.DataLength);
        foreach (OrcStreamInfo stream in footer.Streams)
        {
            CheckColumn(index, stream, columns);
            if (stream.Length > (ulong)(end - at))
                throw new OrcFormatException($"ORC stripe {index}'s {stream.Kind} stream of column {stream.Column} ({stream.Length} bytes) runs past the stripe's data.");
            if (stream.Length > int.MaxValue)
                throw new OrcFormatException($"ORC stripe {index}'s {stream.Kind} stream of column {stream.Column} is larger than 2 GB.");
            // The first stream of a kind for a column counts (writers write one).
            _streams.TryAdd((stream.Column, stream.Kind), (at, (int)stream.Length));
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
        // A stream without bytes holds nothing (it need not lie in the range read).
        if (!_streams.TryGetValue((column, kind), out var where) || where.Length == 0) return default;
        long start = where.Start - _bytesStart;
        if (start < 0 || start + where.Length > _bytes.Capacity)
            throw new InvalidOperationException($"ORC stripe {Index}'s {kind} stream of column {column} was not read.");
        return _bytes.Span.Slice((int)start, where.Length);
    }

    /// <summary>A stream named in messages.</summary>
    public string What(int column, OrcStreamKind kind) => $"stripe {Index}'s {kind} stream of column {column}";

    /// <summary>The range of the file holding the data streams of the columns in <paramref name="needed"/>, or null when there is none.</summary>
    public static (long Start, long End)? Range(int index, OrcStripeInfo info, OrcStripeFooter footer, int columns, Func<int, bool> needed) =>
        Range(index, info, footer, columns, s => s.Kind is OrcStreamKind.Present or OrcStreamKind.Data or OrcStreamKind.Length or OrcStreamKind.DictionaryData
            or OrcStreamKind.Secondary && needed(s.Column));

    /// <summary>
    /// The range of the file holding the row indexes (<c>ROW_INDEX</c>) of the columns in <paramref name="columns"/> and
    /// the UTF-8 Bloom filters (<c>BLOOM_FILTER_UTF8</c>) of those in <paramref name="blooms"/>, or null when there is none.
    /// </summary>
    public static (long Start, long End)? IndexRange(int index, OrcStripeInfo info, OrcStripeFooter footer, int types, Func<int, bool> columns, Func<int, bool> blooms) =>
        Range(index, info, footer, types, s => s.Kind == OrcStreamKind.RowIndex && columns(s.Column) || s.Kind == OrcStreamKind.BloomFilterUtf8 && blooms(s.Column));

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

    public void Dispose() => _bytes.Release();
}
