using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>How a row index entry gives a stream's position (ORC Java's seek, value by value).</summary>
internal enum OrcSeekMode : byte
{
    /// <summary>Bytes read as they lie: the byte (uncompressed), or the chunk and the offset in it decompressed.</summary>
    Bytes,

    /// <summary>Integer or byte runs: the run's start as <see cref="Bytes"/>, then the values of the run before the group's first.</summary>
    Runs,

    /// <summary>Booleans as byte runs: as <see cref="Runs"/> (in bytes), then the bits of the next byte before the group's first.</summary>
    Bits,
}

/// <summary>
/// Where a row group starts in a stream: <see cref="Chunk"/> is the byte of the stream (uncompressed) or of the chunk
/// holding the start (compressed), <see cref="Offset"/> the start's offset in the chunk decompressed (it may be the
/// chunk's length: the start is the next chunk's), <see cref="Skip"/> the values of the run there before the group's
/// first (bytes for booleans), <see cref="Bits"/> the bits of the next byte before it (booleans).
/// </summary>
internal readonly record struct OrcSeekPosition(long Chunk, int Offset, long Skip, int Bits);

/// <summary>
/// The positions of a stripe's row groups in the streams of the columns decoded, from their row indexes, laid out as
/// ORC's readers seek them: per column its PRESENT stream first (only when the stripe has one), then its own streams
/// (<see cref="Layout"/>). Taken only when every one is sound (<see cref="Read"/>): otherwise the stripe is decoded
/// front to back. Group 0 starts every stream at its start (an entry without positions, as older ORC Java writers
/// leave it, means that too). Native memory only.
/// </summary>
internal sealed class OrcSeekIndex : IDisposable
{
    private readonly ColumnPositions?[] _columns;
    private readonly bool _compressed;

    private OrcSeekIndex(int types, int groups, bool compressed, bool fullChunks)
    {
        _columns = new ColumnPositions?[types];
        Groups = groups;
        _compressed = compressed;
        FullChunks = fullChunks;
    }

    /// <summary>The row groups of the stripe.</summary>
    public int Groups { get; }

    /// <summary>Whether the file's writer fills every chunk of a stream but its last (see <see cref="FillsChunks"/>).</summary>
    public bool FullChunks { get; }

    /// <summary>
    /// Whether a writer (the footer's writer implementation; none: ORC Java) of <paramref name="softwareVersion"/> fills
    /// every chunk of a stream but its last to the block size (decompressed), which the ends of the bytes read for runs
    /// of groups count on (<see cref="End(int, OrcStreamKind, int, long, int)"/>): this library's (it cuts only whole
    /// blocks before a stream's end), ORC Java's and ORC C++'s that tell their version (none short in every file of
    /// theirs read: ORC Java 2.2.1's 28,627 chunks before their streams' ends, ORC C++ 2.2.2's 412). Not older ORC Java
    /// writers (a short one in five of 3,182), nor others: Trino's cuts a chunk short when a value does not fit, before
    /// writing 32 KiB or more at once, and from 256 bytes on as its buffer grows.
    /// </summary>
    internal static bool FillsChunks(uint? writer, string? softwareVersion) => (writer ?? 0) switch
    {
        OrcWriter.WriterId => true,
        0 or 1 => softwareVersion is not null,
        _ => false,
    };

    /// <summary>
    /// The streams a column's row index entry positions, in order, with how each is given: as ORC Java's tree readers
    /// seek them (a dictionary's lengths and bytes are read whole, a struct has none of its own).
    /// </summary>
    public static (OrcStreamKind Kind, OrcSeekMode Mode)[] Layout(OrcTypeKind kind, OrcEncodingKind encoding, bool present)
    {
        bool dictionary = encoding is OrcEncodingKind.Dictionary or OrcEncodingKind.DictionaryV2;
        (OrcStreamKind, OrcSeekMode)[] own = kind switch
        {
            OrcTypeKind.Boolean => [(OrcStreamKind.Data, OrcSeekMode.Bits)],
            OrcTypeKind.Byte or OrcTypeKind.Short or OrcTypeKind.Int or OrcTypeKind.Long or OrcTypeKind.Date => [(OrcStreamKind.Data, OrcSeekMode.Runs)],
            OrcTypeKind.Float or OrcTypeKind.Double => [(OrcStreamKind.Data, OrcSeekMode.Bytes)],
            OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char when dictionary => [(OrcStreamKind.Data, OrcSeekMode.Runs)],
            OrcTypeKind.String or OrcTypeKind.Varchar or OrcTypeKind.Char or OrcTypeKind.Binary =>
                [(OrcStreamKind.Data, OrcSeekMode.Bytes), (OrcStreamKind.Length, OrcSeekMode.Runs)],
            OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant => [(OrcStreamKind.Data, OrcSeekMode.Runs), (OrcStreamKind.Secondary, OrcSeekMode.Runs)],
            OrcTypeKind.Decimal => [(OrcStreamKind.Data, OrcSeekMode.Bytes), (OrcStreamKind.Secondary, OrcSeekMode.Runs)],
            OrcTypeKind.List or OrcTypeKind.Map => [(OrcStreamKind.Length, OrcSeekMode.Runs)],
            OrcTypeKind.Union => [(OrcStreamKind.Data, OrcSeekMode.Runs)],
            _ => [], // struct
        };
        return present ? [(OrcStreamKind.Present, OrcSeekMode.Bits), .. own] : own;
    }

    /// <summary>
    /// The chunks of a compressed stream read past the next row group's start by ORC's readers (Java's planning, taken
    /// for writers that may leave chunks short): a run of values starting there (512 values of 8 bytes and its header)
    /// spread over chunks of <paramref name="blockSize"/>, each counted with its header stored.
    /// </summary>
    public static int SlackChunks(int blockSize) => 2 + (512 * 8 - 1) / blockSize;

    /// <summary>The stored bytes of <see cref="SlackChunks"/> chunks of <paramref name="blockSize"/>, each with its header.</summary>
    public static long SlackBytes(int blockSize) => SlackChunks(blockSize) * (3L + blockSize);

    /// <summary>
    /// The chunks after the next row group's that a run of values starting in it may reach, of a writer that fills
    /// them (<see cref="RunBytes"/> over blocks of <paramref name="blockSize"/>).
    /// </summary>
    public static int RunChunks(int blockSize) => (RunBytes + blockSize - 1) / blockSize;

    /// <summary>
    /// The most bytes a run of values takes decompressed, of any run-length encoding: an integer run (version 2) of
    /// patched base, its header, base, 512 values of 8 bytes and 31 patches of 8.
    /// </summary>
    public const int RunBytes = 4 + 8 + 512 * 8 + 31 * 8;

    /// <summary>
    /// The byte of stream <paramref name="kind"/> of <paramref name="column"/> (of <paramref name="length"/> bytes) the
    /// bytes read for a run of row groups end at, the run's last group followed by group <paramref name="next"/>: see
    /// <see cref="End(OrcSeekMode, bool, bool, int, long, OrcSeekPosition, ReadOnlySpan{long}, int)"/>.
    /// </summary>
    public long End(int column, OrcStreamKind kind, int next, long length, int blockSize)
    {
        ColumnPositions positions = _columns[column]!;
        int count = positions.Count;
        foreach (var (k, mode, first) in positions.Streams)
        {
            if (k != kind) continue;
            ReadOnlySpan<long> later = next + 1 < Groups ? positions.Values.AsSpan((next + 1) * count + first, (Groups - next - 1) * count - first) : default;
            return End(mode, _compressed, FullChunks, blockSize, length, Position(column, kind, next), later, count);
        }
        throw new InvalidOperationException($"Stream {kind} of column {column} is not positioned.");
    }

    /// <summary>
    /// The byte of a stream (of <paramref name="length"/> bytes, positioned as <paramref name="mode"/>) the bytes read
    /// for a run of row groups end at, the next group starting at <paramref name="next"/> and those after it in chunks
    /// <paramref name="later"/> (each group's position, <paramref name="stride"/> values from the chunk on). The run's
    /// values end where the next group's start (<see cref="OrcSeekMode.Bytes"/>), or in the run of values holding the
    /// next group's first, at most <see cref="RunBytes"/> from there. Not compressed, that is the bytes; compressed,
    /// the chunks holding them (from the next group's, as writers fill every chunk but the stream's last, each a block
    /// decompressed), whole: to the start of the chunk after the last of them, which the start of the k-th distinct
    /// chunk the later groups start in is at least (or past: their chunks come one after another), else that many
    /// chunks of at most a block and their headers stored each. A writer that may leave chunks short
    /// (<paramref name="fullChunks"/> false): ORC Java's planning, <see cref="SlackChunks"/> chunks of a block and
    /// their headers stored from the next group's chunk. Never past the stream's end.
    /// </summary>
    public static long End(OrcSeekMode mode, bool compressed, bool fullChunks, int blockSize, long length, OrcSeekPosition next, ReadOnlySpan<long> later, int stride)
    {
        if (!compressed) return Math.Min(length, mode == OrcSeekMode.Bytes ? next.Chunk : next.Chunk + RunBytes);
        if (!fullChunks) return Math.Min(length, next.Chunk + SlackBytes(blockSize));
        long chunks = mode == OrcSeekMode.Bytes ? (next.Offset == 0 ? 0 : 1) : (next.Offset + (long)RunBytes + blockSize - 1) / blockSize;
        if (chunks == 0) return Math.Min(length, next.Chunk);
        long seen = next.Chunk;
        int distinct = 0;
        for (int at = 0; at < later.Length; at += stride)
        {
            if (later[at] <= seen) continue;
            seen = later[at];
            if (++distinct == chunks) return Math.Min(length, seen);
        }
        return Math.Min(length, next.Chunk + chunks * (3L + blockSize));
    }

    /// <summary>The values a stream's position takes: a compressed stream's chunk and offset, else its byte; then the mode's.</summary>
    public static int Width(OrcSeekMode mode, bool compressed) => (compressed ? 2 : 1) + mode switch
    {
        OrcSeekMode.Bytes => 0,
        OrcSeekMode.Runs => 1,
        _ => 2,
    };

    /// <summary>
    /// The positions of <paramref name="columns"/> in the stripe <paramref name="index"/> read the row indexes of (each
    /// of <paramref name="groups"/> groups); null when one is doubtful, <paramref name="doubt"/> then telling why: a
    /// column with streams to position but no row index, of another number of entries, an entry of another number of positions than its
    /// layout, a stream's start going back or past its end, an offset past the block size, more than 8 bits.
    /// </summary>
    public static OrcSeekIndex? Read(OrcStripe index, ReadOnlySpan<int> columns, int groups, OrcType[] types, bool fullChunks, out string? doubt)
    {
        bool compressed = index.Codec != OrcCompression.None;
        var seek = new OrcSeekIndex(types.Length, groups, compressed, fullChunks);
        using var scratch = new NativeByteBuffer(0, pooled: true);
        try
        {
            foreach (int column in columns)
            {
                if (seek._columns[column] is not null) continue;
                var layout = Layout(types[column].Kind, index.Encoding(column), index.Has(column, OrcStreamKind.Present));
                var streams = new (OrcStreamKind Kind, OrcSeekMode Mode, int First)[layout.Length];
                int count = 0;
                for (int s = 0; s < layout.Length; s++)
                {
                    streams[s] = (layout[s].Kind, layout[s].Mode, count);
                    count += Width(layout[s].Mode, compressed);
                }
                var positions = new ColumnPositions(streams, count, groups);
                seek._columns[column] = positions;
                if (count == 0) continue; // a struct without nulls: nothing to position
                if (!index.Has(column, OrcStreamKind.RowIndex))
                {
                    doubt = $"column {column} has no row index";
                    seek.Dispose();
                    return null;
                }
                doubt = Parse(index.Stream(column, OrcStreamKind.RowIndex, scratch), groups, count, positions.Values.AsSpan(0, groups * count))
                    ?? positions.Check(index, column, compressed);
                if (doubt is not null)
                {
                    doubt = $"column {column}'s row index: {doubt}";
                    seek.Dispose();
                    return null;
                }
            }
        }
        catch (Exception e) when (e is OrcFormatException or InvalidDataException)
        {
            doubt = $"a row index does not read ({e.Message})";
            seek.Dispose();
            return null;
        }
        doubt = null;
        return seek;
    }

    /// <summary>Where group <paramref name="group"/> starts in stream <paramref name="kind"/> of <paramref name="column"/> (a stream not positioned: its start).</summary>
    public OrcSeekPosition Position(int column, OrcStreamKind kind, int group)
    {
        if (group == 0 || _columns[column] is not { } positions) return default;
        foreach (var (k, mode, first) in positions.Streams)
        {
            if (k != kind) continue;
            ReadOnlySpan<long> values = positions.Values.AsSpan(group * positions.Count + first, Width(mode, _compressed));
            int at = _compressed ? 2 : 1;
            return new OrcSeekPosition(values[0], _compressed ? (int)values[1] : 0,
                mode == OrcSeekMode.Bytes ? 0 : values[at], mode == OrcSeekMode.Bits ? (int)values[at + 1] : 0);
        }
        return default;
    }

    /// <summary>Whether stream <paramref name="kind"/> of <paramref name="column"/> is positioned (else it is read whole).</summary>
    public bool Positions(int column, OrcStreamKind kind) => _columns[column] is { } positions && Array.Exists(positions.Streams, s => s.Kind == kind);

    /// <summary>
    /// Parses a row index's positions into <paramref name="into"/> (<paramref name="count"/> per entry); the doubt, or
    /// null. An entry 0 without positions stands for zeros (ORC Java's reader reads it so).
    /// </summary>
    private static string? Parse(ReadOnlySpan<byte> rowIndex, int groups, int count, Span<long> into)
    {
        var reader = new ProtobufReader(rowIndex);
        int entry = 0;
        while (reader.TryNext(out int field, out var type))
        {
            if (field != 1 || type != ProtobufWireType.LengthDelimited)
            {
                reader.Skip(type);
                continue;
            }
            if (entry == groups) return $"more than its {groups} groups' entries";
            Span<long> target = into.Slice(entry * count, count);
            int n = 0;
            var inner = new ProtobufReader(reader.ReadBytes());
            while (inner.TryNext(out int f, out var t))
            {
                if (f != 1)
                {
                    inner.Skip(t);
                    continue;
                }
                if (t == ProtobufWireType.Varint)
                {
                    if (n == count) return $"entry {entry} holds more than {count} positions";
                    target[n++] = (long)inner.ReadVarint();
                    continue;
                }
                if (t != ProtobufWireType.LengthDelimited) return $"entry {entry}'s positions are of wire type {t}";
                ReadOnlySpan<byte> packed = inner.ReadBytes();
                for (int at = 0; at < packed.Length;)
                {
                    (ulong value, int end) = Varint.Read(packed, at);
                    if (end < 0) return $"entry {entry}'s positions are damaged";
                    at = end;
                    if (n == count) return $"entry {entry} holds more than {count} positions";
                    target[n++] = (long)value;
                }
            }
            if (n == 0 && entry == 0) target.Clear();
            else if (n != count) return $"entry {entry} holds {n} positions, not the {count} of its layout";
            entry++;
        }
        return entry == groups ? null : $"{entry} entries for {groups} groups";
    }

    public void Dispose()
    {
        foreach (ColumnPositions? positions in _columns) positions?.Values.Dispose();
    }

    /// <summary>A column's positions: <see cref="Count"/> per group, of <see cref="Streams"/> (each from its first value).</summary>
    private sealed class ColumnPositions((OrcStreamKind Kind, OrcSeekMode Mode, int First)[] streams, int count, int groups)
    {
        public (OrcStreamKind Kind, OrcSeekMode Mode, int First)[] Streams { get; } = streams;

        public int Count { get; } = count;

        public int Groups { get; } = groups;

        public NativeArray<long> Values { get; } = new(Math.Max(1, groups * count));

        /// <summary>
        /// Whether each stream's starts lie within it and go forward (each position, value by value, not before the
        /// group's before it); the doubt, or null.
        /// </summary>
        public string? Check(OrcStripe stripe, int column, bool compressed)
        {
            foreach (var (kind, mode, first) in Streams)
            {
                long length = stripe.Length(column, kind);
                int width = Width(mode, compressed);
                for (int g = 0; g < Groups; g++)
                {
                    ReadOnlySpan<long> p = Values.AsSpan(g * Count + first, width);
                    long chunk = p[0];
                    if (chunk < 0 || chunk > length) return $"group {g}'s {kind} position {chunk} lies outside 0..{length}";
                    if (compressed && (ulong)p[1] > (ulong)stripe.BlockSize) return $"group {g}'s {kind} offset {p[1]} passes the {stripe.BlockSize}-byte block size";
                    int at = compressed ? 2 : 1;
                    if (mode != OrcSeekMode.Bytes && (ulong)p[at] > int.MaxValue) return $"group {g}'s {kind} skips {p[at]} values";
                    if (mode == OrcSeekMode.Bits && (ulong)p[at + 1] > 8) return $"group {g}'s {kind} skips {p[at + 1]} bits of a byte";
                    if (g > 0 && p.SequenceCompareTo(Values.AsSpan((g - 1) * Count + first, width)) < 0)
                        return $"group {g}'s {kind} position ({string.Join(", ", p.ToArray())}) lies before group {g - 1}'s";
                }
            }
            return null;
        }
    }
}
