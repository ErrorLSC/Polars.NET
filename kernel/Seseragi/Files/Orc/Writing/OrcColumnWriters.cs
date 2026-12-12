using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Hashing;
using Kaminari.Sazanami.Text;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>A stream of a stripe as a column writer hands it over: its kind, column and bytes.</summary>
internal readonly record struct OrcStreamOut(OrcStreamKind Kind, int Column, OrcOutStream Stream);

/// <summary>
/// Writes one ORC column (a type of the tree) over the stripes of a file: the slots of an Arrow array it is given (the
/// slots whose parents have a value: a child of a null struct or list is not written), each slot a bit of the PRESENT
/// stream (kept only in stripes where a slot is null) and each value encoded into the column's streams, its statistics
/// gathered per row group, merged into the stripe's (as ORC Java merges them) and those into the file's. With a row
/// index, each group's start (the streams' positions) and statistics go into the column's ROW_INDEX stream, and with a
/// Bloom filter each group's filter of its values (as ORC Java hashes them) into its BLOOM_FILTER_UTF8 stream. Children
/// are written by their parent, and begin and end their groups with it.
/// </summary>
internal abstract class OrcColumnWriter : IDisposable
{
    private readonly OrcOutStream _presentStream;
    private readonly BooleanRleWriter _present;
    private readonly NativeArray<int> _values = new(0);
    private readonly List<OrcOutStream> _streams = [];
    private readonly List<IntegerRleV2Writer> _integers = [];
    private OrcRowIndex? _rowIndex;
    private OrcOutStream? _rowIndexStream, _bloomStream;
    private NativeArray<long>? _presentMarks;

    // The stripe's PRESENT bits not written yet: all of them true, while no slot of the stripe was null (a stripe
    // without nulls has no PRESENT stream, so they are only written when a null comes). With a row index, the bits
    // before each group (_presentMarks) are kept to give the groups' PRESENT positions when they are written.
    private long _ones;
    private bool _presentWritten;

    /// <summary>The bytes of PRESENT runs the ORC byte encoding writes out per bits all true: 2 per 130 bytes (1040 bits).</summary>
    private const int OnesPerRun = 1040;

    protected OrcColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor)
    {
        Node = node;
        Column = column;
        Compressor = compressor;
        _presentStream = Stream(OrcStreamKind.Present);
        _present = new BooleanRleWriter(_presentStream);
        Group = new OrcStatisticsBuilder(node.Statistics);
        Stripe = new OrcStatisticsBuilder(node.Statistics);
        File = new OrcStatisticsBuilder(node.Statistics);
    }

    public OrcWriteNode Node { get; }

    /// <summary>The column id (the type's place in the tree, preorder).</summary>
    public int Column { get; }

    protected OrcCompressor Compressor { get; }

    /// <summary>The column's statistics over the row group being written (the stripe, without a row index).</summary>
    public OrcStatisticsBuilder Group { get; }

    /// <summary>The column's statistics over the stripe being written (its groups' merged, as each ends).</summary>
    public OrcStatisticsBuilder Stripe { get; }

    /// <summary>The column's statistics over the stripes written.</summary>
    public OrcStatisticsBuilder File { get; }

    /// <summary>The column's encoding in the stripe just finished.</summary>
    public OrcEncodingKind Encoding { get; protected set; } = OrcEncodingKind.DirectV2;

    /// <summary>The dictionary's entries in the stripe just finished (dictionary encodings).</summary>
    public int DictionarySize { get; protected set; }

    /// <summary>The children's writers, in column order.</summary>
    public virtual IReadOnlyList<OrcColumnWriter> Children => [];

    /// <summary>Whether the column writes a row index.</summary>
    protected bool Indexed => _rowIndex is not null;

    /// <summary>
    /// The Bloom filter of the row group being written (null: the column has none). Values go in as ORC Java hashes
    /// them: integers and dates as longs, floats as doubles, strings and binaries by their bytes, timestamps by their
    /// statistics' milliseconds, decimals by their text, lists and maps by their lengths; booleans and structs add none.
    /// </summary>
    protected HiveBloomFilter? Bloom { get; private set; }

    /// <summary>Whether the column writes Bloom filters (its encoding then says they are UTF-8 ones).</summary>
    public bool HasBloomFilter => Bloom is not null;

    /// <summary>The position values of the column's own streams in the stripe's row index entries.</summary>
    protected int OwnPositions { get; set; }

    /// <summary>
    /// Makes the column (and its children) write a row index of groups of <paramref name="stride"/> rows, and Bloom
    /// filters (sized for <paramref name="stride"/> entries at <paramref name="fpp"/>) where <paramref name="bloomColumns"/>
    /// says so (by column id).
    /// </summary>
    public void IndexRows(int stride, ReadOnlySpan<bool> bloomColumns, double fpp)
    {
        _rowIndex = new OrcRowIndex();
        _rowIndexStream = new OrcOutStream(Compressor, OrcStreamKind.RowIndex);
        _presentMarks = new NativeArray<long>(0);
        if (bloomColumns[Column])
        {
            Bloom = new HiveBloomFilter(stride, fpp);
            _bloomStream = new OrcOutStream(Compressor, OrcStreamKind.BloomFilterUtf8);
        }
        foreach (OrcColumnWriter child in Children) child.IndexRows(stride, bloomColumns, fpp);
    }

    /// <summary>
    /// Begins a row group (and the children's): with a row index, the streams' positions taken (the PRESENT stream's
    /// later, where its bits are not written yet).
    /// </summary>
    public void BeginGroup()
    {
        if (_rowIndex is not null)
        {
            int group = _rowIndex.Begin();
            if (_presentWritten) _present.Position(_rowIndex.Present(group));
            else
            {
                if (_presentMarks!.Capacity <= group) _presentMarks.Grow(Math.Max(16, group + 1), group);
                _presentMarks[group] = _ones;
            }
            OwnPositions = Position(_rowIndex.Own(group));
        }
        foreach (OrcColumnWriter child in Children) child.BeginGroup();
    }

    /// <summary>
    /// Ends the row group (and the children's): its statistics into the row index and merged into the stripe's, its
    /// Bloom filter (with one) into the stream of filters and cleared.
    /// </summary>
    public void EndGroup()
    {
        EndOwnGroup();
        foreach (OrcColumnWriter child in Children) child.EndGroup();
    }

    /// <summary>Ends the column's own row group (<see cref="EndGroup"/> without the children's).</summary>
    public void EndOwnGroup()
    {
        EndGroupStatistics();
        if (Bloom is not null) EndBloomFilter();
    }

    // The group's filter as the next BloomFilter of the stream's BloomFilterIndex message (field 1): its hash functions
    // (field 1) and its words as little-endian bytes (utf8bitset, field 3).
    private void EndBloomFilter()
    {
        HiveBloomFilter bloom = Bloom!;
        int bytes = bloom.ByteCount;
        Span<byte> head = stackalloc byte[3 * Varint.MaxLength + 3];
        int body = 2 + Varint.Length((ulong)bloom.HashFunctions) + Varint.Length((ulong)bytes) + bytes, n = 0;
        head[n++] = 1 << 3 | 2;
        n += Varint.Write(head[n..], (ulong)body);
        head[n++] = 1 << 3;
        n += Varint.Write(head[n..], (ulong)bloom.HashFunctions);
        head[n++] = 3 << 3 | 2;
        n += Varint.Write(head[n..], (ulong)bytes);
        _bloomStream!.Write(head[..n]);
        bloom.CopyTo(_bloomStream.GetSpan(bytes));
        _bloomStream.Advance(bytes);
        bloom.Clear();
    }

    /// <summary>The group's statistics into the row index, merged into the stripe's, emptied for the next.</summary>
    protected virtual void EndGroupStatistics() => CloseGroup();

    /// <inheritdoc cref="EndGroupStatistics"/>
    protected void CloseGroup()
    {
        _rowIndex?.AddStatistics(Group);
        Stripe.Merge(Group);
        Group.Reset();
    }

    /// <summary>Where group <paramref name="group"/>'s positions of the column's own streams go (with a row index).</summary>
    protected Span<long> OwnPositionsOf(int group) => _rowIndex!.Own(group);

    /// <summary>The positions of the column's own streams (as ORC Java records them, in its streams' order) into <paramref name="into"/>; returns the values written.</summary>
    protected virtual int Position(Span<long> into) => 0;

    /// <summary>The bytes of the stripe's streams so far (a bound: chunks being gathered counted as they are).</summary>
    public virtual long PendingBytes
    {
        get
        {
            // (the PRESENT bits not written counted as their runs would be: the stripe is cut where it was when they were)
            long bytes = _presentWritten ? 0 : 2 * (_ones / OnesPerRun);
            foreach (OrcOutStream stream in _streams) bytes += stream.Length;
            return bytes;
        }
    }

    /// <summary>The native memory the column holds.</summary>
    public virtual long HeldBytes
    {
        get
        {
            long bytes = 4L * _values.Capacity;
            foreach (OrcOutStream stream in _streams) bytes += stream.HeldBytes;
            foreach (IntegerRleV2Writer integers in _integers) bytes += integers.HeldBytes;
            if (_rowIndex is not null) bytes += _rowIndex.HeldBytes + _rowIndexStream!.HeldBytes + 8L * _presentMarks!.Capacity;
            if (Bloom is not null) bytes += Bloom.ByteCount + _bloomStream!.HeldBytes;
            return bytes;
        }
    }

    /// <summary>A stream of the column of the given kind (which sets how hard it is compressed), reset with the stripe.</summary>
    protected OrcOutStream Stream(OrcStreamKind kind)
    {
        if (_streams.Count == OrcOutStream.MaxTags) throw new InvalidOperationException($"An ORC column writer has more than {OrcOutStream.MaxTags} streams.");
        var stream = new OrcOutStream(Compressor, kind, tag: _streams.Count);
        _streams.Add(stream);
        return stream;
    }

    /// <summary>An integer run-length encoder of the column into <paramref name="stream"/> (its scratch counted in <see cref="HeldBytes"/>, let go with the column).</summary>
    protected IntegerRleV2Writer Integers(OrcOutStream stream, bool signed)
    {
        var integers = new IntegerRleV2Writer(stream, signed, work: Compressor.RunWork);
        _integers.Add(integers);
        return integers;
    }

    /// <summary>
    /// Writes slots <paramref name="slots"/> of <paramref name="array"/> (indices of its own, its offset aside; those
    /// whose parents have a value), nulls and values. A slot is null by the array's validity alone: a dictionary array's
    /// dictionary holds no nulls (none of the engine's exports, nor of this package's readers, which build theirs from
    /// dictionary pages and enum symbols).
    /// </summary>
    public void Write(IArrowArray array, ReadOnlySpan<int> slots)
    {
        if (slots.IsEmpty) return;
        if (_values.Capacity < slots.Length) _values.Grow(slots.Length, 0);
        Span<int> values = _values.Span;
        int n = 0;
        if (array.NullCount == 0)
        {
            if (_presentWritten)
            {
                for (int i = 0; i < slots.Length; i++) _present.Write(true);
            }
            else _ones += slots.Length;
            slots.CopyTo(values);
            n = slots.Length;
        }
        else
        {
            // The validity bits read straight from the array's bitmap (its offset counted).
            ArrayData data = array.Data;
            ReadOnlySpan<byte> bitmap = data.Buffers[0].Span;
            int offset = data.Offset, i = 0;
            if (!_presentWritten)
            {
                // The slots before the stripe's first null: true bits, counted.
                for (; i < slots.Length && Valid(bitmap, offset + slots[i]); i++) values[n++] = slots[i];
                _ones += i;
                if (i < slots.Length) WriteOnes();
            }
            for (; i < slots.Length; i++)
            {
                int slot = slots[i];
                bool valid = Valid(bitmap, offset + slot);
                _present.Write(valid);
                values[n] = slot;
                n += valid ? 1 : 0;
            }
            if (n < slots.Length) Group.AddNull();
        }
        WriteValues(array, values[..n]);

        static bool Valid(ReadOnlySpan<byte> bitmap, int bit) => (bitmap[bit >> 3] & (1 << (bit & 7))) != 0;

        // The stripe's first null: the bits before it (all true) are written, the PRESENT position of each group begun
        // taken where its bits start; from here on bits are written as they come.
        void WriteOnes()
        {
            long k = 0;
            if (_rowIndex is not null)
            {
                for (int group = 0; group < _rowIndex.Groups; group++)
                {
                    for (long mark = _presentMarks![group]; k < mark; k++) _present.Write(true);
                    _present.Position(_rowIndex.Present(group));
                }
            }
            for (; k < _ones; k++) _present.Write(true);
            _ones = 0;
            _presentWritten = true;
        }
    }

    /// <summary>Encodes the values at <paramref name="positions"/> (all of them values, not nulls).</summary>
    protected abstract void WriteValues(IArrowArray array, ReadOnlySpan<int> positions);

    /// <summary>
    /// Ends the stripe (its last group ended): encoders flushed, streams finished and added to <paramref name="streams"/>
    /// in the order of their kinds (PRESENT only when a slot was null), their bytes counted in the statistics, the row
    /// index (with one) added to <paramref name="indexes"/>, followed by its Bloom filters (with them); then the children's.
    /// </summary>
    public void FinishStripe(List<OrcStreamOut> streams, List<OrcStreamOut> indexes)
    {
        FinishOwnStripe(streams, indexes);
        foreach (OrcColumnWriter child in Children) child.FinishStripe(streams, indexes);
    }

    /// <summary>Ends the column's own streams of the stripe (<see cref="FinishStripe"/> without the children's).</summary>
    public void FinishOwnStripe(List<OrcStreamOut> streams, List<OrcStreamOut> indexes)
    {
        _present.Flush();
        int first = streams.Count;
        if (_presentWritten) streams.Add(new(OrcStreamKind.Present, Column, _presentStream));
        FinishStreams(streams);
        for (int i = first; i < streams.Count; i++)
        {
            OrcOutStream stream = streams[i].Stream;
            stream.Finish();
            Stripe.AddBytesOnDisk(stream.Length);
        }
        if (_rowIndex is not null)
        {
            // (the PRESENT positions only where the stripe keeps the stream: a stream's 1 or 2 values, the runs', the bits')
            int present = _presentWritten ? (Compressor.Codec == OrcCompression.None ? 3 : 4) : 0;
            // (positions taken while chunks were being compressed name them: their offsets now, every stream finished)
            if (Compressor.Pipeline is not null) _rowIndex.Resolve(_streams);
            _rowIndexStream!.Reset();
            _rowIndex.WriteTo(_rowIndexStream, present, OwnPositions);
            _rowIndexStream.Finish();
            indexes.Add(new(OrcStreamKind.RowIndex, Column, _rowIndexStream));
            if (_bloomStream is not null)
            {
                _bloomStream.Finish();
                indexes.Add(new(OrcStreamKind.BloomFilterUtf8, Column, _bloomStream));
            }
        }
    }

    /// <summary>Flushes the column's encoders and adds its streams (other than PRESENT) in the order of their kinds.</summary>
    protected abstract void FinishStreams(List<OrcStreamOut> streams);

    /// <summary>After the stripe is written: its statistics merged into the file's, its streams emptied; and the children's.</summary>
    public virtual void ResetStripe()
    {
        File.Merge(Stripe);
        Stripe.Reset();
        Group.Reset();
        _rowIndex?.Reset();
        _bloomStream?.Reset();
        _ones = 0;
        _presentWritten = false;
        foreach (OrcOutStream stream in _streams) stream.Reset();
        foreach (OrcColumnWriter child in Children) child.ResetStripe();
    }

    /// <summary>Scratch for slot indices, grown to at least <paramref name="length"/>.</summary>
    protected static Span<int> Scratch(NativeArray<int> scratch, int length)
    {
        if (scratch.Capacity < length) scratch.Grow(length, 0);
        return scratch.AsSpan(0, length);
    }

    protected OrcValueException Refused(string why) => new($"The value of ORC column '{Node.Path}' {why}.");

    public virtual void Dispose()
    {
        foreach (OrcOutStream stream in _streams) stream.Dispose();
        foreach (IntegerRleV2Writer integers in _integers) integers.Dispose();
        _values.Dispose();
        _rowIndex?.Dispose();
        _rowIndexStream?.Dispose();
        _bloomStream?.Dispose();
        Bloom?.Dispose();
        _presentMarks?.Dispose();
        Group.Dispose();
        Stripe.Dispose();
        File.Dispose();
        foreach (OrcColumnWriter child in Children) child.Dispose();
    }

    /// <summary>
    /// The writer of column <paramref name="column"/> of <paramref name="schema"/> (and its children's); with
    /// <paramref name="fieldsApart"/>, a struct's fields each with a <see cref="OrcCompressor.Twin"/> of the compressor
    /// (to be written on threads of their own), their chunks compressed by <paramref name="pipeline"/> (null: where they are cut).
    /// </summary>
    public static OrcColumnWriter Create(OrcWriteSchema schema, int column, OrcCompressor compressor, bool fieldsApart = false, OrcChunkPipeline? pipeline = null)
    {
        OrcWriteNode node = schema.Nodes[column];
        return node.Kind switch
        {
            OrcTypeKind.Boolean => new BooleanColumnWriter(node, column, compressor),
            OrcTypeKind.Byte => new ByteColumnWriter(node, column, compressor),
            OrcTypeKind.Short or OrcTypeKind.Int or OrcTypeKind.Long or OrcTypeKind.Date => new IntegerColumnWriter(node, column, compressor),
            OrcTypeKind.Float or OrcTypeKind.Double => new FloatColumnWriter(node, column, compressor),
            OrcTypeKind.String => new StringColumnWriter(node, column, compressor),
            OrcTypeKind.Binary => new BinaryColumnWriter(node, column, compressor),
            OrcTypeKind.Timestamp or OrcTypeKind.TimestampInstant => new TimestampColumnWriter(node, column, compressor),
            OrcTypeKind.Decimal => new DecimalColumnWriter(node, column, compressor),
            OrcTypeKind.Struct => new StructColumnWriter(node, column, compressor, [.. node.Subtypes.Select(c => Create(schema, c, fieldsApart ? compressor.Twin(pipeline) : compressor))]),
            OrcTypeKind.List => new ListColumnWriter(node, column, compressor, Create(schema, node.Subtypes[0], compressor)),
            OrcTypeKind.Map => new MapColumnWriter(node, column, compressor, Create(schema, node.Subtypes[0], compressor), Create(schema, node.Subtypes[1], compressor)),
            _ => throw new NotSupportedException($"ORC type {node.Kind} is not written."),
        };
    }
}

/// <summary>BOOLEAN: the values as bits (DIRECT).</summary>
internal sealed class BooleanColumnWriter : OrcColumnWriter
{
    private readonly OrcOutStream _data;
    private readonly BooleanRleWriter _bits;

    public BooleanColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _data = Stream(OrcStreamKind.Data);
        _bits = new BooleanRleWriter(_data);
        Encoding = OrcEncodingKind.Direct;
    }

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        var booleans = (BooleanArray)array;
        ReadOnlySpan<byte> bits = booleans.ValueBuffer.Span;
        int offset = booleans.Offset;
        foreach (int p in positions)
        {
            bool value = BitUtility.GetBit(bits, offset + p);
            _bits.Write(value);
            Group.Add(value);
        }
    }

    protected override int Position(Span<long> into) => _bits.Position(into);

    protected override void FinishStreams(List<OrcStreamOut> streams)
    {
        _bits.Flush();
        streams.Add(new(OrcStreamKind.Data, Column, _data));
    }
}

/// <summary>BYTE: the values as byte runs (DIRECT).</summary>
internal sealed class ByteColumnWriter : OrcColumnWriter
{
    private readonly OrcOutStream _data;
    private readonly ByteRleWriter _bytes;

    public ByteColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _data = Stream(OrcStreamKind.Data);
        _bytes = new ByteRleWriter(_data);
        Encoding = OrcEncodingKind.Direct;
    }

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        ReadOnlySpan<sbyte> values = ((Int8Array)array).Values;
        foreach (int p in positions)
        {
            _bytes.Write((byte)values[p]);
            Group.Add(values[p]);
        }
        if (Bloom is { } bloom)
        {
            foreach (int p in positions) bloom.AddLong(values[p]);
        }
    }

    protected override int Position(Span<long> into) => _bytes.Position(into);

    protected override void FinishStreams(List<OrcStreamOut> streams)
    {
        _bytes.Flush();
        streams.Add(new(OrcStreamKind.Data, Column, _data));
    }
}

/// <summary>SHORT, INT, LONG (also times of day, as microseconds) and DATE (days): signed integer runs (DIRECT_V2).</summary>
internal sealed class IntegerColumnWriter : OrcColumnWriter
{
    private readonly OrcOutStream _data;
    private readonly IntegerRleV2Writer _ints;
    private readonly NativeArray<long> _longs = new(0);

    public IntegerColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _data = Stream(OrcStreamKind.Data);
        _ints = Integers(_data, signed: true);
    }

    public override long HeldBytes => base.HeldBytes + 8L * _longs.Capacity;

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        if (_longs.Capacity < positions.Length) _longs.Grow(positions.Length, 0);
        Span<long> longs = _longs.AsSpan(0, positions.Length);
        switch (array)
        {
            case Int16Array a:
                Gather(a.Values, positions, longs);
                break;
            case Int32Array a:
                Gather(a.Values, positions, longs);
                break;
            case Int64Array a:
                Gather(a.Values, positions, longs);
                break;
            case Date32Array a:
                Gather(a.Values, positions, longs);
                break;
            case Time32Array a:
                {
                    long scale = ((Time32Type)a.Data.DataType).Unit == TimeUnit.Second ? 1_000_000 : 1_000;
                    Gather(a.Values, positions, longs);
                    foreach (ref long value in longs) value *= scale;
                    break;
                }
            case Time64Array a when ((Time64Type)a.Data.DataType).Unit == TimeUnit.Microsecond:
                Gather(a.Values, positions, longs);
                break;
            case Time64Array a:
                Gather(a.Values, positions, longs);
                foreach (ref long nanos in longs)
                {
                    if (nanos % 1000 != 0) throw Refused($"{TimeText(nanos)} has a fraction finer than the microseconds ORC times keep");
                    nanos /= 1000;
                }
                break;
            default:
                throw new ArgumentException($"ORC column '{Node.Path}' was given {array.Data.DataType.Name} values.");
        }
        foreach (long value in longs) _ints.Write(value);
        Group.AddIntegers(longs);
        if (Bloom is { } bloom)
        {
            foreach (long value in longs) bloom.AddLong(value);
        }

        static void Gather<T>(ReadOnlySpan<T> values, ReadOnlySpan<int> positions, Span<long> longs) where T : unmanaged, IBinaryInteger<T>
        {
            for (int i = 0; i < positions.Length; i++) longs[i] = long.CreateTruncating(values[positions[i]]);
        }

        // A time of day in nanoseconds as text, every digit of its fraction kept (outside a day: the nanoseconds).
        static string TimeText(long nanos)
        {
            if (nanos is < 0 or >= 86_400_000_000_000) return $"{nanos} nanoseconds";
            Span<byte> text = stackalloc byte[18];
            int n = IsoTemporal.FormatTime((int)(nanos / 1_000_000_000), (int)(nanos % 1_000_000_000), text);
            return System.Text.Encoding.UTF8.GetString(text[..n]);
        }
    }

    public override void Dispose()
    {
        _longs.Dispose();
        base.Dispose();
    }

    protected override int Position(Span<long> into) => _ints.Position(into);

    protected override void FinishStreams(List<OrcStreamOut> streams)
    {
        _ints.Flush();
        streams.Add(new(OrcStreamKind.Data, Column, _data));
    }
}

/// <summary>FLOAT and DOUBLE: the values' IEEE 754 bits, little-endian (DIRECT).</summary>
internal sealed class FloatColumnWriter : OrcColumnWriter
{
    private readonly OrcOutStream _data;

    public FloatColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _data = Stream(OrcStreamKind.Data);
        Encoding = OrcEncodingKind.Direct;
    }

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        if (array is FloatArray floats)
        {
            ReadOnlySpan<float> values = floats.Values;
            WriteData(values, positions);
            foreach (int p in positions) Group.Add(values[p]);
            if (Bloom is { } bloom)
            {
                foreach (int p in positions) bloom.AddDouble(values[p]);
            }
        }
        else
        {
            ReadOnlySpan<double> values = ((DoubleArray)array).Values;
            WriteData(values, positions);
            foreach (int p in positions) Group.Add(values[p]);
            if (Bloom is { } bloom)
            {
                foreach (int p in positions) bloom.AddDouble(values[p]);
            }
        }
    }

    // The values at the positions as little-endian bytes: in one write when they lie side by side (no nulls among them),
    // else gathered a block at a time (one write per block, not a span and an advance per value).
    private void WriteData<T>(ReadOnlySpan<T> values, ReadOnlySpan<int> positions) where T : unmanaged
    {
        if (positions.IsEmpty) return;
        if (BitConverter.IsLittleEndian && positions[^1] - positions[0] == positions.Length - 1)
        {
            _data.Write(MemoryMarshal.AsBytes(values.Slice(positions[0], positions.Length)));
            return;
        }
        Span<T> block = stackalloc T[256];
        for (int start = 0; start < positions.Length; start += block.Length)
        {
            int n = Math.Min(block.Length, positions.Length - start);
            for (int k = 0; k < n; k++) block[k] = values[positions[start + k]];
            Span<byte> bytes = MemoryMarshal.AsBytes(block[..n]);
            if (!BitConverter.IsLittleEndian)
            {
                for (int at = 0; at < bytes.Length; at += Unsafe.SizeOf<T>()) bytes.Slice(at, Unsafe.SizeOf<T>()).Reverse();
            }
            _data.Write(bytes);
        }
    }

    protected override int Position(Span<long> into) => _data.Position(into);

    protected override void FinishStreams(List<OrcStreamOut> streams) => streams.Add(new(OrcStreamKind.Data, Column, _data));
}

/// <summary>BINARY: the values' bytes and lengths (DIRECT_V2).</summary>
internal sealed class BinaryColumnWriter : OrcColumnWriter
{
    private readonly OrcOutStream _data, _lengthStream;
    private readonly IntegerRleV2Writer _lengths;

    public BinaryColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _data = Stream(OrcStreamKind.Data);
        _lengthStream = Stream(OrcStreamKind.Length);
        _lengths = Integers(_lengthStream, signed: false);
    }

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        if (array is DictionaryArray dictionary)
        {
            var entries = new ArrowByteValues(dictionary.Dictionary);
            foreach (int p in positions) Add(entries.Get(ArrowDictionaries.Index(dictionary, p)));
            return;
        }
        var values = new ArrowByteValues(array);
        foreach (int p in positions) Add(values.Get(p));

        void Add(ReadOnlySpan<byte> value)
        {
            _data.Write(value);
            _lengths.Write(value.Length);
            Group.AddBinary(value.Length);
            Bloom?.AddBytes(value);
        }
    }

    protected override int Position(Span<long> into)
    {
        int n = _data.Position(into);
        return n + _lengths.Position(into[n..]);
    }

    protected override void FinishStreams(List<OrcStreamOut> streams)
    {
        _lengths.Flush();
        streams.Add(new(OrcStreamKind.Data, Column, _data));
        streams.Add(new(OrcStreamKind.Length, Column, _lengthStream));
    }
}

/// <summary>
/// STRING: dictionary-encoded (DICTIONARY_V2: indices, the entries' lengths and bytes) where the stripe's distinct
/// values are at most 0.8 of its values, else the values' bytes and lengths (DIRECT_V2), judged once per stripe as ORC
/// Java judges its first: with a row index when the stripe's first row group ends, without one when 10000 values came,
/// else when the stripe ends (no values yet keeps the dictionary). Values go into a dictionary until the stripe is
/// judged; judged direct, the ones gathered are written out and the rest go straight to the streams. Dictionary-encoded,
/// the indices are written when the stripe ends, and the groups' positions in them and string bounds taken then.
/// </summary>
internal sealed class StringColumnWriter : OrcColumnWriter
{
    /// <summary>The share of distinct values up to which a stripe's strings are dictionary-encoded (ORC Java's orc.dictionary.key.threshold).</summary>
    public const double DictionaryKeyRatio = 0.8;

    /// <summary>The values after which a stripe without a row index is judged early (ORC Java judges at its first row group, 10000 rows).</summary>
    public const int EarlyCheck = 10_000;

    private readonly OrcOutStream _data, _lengthStream, _dictionaryData;
    private readonly IntegerRleV2Writer _lengths, _indexWriter;
    private readonly ByteArrayDictionary _dictionary = new();
    private readonly NativeArray<int> _indices = new(0), _seen = new(0), _order = new(0);
    // The Bloom filter hashes of the dictionary's entries (with a filter): hashed once, as each entry comes.
    private readonly NativeArray<long> _entryHashes = new(0);
    private int _hashed;
    // Per group ended while dictionary-encoded: its values, their bytes, whether it had a null (statistics completed
    // with bounds when the stripe ends).
    private readonly NativeArray<long> _groups = new(0);
    private int _count, _groupCount;
    private bool _direct, _judged;

    public StringColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _data = Stream(OrcStreamKind.Data);
        _lengthStream = Stream(OrcStreamKind.Length);
        _dictionaryData = Stream(OrcStreamKind.DictionaryData);
        _lengths = Integers(_lengthStream, signed: false);
        _indexWriter = Integers(_data, signed: false);
    }

    public override long PendingBytes => base.PendingBytes + (_direct ? 0 : _dictionary.ByteSize + 4L * _count);

    public override long HeldBytes => base.HeldBytes + _dictionary.ScratchBytes + 4L * (_indices.Capacity + _seen.Capacity + _order.Capacity) + 8L * (_groups.Capacity + _entryHashes.Capacity);

    // Values and their bytes counted per batch; bounds per value while direct, else from the dictionary when it goes.
    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        long bytes = 0;
        if (array is DictionaryArray dictionary)
        {
            var entries = new ArrowByteValues(dictionary.Dictionary);
            foreach (int p in positions) bytes += Add(entries.Get(ArrowDictionaries.Index(dictionary, p)));
        }
        else
        {
            var values = new ArrowByteValues(array);
            foreach (int p in positions) bytes += Add(values.Get(p));
        }
        Group.AddStrings(positions.Length, bytes);

        int Add(ReadOnlySpan<byte> value)
        {
            if (_direct)
            {
                Bloom?.AddBytes(value);
                Group.AddStringBound(value);
                _data.Write(value);
                _lengths.Write(value.Length);
                return value.Length;
            }
            if (_indices.Capacity <= _count) _indices.Grow(Math.Max(1024, _count * 2), _count);
            int index = _dictionary.GetOrAdd(value);
            _indices[_count++] = index;
            if (Bloom is { } bloom) bloom.AddHash(EntryHash(index, value));
            if (!_judged && !Indexed && _count >= EarlyCheck)
            {
                _judged = true;
                if (!KeepsDictionary()) GoDirect();
            }
            return value.Length;
        }
    }

    // The Bloom filter hash of dictionary entry `index` (the entries come in order: a new one is the next to hash).
    private long EntryHash(int index, ReadOnlySpan<byte> value)
    {
        if (index < _hashed) return _entryHashes[index];
        if (_entryHashes.Capacity <= index) _entryHashes.Grow(Math.Max(1024, 2 * index), _hashed);
        long hash = Murmur3.Hash64(value);
        _entryHashes[_hashed++] = hash;
        return hash;
    }

    // Direct: the data's position, then the lengths'. Dictionary-encoded: none yet (taken as the indices are written).
    protected override int Position(Span<long> into)
    {
        if (!_direct) return 0;
        int n = _data.Position(into);
        return n + _lengths.Position(into[n..]);
    }

    // The stripe judged when its first group ends (without a row index: when it ends, unless judged early); a
    // dictionary-encoded group's statistics wait for the stripe's end.
    protected override void EndGroupStatistics()
    {
        if (!_direct && !_judged)
        {
            _judged = true;
            if (!KeepsDictionary()) GoDirect();
        }
        if (_direct)
        {
            CloseGroup();
            return;
        }
        if (_groups.Capacity < 3 * (_groupCount + 1)) _groups.Grow(3 * Math.Max(16, _groupCount + 1), 3 * _groupCount);
        Span<long> group = _groups.AsSpan(3 * _groupCount++, 3);
        (group[0], group[1], group[2]) = ((long)Group.Values, Group.Sum, Group.HasNull ? 1 : 0);
        Group.Reset();
    }

    // As ORC Java compares: the share as a float against the threshold as a double (exactly 0.8 as a float lies above
    // 0.8: 800 distinct of 1000 values go direct).
    private bool KeepsDictionary() => _count == 0 || (float)_dictionary.Count / _count <= DictionaryKeyRatio;

    // The values gathered written out directly (all of the stripe's first group's, with a row index); the rest of the
    // stripe goes straight to the streams.
    private void GoDirect()
    {
        foreach (int index in _indices.AsSpan(0, _count))
        {
            ReadOnlySpan<byte> value = _dictionary[index];
            Group.AddStringBound(value);
            _data.Write(value);
            _lengths.Write(value.Length);
        }
        _dictionary.Clear();
        _count = _hashed = 0;
        _direct = true;
        // (the first group's positions: the streams' starts, all zero)
        OwnPositions = Compressor.Codec == OrcCompression.None ? 3 : 5;
    }

    protected override void FinishStreams(List<OrcStreamOut> streams)
    {
        if (_direct)
        {
            _lengths.Flush();
            Encoding = OrcEncodingKind.DirectV2;
            DictionarySize = 0;
            streams.Add(new(OrcStreamKind.Data, Column, _data));
            streams.Add(new(OrcStreamKind.Length, Column, _lengthStream));
            return;
        }
        // Group by group: the indices written (the group's position where they start) and the group's bounds.
        int entries = _dictionary.Count;
        ReadOnlySpan<int> indices = _indices.AsSpan(0, _count);
        if (Ranked())
        {
            // No entry is cut (none past 1024 bytes): the bounds are the least and greatest entry, whatever their order,
            // found by the entries' ranks (the dictionary sorted once).
            ReadOnlySpan<int> rank = _seen.AsSpan(0, entries), order = _order.AsSpan(0, entries);
            for (int g = 0, at = 0; g < _groupCount; at += (int)_groups[3 * g], g++)
            {
                int low = int.MaxValue, high = -1;
                StartGroup(g);
                foreach (int index in indices.Slice(at, (int)_groups[3 * g]))
                {
                    _indexWriter.Write(index);
                    int r = rank[index];
                    low = Math.Min(low, r);
                    high = Math.Max(high, r);
                }
                if (high >= 0)
                {
                    Group.AddStringBound(_dictionary[order[low]]);
                    Group.AddStringBound(_dictionary[order[high]]);
                }
                CloseGroup();
            }
        }
        else
        {
            // The bounds over the entries in the order they first came in the group: what its values give in theirs (a
            // value seen before in the group changes no bound: the minimum stays at or below it, the maximum at or
            // above, cut bounds included).
            _seen.Reserve(entries);
            Span<int> seen = _seen.AsSpan(0, entries);
            seen.Fill(-1);
            for (int g = 0, at = 0; g < _groupCount; at += (int)_groups[3 * g], g++)
            {
                StartGroup(g);
                foreach (int index in indices.Slice(at, (int)_groups[3 * g]))
                {
                    _indexWriter.Write(index);
                    if (seen[index] == g) continue;
                    seen[index] = g;
                    Group.AddStringBound(_dictionary[index]);
                }
                CloseGroup();
            }
        }
        _indexWriter.Flush();
        for (int i = 0; i < _dictionary.Count; i++)
        {
            ReadOnlySpan<byte> entry = _dictionary[i];
            _dictionaryData.Write(entry);
            _lengths.Write(entry.Length);
        }
        _lengths.Flush();
        Encoding = OrcEncodingKind.DictionaryV2;
        DictionarySize = _dictionary.Count;
        streams.Add(new(OrcStreamKind.Data, Column, _data));
        streams.Add(new(OrcStreamKind.Length, Column, _lengthStream));
        streams.Add(new(OrcStreamKind.DictionaryData, Column, _dictionaryData));

        // A group's statistics begun: its position in the indices, its counts.
        void StartGroup(int g)
        {
            ReadOnlySpan<long> group = _groups.AsSpan(3 * g, 3);
            if (Indexed) OwnPositions = _indexWriter.Position(OwnPositionsOf(g));
            Group.AddStrings((int)group[0], group[1]);
            if (group[2] != 0) Group.AddNull();
        }

        // Whether the groups' bounds are found by ranks: no entry past the bounds' 1024 bytes, and sorting the entries
        // costs fewer comparisons than the values (else each group's distinct entries are compared, as they first came).
        // Ranks in _seen, the entries in order in _order.
        bool Ranked()
        {
            if (entries == 0 || (long)entries * (BitOperations.Log2((uint)entries) + 1) > _count) return false;
            for (int i = 0; i < entries; i++)
            {
                if (_dictionary[i].Length > OrcStatisticsBuilder.MaxStringBytes) return false;
            }
            _order.Reserve(entries);
            _seen.Reserve(entries);
            Span<int> order = _order.AsSpan(0, entries), rank = _seen.AsSpan(0, entries);
            for (int i = 0; i < entries; i++) order[i] = i;
            order.Sort(new EntryOrder(_dictionary));
            for (int i = 0; i < entries; i++) rank[order[i]] = i;
            return true;
        }
    }

    // Dictionary entries by their bytes (a struct: sorting allocates nothing).
    private readonly struct EntryOrder(ByteArrayDictionary dictionary) : IComparer<int>
    {
        public int Compare(int a, int b) => dictionary[a].SequenceCompareTo(dictionary[b]);
    }

    public override void ResetStripe()
    {
        base.ResetStripe();
        _dictionary.Clear();
        _count = _groupCount = _hashed = 0;
        _direct = _judged = false;
    }

    public override void Dispose()
    {
        _dictionary.Dispose();
        _entryHashes.Dispose();
        _indices.Dispose();
        _seen.Dispose();
        _order.Dispose();
        _groups.Dispose();
        base.Dispose();
    }
}

/// <summary>
/// TIMESTAMP (wall clock, written as UTC) and TIMESTAMP_INSTANT: seconds from 2015-01-01 (signed runs) and the
/// nanoseconds within them (SECONDARY, trailing zeros folded into their low 3 bits), as ORC Java writes them: the
/// seconds of a value before 1970 cut toward zero where its fraction reaches a millisecond (readers take one off then).
/// </summary>
internal sealed class TimestampColumnWriter : OrcColumnWriter
{
    /// <summary>2015-01-01 00:00:00 UTC in seconds from 1970.</summary>
    public const long Base2015 = 1_420_070_400;

    private readonly OrcOutStream _secondStream, _nanoStream;
    private readonly IntegerRleV2Writer _seconds, _nanos;

    public TimestampColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _secondStream = Stream(OrcStreamKind.Data);
        _nanoStream = Stream(OrcStreamKind.Secondary);
        _seconds = Integers(_secondStream, signed: true);
        _nanos = Integers(_nanoStream, signed: false);
    }

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        var timestamps = (TimestampArray)array;
        ReadOnlySpan<long> values = timestamps.Values;
        switch (((TimestampType)timestamps.Data.DataType).Unit)
        {
            case TimeUnit.Second: Write<Seconds>(values, positions); break;
            case TimeUnit.Millisecond: Write<Milliseconds>(values, positions); break;
            case TimeUnit.Microsecond: Write<Microseconds>(values, positions); break;
            default: Write<Nanoseconds>(values, positions); break;
        }

        void Write<TUnit>(ReadOnlySpan<long> values, ReadOnlySpan<int> positions) where TUnit : struct, IUnit
        {
            long perSecond = TUnit.PerSecond, nanosPerUnit = 1_000_000_000 / TUnit.PerSecond;
            foreach (int p in positions)
            {
                long value = values[p];
                long seconds = Math.DivRem(value, perSecond, out long rest);
                if (rest < 0)
                {
                    seconds--;
                    rest += perSecond;
                }
                int nanos = (int)(rest * nanosPerUnit);
                if (seconds == -1 && nanos >= 1_000_000) throw Refused(LateBefore1970(nanos));
                (long stored, long millis) = Split(seconds, nanos);
                _seconds.Write(stored - Base2015);
                _nanos.Write(FormatNanos(nanos));
                Group.AddTimestamp(millis, nanos % 1_000_000);
                Bloom?.AddLong(millis);
            }
        }
    }

    // A unit of time as a type: the writer's loop specialized to it, its divisions by constants.
    private interface IUnit
    {
        static abstract long PerSecond { get; }
    }

    private readonly struct Seconds : IUnit
    {
        public static long PerSecond => 1;
    }

    private readonly struct Milliseconds : IUnit
    {
        public static long PerSecond => 1_000;
    }

    private readonly struct Microseconds : IUnit
    {
        public static long PerSecond => 1_000_000;
    }

    private readonly struct Nanoseconds : IUnit
    {
        public static long PerSecond => 1_000_000_000;
    }

    /// <summary>
    /// Why a value of the last second before 1970 whose fraction reaches a millisecond is refused: ORC stores it as
    /// second 0 with that fraction, and every reader (ORC Java, ORC C++, this one) takes the second off only below 0,
    /// so it reads one second late. Writing it as ORC Java does would put a wrong value in the file.
    /// </summary>
    private static string LateBefore1970(int nanos) =>
        $"1969-12-31 23:59:59.{nanos.ToString("D9", CultureInfo.InvariantCulture).TrimEnd('0')} lies in the last second before 1970 "
        + "with a fraction of a millisecond or more, which every ORC reader (ORC Java and ORC C++ alike) reads one second late; "
        + "keep such values in a Parquet or Avro file";

    /// <summary>
    /// The seconds ORC Java stores for a value of <paramref name="seconds"/> (floored) and <paramref name="nanos"/>, and
    /// the milliseconds its statistics take: the value's milliseconds cut toward zero, then floored back where they are
    /// negative and the fraction reaches a millisecond (as its readers correct them).
    /// </summary>
    private static (long Stored, long Millis) Split(long seconds, int nanos)
    {
        long millis = seconds * 1000 + nanos / 1_000_000;
        long stored = millis / 1000;
        long statistics = stored * 1000 + nanos / 1_000_000;
        if (statistics < 0 && nanos > 999_999) statistics -= 1000;
        return (stored, statistics);
    }

    /// <summary>Nanoseconds as ORC stores them: trailing zeros past the first two counted in the low 3 bits.</summary>
    private static long FormatNanos(int nanos)
    {
        if (nanos == 0) return 0;
        if (nanos % 100 != 0) return (long)nanos << 3;
        nanos /= 100;
        int zeros = 1;
        while (nanos % 10 == 0 && zeros < 7)
        {
            nanos /= 10;
            zeros++;
        }
        return (long)nanos << 3 | (long)zeros;
    }

    protected override int Position(Span<long> into)
    {
        int n = _seconds.Position(into);
        return n + _nanos.Position(into[n..]);
    }

    protected override void FinishStreams(List<OrcStreamOut> streams)
    {
        _seconds.Flush();
        _nanos.Flush();
        streams.Add(new(OrcStreamKind.Data, Column, _secondStream));
        streams.Add(new(OrcStreamKind.Secondary, Column, _nanoStream));
    }
}

/// <summary>DECIMAL: unscaled values as unbounded zigzag varints (DATA) and each value's scale (SECONDARY, signed runs).</summary>
internal sealed class DecimalColumnWriter : OrcColumnWriter
{
    private readonly OrcOutStream _data, _scaleStream;
    private readonly IntegerRleV2Writer _scales;
    private readonly NativeArray<byte> _text = new(DecimalText.MaxFormatBytes); // a value's text (HiveDecimal's), for its Bloom filter

    public DecimalColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _data = Stream(OrcStreamKind.Data);
        _scaleStream = Stream(OrcStreamKind.Secondary);
        _scales = Integers(_scaleStream, signed: true);
    }

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        var type = (Decimal128Type)array.Data.DataType;
        ReadOnlySpan<Int128> values = MemoryMarshal.Cast<byte, Int128>(array.Data.Buffers[1].Span);
        int offset = array.Data.Offset;
        foreach (int p in positions)
        {
            Int128 unscaled = values[offset + p];
            Span<byte> span = _data.GetSpan(Varint.MaxLength128);
            _data.Advance(Varint.Write128(span, Varint.ToZigZag(unscaled)));
            _scales.Write(type.Scale);
            Group.AddDecimal(unscaled, type.Scale);
            if (Bloom is { } bloom)
            {
                Span<byte> text = _text.AsSpan(0, DecimalText.MaxFormatBytes);
                bloom.AddBytes(text[..DecimalText.Format(unscaled, type.Scale, strip: true, text)]);
            }
        }
    }

    public override long HeldBytes => base.HeldBytes + _text.Capacity;

    public override void Dispose()
    {
        _text.Dispose();
        base.Dispose();
    }

    protected override int Position(Span<long> into)
    {
        int n = _data.Position(into);
        return n + _scales.Position(into[n..]);
    }

    protected override void FinishStreams(List<OrcStreamOut> streams)
    {
        _scales.Flush();
        streams.Add(new(OrcStreamKind.Data, Column, _data));
        streams.Add(new(OrcStreamKind.Secondary, Column, _scaleStream));
    }
}

/// <summary>STRUCT: the fields' slots are the struct's slots with a value (DIRECT; only PRESENT of its own).</summary>
internal sealed class StructColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor, OrcColumnWriter[] fields)
    : OrcColumnWriter(node, column, compressor)
{
    private readonly NativeArray<int> _childSlots = new(0);

    public override IReadOnlyList<OrcColumnWriter> Children => fields;

    public override long PendingBytes => base.PendingBytes + fields.Sum(static f => f.PendingBytes);

    public override long HeldBytes => base.HeldBytes + 4L * _childSlots.Capacity + fields.Sum(static f => f.HeldBytes);

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        Group.AddValues(positions.Length);
        // The children of the array's data, not offset by it: slot s of the struct is slot offset + s of each child.
        ArrayData data = array.Data;
        Span<int> slots = Scratch(_childSlots, positions.Length);
        for (int i = 0; i < positions.Length; i++) slots[i] = data.Offset + positions[i];
        for (int f = 0; f < fields.Length; f++) fields[f].Write(ArrowArrayFactory.BuildArray(data.Children[f]), slots);
    }

    /// <summary>Writes the root: every slot of the batch's columns from <paramref name="start"/> on, <paramref name="count"/> of them.</summary>
    public void WriteRoot(RecordBatch batch, int start, int count)
    {
        BeginRows(start, count);
        for (int f = 0; f < fields.Length; f++) WriteField(f, batch, count);
    }

    /// <summary>
    /// <see cref="WriteRoot"/>'s own part: the root's <paramref name="count"/> rows from <paramref name="start"/> on, before
    /// each field's (<see cref="WriteField"/>, on any thread).
    /// </summary>
    public void BeginRows(int start, int count)
    {
        Span<int> slots = Scratch(_childSlots, count);
        for (int i = 0; i < count; i++) slots[i] = start + i;
        Group.AddValues(count);
    }

    /// <summary>Writes field <paramref name="field"/> of the rows <see cref="BeginRows"/> began (<paramref name="count"/> of them).</summary>
    public void WriteField(int field, RecordBatch batch, int count) => fields[field].Write(batch.Column(field), _childSlots.AsSpan(0, count));

    protected override void FinishStreams(List<OrcStreamOut> streams) => Encoding = OrcEncodingKind.Direct;

    public override void Dispose()
    {
        _childSlots.Dispose();
        base.Dispose();
    }
}

/// <summary>LIST: each list's length (unsigned runs, DIRECT_V2); the items' slots are those of the lists with a value.</summary>
internal sealed class ListColumnWriter : OrcColumnWriter
{
    private readonly OrcOutStream _lengthStream;
    private readonly IntegerRleV2Writer _lengths;
    private readonly OrcColumnWriter _items;
    private readonly OrcColumnWriter[] _children;
    private readonly NativeArray<int> _childSlots = new(0);

    public ListColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor, OrcColumnWriter items) : base(node, column, compressor)
    {
        _lengthStream = Stream(OrcStreamKind.Length);
        _lengths = Integers(_lengthStream, signed: false);
        _items = items;
        _children = [items];
    }

    public override IReadOnlyList<OrcColumnWriter> Children => _children;

    public override long PendingBytes => base.PendingBytes + _items.PendingBytes;

    public override long HeldBytes => base.HeldBytes + 4L * _childSlots.Capacity + _items.HeldBytes;

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        Span<int> slots = ListColumnWriters.Entries(array, positions, _childSlots, _lengths, Group, Bloom, Node.Path, out IArrowArray items);
        _items.Write(items, slots);
    }

    protected override int Position(Span<long> into) => _lengths.Position(into);

    protected override void FinishStreams(List<OrcStreamOut> streams)
    {
        _lengths.Flush();
        streams.Add(new(OrcStreamKind.Length, Column, _lengthStream));
    }

    public override void Dispose()
    {
        _childSlots.Dispose();
        base.Dispose();
    }
}

/// <summary>MAP: each map's entry count (DIRECT_V2); keys and values are written from the entries of the maps with a value.</summary>
internal sealed class MapColumnWriter : OrcColumnWriter
{
    private readonly OrcOutStream _lengthStream;
    private readonly IntegerRleV2Writer _lengths;
    private readonly OrcColumnWriter _keys, _values;
    private readonly OrcColumnWriter[] _children;
    private readonly NativeArray<int> _childSlots = new(0);

    public MapColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor, OrcColumnWriter keys, OrcColumnWriter values) : base(node, column, compressor)
    {
        _lengthStream = Stream(OrcStreamKind.Length);
        _lengths = Integers(_lengthStream, signed: false);
        (_keys, _values) = (keys, values);
        _children = [keys, values];
    }

    public override IReadOnlyList<OrcColumnWriter> Children => _children;

    public override long PendingBytes => base.PendingBytes + _keys.PendingBytes + _values.PendingBytes;

    public override long HeldBytes => base.HeldBytes + 4L * _childSlots.Capacity + _keys.HeldBytes + _values.HeldBytes;

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        Span<int> slots = ListColumnWriters.Entries(array, positions, _childSlots, _lengths, Group, Bloom, Node.Path, out IArrowArray entries);
        // The entries' struct: its children offset by it, as a struct's fields are.
        ArrayData data = entries.Data;
        for (int i = 0; i < slots.Length; i++) slots[i] += data.Offset;
        if (entries.NullCount > 0)
        {
            foreach (int slot in slots)
            {
                if (!entries.IsValid(slot - data.Offset)) throw Refused("has a null entry (a map entry needs a key and a value)");
            }
        }
        _keys.Write(ArrowArrayFactory.BuildArray(data.Children[0]), slots);
        _values.Write(ArrowArrayFactory.BuildArray(data.Children[1]), slots);
    }

    protected override int Position(Span<long> into) => _lengths.Position(into);

    protected override void FinishStreams(List<OrcStreamOut> streams)
    {
        _lengths.Flush();
        streams.Add(new(OrcStreamKind.Length, Column, _lengthStream));
    }

    public override void Dispose()
    {
        _childSlots.Dispose();
        base.Dispose();
    }
}

/// <summary>What lists and maps share: the entries of the values at some positions, their counts written and gathered.</summary>
internal static class ListColumnWriters
{
    /// <summary>
    /// The slots of the entries (of <paramref name="entries"/>, the array's values) of the lists at
    /// <paramref name="positions"/>, each list's length written to <paramref name="lengths"/>, counted and recorded in <paramref name="bloom"/> (with one).
    /// </summary>
    public static Span<int> Entries(IArrowArray array, ReadOnlySpan<int> positions, NativeArray<int> scratch, IntegerRleV2Writer lengths,
        OrcStatisticsBuilder statistics, HiveBloomFilter? bloom, string path, out IArrowArray entries)
    {
        long total = 0;
        switch (array)
        {
            case ListArray list:
                {
                    ReadOnlySpan<int> offsets = list.ValueOffsets;
                    foreach (int p in positions) total += offsets[p + 1] - offsets[p];
                    Span<int> slots = Slots(scratch, total, path);
                    int n = 0;
                    foreach (int p in positions)
                    {
                        int from = offsets[p], length = offsets[p + 1] - from;
                        lengths.Write(length);
                        statistics.AddCollection(length);
                        bloom?.AddLong(length);
                        for (int k = 0; k < length; k++) slots[n++] = from + k;
                    }
                    entries = list.Values;
                    return slots;
                }
            case LargeListArray list:
                {
                    ReadOnlySpan<long> offsets = list.ValueOffsets;
                    foreach (int p in positions) total += offsets[p + 1] - offsets[p];
                    Span<int> slots = Slots(scratch, total, path);
                    int n = 0;
                    foreach (int p in positions)
                    {
                        int from = checked((int)offsets[p]), length = (int)(offsets[p + 1] - offsets[p]);
                        lengths.Write(length);
                        statistics.AddCollection(length);
                        bloom?.AddLong(length);
                        for (int k = 0; k < length; k++) slots[n++] = from + k;
                    }
                    entries = list.Values;
                    return slots;
                }
            default:
                throw new ArgumentException($"ORC column '{path}' was given {array.Data.DataType.Name} values.");
        }
    }

    private static Span<int> Slots(NativeArray<int> scratch, long total, string path)
    {
        if (total > System.Array.MaxLength) throw new ArgumentException($"The lists of ORC column '{path}' hold {total} entries in one batch, more than can be written at once.");
        if (scratch.Capacity < total) scratch.Grow((int)total, 0);
        return scratch.AsSpan(0, (int)total);
    }
}
