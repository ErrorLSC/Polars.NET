using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>A stream of a stripe as a column writer hands it over: its kind, column and bytes.</summary>
internal readonly record struct OrcStreamOut(OrcStreamKind Kind, int Column, OrcOutStream Stream);

/// <summary>
/// Writes one ORC column (a type of the tree) over the stripes of a file: the slots of an Arrow array it is given (the
/// slots whose parents have a value: a child of a null struct or list is not written), each slot a bit of the PRESENT
/// stream (kept only in stripes where a slot is null) and each value encoded into the column's streams, its statistics
/// gathered for the stripe and, merged, the file. Children are written by their parent.
/// </summary>
internal abstract class OrcColumnWriter : IDisposable
{
    private readonly OrcOutStream _presentStream;
    private readonly BooleanRleWriter _present;
    private readonly NativeArray<int> _values = new(0);
    private readonly List<OrcOutStream> _streams = [];
    private readonly List<IntegerRleV2Writer> _integers = [];

    // The stripe's PRESENT bits not written yet: all of them true, while no slot of the stripe was null (a stripe
    // without nulls has no PRESENT stream, so they are only written when a null comes).
    private long _ones;
    private bool _presentWritten;

    /// <summary>The bytes of PRESENT runs the ORC byte encoding writes out per bits all true: 2 per 130 bytes (1040 bits).</summary>
    private const int OnesPerRun = 1040;

    protected OrcColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor)
    {
        Node = node;
        Column = column;
        Compressor = compressor;
        _presentStream = Stream();
        _present = new BooleanRleWriter(_presentStream);
        Stripe = new OrcStatisticsBuilder(node.Statistics);
        File = new OrcStatisticsBuilder(node.Statistics);
    }

    public OrcWriteNode Node { get; }

    /// <summary>The column id (the type's place in the tree, preorder).</summary>
    public int Column { get; }

    protected OrcCompressor Compressor { get; }

    /// <summary>The column's statistics over the stripe being written.</summary>
    public OrcStatisticsBuilder Stripe { get; }

    /// <summary>The column's statistics over the stripes written.</summary>
    public OrcStatisticsBuilder File { get; }

    /// <summary>The column's encoding in the stripe just finished.</summary>
    public OrcEncodingKind Encoding { get; protected set; } = OrcEncodingKind.DirectV2;

    /// <summary>The dictionary's entries in the stripe just finished (dictionary encodings).</summary>
    public int DictionarySize { get; protected set; }

    /// <summary>The children's writers, in column order.</summary>
    public virtual IReadOnlyList<OrcColumnWriter> Children => [];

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
            return bytes;
        }
    }

    /// <summary>A stream of the column, reset with the stripe.</summary>
    protected OrcOutStream Stream()
    {
        var stream = new OrcOutStream(Compressor);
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
    /// whose parents have a value), nulls and values.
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
                foreach (int slot in slots) _present.Write(true);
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
            if (n < slots.Length) Stripe.AddNull();
        }
        WriteValues(array, values[..n]);

        static bool Valid(ReadOnlySpan<byte> bitmap, int bit) => (bitmap[bit >> 3] & (1 << (bit & 7))) != 0;

        // The stripe's first null: the bits before it (all true) are written; from here on bits are written as they come.
        void WriteOnes()
        {
            for (long k = 0; k < _ones; k++) _present.Write(true);
            _ones = 0;
            _presentWritten = true;
        }
    }

    /// <summary>Encodes the values at <paramref name="positions"/> (all of them values, not nulls).</summary>
    protected abstract void WriteValues(IArrowArray array, ReadOnlySpan<int> positions);

    /// <summary>
    /// Ends the stripe: encoders flushed, streams finished and added to <paramref name="streams"/> in the order of
    /// their kinds (PRESENT only when a slot was null), their bytes counted in the statistics; then the children's.
    /// </summary>
    public void FinishStripe(List<OrcStreamOut> streams)
    {
        _present.Flush();
        int first = streams.Count;
        if (Stripe.HasNull) streams.Add(new(OrcStreamKind.Present, Column, _presentStream));
        FinishStreams(streams);
        for (int i = first; i < streams.Count; i++)
        {
            OrcOutStream stream = streams[i].Stream;
            stream.Finish();
            Stripe.AddBytesOnDisk(stream.Length);
        }
        foreach (OrcColumnWriter child in Children) child.FinishStripe(streams);
    }

    /// <summary>Flushes the column's encoders and adds its streams (other than PRESENT) in the order of their kinds.</summary>
    protected abstract void FinishStreams(List<OrcStreamOut> streams);

    /// <summary>After the stripe is written: its statistics merged into the file's, its streams emptied; and the children's.</summary>
    public virtual void ResetStripe()
    {
        File.Merge(Stripe);
        Stripe.Reset();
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
        Stripe.Dispose();
        File.Dispose();
        foreach (OrcColumnWriter child in Children) child.Dispose();
    }

    /// <summary>The writer of column <paramref name="column"/> of <paramref name="schema"/> (and its children's).</summary>
    public static OrcColumnWriter Create(OrcWriteSchema schema, int column, OrcCompressor compressor)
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
            OrcTypeKind.Struct => new StructColumnWriter(node, column, compressor, [.. node.Subtypes.Select(c => Create(schema, c, compressor))]),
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
        _data = Stream();
        _bits = new BooleanRleWriter(_data);
        Encoding = OrcEncodingKind.Direct;
    }

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        var booleans = (BooleanArray)array;
        foreach (int p in positions)
        {
            bool value = booleans.GetValue(p)!.Value;
            _bits.Write(value);
            Stripe.Add(value);
        }
    }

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
        _data = Stream();
        _bytes = new ByteRleWriter(_data);
        Encoding = OrcEncodingKind.Direct;
    }

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        ReadOnlySpan<sbyte> values = ((Int8Array)array).Values;
        foreach (int p in positions)
        {
            _bytes.Write((byte)values[p]);
            Stripe.Add(values[p]);
        }
    }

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
        _data = Stream();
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
                    if (nanos % 1000 != 0) throw Refused($"{TimeSpan.FromTicks(nanos / 100)} has a fraction finer than the microseconds ORC times keep");
                    nanos /= 1000;
                }
                break;
            default:
                throw new ArgumentException($"ORC column '{Node.Path}' was given {array.Data.DataType.Name} values.");
        }
        foreach (long value in longs) _ints.Write(value);
        Stripe.AddIntegers(longs);

        static void Gather<T>(ReadOnlySpan<T> values, ReadOnlySpan<int> positions, Span<long> longs) where T : unmanaged, IBinaryInteger<T>
        {
            for (int i = 0; i < positions.Length; i++) longs[i] = long.CreateTruncating(values[positions[i]]);
        }
    }

    public override void Dispose()
    {
        _longs.Dispose();
        base.Dispose();
    }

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
        _data = Stream();
        Encoding = OrcEncodingKind.Direct;
    }

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        if (array is FloatArray floats)
        {
            ReadOnlySpan<float> values = floats.Values;
            foreach (int p in positions)
            {
                BinaryPrimitives.WriteSingleLittleEndian(_data.GetSpan(4), values[p]);
                _data.Advance(4);
                Stripe.Add(values[p]);
            }
        }
        else
        {
            ReadOnlySpan<double> values = ((DoubleArray)array).Values;
            foreach (int p in positions)
            {
                BinaryPrimitives.WriteDoubleLittleEndian(_data.GetSpan(8), values[p]);
                _data.Advance(8);
                Stripe.Add(values[p]);
            }
        }
    }

    protected override void FinishStreams(List<OrcStreamOut> streams) => streams.Add(new(OrcStreamKind.Data, Column, _data));
}

/// <summary>The bytes of string and binary values, whatever the array's layout (offsets, large offsets, views, fixed size, dictionary).</summary>
internal static class OrcBytes
{
    public static ReadOnlySpan<byte> Of(IArrowArray array, int i) => array is DictionaryArray dictionary
        ? ArrowBytes.Of(dictionary.Dictionary, Index(dictionary.Indices, i))
        : ArrowBytes.Of(array, i);

    private static int Index(IArrowArray indices, int i) => indices switch
    {
        Int8Array a => a.Values[i],
        UInt8Array a => a.Values[i],
        Int16Array a => a.Values[i],
        UInt16Array a => a.Values[i],
        Int32Array a => a.Values[i],
        UInt32Array a => checked((int)a.Values[i]),
        Int64Array a => checked((int)a.Values[i]),
        UInt64Array a => checked((int)a.Values[i]),
        _ => throw new NotSupportedException($"Dictionary indices of type {indices.Data.DataType.Name} are not read."),
    };
}

/// <summary>BINARY: the values' bytes and lengths (DIRECT_V2).</summary>
internal sealed class BinaryColumnWriter : OrcColumnWriter
{
    private readonly OrcOutStream _data, _lengthStream;
    private readonly IntegerRleV2Writer _lengths;

    public BinaryColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _data = Stream();
        _lengthStream = Stream();
        _lengths = Integers(_lengthStream, signed: false);
    }

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        if (array is DictionaryArray)
        {
            foreach (int p in positions) Add(OrcBytes.Of(array, p));
            return;
        }
        var values = new ArrowByteValues(array);
        foreach (int p in positions) Add(values.Get(p));

        void Add(ReadOnlySpan<byte> value)
        {
            _data.Write(value);
            _lengths.Write(value.Length);
            Stripe.AddBinary(value.Length);
        }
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
/// Java judges: when 10000 values came, else when the stripe ends (a stripe without values keeps the dictionary).
/// Values go into a dictionary until the stripe is judged; judged direct, the ones gathered are written out and the
/// rest go straight to the streams.
/// </summary>
internal sealed class StringColumnWriter : OrcColumnWriter
{
    /// <summary>The share of distinct values up to which a stripe's strings are dictionary-encoded (ORC Java's orc.dictionary.key.threshold).</summary>
    public const float DictionaryKeyRatio = 0.8f;

    /// <summary>The values after which the stripe is judged early (ORC Java judges at its first row group, 10000 rows).</summary>
    public const int EarlyCheck = 10_000;

    private readonly OrcOutStream _data, _lengthStream, _dictionaryData;
    private readonly IntegerRleV2Writer _lengths, _indexWriter;
    private readonly ByteArrayDictionary _dictionary = new();
    private readonly NativeArray<int> _indices = new(0);
    private int _count;
    private bool _direct, _judged;

    public StringColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _data = Stream();
        _lengthStream = Stream();
        _dictionaryData = Stream();
        _lengths = Integers(_lengthStream, signed: false);
        _indexWriter = Integers(_data, signed: false);
    }

    public override long PendingBytes => base.PendingBytes + (_direct ? 0 : _dictionary.ByteSize + 4L * _count);

    public override long HeldBytes => base.HeldBytes + _dictionary.ScratchBytes + 4L * _indices.Capacity;

    // Values and their bytes counted per batch; bounds per value while direct, else from the dictionary when it goes.
    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        long bytes = 0;
        if (array is DictionaryArray)
        {
            foreach (int p in positions) bytes += Add(OrcBytes.Of(array, p));
        }
        else
        {
            var values = new ArrowByteValues(array);
            foreach (int p in positions) bytes += Add(values.Get(p));
        }
        Stripe.AddStrings(positions.Length, bytes);

        int Add(ReadOnlySpan<byte> value)
        {
            if (_direct)
            {
                Stripe.AddStringBound(value);
                _data.Write(value);
                _lengths.Write(value.Length);
                return value.Length;
            }
            if (_indices.Capacity <= _count) _indices.Grow(Math.Max(1024, _count * 2), _count);
            _indices[_count++] = _dictionary.GetOrAdd(value);
            if (!_judged && _count >= EarlyCheck)
            {
                _judged = true;
                if (!KeepsDictionary()) GoDirect();
            }
            return value.Length;
        }
    }

    private bool KeepsDictionary() => _count == 0 || (float)_dictionary.Count / _count <= DictionaryKeyRatio;

    // The values gathered written out directly; the rest of the stripe goes straight to the streams.
    private void GoDirect()
    {
        foreach (int index in _indices.AsSpan(0, _count))
        {
            ReadOnlySpan<byte> value = _dictionary[index];
            Stripe.AddStringBound(value);
            _data.Write(value);
            _lengths.Write(value.Length);
        }
        _dictionary.Clear();
        _count = 0;
        _direct = true;
    }

    protected override void FinishStreams(List<OrcStreamOut> streams)
    {
        if (!_direct && !_judged && !KeepsDictionary()) GoDirect();
        if (_direct)
        {
            _lengths.Flush();
            Encoding = OrcEncodingKind.DirectV2;
            DictionarySize = 0;
            streams.Add(new(OrcStreamKind.Data, Column, _data));
            streams.Add(new(OrcStreamKind.Length, Column, _lengthStream));
            return;
        }
        foreach (int index in _indices.AsSpan(0, _count)) _indexWriter.Write(index);
        _indexWriter.Flush();
        // The bounds over the entries, in the order they first came: what the values give in theirs (a value seen
        // before changes no bound: the minimum stays at or below it, the maximum at or above, cut bounds included).
        for (int i = 0; i < _dictionary.Count; i++) Stripe.AddStringBound(_dictionary[i]);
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
    }

    public override void ResetStripe()
    {
        base.ResetStripe();
        _dictionary.Clear();
        _count = 0;
        _direct = _judged = false;
    }

    public override void Dispose()
    {
        _dictionary.Dispose();
        _indices.Dispose();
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
        _secondStream = Stream();
        _nanoStream = Stream();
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
                Stripe.AddTimestamp(millis, nanos % 1_000_000);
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
    internal static (long Stored, long Millis) Split(long seconds, int nanos)
    {
        long millis = seconds * 1000 + nanos / 1_000_000;
        long stored = millis / 1000;
        long statistics = stored * 1000 + nanos / 1_000_000;
        if (statistics < 0 && nanos > 999_999) statistics -= 1000;
        return (stored, statistics);
    }

    /// <summary>Nanoseconds as ORC stores them: trailing zeros past the first two counted in the low 3 bits.</summary>
    internal static long FormatNanos(int nanos)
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

    public DecimalColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor) : base(node, column, compressor)
    {
        _data = Stream();
        _scaleStream = Stream();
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
            Stripe.AddDecimal(unscaled, type.Scale);
        }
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
        Stripe.AddValues(positions.Length);
        // The children of the array's data, not offset by it: slot s of the struct is slot offset + s of each child.
        ArrayData data = array.Data;
        Span<int> slots = Scratch(_childSlots, positions.Length);
        for (int i = 0; i < positions.Length; i++) slots[i] = data.Offset + positions[i];
        for (int f = 0; f < fields.Length; f++) fields[f].Write(ArrowArrayFactory.BuildArray(data.Children[f]), slots);
    }

    /// <summary>Writes the root: every slot of the batch's columns from <paramref name="start"/> on, <paramref name="count"/> of them.</summary>
    public void WriteRoot(RecordBatch batch, int start, int count)
    {
        Span<int> slots = Scratch(_childSlots, count);
        for (int i = 0; i < count; i++) slots[i] = start + i;
        Stripe.AddValues(count);
        for (int f = 0; f < fields.Length; f++) fields[f].Write(batch.Column(f), slots);
    }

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
    private readonly NativeArray<int> _childSlots = new(0);

    public ListColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor, OrcColumnWriter items) : base(node, column, compressor)
    {
        _lengthStream = Stream();
        _lengths = Integers(_lengthStream, signed: false);
        _items = items;
    }

    public override IReadOnlyList<OrcColumnWriter> Children => [_items];

    public override long PendingBytes => base.PendingBytes + _items.PendingBytes;

    public override long HeldBytes => base.HeldBytes + 4L * _childSlots.Capacity + _items.HeldBytes;

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        Span<int> slots = ListColumnWriters.Entries(array, positions, _childSlots, _lengths, Stripe, Node.Path, out IArrowArray items);
        _items.Write(items, slots);
    }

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
    private readonly NativeArray<int> _childSlots = new(0);

    public MapColumnWriter(OrcWriteNode node, int column, OrcCompressor compressor, OrcColumnWriter keys, OrcColumnWriter values) : base(node, column, compressor)
    {
        _lengthStream = Stream();
        _lengths = Integers(_lengthStream, signed: false);
        (_keys, _values) = (keys, values);
    }

    public override IReadOnlyList<OrcColumnWriter> Children => [_keys, _values];

    public override long PendingBytes => base.PendingBytes + _keys.PendingBytes + _values.PendingBytes;

    public override long HeldBytes => base.HeldBytes + 4L * _childSlots.Capacity + _keys.HeldBytes + _values.HeldBytes;

    protected override void WriteValues(IArrowArray array, ReadOnlySpan<int> positions)
    {
        Span<int> slots = ListColumnWriters.Entries(array, positions, _childSlots, _lengths, Stripe, Node.Path, out IArrowArray entries);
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
    /// <paramref name="positions"/>, each list's length written to <paramref name="lengths"/> and counted.
    /// </summary>
    public static Span<int> Entries(IArrowArray array, ReadOnlySpan<int> positions, NativeArray<int> scratch, IntegerRleV2Writer lengths,
        OrcStatisticsBuilder statistics, string path, out IArrowArray entries)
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
