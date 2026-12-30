using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Data.Mapping;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Ordering;

/// <summary>One key of a sort order: its direction and where its nulls go.</summary>
/// <param name="Descending">Whether larger values come first.</param>
/// <param name="NullsFirst">Whether nulls come before the values (else after them).</param>
public readonly record struct SortKey(bool Descending = false, bool NullsFirst = false);

/// <summary>
/// A key column of a batch: a column, or a field nested in structs of it (<paramref name="Fields"/>: the child index
/// at each level). A row is null at the key when the field or a struct above it is.
/// </summary>
/// <param name="Column">The batch's column.</param>
/// <param name="Fields">The child indexes from the column down to the field; null or empty for the column itself.</param>
public readonly record struct OrderColumn(IArrowArray Column, int[]? Fields = null);

/// <summary>Where rows stop following a sort order.</summary>
/// <param name="Row">The row that sorts before the one above it.</param>
/// <param name="Key">The key that orders the two rows wrongly (the keys before it tie).</param>
/// <param name="Previous">The value of the row above at that key, as text.</param>
/// <param name="Value">The row's value at that key, as text.</param>
public readonly record struct OrderBreak(long Row, int Key, string Previous, string Value);

/// <summary>
/// The natural order of Arrow values, by which rows are compared key by key: numbers by value (NaN above every
/// number and equal to itself, -0.0 equal to 0.0), unsigned integers unsigned, decimals by value (one scale per
/// column), dates, times, timestamps and durations by their stored count (one unit per column), booleans false first,
/// strings and binary by their bytes (unsigned, code point order for UTF-8), dictionary-encoded values by their
/// values.
/// </summary>
/// <remarks>
/// Rows are checked a chunk at a time, a key at a time: each key gives two bitmaps over the chunk's pairs of
/// neighbouring rows, the pairs it orders wrongly and those it ties (fixed-width values compared a vector at a time,
/// nulls placed by whole validity words); a later key counts only on the pairs every key before it ties.
/// </remarks>
public static class ArrowOrder
{
    /// <summary>The pairs of rows a chunk compares (64 bitmap words).</summary>
    private const int ChunkPairs = 4096;

    /// <summary>The rows a chunk checks (callers deciding whether a check is worth a thread of its own count in them).</summary>
    internal const int SegmentRows = ChunkPairs;

    /// <summary>Whether values of <paramref name="type"/> have an order here.</summary>
    public static bool CanOrder(IArrowType type) => type switch
    {
        DictionaryType d => CanOrder(d.ValueType),
        Int8Type or Int16Type or Int32Type or Int64Type or UInt8Type or UInt16Type or UInt32Type or UInt64Type => true,
        HalfFloatType or FloatType or DoubleType => true,
        Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type => true,
        Date32Type or Date64Type or Time32Type or Time64Type or TimestampType or DurationType => true,
        BooleanType => true,
        StringType or LargeStringType or StringViewType or BinaryType or LargeBinaryType or BinaryViewType or FixedSizeBinaryType => true,
        _ => false,
    };

    /// <summary>
    /// The type of the key a column's <paramref name="fields"/> reach (structs gone through); null when a level is no
    /// struct or has no such child.
    /// </summary>
    public static IArrowType? KeyType(IArrowType column, ReadOnlySpan<int> fields)
    {
        IArrowType type = column;
        foreach (int f in fields)
        {
            if (type is not StructType s || (uint)f >= (uint)s.Fields.Count) return null;
            type = s.Fields[f].DataType;
        }
        return type;
    }

    /// <summary>
    /// The first row of <paramref name="start"/> .. +<paramref name="count"/> that sorts before the row above it by
    /// <paramref name="keys"/> in <paramref name="order"/>, -1 when the rows follow the order (ties are in order).
    /// </summary>
    /// <param name="keys">The key columns.</param>
    /// <param name="order">Each key's direction and place of nulls.</param>
    /// <param name="start">The first row.</param>
    /// <param name="count">The rows checked.</param>
    /// <param name="key">The key that orders that row wrongly.</param>
    /// <exception cref="ArgumentException">The keys and their order differ in number.</exception>
    /// <exception cref="NotSupportedException">A key's values have no order here (<see cref="CanOrder"/>).</exception>
    public static int FirstOutOfOrder(ReadOnlySpan<OrderColumn> keys, ReadOnlySpan<SortKey> order, int start, int count, out int key)
    {
        if (keys.Length != order.Length) throw new ArgumentException("Every key needs its order.", nameof(order));
        key = -1;
        if (count < 2) return -1;
        return FirstOutOfOrder(Columns(keys), [.. order], start, count, out key);
    }

    /// <summary>The same over a batch's key columns made already (<see cref="Columns"/>).</summary>
    internal static int FirstOutOfOrder(Column[] columns, SortKey[] order, int start, int count, out int key)
    {
        key = -1;
        if (count < 2) return -1;
        foreach (Column column in columns) column.RowsChecked = count;
        return Chunks(columns, order, start, count, out key);
    }

    /// <summary>The rows checked chunk by chunk, key by key (see the remarks).</summary>
    private static int Chunks(Column[] columns, SortKey[] order, int start, int count, out int key)
    {
        Span<ulong> active = stackalloc ulong[ChunkPairs / 64], bad = stackalloc ulong[ChunkPairs / 64], tie = stackalloc ulong[ChunkPairs / 64];
        for (int a = start + 1; a < start + count; a += ChunkPairs)
        {
            int n = Math.Min(ChunkPairs, start + count - a), words = (n + 63) >> 6;
            int best = int.MaxValue, bestKey = -1;
            for (int k = 0; k < columns.Length; k++)
            {
                bool ties = k + 1 < columns.Length;
                columns[k].Pairs(a, n, order[k], bad, tie, ties);
                for (int w = 0; w < words; w++)
                {
                    ulong found = k == 0 ? bad[w] : active[w] & bad[w];
                    if (found == 0) continue;
                    int p = (w << 6) + BitOperations.TrailingZeroCount(found);
                    if (p < best) (best, bestKey) = (p, k);
                    break;
                }
                if (!ties) break;
                bool any = false;
                for (int w = 0; w < words; w++)
                {
                    active[w] = k == 0 ? tie[w] : active[w] & tie[w];
                    any |= active[w] != 0;
                }
                if (!any) break; // no pair left for later keys to order
            }
            if (best != int.MaxValue)
            {
                key = bestKey;
                return a + best;
            }
        }
        key = -1;
        return -1;
    }

    /// <summary>
    /// How row <paramref name="a"/> of keys <paramref name="x"/> compares with row <paramref name="b"/> of keys
    /// <paramref name="y"/> (columns of the same types) in <paramref name="order"/>: negative before, 0 tied, positive after.
    /// </summary>
    /// <param name="x">The first row's key columns.</param>
    /// <param name="a">The row of <paramref name="x"/>.</param>
    /// <param name="y">The second row's key columns.</param>
    /// <param name="b">The row of <paramref name="y"/>.</param>
    /// <param name="order">Each key's direction and place of nulls.</param>
    /// <param name="key">The first key that does not tie (-1 when all do).</param>
    public static int Compare(ReadOnlySpan<OrderColumn> x, int a, ReadOnlySpan<OrderColumn> y, int b, ReadOnlySpan<SortKey> order, out int key)
    {
        if (x.Length != order.Length || y.Length != order.Length) throw new ArgumentException("Every key needs its order.", nameof(order));
        Column[] left = Columns(x), right = Columns(y);
        for (int k = 0; k < left.Length; k++)
        {
            int sign = Compare(left[k], a, right[k], b, order[k]);
            if (sign != 0)
            {
                key = k;
                return sign;
            }
        }
        key = -1;
        return 0;
    }

    /// <summary>The value of row <paramref name="row"/> at a key, as text for messages.</summary>
    public static string Format(OrderColumn key, int row)
    {
        Column column = Column.Of(key);
        if (column.IsNull(row)) return "null";
        return column.Format(row);
    }

    /// <summary>
    /// A value of a key's field kept as <see cref="Column.Keep"/> keeps it, as text for messages (a one-row array of
    /// <paramref name="type"/> made of the bytes: only when a message needs it).
    /// </summary>
    internal static string FormatKept(IArrowType type, ReadOnlySpan<byte> bytes)
    {
        ArrayData data = type switch
        {
            DictionaryType d => ArrowArrayFactory.BuildArray(Kept(d.ValueType, bytes)).Data,
            _ => Kept(type, bytes),
        };
        return Column.Leaf(ArrowArrayFactory.BuildArray(data)).Format(0);

        static ArrayData Kept(IArrowType type, ReadOnlySpan<byte> bytes) => type switch
        {
            StringType or LargeStringType or StringViewType => Offsets(StringType.Default, bytes),
            BinaryType or LargeBinaryType or BinaryViewType => Offsets(BinaryType.Default, bytes),
            _ => new ArrayData(type, 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes.ToArray())]),
        };

        static ArrayData Offsets(IArrowType type, ReadOnlySpan<byte> bytes) =>
            new(type, 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer((byte[])[0, 0, 0, 0, .. BitConverter.GetBytes(bytes.Length)]), new ArrowBuffer(bytes.ToArray())]);
    }

    /// <summary>An array of two values kept as <see cref="Column.Keep"/> keeps them (null for a null), of a type that is no dictionary: texts and binaries with 32-bit offsets, others in their own type.</summary>
    internal static IArrowArray OfKept(IArrowType type, byte[]? first, byte[]? second)
    {
        int nulls = (first is null ? 1 : 0) + (second is null ? 1 : 0);
        var validity = new ArrowBuffer((byte[])[(byte)((first is null ? 0 : 1) | (second is null ? 0 : 2))]);
        byte[] a = first ?? [], b = second ?? [];
        ArrayData data = type switch
        {
            StringType or LargeStringType or StringViewType => Offsets(StringType.Default),
            BinaryType or LargeBinaryType or BinaryViewType => Offsets(BinaryType.Default),
            BooleanType => new(type, 2, nulls, 0, [validity, new ArrowBuffer((byte[])[(byte)((a is [1] ? 1 : 0) | (b is [1] ? 2 : 0))])]),
            _ => new(type, 2, nulls, 0, [validity, new ArrowBuffer((byte[])[.. a, .. first is null ? new byte[b.Length] : [], .. b, .. second is null ? new byte[a.Length] : []])]),
        };
        if (nulls == 2 && data.DataType is not (StringType or BinaryType or BooleanType)) data.Buffers[1] = new ArrowBuffer(new byte[2 * 32]); // (no width is wider)
        return ArrowArrayFactory.BuildArray(data);

        ArrayData Offsets(IArrowType kind) =>
            new(kind, 2, nulls, 0, [validity, new ArrowBuffer((byte[])[0, 0, 0, 0, .. BitConverter.GetBytes(a.Length), .. BitConverter.GetBytes(a.Length + b.Length)]), new ArrowBuffer((byte[])[.. a, .. b])]);
    }

    /// <summary>
    /// The keys' columns. Each finds the addresses of its buffers once, here, and reads rows by them: those of native memory
    /// (<see cref="INativeMemory"/>) as they are, the others through <paramref name="pins"/> where given (which must then outlive the
    /// columns, as the arrays must); a buffer without an address is read through its array as ever, to the same result.
    /// </summary>
    internal static Column[] Columns(ReadOnlySpan<OrderColumn> keys, Pins? pins = null)
    {
        var columns = new Column[keys.Length];
        for (int k = 0; k < keys.Length; k++) columns[k] = Column.Of(keys[k], pins);
        return columns;
    }

    /// <summary>How two rows compare at one key.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int Compare(Column x, int a, Column y, int b, SortKey order)
    {
        bool aNull = x.IsNull(a), bNull = y.IsNull(b);
        if (aNull || bNull)
        {
            if (aNull && bNull) return 0;
            return aNull == order.NullsFirst ? -1 : 1;
        }
        int sign = x.CompareValues(a, y, b);
        return order.Descending ? -sign : sign;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void Set(Span<ulong> bits, int j) => bits[j >> 6] |= 1UL << (j & 63);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsSet(ReadOnlySpan<ulong> bits, int j) => (bits[j >> 6] >> (j & 63) & 1) != 0;

    /// <summary>A key's values in one batch: the field's array, the structs above it, and where its rows lie in it.</summary>
    /// <remarks>
    /// Read by many threads at once: nothing of it is written once it is made, but what a dictionary learns of its values' order
    /// (the same from every thread).
    /// </remarks>
    internal abstract unsafe class Column
    {
        private readonly byte* _validity; // the field array's validity by address, where it may hold nulls and is read so
        private readonly long _validityBit; // the bit of the array's index 0 in it
        private readonly bool _directNulls; // the array's own validity alone says which index is null, and is read by address (or there are no nulls)
        private StructArray[] _parents = [];
        private int[] _parentShifts = [];
        private bool _nulls; // whether a row may be null at the key (the field's or a struct's validity, or a dictionary's null values)
        protected int Shift { get; private set; } // the field array's index of the column's row 0

        /// <summary>How many rows are checked (a dictionary's values are looked over only when they are no more).</summary>
        public int RowsChecked { get; set; } = int.MaxValue;


        public static Column Of(OrderColumn key, Pins? pins = null)
        {
            IArrowArray array = key.Column;
            List<StructArray> parents = [];
            List<int> shifts = [];
            int shift = 0;
            foreach (int f in key.Fields ?? [])
            {
                if (array is not StructArray s || (uint)f >= (uint)s.Fields.Count)
                    throw new ArgumentException($"The key's field {f} does not lie in a struct.", nameof(key));
                parents.Add(s);
                shifts.Add(shift);
                shift += s.Offset; // its children's data is not sliced with it (StructArray.Fields is: not taken)
                array = ArrowArrayFactory.BuildArray(s.Data.Children[f]);
            }
            Column column = Leaf(array, pins);
            column._parents = [.. parents];
            column._parentShifts = [.. shifts];
            column.Shift = shift;
            column._nulls = column.LeafNulls || parents.Any(p => p.NullCount > 0);
            return column;
        }

        public static Column Leaf(IArrowArray array, Pins? pins = null) => array switch
        {
            Int8Array a => new Numbers<sbyte>(a, pins),
            Int16Array a => new Numbers<short>(a, pins),
            Int32Array a => new Numbers<int>(a, pins),
            Int64Array a => new Numbers<long>(a, pins),
            UInt8Array a => new Numbers<byte>(a, pins),
            UInt16Array a => new Numbers<ushort>(a, pins),
            UInt32Array a => new Numbers<uint>(a, pins),
            UInt64Array a => new Numbers<ulong>(a, pins),
            Date32Array a => new Numbers<int>(a, pins),
            Date64Array a => new Numbers<long>(a, pins),
            Time32Array a => new Numbers<int>(a, pins),
            Time64Array a => new Numbers<long>(a, pins),
            TimestampArray a => new Numbers<long>(a, pins),
            DurationArray a => new Numbers<long>(a, pins),
            Decimal32Array a => new Numbers<int>(a, pins),
            Decimal64Array a => new Numbers<long>(a, pins),
            HalfFloatArray a => new Halves(a, pins),
            FloatArray a => new Floats<float>(a, pins),
            DoubleArray a => new Floats<double>(a, pins),
            Decimal128Array a => new Wide(a, 16, pins),
            Decimal256Array a => new Wide(a, 32, pins),
            BooleanArray a => new Booleans(a, pins),
            BinaryArray a => new OffsetBytes(a, pins), // StringArray too
            LargeBinaryArray a => new LargeOffsetBytes(a, pins),
            BinaryViewArray a => new ViewBytes(a, pins), // StringViewArray too
            FixedSizeBinaryArray a => new FixedBytes(a, ((FixedSizeBinaryType)a.Data.DataType).ByteWidth, pins),
            DictionaryArray a => new Dictionary(a, pins),
            _ => throw new NotSupportedException($"Values of type {array.Data.DataType.Name} have no order here."),
        };

        /// <param name="array">The field's array.</param>
        /// <param name="pins">Holds the buffers that are not native memory in place; null: those are read through the array.</param>
        /// <param name="ownNulls">Whether the array's validity alone says which index is null (a dictionary's values may be null too).</param>
        protected Column(IArrowArray array, Pins? pins, bool ownNulls = true)
        {
            Array = array;
            Rows = array.Length;
            if (!ownNulls) return;
            ArrayData data = array.Data;
            if (array.NullCount == 0)
            {
                _directNulls = true;
                return;
            }
            if (data.Buffers.Length == 0) return;
            byte* validity = Address(data.Buffers[0], pins);
            if (validity == null || data.Buffers[0].Length < ((long)data.Offset + data.Length + 7) >> 3) return;
            _validity = validity;
            _validityBit = data.Offset;
            _directNulls = true;
        }

        protected IArrowArray Array { get; }

        /// <summary>The indexes of the field's array.</summary>
        protected int Rows { get; }

        /// <summary>Whether rows are read by the addresses of the array's buffers (their nulls and their values), not through the array: for the kinds that can be.</summary>
        public virtual bool ByAddress => false;

        /// <summary>Whether a row's being null is read by address (or no index is null).</summary>
        protected bool NullsByAddress => _directNulls;

        /// <summary>Where <paramref name="buffer"/> lies, when that is known for as long as the column is used: native memory, or held in place by <paramref name="pins"/>; else null (an empty buffer too).</summary>
        protected static byte* Address(ArrowBuffer buffer, Pins? pins) => AddressOf(buffer, pins);

        internal static byte* AddressOf(ArrowBuffer buffer, Pins? pins)
        {
            if (pins is not null) return pins.Pin(buffer);
            return Pins.TryNative(buffer, out byte* address) ? address : null;
        }

        protected static ArgumentOutOfRangeException Outside(int i, int rows) => new("row", $"Index {i} lies outside the {rows} values of a key's array.");


        /// <summary>Whether the field's own array may hold nulls.</summary>
        protected virtual bool LeafNulls => Array.NullCount > 0;

        /// <summary>Whether the column's row <paramref name="row"/> is null at the key.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool IsNull(int row)
        {
            if (_parents.Length != 0 && ParentNull(row)) return true;
            int i = row + Shift;
            if (!_directNulls) return IsNullAt(i);
            if ((uint)i >= (uint)Rows) throw Outside(i, Rows);
            if (_validity == null) return false;
            long bit = _validityBit + i;
            return (_validity[bit >> 3] >> (int)(bit & 7) & 1) == 0;
        }

        private bool ParentNull(int row)
        {
            for (int p = 0; p < _parents.Length; p++)
            {
                if (_parents[p].IsNull(row + _parentShifts[p])) return true;
            }
            return false;
        }

        /// <summary>Whether index <paramref name="i"/> of the field's array is null.</summary>
        protected virtual bool IsNullAt(int i) => Array.IsNull(i);

        /// <summary>Compares the (non-null) values of rows <paramref name="a"/> and <paramref name="b"/> of <paramref name="other"/>.</summary>
        public int CompareValues(int a, Column other, int b) => CompareAt(a + Shift, other, b + other.Shift);

        /// <summary>Compares the values at indexes of the field arrays (of a column of the same type).</summary>
        public abstract int CompareAt(int i, Column other, int j);

        /// <summary>The type of the field's array.</summary>
        public IArrowType FieldType => Array.Data.DataType;

        /// <summary>The (non-null) value of row <paramref name="row"/> as bytes into <paramref name="into"/> (grown as needed); their length.</summary>
        public int Keep(int row, NativeArray<byte> into) => KeepAt(row + Shift, into);

        /// <summary>How a value kept by <see cref="Keep"/> compares with the (non-null) value of row <paramref name="row"/> (the same type).</summary>
        public int CompareKept(ReadOnlySpan<byte> kept, int row) => CompareKeptAt(kept, row + Shift);

        /// <summary><see cref="Keep"/> at an index of the field's array.</summary>
        public abstract int KeepAt(int i, NativeArray<byte> into);

        /// <summary><see cref="CompareKept"/> at an index of the field's array.</summary>
        public abstract int CompareKeptAt(ReadOnlySpan<byte> kept, int i);

        /// <summary>Keeps bytes (the fixed-width kinds' value as stored).</summary>
        protected static int Put(ReadOnlySpan<byte> bytes, NativeArray<byte> into)
        {
            into.Reserve(Math.Max(1, bytes.Length));
            bytes.CopyTo(into.Span);
            return bytes.Length;
        }

        public string Format(int row) => FormatAt(row + Shift);

        protected virtual string FormatAt(int i) => Array.FormatValue(i);

        /// <summary>
        /// The pairs of rows (r - 1, r) for r in <paramref name="first"/> .. +<paramref name="n"/>, bit r - first: in
        /// <paramref name="bad"/> those the key orders wrongly, in <paramref name="tie"/> (with <paramref name="ties"/>)
        /// those it ties; bits from <paramref name="n"/> on cleared.
        /// </summary>
        public void Pairs(int first, int n, SortKey key, Span<ulong> bad, Span<ulong> tie, bool ties)
        {
            int words = (n + 63) >> 6;
            bad = bad[..words];
            tie = tie[..words];
            bad.Clear();
            if (ties) tie.Clear();
            if (!_nulls)
            {
                ValuePairs(first + Shift, n, key.Descending, bad, tie, ties, default);
            }
            else
            {
                Span<ulong> current = stackalloc ulong[words], previous = stackalloc ulong[words], both = stackalloc ulong[words];
                Valid(first, current);
                Valid(first - 1, previous);
                for (int w = 0; w < words; w++) both[w] = current[w] & previous[w];
                ValuePairs(first + Shift, n, key.Descending, bad, tie, ties, both);
                for (int w = 0; w < words; w++)
                {
                    ulong c = current[w], p = previous[w], b = both[w];
                    // A value then a null is wrong with nulls first, a null then a value with nulls last; two nulls tie.
                    bad[w] = bad[w] & b | (key.NullsFirst ? p & ~c : ~p & c);
                    if (ties) tie[w] = tie[w] & b | ~p & ~c;
                }
            }
            if ((n & 63) != 0)
            {
                ulong keep = (1UL << (n & 63)) - 1;
                bad[words - 1] &= keep;
                if (ties) tie[words - 1] &= keep;
            }
        }

        /// <summary>Whether each row from <paramref name="first"/> holds a value at the key, a bit per row.</summary>
        private void Valid(int first, Span<ulong> words)
        {
            LeafValid(first + Shift, words);
            for (int p = 0; p < _parents.Length; p++)
            {
                ArrayData data = _parents[p].Data;
                if (data.NullCount == 0) continue;
                ReadOnlySpan<byte> validity = data.Buffers[0].Span;
                long bit = data.Offset + first + _parentShifts[p];
                for (int w = 0; w < words.Length; w++) words[w] &= Bits.Word(validity, bit + 64L * w);
            }
        }

        /// <summary>Whether each index of the field's array from <paramref name="first"/> holds a value, a bit per index.</summary>
        protected virtual void LeafValid(int first, Span<ulong> words)
        {
            ArrayData data = Array.Data;
            if (data.NullCount == 0 || data.Buffers[0].IsEmpty)
            {
                words.Fill(ulong.MaxValue);
                return;
            }
            ReadOnlySpan<byte> validity = data.Buffers[0].Span;
            for (int w = 0; w < words.Length; w++) words[w] = Bits.Word(validity, data.Offset + first + 64L * w);
        }

        /// <summary>Whether <see cref="ValuePairs"/> is a loop of the kind's own over the values; else each pair takes a call (<see cref="CompareAt"/>).</summary>
        public virtual bool PairsAtOnce => true;

        /// <summary>
        /// The pairs of indexes (i - 1, i) of the field's array for i in <paramref name="first"/> .. +<paramref name="n"/>
        /// whose values are out of order (larger first, or with <paramref name="descending"/> smaller first) into
        /// <paramref name="bad"/> and tied into <paramref name="tie"/>; pairs not in <paramref name="both"/> (when
        /// given) are not looked at (their bits are cleared after).
        /// </summary>
        public virtual void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both)
        {
            for (int j = 0; j < n; j++)
            {
                if (!both.IsEmpty && !IsSet(both, j)) continue;
                int sign = CompareAt(first + j - 1, this, first + j);
                if (descending) sign = -sign;
                if (sign > 0) Set(bad, j);
                else if (sign == 0 && ties) Set(tie, j);
            }
        }
    }

    /// <summary>Integers, and values stored as integers (dates, times, timestamps, durations, small decimals).</summary>
    private sealed unsafe class Numbers<T>(IArrowArray array, Pins? pins) : Column(array, pins) where T : unmanaged, INumber<T>
    {
        private readonly T* _values = (T*)ValuesAddress(array, sizeof(T), pins); // index 0's, where read by address

        public override bool ByAddress => NullsByAddress && (_values != null || Rows == 0);

        internal ReadOnlySpan<T> Values => _values != null ? new(_values, Rows) : MemoryMarshal.Cast<byte, T>(Array.Data.Buffers[1].Span).Slice(Array.Data.Offset);

        public override int CompareAt(int i, Column other, int j)
        {
            var o = (Numbers<T>)other;
            if (_values == null || o._values == null) return Values[i].CompareTo(o.Values[j]);
            if ((uint)i >= (uint)Rows) throw Outside(i, Rows);
            if ((uint)j >= (uint)o.Rows) throw Outside(j, o.Rows);
            return _values[i].CompareTo(o._values[j]);
        }

        public override int KeepAt(int i, NativeArray<byte> into) => Put(MemoryMarshal.AsBytes(Values.Slice(i, 1)), into);

        public override int CompareKeptAt(ReadOnlySpan<byte> kept, int i) => MemoryMarshal.Read<T>(kept).CompareTo(Values[i]);

        protected override string FormatAt(int i) => ScaleOf(Array.Data.DataType) is int scale and >= -1000
            ? FormatDecimal(BigInteger.CreateTruncating(Values[i]), scale)
            : base.FormatAt(i);

        public override void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both) =>
            NumberPairs(Values, first, n, descending, bad, tie, ties);
    }

    /// <summary>
    /// Where index 0 of an array of values <paramref name="width"/> bytes wide lies (its second buffer, from the array's offset on), when
    /// the buffer has an address (<see cref="Column.Address"/>) and holds every index; else null.
    /// </summary>
    private static unsafe byte* ValuesAddress(IArrowArray array, int width, Pins? pins)
    {
        ArrayData data = array.Data;
        if (data.Buffers.Length < 2) return null;
        byte* address = Column.AddressOf(data.Buffers[1], pins);
        return address != null && data.Buffers[1].Length >= ((long)data.Offset + data.Length) * width ? address + (long)data.Offset * width : null;
    }

    /// <summary>Pairs of fixed-width numbers, a vector at a time (a vector's lanes divide a bitmap word).</summary>
    private static void NumberPairs<T>(ReadOnlySpan<T> values, int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties)
        where T : unmanaged, INumber<T>
    {
        ref T v = ref MemoryMarshal.GetReference(values);
        int j = 0;
        if (Vector256.IsHardwareAccelerated && Vector256<T>.IsSupported)
        {
            for (; j + Vector256<T>.Count <= n; j += Vector256<T>.Count)
            {
                Vector256<T> x = Vector256.LoadUnsafe(ref v, (nuint)(first + j - 1)), y = Vector256.LoadUnsafe(ref v, (nuint)(first + j));
                Vector256<T> wrong = descending ? Vector256.LessThan(x, y) : Vector256.GreaterThan(x, y);
                bad[j >> 6] |= (ulong)Vector256.ExtractMostSignificantBits(wrong) << (j & 63);
                if (ties) tie[j >> 6] |= (ulong)Vector256.ExtractMostSignificantBits(Vector256.Equals(x, y)) << (j & 63);
            }
        }
        else if (Vector128.IsHardwareAccelerated && Vector128<T>.IsSupported)
        {
            for (; j + Vector128<T>.Count <= n; j += Vector128<T>.Count)
            {
                Vector128<T> x = Vector128.LoadUnsafe(ref v, (nuint)(first + j - 1)), y = Vector128.LoadUnsafe(ref v, (nuint)(first + j));
                Vector128<T> wrong = descending ? Vector128.LessThan(x, y) : Vector128.GreaterThan(x, y);
                bad[j >> 6] |= (ulong)Vector128.ExtractMostSignificantBits(wrong) << (j & 63);
                if (ties) tie[j >> 6] |= (ulong)Vector128.ExtractMostSignificantBits(Vector128.Equals(x, y)) << (j & 63);
            }
        }
        for (; j < n; j++)
        {
            T x = Unsafe.Add(ref v, first + j - 1), y = Unsafe.Add(ref v, first + j);
            if (descending ? x < y : x > y) Set(bad, j);
            else if (ties && x == y) Set(tie, j);
        }
    }

    /// <summary>FLOAT and DOUBLE: NaN above every number and equal to itself, -0.0 equal to 0.0.</summary>
    private sealed unsafe class Floats<T>(IArrowArray array, Pins? pins) : Column(array, pins) where T : unmanaged, IFloatingPoint<T>
    {
        private readonly T* _values = (T*)ValuesAddress(array, sizeof(T), pins); // index 0's, where read by address

        public override bool ByAddress => NullsByAddress && (_values != null || Rows == 0);

        private ReadOnlySpan<T> Values => _values != null ? new(_values, Rows) : MemoryMarshal.Cast<byte, T>(Array.Data.Buffers[1].Span).Slice(Array.Data.Offset);

        public override int CompareAt(int i, Column other, int j)
        {
            var o = (Floats<T>)other;
            if (_values == null || o._values == null) return CompareFloats(Values[i], o.Values[j]);
            if ((uint)i >= (uint)Rows) throw Outside(i, Rows);
            if ((uint)j >= (uint)o.Rows) throw Outside(j, o.Rows);
            return CompareFloats(_values[i], o._values[j]);
        }

        public override int KeepAt(int i, NativeArray<byte> into) => Put(MemoryMarshal.AsBytes(Values.Slice(i, 1)), into);

        public override int CompareKeptAt(ReadOnlySpan<byte> kept, int i) => CompareFloats(MemoryMarshal.Read<T>(kept), Values[i]);

        public override void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both)
        {
            ref T v = ref MemoryMarshal.GetReference(Values);
            int j = 0;
            if (Vector256.IsHardwareAccelerated && Vector256<T>.IsSupported)
            {
                for (; j + Vector256<T>.Count <= n; j += Vector256<T>.Count)
                {
                    Vector256<T> x = Vector256.LoadUnsafe(ref v, (nuint)(first + j - 1)), y = Vector256.LoadUnsafe(ref v, (nuint)(first + j));
                    Vector256<T> xNaN = ~Vector256.Equals(x, x), yNaN = ~Vector256.Equals(y, y);
                    Vector256<T> wrong = descending ? Vector256.LessThan(x, y) | Vector256.AndNot(yNaN, xNaN) : Vector256.GreaterThan(x, y) | Vector256.AndNot(xNaN, yNaN);
                    bad[j >> 6] |= (ulong)Vector256.ExtractMostSignificantBits(wrong) << (j & 63);
                    if (ties) tie[j >> 6] |= (ulong)Vector256.ExtractMostSignificantBits(Vector256.Equals(x, y) | xNaN & yNaN) << (j & 63);
                }
            }
            else if (Vector128.IsHardwareAccelerated && Vector128<T>.IsSupported)
            {
                for (; j + Vector128<T>.Count <= n; j += Vector128<T>.Count)
                {
                    Vector128<T> x = Vector128.LoadUnsafe(ref v, (nuint)(first + j - 1)), y = Vector128.LoadUnsafe(ref v, (nuint)(first + j));
                    Vector128<T> xNaN = ~Vector128.Equals(x, x), yNaN = ~Vector128.Equals(y, y);
                    Vector128<T> wrong = descending ? Vector128.LessThan(x, y) | Vector128.AndNot(yNaN, xNaN) : Vector128.GreaterThan(x, y) | Vector128.AndNot(xNaN, yNaN);
                    bad[j >> 6] |= (ulong)Vector128.ExtractMostSignificantBits(wrong) << (j & 63);
                    if (ties) tie[j >> 6] |= (ulong)Vector128.ExtractMostSignificantBits(Vector128.Equals(x, y) | xNaN & yNaN) << (j & 63);
                }
            }
            for (; j < n; j++)
            {
                int sign = CompareFloats(Unsafe.Add(ref v, first + j - 1), Unsafe.Add(ref v, first + j));
                if (descending) sign = -sign;
                if (sign > 0) Set(bad, j);
                else if (sign == 0 && ties) Set(tie, j);
            }
        }
    }

    /// <summary>The scale of a decimal type; int.MinValue for other types.</summary>
    private static int ScaleOf(IArrowType type) => type switch
    {
        Decimal32Type d => d.Scale,
        Decimal64Type d => d.Scale,
        Decimal128Type d => d.Scale,
        Decimal256Type d => d.Scale,
        _ => int.MinValue,
    };

    /// <summary>A decimal's text from its unscaled value: digits, the point <paramref name="scale"/> from the right (zeros added for a negative scale).</summary>
    private static string FormatDecimal(BigInteger unscaled, int scale) => Text.DecimalText.Format(unscaled, scale, strip: false);

    private static int CompareFloats<T>(T x, T y) where T : IFloatingPoint<T>
    {
        if (x < y) return -1;
        if (x > y) return 1;
        if (x == y) return 0; // -0.0 equal to 0.0
        bool xNaN = T.IsNaN(x), yNaN = T.IsNaN(y);
        return xNaN == yNaN ? 0 : xNaN ? 1 : -1; // NaN above every number
    }

    /// <summary>FLOAT16, compared one by one (no vectors of halves).</summary>
    private sealed class Halves(IArrowArray array, Pins? pins) : Column(array, pins)
    {
        public override bool PairsAtOnce => false;

        private ReadOnlySpan<Half> Values => MemoryMarshal.Cast<byte, Half>(Array.Data.Buffers[1].Span).Slice(Array.Data.Offset);

        public override int CompareAt(int i, Column other, int j) => CompareFloats(Values[i], ((Halves)other).Values[j]);

        public override int KeepAt(int i, NativeArray<byte> into) => Put(MemoryMarshal.AsBytes(Values.Slice(i, 1)), into);

        public override int CompareKeptAt(ReadOnlySpan<byte> kept, int i) => CompareFloats(MemoryMarshal.Read<Half>(kept), Values[i]);
    }

    /// <summary>Decimals of 16 or 32 bytes (little-endian two's complement).</summary>
    private sealed class Wide(IArrowArray array, int width, Pins? pins) : Column(array, pins)
    {
        public override bool PairsAtOnce => width == 16;

        private ReadOnlySpan<byte> Value(int i) => Array.Data.Buffers[1].Span.Slice((Array.Data.Offset + i) * width, width);

        public override int CompareAt(int i, Column other, int j) => Compare(Value(i), ((Wide)other).Value(j));

        public override int KeepAt(int i, NativeArray<byte> into) => Put(Value(i), into);

        public override int CompareKeptAt(ReadOnlySpan<byte> kept, int i) => Compare(kept[..width], Value(i));

        // Exactly (38 or 76 digits pass what System.Decimal holds).
        protected override string FormatAt(int i) => FormatDecimal(new BigInteger(Value(i), isUnsigned: false, isBigEndian: false), ScaleOf(Array.Data.DataType));

        public override void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both)
        {
            if (width != 16)
            {
                base.ValuePairs(first, n, descending, bad, tie, ties, both);
                return;
            }
            // Numbers of 16 bytes, read as such (what lies under a null too: its bits are cleared after).
            ReadOnlySpan<Int128> values = MemoryMarshal.Cast<byte, Int128>(Array.Data.Buffers[1].Span).Slice(Array.Data.Offset);
            for (int j = 0; j < n; j++)
            {
                Int128 x = values[first + j - 1], y = values[first + j];
                if (descending ? x < y : x > y) Set(bad, j);
                else if (ties && x == y) Set(tie, j);
            }
        }

        private int Compare(ReadOnlySpan<byte> x, ReadOnlySpan<byte> y)
        {
            // The most significant half signed, the rest unsigned, from the top.
            int top = width - 16;
            int sign = BinaryPrimitives.ReadInt128LittleEndian(x[top..]).CompareTo(BinaryPrimitives.ReadInt128LittleEndian(y[top..]));
            if (sign != 0 || width == 16) return sign;
            return BinaryPrimitives.ReadUInt128LittleEndian(x).CompareTo(BinaryPrimitives.ReadUInt128LittleEndian(y));
        }
    }

    /// <summary>Booleans, false first: compared a bitmap word at a time.</summary>
    private sealed class Booleans(BooleanArray array, Pins? pins) : Column(array, pins)
    {
        public override int CompareAt(int i, Column other, int j) => array.GetValue(i)!.Value.CompareTo(((Booleans)other).Get(j));

        private bool Get(int j) => array.GetValue(j)!.Value;

        public override int KeepAt(int i, NativeArray<byte> into) => Put([(byte)(Get(i) ? 1 : 0)], into);

        public override int CompareKeptAt(ReadOnlySpan<byte> kept, int i) => (kept[0] != 0).CompareTo(Get(i));

        public override void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both)
        {
            ReadOnlySpan<byte> values = Array.Data.Buffers[1].Span;
            long bit = Array.Data.Offset + first;
            for (int w = 0; w < bad.Length; w++)
            {
                ulong p = Bits.Word(values, bit + 64L * w - 1), c = Bits.Word(values, bit + 64L * w);
                bad[w] = descending ? ~p & c : p & ~c; // true then false, ascending
                if (ties) tie[w] = ~(p ^ c);
            }
        }
    }

    /// <summary>Strings and binaries: their bytes, unsigned. Pairs holding a null are not looked at (a view there may point anywhere).</summary>
    private abstract class Bytes(IArrowArray array, Pins? pins) : Column(array, pins)
    {
        protected abstract ReadOnlySpan<byte> Get(int i);

        public override int CompareAt(int i, Column other, int j) => Math.Sign(AdjacentBytes.Compare(Get(i), ((Bytes)other).Get(j)));

        public override int KeepAt(int i, NativeArray<byte> into) => Put(Get(i), into);

        public override int CompareKeptAt(ReadOnlySpan<byte> kept, int i) => Math.Sign(AdjacentBytes.Compare(kept, Get(i)));

        public override void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both)
        {
            for (int j = 0; j < n; j++)
            {
                if (!both.IsEmpty && !IsSet(both, j)) continue;
                int sign = AdjacentBytes.Compare(Get(first + j - 1), Get(first + j));
                if (descending) sign = -sign;
                if (sign > 0) Set(bad, j);
                else if (sign == 0 && ties) Set(tie, j);
            }
        }
    }

    /// <summary>Strings and binaries with int offsets: their pairs by <see cref="AdjacentBytes.Order"/> (offsets checked; nulls' bits cleared after).</summary>
    private sealed class OffsetBytes(BinaryArray array, Pins? pins) : Bytes(array, pins)
    {
        protected override ReadOnlySpan<byte> Get(int i) => array.GetBytes(i);

        public override void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both)
        {
            ReadOnlySpan<int> offsets = array.ValueOffsets.Slice(first - 1, n + 2);
            ReadOnlySpan<byte> data = array.ValueBuffer.Span;
            if (AdjacentBytes.ValidOffsets(data, offsets)) AdjacentBytes.OrderChecked(data, offsets, descending, bad, tie, ties);
            else base.ValuePairs(first, n, descending, bad, tie, ties, both); // offsets out of the data: checked reads, nulls passed over
        }
    }

    /// <summary>Strings and binaries with long offsets: each pair's bytes sliced from the data (checked), compared where they first differ.</summary>
    private sealed class LargeOffsetBytes(LargeBinaryArray array, Pins? pins) : Bytes(array, pins)
    {
        protected override ReadOnlySpan<byte> Get(int i) => array.GetBytes(i);

        public override void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both)
        {
            ReadOnlySpan<long> offsets = array.ValueOffsets.Slice(first - 1, n + 2);
            ReadOnlySpan<byte> data = array.ValueBuffer.Span;
            ReadOnlySpan<byte> previous = data[checked((int)offsets[0])..checked((int)offsets[1])];
            for (int j = 0; j < n; j++)
            {
                ReadOnlySpan<byte> current = data[checked((int)offsets[j + 1])..checked((int)offsets[j + 2])];
                if (both.IsEmpty || IsSet(both, j))
                {
                    int sign = AdjacentBytes.Compare(previous, current);
                    if (descending) sign = -sign;
                    if (sign > 0) Set(bad, j);
                    else if (sign == 0 && ties) Set(tie, j);
                }
                previous = current;
            }
        }
    }

    /// <summary>
    /// String and binary views: each row's bytes found once (inline, or in its data buffer: buffer, offset and length
    /// checked against it), then each pair compared where they first differ (<see cref="AdjacentBytes.CommonPrefix(ref byte, ref byte, int)"/>).
    /// </summary>
    private sealed unsafe class ViewBytes : Bytes
    {
        private readonly BinaryViewArray _array;
        private readonly byte* _views; // index 0's view, where the views and every data buffer are read by address
        private readonly (nint Start, int Length)[] _data = []; // the data buffers then

        public ViewBytes(BinaryViewArray array, Pins? pins) : base(array, pins)
        {
            _array = array;
            ArrowBuffer[] buffers = array.Data.Buffers;
            if (buffers.Length < 2) return;
            byte* views = Address(buffers[1], pins);
            if (views == null || buffers[1].Length < ((long)array.Data.Offset + array.Data.Length) * 16) return;
            (nint, int)[] data = buffers.Length == 2 ? [] : new (nint, int)[buffers.Length - 2];
            for (int b = 0; b < data.Length; b++)
            {
                byte* start = Address(buffers[b + 2], pins);
                // (An empty buffer has no address and no byte to read: a view into it is refused as one past its data is.)
                if (start == null && !buffers[b + 2].IsEmpty) return;
                data[b] = ((nint)start, buffers[b + 2].Length);
            }
            _views = views + (long)array.Data.Offset * 16;
            _data = data;
        }

        public override bool ByAddress => NullsByAddress && (_views != null || Rows == 0);

        protected override ReadOnlySpan<byte> Get(int i) => _views != null ? View(i) : _array.GetBytes(i);

        // The bytes of index i (not null: a null's view may hold anything), by address: the index, and a view into a data buffer, checked.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private ReadOnlySpan<byte> View(int i)
        {
            if ((uint)i >= (uint)Rows) throw Outside(i, Rows);
            byte* view = _views + 16L * i;
            int length = Unsafe.ReadUnaligned<int>(view);
            if ((uint)length <= 12) return new(view + 4, length);
            int buffer = Unsafe.ReadUnaligned<int>(view + 8), offset = Unsafe.ReadUnaligned<int>(view + 12);
            (nint Start, int Length)[] data = _data;
            if (length < 0 || (uint)buffer >= (uint)data.Length || offset < 0 || (long)offset + length > data[buffer].Length)
                throw new InvalidDataException($"A string view of row {i} has a negative length or points past its data.");
            return new((byte*)data[buffer].Start + offset, length);
        }

        public override int CompareAt(int i, Column other, int j) =>
            _views != null && other is ViewBytes { _views: not null } o ? Math.Sign(AdjacentBytes.Compare(View(i), o.View(j))) : base.CompareAt(i, other, j);

        // Its scratch (about 49 KB a chunk of rows: each row's bytes' place and length) is written before it is read:
        // not zeroed per chunk.
        [System.Runtime.CompilerServices.SkipLocalsInit]
        public override unsafe void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both)
        {
            ArrowBuffer[] buffers = Array.Data.Buffers;
            int dataBuffers = buffers.Length - 2;
            if (dataBuffers > 64 || n + 1 > ChunkPairs + 1)
            {
                base.ValuePairs(first, n, descending, bad, tie, ties, both);
                return;
            }
            ViewPins pins = default; // on the stack: no array per chunk
            Span<System.Buffers.MemoryHandle> pinned = pins;
            nint* starts = stackalloc nint[dataBuffers + 1];
            int* lengths = stackalloc int[dataBuffers + 1];
            // Each row's bytes, found once: where they start (0: a view pointing outside its data, refused only where
            // the row is compared, a null's view holding anything) and how many.
            nint* at = stackalloc nint[n + 1];
            int* count = stackalloc int[n + 1];
            try
            {
                for (int b = 0; b <= dataBuffers; b++)
                {
                    pinned[b] = buffers[1 + b].Memory.Pin();
                    starts[b] = (nint)pinned[b].Pointer;
                    lengths[b] = buffers[1 + b].Length;
                }
                byte* views = (byte*)starts[0] + (Array.Data.Offset + first - 1) * 16L;
                if ((Array.Data.Offset + first + n) * 16L > lengths[0]) throw new InvalidDataException("The string views end before their rows do.");
                for (int r = 0; r <= n; r++)
                {
                    byte* view = views + 16L * r;
                    int length = Unsafe.ReadUnaligned<int>(view);
                    count[r] = length;
                    if ((uint)length <= 12)
                    {
                        at[r] = (nint)(view + 4);
                        continue;
                    }
                    int buffer = Unsafe.ReadUnaligned<int>(view + 8), offset = Unsafe.ReadUnaligned<int>(view + 12);
                    at[r] = length > 0 && (uint)buffer < (uint)dataBuffers && offset >= 0 && (long)offset + length <= lengths[1 + buffer]
                        ? starts[1 + buffer] + offset
                        : 0;
                }
                int direction = descending ? -1 : 1;
                for (int j = 0; j < n; j++)
                {
                    if (!both.IsEmpty && !IsSet(both, j)) continue;
                    nint x = at[j], y = at[j + 1];
                    if (x == 0 || y == 0) throw Outside(j);
                    int xLength = count[j], yLength = count[j + 1];
                    if (x == y && xLength == yLength)
                    {
                        // The same bytes (views of one dictionary entry, as a reader makes them): a tie, nothing to compare.
                        if (ties) Set(tie, j);
                        continue;
                    }
                    int shared = Math.Min(xLength, yLength);
                    int prefix = AdjacentBytes.CommonPrefix(ref *(byte*)x, ref *(byte*)y, shared);
                    int sign = (prefix < shared ? ((byte*)x)[prefix] - ((byte*)y)[prefix] : xLength - yLength) * direction;
                    if (sign > 0) Set(bad, j);
                    else if (sign == 0 && ties) Set(tie, j);
                }
            }
            finally
            {
                foreach (ref System.Buffers.MemoryHandle pin in pinned[..(dataBuffers + 1)]) pin.Dispose();
            }

            InvalidDataException Outside(int j) =>
                new($"A string view of row {first + j - 1 + (at[j] == 0 ? 0 : 1)} has a negative length or points past its data.");
        }
    }

    /// <summary>The pins of a view array's buffers while a chunk is compared: the views' and up to 64 data buffers'.</summary>
    [InlineArray(65)]
    private struct ViewPins
    {
        private System.Buffers.MemoryHandle _first;
    }

    private sealed class FixedBytes(FixedSizeBinaryArray array, int width, Pins? pins) : Bytes(array, pins)
    {
        protected override ReadOnlySpan<byte> Get(int i) => Array.Data.Buffers[1].Span.Slice((Array.Data.Offset + i) * width, width);

        public override void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both)
        {
            ReadOnlySpan<byte> data = Array.Data.Buffers[1].Span[(Array.Data.Offset * width)..];
            for (int j = 0; j < n; j++)
            {
                int i = first + j;
                int sign = AdjacentBytes.Compare(data.Slice((i - 1) * width, width), data.Slice(i * width, width));
                if (descending) sign = -sign;
                if (sign > 0) Set(bad, j);
                else if (sign == 0 && ties) Set(tie, j);
            }
        }
    }

    /// <summary>
    /// Dictionary-encoded values, compared by the values their indices name: by the indices themselves (a vector at a
    /// time) when the dictionary's values are distinct, without nulls, and in ascending order.
    /// </summary>
    private sealed class Dictionary : Column
    {
        private readonly Column _values;
        private readonly Column _indices;
        private readonly bool _nullValues;
        private int _sorted; // 0 not known yet, 1 the values distinct and ascending, -1 not

        public Dictionary(DictionaryArray array, Pins? pins) : base(array, pins, ownNulls: false)
        {
            _values = Leaf(array.Dictionary, pins);
            Indices = array.Indices;
            _indices = Leaf(Indices, pins);
            _nullValues = array.Dictionary.NullCount > 0;
        }

        private IArrowArray Indices { get; }

        protected override bool LeafNulls => Indices.NullCount > 0 || _nullValues;

        public override bool PairsAtOnce => _values.PairsAtOnce;

        private int Index(int i) => Indices switch
        {
            Int8Array a => a.Values[i],
            Int16Array a => a.Values[i],
            Int32Array a => a.Values[i],
            Int64Array a => checked((int)a.Values[i]),
            UInt8Array a => a.Values[i],
            UInt16Array a => a.Values[i],
            UInt32Array a => checked((int)a.Values[i]),
            UInt64Array a => checked((int)a.Values[i]),
            _ => throw new NotSupportedException($"Dictionary indices of type {Indices.Data.DataType.Name}."),
        };

        protected override bool IsNullAt(int i) => Indices.IsNull(i) || _values.IsNull(Index(i));

        protected override void LeafValid(int first, Span<ulong> words)
        {
            if (!_nullValues)
            {
                // The indices' validity alone.
                ArrayData data = Indices.Data;
                if (data.NullCount == 0 || data.Buffers[0].IsEmpty)
                {
                    words.Fill(ulong.MaxValue);
                    return;
                }
                ReadOnlySpan<byte> validity = data.Buffers[0].Span;
                for (int w = 0; w < words.Length; w++) words[w] = Bits.Word(validity, data.Offset + first + 64L * w);
                return;
            }
            words.Clear();
            int count = Math.Min(64 * words.Length, Indices.Length - first);
            for (int j = 0; j < count; j++)
            {
                if (first + j >= 0 && !IsNullAt(first + j)) Set(words, j);
            }
        }

        public override int CompareAt(int i, Column other, int j) => _values.CompareValues(Index(i), ((Dictionary)other)._values, ((Dictionary)other).Index(j));

        public override int KeepAt(int i, NativeArray<byte> into) => _values.Keep(Index(i), into);

        public override int CompareKeptAt(ReadOnlySpan<byte> kept, int i) => _values.CompareKept(kept, Index(i));

        protected override string FormatAt(int i) => _values.Format(Index(i));



        public override void ValuePairs(int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties, ReadOnlySpan<ulong> both)
        {
            if (Sorted)
            {
                // Distinct ascending values: the indices order the rows as the values do (null indices' bits cleared after).
                _indices.ValuePairs(first, n, descending, bad, tie, ties, both);
                return;
            }
            switch (Indices)
            {
                case Int32Array a: ByIndex(a.Values, _values, first, n, descending, bad, tie, ties, both); break;
                case Int8Array a: ByIndex(a.Values, _values, first, n, descending, bad, tie, ties, both); break;
                case Int16Array a: ByIndex(a.Values, _values, first, n, descending, bad, tie, ties, both); break;
                case Int64Array a: ByIndex(a.Values, _values, first, n, descending, bad, tie, ties, both); break;
                case UInt8Array a: ByIndex(a.Values, _values, first, n, descending, bad, tie, ties, both); break;
                case UInt16Array a: ByIndex(a.Values, _values, first, n, descending, bad, tie, ties, both); break;
                case UInt32Array a: ByIndex(a.Values, _values, first, n, descending, bad, tie, ties, both); break;
                case UInt64Array a: ByIndex(a.Values, _values, first, n, descending, bad, tie, ties, both); break;
                default: throw new NotSupportedException($"Dictionary indices of type {Indices.Data.DataType.Name}.");
            }

            // Neighbours naming one entry tie at once (runs, in sorted data); others are compared by value.
            static void ByIndex<T>(ReadOnlySpan<T> indices, Column values, int first, int n, bool descending, Span<ulong> bad, Span<ulong> tie, bool ties,
                ReadOnlySpan<ulong> both) where T : unmanaged, IBinaryInteger<T>
            {
                for (int j = 0; j < n; j++)
                {
                    if (!both.IsEmpty && !IsSet(both, j)) continue;
                    T a = indices[first + j - 1], b = indices[first + j];
                    int sign = a == b ? 0 : values.CompareValues(int.CreateChecked(a), values, int.CreateChecked(b));
                    if (descending) sign = -sign;
                    if (sign > 0) Set(bad, j);
                    else if (sign == 0 && ties) Set(tie, j);
                }
            }
        }

        /// <summary>
        /// Whether the values are distinct, without nulls, and ascending; looked at only for dictionaries no longer than
        /// the indices (a few rows checked against a large dictionary are compared by value instead).
        /// </summary>
        private bool Sorted
        {
            get
            {
                if (_sorted == 0)
                {
                    IArrowArray values = ((DictionaryArray)Array).Dictionary;
                    bool sorted = !_nullValues && values.Length <= Math.Min(Indices.Length, RowsChecked);
                    for (int v = 1; v < values.Length && sorted; v++) sorted = _values.CompareValues(v - 1, _values, v) < 0;
                    _sorted = sorted ? 1 : -1;
                }
                return _sorted > 0;
            }
        }
    }
}

/// <summary>
/// Checks that the rows of batch after batch follow a sort order, across the batches: the last row checked is kept
/// (each key's value as bytes in native memory) to compare the next batch's first row with.
/// </summary>
/// <param name="order">The sort order, a key at a time.</param>
public sealed class OrderCheck(IReadOnlyList<SortKey> order) : IDisposable
{
    private readonly SortKey[] _order = [.. order];
    private readonly NativeArray<byte>[] _kept = [.. order.Select(_ => new NativeArray<byte>(16))]; // each key's value of the last row
    private readonly int[] _keptLength = new int[order.Count]; // -1: null
    private readonly IArrowType[] _keptType = new IArrowType[order.Count];
    private bool _keeps;

    /// <summary>The rows checked since the start (or the last <see cref="Restart"/>).</summary>
    public long Rows { get; private set; }

    /// <summary>
    /// Checks rows <paramref name="start"/> .. +<paramref name="count"/> of a batch's key columns (in the order's
    /// keys' order) after the rows checked before; false with where they stop following it (<see cref="OrderBreak.Row"/>
    /// counts from the first row checked). Rows after a break are not checked, and the check does not go on.
    /// </summary>
    public bool Check(ReadOnlySpan<OrderColumn> keys, int start, int count, out OrderBreak broken)
    {
        if (keys.Length != _order.Length) throw new ArgumentException("Every key needs its order.", nameof(keys));
        broken = default;
        if (count == 0) return true;
        ArrowOrder.Column[] columns = ArrowOrder.Columns(keys);
        if (_keeps && Boundary(columns, start, out int k) > 0)
        {
            string previous = _keptLength[k] < 0 ? "null" : ArrowOrder.FormatKept(_keptType[k], _kept[k].AsSpan(0, _keptLength[k]));
            broken = new OrderBreak(Rows, k, previous, ArrowOrder.Format(keys[k], start));
            return false;
        }
        int row = ArrowOrder.FirstOutOfOrder(columns, _order, start, count, out int key);
        if (row >= 0)
        {
            broken = new OrderBreak(Rows + (row - start), key, ArrowOrder.Format(keys[key], row - 1), ArrowOrder.Format(keys[key], row));
            return false;
        }
        int last = start + count - 1;
        for (int c = 0; c < columns.Length; c++)
        {
            _keptLength[c] = columns[c].IsNull(last) ? -1 : columns[c].Keep(last, _kept[c]);
            _keptType[c] = columns[c].FieldType;
        }
        _keeps = true;
        Rows += count;
        return true;
    }

    /// <summary>The same of all rows of <paramref name="batch"/>, whose keys are its columns <paramref name="keys"/>.</summary>
    internal bool Check(RecordBatch batch, ReadOnlySpan<int> keys, out OrderBreak broken)
    {
        var columns = new OrderColumn[keys.Length];
        for (int k = 0; k < keys.Length; k++) columns[k] = new(batch.Column(keys[k]));
        return Check(columns, 0, batch.Length, out broken);
    }

    /// <summary>How the row kept compares with row <paramref name="start"/> of the batch, key by key (the first key that does not tie).</summary>
    private int Boundary(ArrowOrder.Column[] columns, int start, out int key)
    {
        for (key = 0; key < columns.Length; key++)
        {
            SortKey order = _order[key];
            bool keptNull = _keptLength[key] < 0, rowNull = columns[key].IsNull(start);
            int sign = keptNull || rowNull
                ? keptNull && rowNull ? 0 : keptNull == order.NullsFirst ? -1 : 1
                : columns[key].CompareKept(_kept[key].AsSpan(0, _keptLength[key]), start) * (order.Descending ? -1 : 1);
            if (sign != 0) return sign;
        }
        key = -1;
        return 0;
    }

    /// <summary>Starts over: the next rows are not compared with those checked before.</summary>
    public void Restart()
    {
        _keeps = false;
        Rows = 0;
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        foreach (NativeArray<byte> kept in _kept) kept.Dispose();
    }
}
