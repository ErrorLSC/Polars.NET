using System.Buffers;
using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Grouping;

/// <summary>How a key column's values are compared (and stored): by a normalized 64-bit value, 128 bits, or bytes.</summary>
internal enum KeyKind : byte
{
    Null, Bool, Fixed8, Fixed16, Fixed32, Fixed64, Float16, Float32, Float64, Fixed128, Bytes,

    /// <summary>Lists, maps and structs, of blocks alone: hashed where they lie, held as the bytes <see cref="NestedKeys"/> writes of them.</summary>
    Nested,
}

/// <summary>Where the bytes of a byte-string key column are.</summary>
internal enum BytesLayout : byte { None, Offsets32, Offsets64, Views, FixedWidth }

internal static class KeyKinds
{
    /// <summary>
    /// The kind of a column of <paramref name="type"/> (a dictionary's value type for dictionary arrays) and its family:
    /// the type a later batch's column must have (strings and binaries in any layout are one family each).
    /// </summary>
    /// <exception cref="NotSupportedException">A type without a key kind here (fixed-size lists, unions, lists and structs no block holds).</exception>
    public static KeyKind Of(IArrowType type, out IArrowType family)
    {
        family = type;
        switch (type)
        {
            case NullType: return KeyKind.Null;
            case BooleanType: return KeyKind.Bool;
            case HalfFloatType: return KeyKind.Float16;
            case FloatType: return KeyKind.Float32;
            case DoubleType: return KeyKind.Float64;
            case StringType or LargeStringType or StringViewType:
                family = StringType.Default;
                return KeyKind.Bytes;
            case BinaryType or LargeBinaryType or BinaryViewType:
                family = BinaryType.Default;
                return KeyKind.Bytes;
            case FixedSizeBinaryType f:
                return f.ByteWidth switch { 1 => KeyKind.Fixed8, 2 => KeyKind.Fixed16, 4 => KeyKind.Fixed32, 8 => KeyKind.Fixed64, 16 => KeyKind.Fixed128, _ => KeyKind.Bytes };
            case FixedWidthType { BitWidth: 8 }: return KeyKind.Fixed8;
            case FixedWidthType { BitWidth: 16 }: return KeyKind.Fixed16;
            case FixedWidthType { BitWidth: 32 }: return KeyKind.Fixed32;
            case FixedWidthType { BitWidth: 64 }: return KeyKind.Fixed64;
            case FixedWidthType { BitWidth: 128 }: return KeyKind.Fixed128;
            case NestedType when StorageTypes.Carried(type) is StorageType.List or StorageType.Struct: return KeyKind.Nested;
            default: throw new NotSupportedException($"Grouping by {type.Name} keys is not supported.");
        }
    }
}

/// <summary>
/// One key column of the batch being grouped, read in place: pointers into its (pinned) buffers. A dictionary array
/// reads its rows' indices, then the dictionary's values. Values are read normalized (see <see cref="Fixed"/>).
/// </summary>
internal unsafe struct BatchKey
{
    public KeyKind Kind;
    public BytesLayout Layout;
    public bool EmptyIsNull;

    // The array's own nulls (the indices' for a dictionary array).
    public byte* RowValidity;
    public long RowBit;

    // A dictionary array's indices (null: the rows are the values).
    public byte* Indices;
    public int IndexWidth;
    public bool IndexUnsigned;

    // The values (a dictionary's): their nulls when apart from the rows', from their offset.
    public byte* ValueValidity;
    public long ValueBit;
    public byte* Values;   // fixed values from the offset; plain bytes' data; fixed-size binaries from the offset
    public long BoolBit;   // booleans: the bit of value 0
    public byte* Offsets;  // plain and large bytes: offsets from the offset
    public int Width;      // fixed-size binaries
    public BytesBuffer* Buffers; // views' data buffers
    public int BufferCount;
    public ColumnBlock Block;    // lists, maps and structs: the block itself

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool Bit(byte* bits, long bit) => (bits[bit >> 3] >> (int)(bit & 7) & 1) != 0;

    /// <summary>The value index of row <paramref name="row"/>, or -1 for a null key.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly int Resolve(int row)
    {
        if (Kind == KeyKind.Null || RowValidity != null && !Bit(RowValidity, RowBit + row)) return -1;
        int at = Indices == null ? row : Index(row);
        if (ValueValidity != null && !Bit(ValueValidity, ValueBit + at)) return -1;
        if (EmptyIsNull && Kind == KeyKind.Bytes && Length(at) == 0) return -1;
        return at;
    }

    /// <summary>Whether every row is its own value, never null: no validity, no dictionary, no empty taken as null.</summary>
    public readonly bool Plain => RowValidity == null && Indices == null && ValueValidity == null && !(EmptyIsNull && Kind == KeyKind.Bytes);

    /// <summary>The length of a byte-string value (without reading its bytes where the layout tells it).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly int Length(int at) => Layout switch
    {
        BytesLayout.Views => *(int*)(Values + 16L * at),
        BytesLayout.Offsets32 => ((int*)Offsets)[at + 1] - ((int*)Offsets)[at],
        BytesLayout.Offsets64 => checked((int)(((long*)Offsets)[at + 1] - ((long*)Offsets)[at])),
        _ => Width,
    };

    private readonly int Index(int row) => (IndexWidth, IndexUnsigned) switch
    {
        (1, false) => ((sbyte*)Indices)[row],
        (1, true) => Indices[row],
        (2, false) => ((short*)Indices)[row],
        (2, true) => ((ushort*)Indices)[row],
        (4, false) => ((int*)Indices)[row],
        (4, true) => checked((int)((uint*)Indices)[row]),
        (8, false) => checked((int)((long*)Indices)[row]),
        _ => checked((int)((ulong*)Indices)[row]),
    };

    /// <summary>
    /// A value of at most 64 bits, normalized: floating NaNs as one NaN, -0.0 as 0.0 (SEMANTICS.md, Grouping keys);
    /// booleans 0 or 1; other values by their bits.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly ulong Fixed(int at) => Kind switch
    {
        KeyKind.Fixed8 => Values[at],
        KeyKind.Fixed16 => Unsafe.ReadUnaligned<ushort>(Values + 2L * at),
        KeyKind.Fixed32 => Unsafe.ReadUnaligned<uint>(Values + 4L * at),
        KeyKind.Fixed64 => Unsafe.ReadUnaligned<ulong>(Values + 8L * at),
        KeyKind.Bool => Bit(Values, BoolBit + at) ? 1UL : 0UL,
        KeyKind.Float64 => Normal(Unsafe.ReadUnaligned<double>(Values + 8L * at)),
        KeyKind.Float32 => Normal(Unsafe.ReadUnaligned<float>(Values + 4L * at)),
        KeyKind.Float16 => Normal(Unsafe.ReadUnaligned<Half>(Values + 2L * at)),
        _ => throw new InvalidOperationException($"A {Kind} key has no 64-bit value."),
    };

    private static ulong Normal(double d) => double.IsNaN(d) ? 0x7FF8_0000_0000_0000UL : d == 0 ? 0UL : BitConverter.DoubleToUInt64Bits(d);

    private static ulong Normal(float f) => float.IsNaN(f) ? 0x7FC0_0000U : f == 0 ? 0U : BitConverter.SingleToUInt32Bits(f);

    private static ulong Normal(Half h) => Half.IsNaN(h) ? 0x7E00U : h == Half.Zero ? 0U : BitConverter.HalfToUInt16Bits(h);

    public readonly Int128 Wide(int at) => Unsafe.ReadUnaligned<Int128>(Values + 16L * at);

    /// <summary>The bytes of a byte-string value.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly ReadOnlySpan<byte> Bytes(int at)
    {
        switch (Layout)
        {
            case BytesLayout.Offsets32:
            {
                int start = ((int*)Offsets)[at];
                return new ReadOnlySpan<byte>(Values + start, ((int*)Offsets)[at + 1] - start);
            }
            case BytesLayout.Offsets64:
            {
                long start = ((long*)Offsets)[at];
                return new ReadOnlySpan<byte>(Values + start, checked((int)(((long*)Offsets)[at + 1] - start)));
            }
            case BytesLayout.FixedWidth:
                return new ReadOnlySpan<byte>(Values + (long)at * Width, Width);
            default:
            {
                byte* view = Values + 16L * at;
                int length = *(int*)view;
                if (length <= 12) return new ReadOnlySpan<byte>(view + 4, length);
                int buffer = *(int*)(view + 8), offset = *(int*)(view + 12);
                if ((uint)buffer >= (uint)BufferCount) throw new InvalidDataException($"A view points into data buffer {buffer} of {BufferCount}.");
                return Buffers[buffer].Slice(offset, length);
            }
        }
    }

    /// <summary>
    /// Points <paramref name="key"/> at <paramref name="array"/>'s buffers, pinned into <paramref name="pins"/> (released
    /// by the caller once the batch is grouped); views' data buffers listed in <paramref name="buffers"/>.
    /// </summary>
    public static void Prepare(ref BatchKey key, IArrowArray array, KeyKind kind, bool emptyIsNull, List<MemoryHandle> pins, NativeArray<BytesBuffer> buffers)
    {
        key = new BatchKey { Kind = kind, EmptyIsNull = emptyIsNull };
        if (kind == KeyKind.Null) return;
        ArrayData data = array.Data;
        if (data.NullCount != 0 && !data.Buffers[0].IsEmpty)
        {
            key.RowValidity = Pin(data.Buffers[0], pins);
            key.RowBit = data.Offset;
        }
        ArrayData values = data;
        if (data.DataType is DictionaryType { IndexType: IntegerType index })
        {
            int width = index.BitWidth / 8;
            key.Indices = Pin(data.Buffers[1], pins) + (long)data.Offset * width;
            key.IndexWidth = width;
            key.IndexUnsigned = !index.IsSigned;
            values = data.Dictionary!;
            if (values.NullCount != 0 && !values.Buffers[0].IsEmpty)
            {
                key.ValueValidity = Pin(values.Buffers[0], pins);
                key.ValueBit = values.Offset;
            }
        }
        int offset = values.Offset;
        switch (values.DataType)
        {
            case BooleanType:
                key.Values = Pin(values.Buffers[1], pins);
                key.BoolBit = offset;
                break;
            case StringType or BinaryType:
                key.Layout = BytesLayout.Offsets32;
                key.Offsets = Pin(values.Buffers[1], pins) + 4L * offset;
                key.Values = Pin(values.Buffers[2], pins);
                break;
            case LargeStringType or LargeBinaryType:
                key.Layout = BytesLayout.Offsets64;
                key.Offsets = Pin(values.Buffers[1], pins) + 8L * offset;
                key.Values = Pin(values.Buffers[2], pins);
                break;
            case StringViewType or BinaryViewType:
            {
                key.Layout = BytesLayout.Views;
                key.Values = Pin(values.Buffers[1], pins) + 16L * offset;
                int count = values.Buffers.Length - 2;
                buffers.Reserve(Math.Max(count, 1));
                for (int b = 0; b < count; b++) buffers[b] = new(Pin(values.Buffers[2 + b], pins), values.Buffers[2 + b].Length);
                key.Buffers = (BytesBuffer*)Unsafe.AsPointer(ref buffers[0]);
                key.BufferCount = count;
                break;
            }
            case FixedSizeBinaryType f when kind == KeyKind.Bytes:
                key.Layout = BytesLayout.FixedWidth;
                key.Width = f.ByteWidth;
                key.Values = Pin(values.Buffers[1], pins) + (long)offset * f.ByteWidth;
                break;
            case FixedSizeBinaryType f:
                key.Values = Pin(values.Buffers[1], pins) + (long)offset * f.ByteWidth;
                break;
            case FixedWidthType f:
                key.Values = Pin(values.Buffers[1], pins) + (long)offset * (f.BitWidth / 8);
                break;
        }
    }

    /// <summary>
    /// Points <paramref name="key"/> at the values of a flat block (strings and binaries as views): nothing to pin, its
    /// memory outlives the grouping of its rows.
    /// </summary>
    public static void Prepare(ref BatchKey key, in ColumnBlock block, KeyKind kind)
    {
        key = new BatchKey { Kind = kind, RowValidity = (byte*)block.Valid, Values = (byte*)block.Values };
        if (kind == KeyKind.Nested) key.Block = block;
        if (kind != KeyKind.Bytes) return;
        key.Layout = BytesLayout.Views;
        key.Buffers = block.Buffers;
        key.BufferCount = block.BufferCount;
    }

    private static byte* Pin(ArrowBuffer buffer, List<MemoryHandle> pins)
    {
        if (buffer.IsEmpty) return null;
        MemoryHandle handle = buffer.Memory.Pin();
        pins.Add(handle);
        return (byte*)handle.Pointer;
    }
}

/// <summary>
/// The keys of one column of every group seen, in native memory, by group id: each as its image (see
/// <see cref="KeyImage"/>), byte strings also by their bytes. An image takes 4 bytes of a value of 32 bits or fewer, 8 of one of 64, and 16 else: a grouping of millions of groups
/// holds one for each, and its lookups touch them.
/// </summary>
internal sealed class StoredKeys : IDisposable
{
    private readonly NativeArray<byte> _nulls = new();
    // The images, in the one of these that is as wide as the kind's values (_width).
    private readonly NativeArray<uint> _images4 = new();
    private readonly NativeArray<ulong> _images8 = new();
    private readonly NativeArray<UInt128> _images16 = new();
    private int _width;
    private int _room; // for as many keys, asked for before it is known how wide they are
    private readonly NativeArray<int> _offsets = new(); // _offsets[g].._offsets[g + 1]: group g's bytes
    private readonly NativeArray<byte> _arena = new();
    private int _arenaLength;
    private bool _anyNull; // a key of a group is null: known of those added one by one (Append of rows adds none that is looked up)

    /// <summary>The column's kind and family, from the first batch (null before it).</summary>
    public KeyKind Kind { get; private set; }

    public IArrowType? Family { get; private set; }

    public void Start(KeyKind kind, IArrowType family)
    {
        Kind = kind;
        Family = family;
        _width = kind switch
        {
            KeyKind.Fixed64 or KeyKind.Float64 => 8,
            KeyKind.Fixed128 or KeyKind.Bytes or KeyKind.Nested => 16,
            _ => 4,
        };
        if (_room > 0) Reserve(_room);
        _arenaLength = 0;
        _offsets.Reserve(1);
        _offsets[0] = 0;
    }

    public void Reset()
    {
        Family = null;
        _arenaLength = 0;
        _anyNull = false;
    }

    /// <summary>
    /// Stores group <paramref name="group"/>'s key: value <paramref name="at"/> of the batch column (-1: null), whose
    /// image is <paramref name="image"/>.
    /// </summary>
    public void Append(int group, in BatchKey key, int at, UInt128 image)
    {
        if (Kind == KeyKind.Nested && at >= 0)
        {
            // Written behind the others' bytes, where it stays.
            Append(group, false, image, default);
            Kept(group, NestedKeys.Encode(key.Block, at, _arena, _arenaLength));
            return;
        }
        Append(group, at < 0, image, Kind != KeyKind.Bytes || at < 0 ? default : key.Bytes(at));
    }

    /// <summary>Stores the key of group <paramref name="group"/>, no byte string, by its image.</summary>
    public void Append(int group, bool isNull, ulong image) => Append(group, isNull, image, default);

    /// <summary>The key of a group of at most 64 bits, as the bits of its type; false: null.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryValue(int group, out ulong image)
    {
        image = _width == 4 ? _images4.At(group) : (ulong)Image(group);
        return _nulls.At(group) == 0;
    }

    /// <summary>Lays out <paramref name="places"/>, <paramref name="most"/> at most, for the keys of the first <paramref name="groups"/> groups, whole numbers.</summary>
    public void Place(KeyPlaces places, int groups, int most)
    {
        if (_width == 4) places.Lay<uint>(_images4.AsSpan(0, groups), _nulls.AsSpan(0, groups), most);
        else places.Lay<ulong>(_images8.AsSpan(0, groups), _nulls.AsSpan(0, groups), most);
    }

    /// <summary>The key of a new group to its place.</summary>
    public void Place(KeyPlaces places, int group)
    {
        if (_nulls.At(group) == 0) places.Add((ulong)Image(group), group);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private UInt128 Image(int group) => _width switch
    {
        4 => _images4.At(group),
        8 => _images8.At(group),
        _ => _images16.At(group),
    };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void AppendImage(int group, UInt128 image)
    {
        switch (_width)
        {
            case 4:
                _images4.Grow(group + 1, group);
                _images4.At(group) = (uint)image;
                break;
            case 8:
                _images8.Grow(group + 1, group);
                _images8.At(group) = (ulong)image;
                break;
            default:
                _images16.Grow(group + 1, group);
                _images16.At(group) = image;
                break;
        }
    }

    /// <summary>Whether the keys are held by their bytes: strings, binaries, and what lists, maps and structs are written as.</summary>
    private bool HasBytes => Kind is KeyKind.Bytes or KeyKind.Nested;

    /// <summary>Stores group <paramref name="group"/>'s key: that of group <paramref name="from"/> of <paramref name="other"/>, of the same kind.</summary>
    public void Append(int group, StoredKeys other, int from) => Append(group, other._nulls.At(from) != 0, other.Image(from), other.BytesOf(from));

    // The bytes of a group's key; none but for byte strings.
    private ReadOnlySpan<byte> BytesOf(int group) => !HasBytes ? default : _arena.AsSpan(_offsets.At(group), _offsets.At(group + 1) - _offsets.At(group));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Append(int group, bool isNull, UInt128 image, ReadOnlySpan<byte> bytes)
    {
        _nulls.Grow(group + 1, group);
        _nulls.At(group) = isNull ? (byte)1 : (byte)0;
        _anyNull |= isNull;
        AppendImage(group, image);
        if (HasBytes) Keep(group, bytes);
    }

    // The bytes of the key of a group, the next one, are there already, up to <paramref name="end"/>.
    private void Kept(int group, int end)
    {
        _arenaLength = end;
        _offsets.At(group + 1) = end;
    }

    // The bytes of the key of a group, the next one, behind those of the others.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Keep(int group, ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length > System.Array.MaxLength - _arenaLength) throw new NotSupportedException($"The distinct {Family!.Name} keys to group by take more than 2 GB together.");
        int end = _arenaLength + bytes.Length;
        _arena.Grow(end, _arenaLength);
        bytes.CopyTo(_arena.AsSpan(_arenaLength, bytes.Length));
        _arenaLength = end;
        _offsets.Grow(group + 2, group + 1);
        _offsets.At(group + 1) = end;
    }

    /// <summary>
    /// Stores the keys of the groups from <paramref name="group"/> on, one behind another: the values of the rows
    /// <paramref name="rows"/> of the batch column, read by the reader of its kind (byte strings by their bytes: no reader).
    /// </summary>
    public void Append<TReader>(int group, in BatchKey key, ReadOnlySpan<int> rows) where TReader : struct, IKeyReader
    {
        switch (_width)
        {
            case 4: Append<TReader, uint>(_images4, group, in key, rows); break;
            case 8: Append<TReader, ulong>(_images8, group, in key, rows); break;
            default: Append<TReader, UInt128>(_images16, group, in key, rows); break;
        }
    }

    private void Append<TReader, T>(NativeArray<T> stored, int group, in BatchKey key, ReadOnlySpan<int> rows) where TReader : struct, IKeyReader where T : unmanaged, IBinaryInteger<T>
    {
        int end = group + rows.Length;
        _nulls.Grow(end, group);
        stored.Grow(end, group);
        Span<byte> nulls = _nulls.AsSpan(group, rows.Length);
        Span<T> images = stored.AsSpan(group, rows.Length);
        if (Kind == KeyKind.Nested)
        {
            for (int i = 0; i < rows.Length; i++)
            {
                int at = key.Resolve(rows[i]);
                nulls[i] = at < 0 ? (byte)1 : (byte)0;
                images[i] = at < 0 ? default : T.CreateTruncating(NestedReader.Read(in key, at, out _));
                Keep(group + i, default);
                if (at >= 0) Kept(group + i, NestedKeys.Encode(key.Block, at, _arena, _arenaLength));
            }
            return;
        }
        if (Kind == KeyKind.Bytes)
        {
            for (int i = 0; i < rows.Length; i++)
            {
                int at = key.Resolve(rows[i]);
                ReadOnlySpan<byte> bytes = at < 0 ? default : key.Bytes(at);
                nulls[i] = at < 0 ? (byte)1 : (byte)0;
                images[i] = at < 0 ? default : T.CreateTruncating(KeyImage.Of(bytes));
                Keep(group + i, bytes);
            }
            return;
        }
        if (key.Kind == KeyKind.Null)
        {
            nulls.Fill(1);
            images.Clear();
            return;
        }
        if (key.Plain)
        {
            nulls.Clear();
            for (int i = 0; i < rows.Length; i++) images[i] = T.CreateTruncating(TReader.Read(in key, rows[i], out _));
            return;
        }
        for (int i = 0; i < rows.Length; i++)
        {
            int at = key.Resolve(rows[i]);
            nulls[i] = at < 0 ? (byte)1 : (byte)0;
            images[i] = at < 0 ? default : T.CreateTruncating(TReader.Read(in key, at, out _));
        }
    }

    /// <summary>
    /// Whether group <paramref name="group"/>'s key is value <paramref name="at"/> of the batch column (-1: null), whose
    /// image is <paramref name="image"/>: the images decide but for byte strings longer than an image holds.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Matches(int group, in BatchKey key, int at, UInt128 image)
    {
        bool isNull = _anyNull && _nulls.At(group) != 0;
        if (at < 0 || isNull) return at < 0 && isNull;
        if (Image(group) != image) return false;
        if (Kind == KeyKind.Nested) return NestedKeys.Matches(BytesOf(group), key.Block, at);
        if (Kind != KeyKind.Bytes || KeyImage.Whole(image)) return true;
        return BytesOf(group).SequenceEqual(key.Bytes(at));
    }

    /// <summary>
    /// As <see cref="Matches(int, in BatchKey, int, UInt128)"/>, for many rows: <paramref name="same"/> of a row stays 1 where the key of its group (of
    /// <paramref name="groups"/>, all of which there are) is its own.
    /// </summary>
    public unsafe void Match(int* groups, in BatchKey key, int* at, UInt128* images, byte* same, int rows)
    {
        switch (_width)
        {
            case 4: Same(_images4.Pointer, groups, images, same, rows); break;
            case 8: Same(_images8.Pointer, groups, images, same, rows); break;
            default: Same(_images16.Pointer, groups, images, same, rows); break;
        }
        if (_anyNull || !key.Plain || key.Kind == KeyKind.Null)
        {
            byte* nulls = _nulls.Pointer;
            for (int row = 0; row < rows; row++) same[row] &= (byte)(nulls[groups[row]] ^ (at[row] >>> 31) ^ 1);
        }
        if (!HasBytes) return;
        for (int row = 0; row < rows; row++)
        {
            if (same[row] != 0 && (Kind == KeyKind.Nested || !KeyImage.Whole(images[row]))) same[row] = Unsafe.BitCast<bool, byte>(Matches(groups[row], in key, at[row], images[row]));
        }
    }

    // (The image of a value of fewer bits than it has is that value.)
    private static unsafe void Same<T>(T* stored, int* groups, UInt128* images, byte* same, int rows) where T : unmanaged, IBinaryInteger<T>
    {
        for (int row = 0; row < rows; row++) same[row] &= Unsafe.BitCast<bool, byte>(stored[groups[row]] == *(T*)(images + row));
    }

    /// <summary>Whether group <paramref name="group"/>'s key is that of group <paramref name="from"/> of <paramref name="other"/>, of the same kind.</summary>
    public bool Matches(int group, StoredKeys other, int from)
    {
        bool isNull = _nulls.At(group) != 0;
        if (isNull || other._nulls.At(from) != 0) return isNull && other._nulls.At(from) != 0;
        UInt128 image = Image(group);
        return image == other.Image(from) && (!HasBytes || KeyImage.Whole(image) || BytesOf(group).SequenceEqual(other.BytesOf(from)));
    }

    /// <summary>
    /// The keys of <paramref name="count"/> groups from <paramref name="first"/> on, stored as <paramref name="storage"/>
    /// (strings and binaries as views over the keys' own memory: valid until a key is added). A zero comes without its
    /// sign and a NaN without its payload, as they were compared.
    /// </summary>
    public unsafe ColumnBlock Read(int first, int count, StorageType storage, BlockScratch scratch)
    {
        if (storage == StorageType.Null) return ColumnBlock.Nulls(count);
        return _width switch
        {
            4 => Read(_images4.Pointer + first, first, count, storage, scratch),
            8 => Read(_images8.Pointer + first, first, count, storage, scratch),
            _ => Read(_images16.Pointer + first, first, count, storage, scratch),
        };
    }

    private unsafe ColumnBlock Read<TImage>(TImage* stored, int first, int count, StorageType storage, BlockScratch scratch) where TImage : unmanaged, IBinaryInteger<TImage>
    {
        ReadOnlySpan<TImage> images = new(stored, count);
        ReadOnlySpan<byte> nulls = _nulls.AsSpan(first, count);
        if (Kind == KeyKind.Nested) return NestedKeys.Decode(_arena.AsSpan(0, _arenaLength), _offsets.AsSpan(first, count + 1), nulls, Family!, scratch);
        ColumnBlock keys = ColumnBlock.Flat(storage, null, null, count);
        if (nulls.IndexOfAnyExcept((byte)0) >= 0)
        {
            keys.Valid = scratch.RentPointer<ulong>(Masks.Words(count));
            Fill(new(keys.Valid, Masks.Words(count)), nulls, static isNull => isNull == 0);
        }
        switch (storage)
        {
            case StorageType.Bit:
                keys.Values = scratch.RentPointer<ulong>(Masks.Words(count));
                Fill(new(keys.Values, Masks.Words(count)), images, static image => image != TImage.Zero);
                break;
            case StorageType.Views:
            {
                var views = scratch.RentPointer<UInt128>(count);
                for (int i = 0; i < count; i++)
                {
                    // An image is an inline view; a longer string's first 8 bytes are those of its view.
                    UInt128 image = _images16.At(first + i);
                    views[i] = KeyImage.Whole(image) ? image : new UInt128((ulong)(uint)_offsets.At(first + i) << 32, (ulong)image);
                }
                keys.Values = views;
                keys.Buffers = scratch.RentPointer<BytesBuffer>(1);
                *keys.Buffers = new((byte*)Unsafe.AsPointer(ref MemoryMarshal.GetReference(_arena.Span)), _arenaLength);
                keys.BufferCount = 1;
                break;
            }
            default:
                keys.Values = StorageTypes.Size(storage) switch
                {
                    1 => Narrow<byte>(images, scratch),
                    2 => Narrow<ushort>(images, scratch),
                    4 => Narrow<uint>(images, scratch),
                    8 => Narrow<ulong>(images, scratch),
                    _ => Narrow<UInt128>(images, scratch),
                };
                break;
        }
        return keys;

        static T* Narrow<T>(ReadOnlySpan<TImage> images, BlockScratch scratch) where T : unmanaged, INumberBase<T>
        {
            T* values = scratch.RentPointer<T>(images.Length);
            if (typeof(T) == typeof(TImage)) MemoryMarshal.Cast<TImage, T>(images).CopyTo(new(values, images.Length));
            else for (int i = 0; i < images.Length; i++) values[i] = T.CreateTruncating(images[i]);
            return values;
        }

        static void Fill<T>(Span<ulong> mask, ReadOnlySpan<T> values, Func<T, bool> test)
        {
            mask.Clear();
            for (int i = 0; i < values.Length; i++) mask[i >> 6] |= (test(values[i]) ? 1UL : 0) << (i & 63);
        }
    }

    /// <summary>The keys of the groups <paramref name="order"/> names, each once, numbered anew in its order.</summary>
    public void Reorder(ReadOnlySpan<int> order)
    {
        if (HasBytes)
        {
            using NativeArray<byte> bytes = new(Math.Max(1, _arenaLength));
            using NativeArray<int> starts = new(order.Length + 1);
            int at = 0;
            for (int g = 0; g < order.Length; g++)
            {
                starts.At(g) = at;
                ReadOnlySpan<byte> key = BytesOf(order[g]);
                key.CopyTo(bytes.AsSpan(at, key.Length));
                at += key.Length;
            }
            starts.At(order.Length) = at;
            bytes.AsSpan(0, at).CopyTo(_arena.Span);
            starts.AsSpan(0, order.Length + 1).CopyTo(_offsets.Span);
        }
        _nulls.Reorder(order);
        switch (_width)
        {
            case 4: _images4.Reorder(order); break;
            case 8: _images8.Reorder(order); break;
            default: _images16.Reorder(order); break;
        }
    }

    /// <summary>Makes room for <paramref name="groups"/> keys of the kind of <paramref name="like"/>, <paramref name="bytes"/> bytes in all, to be put there (<see cref="Put"/>).</summary>
    public void Reserve(StoredKeys like, int groups, long bytes)
    {
        if (bytes > System.Array.MaxLength) throw new NotSupportedException($"The distinct {like.Family!.Name} keys to group by take more than 2 GB together.");
        Start(like.Kind, like.Family!);
        Reserve(groups);
        _offsets.Reserve(groups + 1);
        _arena.Reserve(Math.Max(1, (int)bytes));
        _arenaLength = (int)bytes;
        _offsets.At(0) = 0;
    }

    /// <summary>Makes room for <paramref name="groups"/> keys, before the first one: none is written.</summary>
    public void Reserve(int groups)
    {
        _nulls.Reserve(Math.Max(1, groups));
        _room = Family is null ? groups : 0;
        if (_room > 0) return;
        switch (_width)
        {
            case 4: _images4.Reserve(Math.Max(1, groups)); break;
            case 8: _images8.Reserve(Math.Max(1, groups)); break;
            default: _images16.Reserve(Math.Max(1, groups)); break;
        }
    }

    /// <summary>The bytes of all its byte strings.</summary>
    public int Bytes => _arenaLength;

    /// <summary>Copies the <paramref name="count"/> keys of <paramref name="part"/> to those from <paramref name="group"/> on, its bytes to <paramref name="at"/>; side by side with others.</summary>
    public void Put(StoredKeys part, int count, int group, int at)
    {
        part._nulls.AsSpan(0, count).CopyTo(_nulls.AsSpan(group));
        switch (_width)
        {
            case 4: part._images4.AsSpan(0, count).CopyTo(_images4.AsSpan(group)); break;
            case 8: part._images8.AsSpan(0, count).CopyTo(_images8.AsSpan(group)); break;
            default: part._images16.AsSpan(0, count).CopyTo(_images16.AsSpan(group)); break;
        }
        if (!HasBytes) return;
        part._arena.AsSpan(0, part._arenaLength).CopyTo(_arena.AsSpan(at));
        for (int g = 1; g <= count; g++) _offsets.At(group + g) = at + part._offsets.At(g);
    }

    public long ScratchBytes => _nulls.Capacity + 4L * _images4.Capacity + 8L * _images8.Capacity + 16L * _images16.Capacity + 4L * _offsets.Capacity + _arena.Capacity;

    public void Dispose()
    {
        _nulls.Dispose();
        _images4.Dispose();
        _images8.Dispose();
        _images16.Dispose();
        _offsets.Dispose();
        _arena.Dispose();
    }
}

/// <summary>
/// A key value as 128 bits, read once per row, and its hash: what the rows' hashes fold and what stored keys are
/// compared to. Values of at most 64 bits are their normalized value (<see cref="BatchKey.Fixed"/>), which is also their
/// hash; 128-bit values themselves. A byte string's image is its length (32 bits) and its first 12 bytes, zero-padded:
/// the layout of an inline Arrow view, read from a view without its bytes. A string of at most 12 bytes is whole in its
/// image (equal images, equal strings) and hashed from it; a longer one is hashed from all its bytes, and compared by
/// them once the images agree. Images and hashes do not depend on the layout (views, offsets, large offsets).
/// </summary>
internal static unsafe class KeyImage
{
    private const ulong K = 0xFF51_AFD7_ED55_8CCDUL;

    /// <summary>The longest byte string an image holds whole.</summary>
    public const int InlineBytes = 12;

    /// <summary>Whether a byte string's image holds it whole.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool Whole(UInt128 image) => (uint)(ulong)image <= InlineBytes;

    /// <summary>The hash of a 128-bit value (or of a whole byte string's image).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ulong Hash128(ulong low, ulong high) => low ^ BitOperations.RotateLeft(high * K, 29);

    /// <summary>The image of a byte string, and its hash.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 OfBytes(ReadOnlySpan<byte> bytes, out ulong hash)
    {
        UInt128 image = Of(bytes);
        hash = bytes.Length <= InlineBytes ? Hash128((ulong)image, (ulong)(image >> 64)) : ByteHash.Of(bytes);
        return image;
    }

    /// <summary>The image of a byte string, whatever its layout.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 Of(ReadOnlySpan<byte> bytes)
    {
        UInt128 image = 0;
        Span<byte> parts = MemoryMarshal.AsBytes(new Span<UInt128>(ref image));
        BinaryPrimitives.WriteInt32LittleEndian(parts, bytes.Length);
        bytes[..Math.Min(bytes.Length, InlineBytes)].CopyTo(parts[4..]);
        return image;
    }

    /// <summary>The image of view <paramref name="at"/>, and its hash (an inline view's from the view alone).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 OfView(in BatchKey key, int at, out ulong hash)
    {
        byte* view = key.Values + 16L * at;
        int length = *(int*)view;
        if (length > InlineBytes) return OfBytes(key.Bytes(at), out hash);
        ulong low = Unsafe.ReadUnaligned<ulong>(view), high = Unsafe.ReadUnaligned<ulong>(view + 8);
        // The bytes past the string are padding: zero whatever the writer left there.
        if (length < 4)
        {
            low &= (1UL << (32 + 8 * length)) - 1;
            high = 0;
        }
        else if (length < InlineBytes) high &= (1UL << (8 * (length - 4))) - 1;
        hash = Hash128(low, high);
        return new UInt128(high, low);
    }
}

/// <summary>Reads value <c>at</c> of a batch column of one kind and layout as its image and hash (a type per kind: loops specialized by it).</summary>
/// <remarks>Read once per row and column: each is inlined by hand, since Native AOT has no profile that would tell it to.</remarks>
internal interface IKeyReader
{
    static abstract UInt128 Read(in BatchKey key, int at, out ulong hash);
}

internal unsafe struct Fixed8Reader : IKeyReader
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 Read(in BatchKey key, int at, out ulong hash) => hash = key.Values[at];
}

internal unsafe struct Fixed16Reader : IKeyReader
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 Read(in BatchKey key, int at, out ulong hash) => hash = Unsafe.ReadUnaligned<ushort>(key.Values + 2L * at);
}

internal unsafe struct Fixed32Reader : IKeyReader
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 Read(in BatchKey key, int at, out ulong hash) => hash = Unsafe.ReadUnaligned<uint>(key.Values + 4L * at);
}

internal unsafe struct Fixed64Reader : IKeyReader
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 Read(in BatchKey key, int at, out ulong hash) => hash = Unsafe.ReadUnaligned<ulong>(key.Values + 8L * at);
}

/// <summary>Booleans and floats: <see cref="BatchKey.Fixed"/> normalizes them.</summary>
internal struct NormalizedReader : IKeyReader
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 Read(in BatchKey key, int at, out ulong hash) => hash = key.Fixed(at);
}

internal struct Fixed128Reader : IKeyReader
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 Read(in BatchKey key, int at, out ulong hash)
    {
        var value = (UInt128)key.Wide(at);
        hash = KeyImage.Hash128((ulong)value, (ulong)(value >> 64));
        return value;
    }
}

/// <summary>A list, map or struct: hashed where it lies; its image is that hash, in the place of a long string's (which says nothing of equality).</summary>
internal struct NestedReader : IKeyReader
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 Read(in BatchKey key, int at, out ulong hash) => new(hash = NestedKeys.Hash(key.Block, at), uint.MaxValue);
}

internal struct ViewReader : IKeyReader
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 Read(in BatchKey key, int at, out ulong hash) => KeyImage.OfView(in key, at, out hash);
}

/// <summary>Byte strings with offsets (plain, large) or of a fixed width.</summary>
internal struct BytesReader : IKeyReader
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static UInt128 Read(in BatchKey key, int at, out ulong hash) => KeyImage.OfBytes(key.Bytes(at), out hash);
}
