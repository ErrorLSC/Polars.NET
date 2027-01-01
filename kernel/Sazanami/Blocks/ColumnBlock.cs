using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Interop;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Blocks;

/// <summary>How the values of a <see cref="ColumnBlock"/> are stored, whatever they mean (a date and an Int32 are one).</summary>
internal enum StorageType : byte
{
    /// <summary>No values: every row is null.</summary>
    Null,

    /// <summary>One bit per row, in 64-bit words (LSB first), the bits past the last row clear.</summary>
    Bit,

    Int8,
    UInt8,
    Int16,
    UInt16,
    Int32,
    UInt32,
    Int64,
    UInt64,

    /// <summary>A Decimal128's unscaled value.</summary>
    Int128,

    Float16,
    Float32,
    Float64,

    /// <summary>Strings or binaries as Arrow's 16-byte views over the block's data buffers.</summary>
    Views,

    /// <summary>Strings or binaries as 32-bit offsets (one more than the rows) into the block's one data buffer.</summary>
    Offsets,

    /// <summary>Binaries of <see cref="ColumnBlock.Width"/> bytes each.</summary>
    FixedBytes,

    /// <summary>
    /// Lists (a map: lists of entries, each a struct of its key and its value) as Arrow lays them out: 32-bit offsets (a
    /// large list's 64-bit ones are narrowed as its rows are read), one
    /// more than the rows, into the items, which are one block (<see cref="ColumnBlock.Entries"/>, read through
    /// <see cref="ColumnBlock.Items"/>). The block of the items
    /// starts at the first row's first item: an item's place in it is its offset less the first offset. Flat, but for lists that
    /// <see cref="BlockKernels.Refer"/> names by their rows for the kernels that take them so; carried
    /// and moved by the engine, computed with by the kernels made for lists alone.
    /// </summary>
    List,

    /// <summary>
    /// Structs: a block for each of the <see cref="ColumnBlock.Width"/> fields (<see cref="ColumnBlock.Entries"/>, read
    /// through <see cref="ColumnBlock.Field"/>: as many rows, whatever its own length says) and a validity of the
    /// structs themselves. Always flat.
    /// </summary>
    Struct,
}

/// <summary>How the rows of a <see cref="ColumnBlock"/> find their values.</summary>
internal enum BlockEncoding : byte
{
    /// <summary>A value per row.</summary>
    Flat,

    /// <summary>One value (and one validity bit) for every row.</summary>
    Constant,

    /// <summary>A 32-bit index per row into the entries of a dictionary.</summary>
    Dictionary,
}

/// <summary>
/// A data buffer of strings or binaries: its address and length, and who holds its memory where that is known
/// (<paramref name="owner"/>, a <see cref="GCHandle"/>'s value, 0: no one a result could hold it by, so it is copied).
/// </summary>
internal readonly unsafe struct BytesBuffer(byte* pointer, long length, nint owner = 0)
{
    public readonly byte* Pointer = pointer;
    public readonly long Length = length;

    /// <summary>What a result that shares the buffer keeps a reference to; null when it cannot be shared.</summary>
    public NativeMemoryOwner? Owner => owner == 0 ? null : (NativeMemoryOwner?)GCHandle.FromIntPtr(owner).Target;

    /// <summary><paramref name="length"/> bytes from <paramref name="offset"/>, checked against the buffer.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ReadOnlySpan<byte> Slice(int offset, int length)
    {
        if ((ulong)(uint)offset + (uint)length > (ulong)Length) Outside(offset, length);
        return new ReadOnlySpan<byte>(Pointer + (uint)offset, length);
    }

    /// <summary>The bytes 32-bit offsets reach: all of them, or the first 2 GB.</summary>
    public ReadOnlySpan<byte> AsSpan() => new(Pointer, (int)Math.Min(Length, int.MaxValue));

    private void Outside(int offset, int length) =>
        throw new InvalidDataException($"A value of {(uint)length} bytes at {(uint)offset} is outside its data buffer of {Length} bytes.");
}

/// <summary>
/// A run of rows of one column as the compute kernels read it: addresses of values, a validity of 64-bit words, and how
/// the rows find their values (<see cref="BlockEncoding"/>). It owns nothing: its memory (a batch's buffers, a scratch)
/// must outlive its use.
/// </summary>
internal unsafe struct ColumnBlock
{
    /// <summary>How the values are stored (a dictionary's: its entries).</summary>
    public StorageType Storage;

    public BlockEncoding Encoding;

    /// <summary>
    /// Of <see cref="StorageType.Int128"/> values (every one, also those of null rows): b where all lie within ±2^b, or 0
    /// when that is not known. <see cref="DecimalBlocks"/> finds and uses it.
    /// </summary>
    public byte Bound;

    /// <summary>The bytes of each value of <see cref="StorageType.FixedBytes"/>; the fields of a <see cref="StorageType.Struct"/>.</summary>
    public int Width;

    /// <summary>The rows.</summary>
    public int Length;

    /// <summary>The first row's value (a constant's only one, a dictionary's first index, offsets from the first row's).</summary>
    public void* Values;

    /// <summary>
    /// The valid rows (bit <c>i % 64</c> of word <c>i / 64</c>, the bits past the last row clear), or null when every row
    /// is valid. A constant has one bit. An entry of a dictionary may be null too.
    /// </summary>
    public ulong* Valid;

    /// <summary>The data buffers of strings and binaries.</summary>
    public BytesBuffer* Buffers;

    public int BufferCount;

    /// <summary>
    /// The entries of a dictionary: a flat block. Of a <see cref="StorageType.List"/> the block of its items, of a
    /// <see cref="StorageType.Struct"/> the blocks of its fields (none of them is a dictionary).
    /// </summary>
    public ColumnBlock* Entries;

    /// <summary>A number of its own for each dictionary read (never 0): what was computed on its entries holds for every block with it.</summary>
    public long EntriesId;

    public readonly bool AllValid => Valid == null && Storage != StorageType.Null;

    /// <summary>The values from the first row's (a constant's: one).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly ReadOnlySpan<T> As<T>() where T : unmanaged => new(Values, Encoding == BlockEncoding.Constant ? 1 : Length);

    /// <summary>The words of booleans (a constant's: one bit).</summary>
    public readonly ReadOnlySpan<ulong> Bits => new(Values, Masks.Words(Encoding == BlockEncoding.Constant ? 1 : Length));

    /// <summary>The words of <see cref="Valid"/>; empty when every row is valid.</summary>
    public readonly ReadOnlySpan<ulong> ValidWords => Valid == null ? default : new(Valid, Masks.Words(Encoding == BlockEncoding.Constant ? 1 : Length));

    public readonly ReadOnlySpan<BytesBuffer> DataBuffers => new(Buffers, BufferCount);

    /// <summary>
    /// The value that row <paramref name="row"/> has among those of <see cref="Bytes"/> and <see cref="As{T}"/> (of
    /// <see cref="Entries"/> for a dictionary, whose index is checked).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly int IndexOf(int row)
    {
        if (Encoding == BlockEncoding.Flat) return row;
        if (Encoding == BlockEncoding.Constant) return 0;
        int entry = ((int*)Values)[row];
        if ((uint)entry >= (uint)Entries->Length) throw PastEntries((uint)entry, Entries->Length);
        return entry;
    }

    /// <summary>A dictionary index that names no entry.</summary>
    public static InvalidDataException PastEntries(uint index, int entries) => new($"Dictionary index {index} is past its {entries} entries.");

    /// <summary>
    /// Writes the valid rows into <paramref name="valid"/> (the words of <see cref="Length"/> rows): rows with a valid
    /// value, for a dictionary those whose entry is valid too. Returns whether every row is valid (and then may leave
    /// <paramref name="valid"/> as it was).
    /// </summary>
    /// <exception cref="InvalidDataException">The index of a valid row names no entry.</exception>
    public readonly bool LoadValid(Span<ulong> valid)
    {
        if (Storage == StorageType.Null || Encoding == BlockEncoding.Constant && Valid != null && (*Valid & 1) == 0)
        {
            Masks.Fill(valid, Length, false);
            return Length == 0;
        }
        if (Valid == null || Encoding == BlockEncoding.Constant)
        {
            if (Encoding != BlockEncoding.Dictionary) return true;
            Masks.Fill(valid, Length, true);
        }
        else ValidWords.CopyTo(valid);
        if (Encoding != BlockEncoding.Dictionary) return false;
        ReadOnlySpan<ulong> entryValid = Entries->ValidWords;
        for (int row = 0; row < Length; row++)
        {
            if ((valid[row >> 6] >> (row & 63) & 1) == 0) continue;
            int entry = IndexOf(row);
            if (!entryValid.IsEmpty && (entryValid[entry >> 6] >> (entry & 63) & 1) == 0) valid[row >> 6] &= ~(1UL << (row & 63));
        }
        return Masks.IsFull(valid, Length);
    }

    /// <summary>The bytes of value <paramref name="i"/> of a flat block (a constant's value 0) of strings or binaries, which must not be null.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public readonly ReadOnlySpan<byte> Bytes(int i)
    {
        switch (Storage)
        {
            case StorageType.Views:
            {
                byte* view = (byte*)Values + ((long)i << 4);
                int length = *(int*)view;
                return length <= BytesTests.MaxInline ? new(view + 4, length) : BinaryKernels.Long(new ReadOnlySpan<byte>(view, 16), DataBuffers);
            }
            case StorageType.Offsets:
            {
                int start = ((int*)Values)[i], end = ((int*)Values)[i + 1];
                return Buffers[0].Slice(start, end - start);
            }
            case StorageType.FixedBytes:
                return new((byte*)Values + (long)i * Width, Width);
            default:
                throw new InvalidOperationException($"No bytes in a block of {Storage} values.");
        }
    }

    /// <summary>A flat block of <paramref name="length"/> fixed-width values or bits.</summary>
    public static ColumnBlock Flat(StorageType storage, void* values, ulong* valid, int length) => new()
    {
        Storage = storage,
        Values = values,
        Valid = valid,
        Length = length,
    };

    /// <summary>
    /// The items of a <see cref="StorageType.List"/>'s rows: the block of them, as long as the rows say. (Who shortens a
    /// block changes <see cref="Length"/> alone: what lies in <see cref="Entries"/> may be longer, and is read through
    /// this and <see cref="Field"/> only.)
    /// </summary>
    public readonly ColumnBlock Items
    {
        get
        {
            ColumnBlock items = *Entries;
            items.Length = Length == 0 ? 0 : ((int*)Values)[Length] - ((int*)Values)[0];
            return items;
        }
    }

    /// <summary>Field <paramref name="field"/> of a <see cref="StorageType.Struct"/>'s rows: its block, as long as the rows.</summary>
    public readonly ColumnBlock Field(int field)
    {
        ColumnBlock values = Entries[field];
        values.Length = Length;
        return values;
    }

    /// <summary>A block whose rows are all null.</summary>
    public static ColumnBlock Nulls(int length) => new() { Length = length };
}

/// <summary>The <see cref="StorageType"/>s of Arrow types.</summary>
internal static class StorageTypes
{
    /// <summary>How the values of <paramref name="type"/> (a dictionary's: its entries) are stored, or null for types no block holds (nested, large strings, Decimal256, intervals).</summary>
    public static StorageType? TryOf(IArrowType type) => ValueTypes.ValueType(type) switch
    {
        NullType => StorageType.Null,
        BooleanType => StorageType.Bit,
        Int8Type => StorageType.Int8,
        UInt8Type => StorageType.UInt8,
        Int16Type => StorageType.Int16,
        UInt16Type => StorageType.UInt16,
        Int32Type or Date32Type or Time32Type => StorageType.Int32,
        UInt32Type => StorageType.UInt32,
        Int64Type or Date64Type or Time64Type or TimestampType or DurationType or Decimal64Type => StorageType.Int64,
        UInt64Type => StorageType.UInt64,
        Decimal128Type => StorageType.Int128,
        HalfFloatType => StorageType.Float16,
        FloatType => StorageType.Float32,
        DoubleType => StorageType.Float64,
        StringViewType or BinaryViewType => StorageType.Views,
        StringType or BinaryType => StorageType.Offsets,
        FixedSizeBinaryType and not Decimal256Type => StorageType.FixedBytes,
        _ => null,
    };

    /// <summary>
    /// How blocks hold the values of <paramref name="type"/>, those that are only carried too: what <see cref="TryOf"/>
    /// says, a <see cref="StorageType.List"/> for lists and maps and a <see cref="StorageType.Struct"/> for structs whose
    /// items and fields blocks hold in turn (no dictionary inside them, no struct without fields); null for the rest
    /// (unions). A large list's offsets are read as 32-bit ones: a batch of them holds no more items. How many items the
    /// lists of a fixed size have is said by the type alone: in blocks they are lists as others.
    /// </summary>
    public static StorageType? Carried(IArrowType type) => type is DictionaryType ? TryOf(type) : type switch
    {
        MapType map => Inside(map.KeyValueType) ? StorageType.List : null,
        ListType list => Inside(list.ValueDataType) ? StorageType.List : null,
        LargeListType list => Inside(list.ValueDataType) ? StorageType.List : null,
        FixedSizeListType list => Inside(list.ValueDataType) ? StorageType.List : null,
        StructType fields => fields.Fields.Count > 0 && fields.Fields.All(static f => Inside(f.DataType)) ? StorageType.Struct : null,
        var other => TryOf(other),
    };

    private static bool Inside(IArrowType type) => type is not DictionaryType && Carried(type) is not null;

    /// <summary>Whether values of <paramref name="storage"/> hold blocks in turn (lists, structs).</summary>
    public static bool IsNested(StorageType storage) => storage is StorageType.List or StorageType.Struct;

    /// <summary>As <see cref="TryOf"/>, for a type known to have one.</summary>
    /// <exception cref="ArgumentException">No block holds values of the type.</exception>
    public static StorageType Of(IArrowType type) =>
        TryOf(type) ?? throw new ArgumentException($"{ValueTypes.ValueType(type).Name} values are not computed with.");

    /// <summary>How the blocks an engine works on store the values of <paramref name="type"/>, those only carried too: strings and binaries always as views.</summary>
    /// <exception cref="ArgumentException">No block holds values of the type.</exception>
    public static StorageType InBlocks(IArrowType type) => ValueTypes.IsBytes(type) ? StorageType.Views : Carried(type) ?? Of(type);

    /// <summary>How numbers of type <typeparamref name="T"/> are stored.</summary>
    public static StorageType Of<T>() where T : unmanaged =>
        typeof(T) == typeof(sbyte) ? StorageType.Int8
        : typeof(T) == typeof(byte) ? StorageType.UInt8
        : typeof(T) == typeof(short) ? StorageType.Int16
        : typeof(T) == typeof(ushort) ? StorageType.UInt16
        : typeof(T) == typeof(int) ? StorageType.Int32
        : typeof(T) == typeof(uint) ? StorageType.UInt32
        : typeof(T) == typeof(long) ? StorageType.Int64
        : typeof(T) == typeof(ulong) ? StorageType.UInt64
        : typeof(T) == typeof(Int128) ? StorageType.Int128
        : typeof(T) == typeof(Half) ? StorageType.Float16
        : typeof(T) == typeof(float) ? StorageType.Float32
        : typeof(T) == typeof(double) ? StorageType.Float64
        : throw new ArgumentException($"{typeof(T).Name} values are not stored in blocks.");

    /// <summary>The bytes of a fixed-width value (a view's 16); 0 for bits, offsets, fixed-size binaries (their block says) and nulls.</summary>
    public static int Size(StorageType storage) => storage switch
    {
        StorageType.Int8 or StorageType.UInt8 => 1,
        StorageType.Int16 or StorageType.UInt16 or StorageType.Float16 => 2,
        StorageType.Int32 or StorageType.UInt32 or StorageType.Float32 => 4,
        StorageType.Int64 or StorageType.UInt64 or StorageType.Float64 => 8,
        StorageType.Int128 or StorageType.Views => 16,
        _ => 0,
    };
}
