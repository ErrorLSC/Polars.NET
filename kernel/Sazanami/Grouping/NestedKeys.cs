using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;

namespace Kaminari.Sazanami.Grouping;

/// <summary>What a value of lists, maps or structs is told to, part by part, as <see cref="NestedKeys"/> walks it: the same parts for the same value.</summary>
internal interface IKeySink
{
    /// <summary>A byte that says what follows: a null or a value, an item of a list or its end.</summary>
    void Mark(byte mark);

    /// <summary>A number of <paramref name="size"/> bytes (the low ones of <paramref name="value"/>), which is greater where the value it stands for is.</summary>
    void Word(ulong value, int size);

    /// <summary>A string or a binary.</summary>
    void Bytes(ReadOnlySpan<byte> bytes);

    /// <summary>Whether nothing more needs to be told.</summary>
    bool Stopped { get; }
}

/// <summary>
/// Lists, maps and structs as keys: a value where it lies in a block is hashed, written as bytes that compare as the
/// values do (kernel/Samidare/IR/SEMANTICS.md, "Lists, structs and maps as values"), or compared with such bytes, by one
/// walk told to three sinks: two values are the same exactly when their bytes are, and then their hashes are. The bytes
/// are read back into a block of the type (<see cref="Decode"/>), normalized as keys are: a zero without its sign, one NaN.
/// </summary>
/// <remarks>
/// The bytes of a value (a null of its own has none: whoever holds the bytes says which values are null):
/// <list type="bullet">
/// <item>a number as its bytes from the highest on, a signed one with its sign bit turned, a floating one so that its bits
/// sort (-0.0 as 0.0, every NaN one, above all); a boolean as one byte; a decimal as its 16 bytes;</item>
/// <item>a string or binary with each 0x00 as 0x00 0x01, then 0x00 0x00: a string sorts before those it begins;</item>
/// <item>a list (a map: the list of its entries, each a struct of key and value): 0x01 for a null item or 0x02 and the
/// item's bytes, then 0x00 where it ends: a list sorts before those it begins, a null item before every other;</item>
/// <item>a struct: for each field 0x00 for a null or 0x01 and its bytes.</item>
/// </list>
/// </remarks>
internal static unsafe class NestedKeys
{
    private const byte End = 0, NullItem = 1, Item = 2, Null = 0, Valid = 1;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsValid(in ColumnBlock block, int at) => block.Storage != StorageType.Null && (block.Valid == null || (block.Valid[at >> 6] >> (at & 63) & 1) != 0);

    /// <summary>The hash of value <paramref name="at"/> of a flat block of lists or structs, which is not null: the same for values that are the same.</summary>
    public static ulong Hash(in ColumnBlock block, int at)
    {
        Hasher sink = new() { Hash = KeyGroups.Seed };
        Walk(block, at, ref sink);
        return sink.Hash;
    }

    /// <summary>
    /// Writes the bytes of value <paramref name="at"/> of a flat block of lists or structs, which is not null, into
    /// <paramref name="into"/> from <paramref name="from"/> on (what lies before is kept), and returns where they end.
    /// </summary>
    /// <exception cref="NotSupportedException">The bytes would pass 2 GB.</exception>
    public static int Encode(in ColumnBlock block, int at, NativeArray<byte> into, int from)
    {
        Writer sink = new() { Into = into, At = from };
        Walk(block, at, ref sink);
        return sink.At;
    }

    /// <summary>Whether <paramref name="key"/> is the bytes of value <paramref name="at"/> of a flat block of lists or structs, which is not null: nothing is written.</summary>
    public static bool Matches(ReadOnlySpan<byte> key, in ColumnBlock block, int at)
    {
        fixed (byte* bytes = key)
        {
            Matcher sink = new() { At = bytes, End = bytes + key.Length };
            Walk(block, at, ref sink);
            return !sink.Differs && sink.At == sink.End;
        }
    }

    /// <summary>Whether values of <paramref name="type"/> are keys here: lists, maps and structs that blocks hold.</summary>
    public static bool Are(IArrowType type) => type is NestedType && StorageTypes.Carried(type) is StorageType.List or StorageType.Struct;

    /// <summary>The rows a thread writes the bytes of at least, where an array is written by several.</summary>
    private const int PartRows = 16384;

    /// <summary>
    /// The values of an array of lists, maps or structs as binaries that sort as the values do, a null where the value is
    /// null: what a sort takes in the array's place (direction and where nulls go stay its own). Written by up to
    /// <paramref name="threads"/> threads, each <paramref name="partRows"/> rows at least (fewer: for tests).
    /// </summary>
    /// <exception cref="NotSupportedException">The bytes would pass 2 GB.</exception>
    public static IArrowArray Encoded(IArrowArray array, int threads, int partRows = PartRows)
    {
        int rows = array.Length, parts = Math.Clamp(rows / partRows, 1, Math.Max(1, threads));
        NativeArray<byte>[] bytes = [.. Enumerable.Range(0, parts).Select(static _ => new NativeArray<byte>())];
        using NativeArray<int> ends = new(Math.Max(1, rows)); // of each row's bytes among its part's; a null's are none
        try
        {
            WorkGroup.For(0, parts, threads, part =>
            {
                using ArrowBlocks blocks = new();
                using BlockScratch scratch = new();
                blocks.Open([array], views: true);
                NativeArray<byte> into = bytes[part];
                int first = (int)((long)rows * part / parts), last = (int)((long)rows * (part + 1) / parts), at = 0;
                for (int start = first; start < last; start += Step)
                {
                    scratch.Reset();
                    int length = Math.Min(Step, last - start);
                    ColumnBlock block = blocks.Block(0, start, length, scratch);
                    for (int i = 0; i < length; i++)
                    {
                        if (IsValid(block, i)) at = Encode(block, i, into, at);
                        ends.At(start + i) = at;
                    }
                }
            });
            long all = 0;
            for (int part = 0; part < parts; part++)
            {
                int last = (int)((long)rows * (part + 1) / parts);
                if (last > (int)((long)rows * part / parts)) all += ends.At(last - 1);
            }
            if (all > System.Array.MaxLength) throw new NotSupportedException("The keys of lists, maps or structs to sort by take more than 2 GB together.");
            using NativeBinaryBuilder builder = new(BinaryType.Default);
            for (int part = 0; part < parts; part++)
            {
                int first = (int)((long)rows * part / parts), last = (int)((long)rows * (part + 1) / parts);
                for (int row = first, at = 0; row < last; at = ends.At(row++))
                {
                    if (array.IsNull(row)) builder.AppendNull();
                    else builder.Append(bytes[part].AsSpan(at, ends.At(row) - at));
                }
            }
            return builder.ExportArray();
        }
        finally
        {
            foreach (NativeArray<byte> part in bytes) part.Dispose();
        }
    }

    private const int Step = 2048;

    private static void Walk<TSink>(in ColumnBlock block, int at, ref TSink sink) where TSink : struct, IKeySink
    {
        switch (block.Storage)
        {
            case StorageType.List:
            {
                int* offsets = (int*)block.Values;
                ref readonly ColumnBlock items = ref *block.Entries;
                for (int item = offsets[at] - offsets[0], end = offsets[at + 1] - offsets[0]; item < end && !sink.Stopped; item++)
                {
                    if (!IsValid(items, item))
                    {
                        sink.Mark(NullItem);
                        continue;
                    }
                    sink.Mark(Item);
                    Walk(items, item, ref sink);
                }
                sink.Mark(End);
                break;
            }
            case StorageType.Struct:
                for (int f = 0; f < block.Width && !sink.Stopped; f++)
                {
                    ref readonly ColumnBlock field = ref block.Entries[f];
                    if (!IsValid(field, at))
                    {
                        sink.Mark(Null);
                        continue;
                    }
                    sink.Mark(Valid);
                    Walk(field, at, ref sink);
                }
                break;
            case StorageType.Bit:
                sink.Word(((ulong*)block.Values)[at >> 6] >> (at & 63) & 1, 1);
                break;
            case StorageType.Int8:
                sink.Word(((byte*)block.Values)[at] ^ 0x80UL, 1);
                break;
            case StorageType.UInt8:
                sink.Word(((byte*)block.Values)[at], 1);
                break;
            case StorageType.Int16:
                sink.Word(((ushort*)block.Values)[at] ^ 0x8000UL, 2);
                break;
            case StorageType.UInt16:
                sink.Word(((ushort*)block.Values)[at], 2);
                break;
            case StorageType.Int32:
                sink.Word(((uint*)block.Values)[at] ^ 0x8000_0000UL, 4);
                break;
            case StorageType.UInt32:
                sink.Word(((uint*)block.Values)[at], 4);
                break;
            case StorageType.Int64:
                sink.Word(((ulong*)block.Values)[at] ^ 1UL << 63, 8);
                break;
            case StorageType.UInt64:
                sink.Word(((ulong*)block.Values)[at], 8);
                break;
            case StorageType.Int128:
            {
                UInt128 value = ((UInt128*)block.Values)[at];
                sink.Word((ulong)(value >> 64) ^ 1UL << 63, 8);
                sink.Word((ulong)value, 8);
                break;
            }
            case StorageType.Float16:
            {
                Half value = ((Half*)block.Values)[at];
                sink.Word(Ordered(Half.IsNaN(value) ? 0x7E00U : value == Half.Zero ? 0U : BitConverter.HalfToUInt16Bits(value), 16), 2);
                break;
            }
            case StorageType.Float32:
            {
                float value = ((float*)block.Values)[at];
                sink.Word(Ordered(float.IsNaN(value) ? 0x7FC0_0000U : value == 0 ? 0U : BitConverter.SingleToUInt32Bits(value), 32), 4);
                break;
            }
            case StorageType.Float64:
            {
                double value = ((double*)block.Values)[at];
                sink.Word(Ordered(double.IsNaN(value) ? 0x7FF8_0000_0000_0000UL : value == 0 ? 0UL : BitConverter.DoubleToUInt64Bits(value), 64), 8);
                break;
            }
            case StorageType.Views or StorageType.Offsets or StorageType.FixedBytes:
                sink.Bytes(block.Bytes(at));
                break;
            default:
                throw new InvalidOperationException($"{block.Storage} values are no part of a key.");
        }
    }

    // The bits of a floating value of so many bits as a number that sorts as the values do: the positive ones above the negative ones, those the other way round.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong Ordered(ulong bits, int width)
    {
        ulong sign = 1UL << (width - 1), all = sign | (sign - 1);
        return (bits & sign) != 0 ? ~bits & all : bits | sign;
    }

    // Back.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong Floating(ulong ordered, int width)
    {
        ulong sign = 1UL << (width - 1), all = sign | (sign - 1);
        return (ordered & sign) != 0 ? ordered & ~sign : ~ordered & all;
    }

    private struct Hasher : IKeySink
    {
        public ulong Hash;

        public readonly bool Stopped => false;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Mark(byte mark) => Hash = KeyGroups.Fold(Hash, mark);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Word(ulong value, int size) => Hash = KeyGroups.Fold(Hash, value);

        public void Bytes(ReadOnlySpan<byte> bytes) => Hash = KeyGroups.Fold(Hash, (ulong)bytes.Length << 32 | ByteHash.Of(bytes));
    }

    private struct Writer : IKeySink
    {
        public NativeArray<byte> Into;
        public int At;

        public readonly bool Stopped => false;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private byte* Room(int bytes)
        {
            if (bytes > System.Array.MaxLength - At) throw new NotSupportedException("The keys of lists, maps or structs to group or sort by take more than 2 GB together.");
            Into.Grow(At + bytes, At);
            byte* at = (byte*)Unsafe.AsPointer(ref Into.At(At)); // native memory, whose address holds
            At += bytes;
            return at;
        }

        public void Mark(byte mark) => *Room(1) = mark;

        public void Word(ulong value, int size)
        {
            byte* at = Room(size);
            for (int i = 0; i < size; i++) at[i] = (byte)(value >> (8 * (size - 1 - i)));
        }

        public void Bytes(ReadOnlySpan<byte> bytes)
        {
            while (true)
            {
                int zero = bytes.IndexOf((byte)0), run = zero < 0 ? bytes.Length : zero;
                byte* at = Room(run + 2);
                bytes[..run].CopyTo(new Span<byte>(at, run));
                at[run] = 0;
                at[run + 1] = zero < 0 ? (byte)0 : (byte)1;
                if (zero < 0) return;
                bytes = bytes[(zero + 1)..];
            }
        }
    }

    private struct Matcher : IKeySink
    {
        public byte* At, End;
        public bool Differs;

        public readonly bool Stopped => Differs;

        public void Mark(byte mark)
        {
            if (Differs || At >= End || *At++ != mark) Differs = true;
        }

        public void Word(ulong value, int size)
        {
            if (Differs || End - At < size)
            {
                Differs = true;
                return;
            }
            ulong held = 0;
            for (int i = 0; i < size; i++) held = held << 8 | At[i];
            Differs = held != (size == 8 ? value : value & ((1UL << (8 * size)) - 1));
            At += size;
        }

        public void Bytes(ReadOnlySpan<byte> bytes)
        {
            while (!Differs)
            {
                int zero = bytes.IndexOf((byte)0), run = zero < 0 ? bytes.Length : zero;
                if (End - At < run + 2 || !bytes[..run].SequenceEqual(new ReadOnlySpan<byte>(At, run)) || At[run] != 0 || At[run + 1] != (zero < 0 ? 0 : 1))
                {
                    Differs = true;
                    return;
                }
                At += run + 2;
                if (zero < 0) return;
                bytes = bytes[(zero + 1)..];
            }
        }
    }

    /// <summary>
    /// The values of type <paramref name="type"/> (lists, maps or structs as blocks hold them) whose bytes lie one behind
    /// another in <paramref name="bytes"/>, value i from <c>offsets[i]</c> to <c>offsets[i + 1]</c>, a null where
    /// <paramref name="nulls"/> is not 0: a flat block in <paramref name="scratch"/>, its strings as views.
    /// </summary>
    /// <exception cref="InvalidDataException">The bytes are not those of values of the type.</exception>
    public static ColumnBlock Decode(ReadOnlySpan<byte> bytes, ReadOnlySpan<int> offsets, ReadOnlySpan<byte> nulls, IArrowType type, BlockScratch scratch)
    {
        Shape shape = new(type);
        fixed (byte* start = bytes)
        {
            // Once to count what each part holds, once to fill it.
            for (int pass = 0; pass < 2; pass++)
            {
                if (pass == 1) shape.Room(scratch);
                for (int i = 0; i < nulls.Length; i++)
                {
                    if (nulls[i] != 0)
                    {
                        shape.Null(pass == 1);
                        continue;
                    }
                    Reader reader = new() { At = start + offsets[i], End = start + offsets[i + 1] };
                    shape.Value(ref reader, pass == 1);
                    if (reader.At != reader.End) throw Broken();
                }
            }
        }
        return shape.Block(scratch);
    }

    private static InvalidDataException Broken() => new("The bytes of a key of lists, maps or structs are not those of a value of its type.");

    private struct Reader
    {
        public byte* At, End;

        public byte Mark() => At < End ? *At++ : throw Broken();

        public ulong Word(int size)
        {
            if (End - At < size) throw Broken();
            ulong value = 0;
            for (int i = 0; i < size; i++) value = value << 8 | At[i];
            At += size;
            return value;
        }

        /// <summary>The length of the string that follows, which is copied to <paramref name="to"/> where that is given; the reader is then behind it.</summary>
        public int Text(byte* to)
        {
            int length = 0;
            while (true)
            {
                int zero = new ReadOnlySpan<byte>(At, (int)(End - At)).IndexOf((byte)0);
                if (zero < 0 || End - At < zero + 2 || At[zero + 1] > 1) throw Broken();
                bool ends = At[zero + 1] == 0;
                int run = zero + (ends ? 0 : 1); // a 0x00 of the string itself is the one that is there
                if (to != null) new ReadOnlySpan<byte>(At, run).CopyTo(new Span<byte>(to + length, run));
                length += run;
                At += zero + 2;
                if (ends) return length;
            }
        }
    }

    /// <summary>A part of the values read back: a list's items, a struct's fields in turn; what it holds is counted first, then filled.</summary>
    private sealed class Shape
    {
        private readonly StorageType _storage;
        private readonly Shape[] _parts;
        private int _count, _next, _textBytes, _textAt;
        private bool _nulls;
        private ulong* _valid;
        private byte* _values, _text;

        public Shape(IArrowType type)
        {
            (_storage, _parts) = type switch
            {
                MapType map => (StorageType.List, (Shape[])[new(map.KeyValueType)]),
                ListType list => (StorageType.List, [new(list.ValueDataType)]),
                LargeListType list => (StorageType.List, [new(list.ValueDataType)]),
                FixedSizeListType list => (StorageType.List, [new(list.ValueDataType)]),
                StructType fields => (StorageType.Struct, [.. fields.Fields.Select(static f => new Shape(f.DataType))]),
                _ when ValueTypes.IsBytes(type) => (StorageType.Views, []),
                _ => (StorageTypes.Of(type), []),
            };
        }

        private int Size => _storage switch
        {
            StorageType.List => sizeof(int),
            StorageType.Bit or StorageType.Struct or StorageType.Null => 0,
            _ => StorageTypes.Size(_storage),
        };

        /// <summary>Takes the memory for what was counted: every value is written, the validity built by setting bits.</summary>
        public void Room(BlockScratch scratch)
        {
            _next = 0;
            _valid = scratch.RentPointer<ulong>(Masks.Words(_count));
            new Span<ulong>(_valid, Masks.Words(_count)).Clear();
            if (_storage == StorageType.Bit)
            {
                _values = (byte*)scratch.RentPointer<ulong>(Masks.Words(_count));
                new Span<ulong>(_values, Masks.Words(_count)).Clear();
            }
            else if (_storage == StorageType.List)
            {
                _values = (byte*)scratch.RentPointer<int>(_count + 1);
                *(int*)_values = 0;
            }
            else if (Size > 0) _values = scratch.RentPointer<byte>(Math.Max(1, checked(_count * Size)));
            if (_storage == StorageType.Views) _text = scratch.RentPointer<byte>(Math.Max(1, _textBytes));
            foreach (Shape part in _parts) part.Room(scratch);
        }

        /// <summary>A null in the next place: of a struct a null in each field, of a list no items.</summary>
        public void Null(bool fill)
        {
            _nulls = true;
            if (!fill)
            {
                _count++;
                if (_storage == StorageType.Struct)
                {
                    foreach (Shape part in _parts) part.Null(fill);
                }
                return;
            }
            int at = _next++;
            switch (_storage)
            {
                case StorageType.Struct:
                    foreach (Shape part in _parts) part.Null(fill);
                    break;
                case StorageType.List:
                    ((int*)_values)[at + 1] = ((int*)_values)[at];
                    break;
                case StorageType.Bit or StorageType.Null:
                    break;
                default:
                    new Span<byte>(_values + (long)at * Size, Size).Clear();
                    break;
            }
        }

        /// <summary>The value that follows in the next place.</summary>
        public void Value(ref Reader reader, bool fill)
        {
            int at = fill ? _next++ : _count++;
            if (fill) _valid[at >> 6] |= 1UL << (at & 63);
            switch (_storage)
            {
                case StorageType.List:
                {
                    Shape items = _parts[0];
                    int count = 0;
                    for (byte mark = reader.Mark(); mark != End; mark = reader.Mark(), count++)
                    {
                        if (mark == NullItem) items.Null(fill);
                        else if (mark == Item) items.Value(ref reader, fill);
                        else throw Broken();
                    }
                    if (fill) ((int*)_values)[at + 1] = ((int*)_values)[at] + count;
                    break;
                }
                case StorageType.Struct:
                    foreach (Shape field in _parts)
                    {
                        byte mark = reader.Mark();
                        if (mark == NestedKeys.Null) field.Null(fill);
                        else if (mark == Valid) field.Value(ref reader, fill);
                        else throw Broken();
                    }
                    break;
                case StorageType.Views:
                {
                    int length = reader.Text(fill ? _text + _textAt : null);
                    if (!fill)
                    {
                        _textBytes = checked(_textBytes + length);
                        break;
                    }
                    // A view put together whole: an inline one is its image, a long one its length and first bytes, then where it lies.
                    UInt128 image = KeyImage.Of(new ReadOnlySpan<byte>(_text + _textAt, length));
                    ((UInt128*)_values)[at] = KeyImage.Whole(image) ? image : new UInt128((ulong)(uint)_textAt << 32, (ulong)image);
                    _textAt += length;
                    break;
                }
                case StorageType.Bit:
                {
                    ulong bit = reader.Word(1);
                    if (fill) ((ulong*)_values)[at >> 6] |= (bit & 1) << (at & 63);
                    break;
                }
                case StorageType.Int128:
                {
                    ulong high = reader.Word(8) ^ 1UL << 63, low = reader.Word(8);
                    if (fill) ((UInt128*)_values)[at] = new UInt128(high, low);
                    break;
                }
                default:
                {
                    int size = Size;
                    ulong value = reader.Word(size);
                    if (!fill) break;
                    value = _storage switch
                    {
                        StorageType.Int8 or StorageType.Int16 or StorageType.Int32 or StorageType.Int64 => value ^ 1UL << (8 * size - 1),
                        StorageType.Float16 or StorageType.Float32 or StorageType.Float64 => Floating(value, 8 * size),
                        _ => value,
                    };
                    switch (size)
                    {
                        case 1: _values[at] = (byte)value; break;
                        case 2: ((ushort*)_values)[at] = (ushort)value; break;
                        case 4: ((uint*)_values)[at] = (uint)value; break;
                        default: ((ulong*)_values)[at] = value; break;
                    }
                    break;
                }
            }
        }

        /// <summary>What was filled, as a block.</summary>
        public ColumnBlock Block(BlockScratch scratch)
        {
            if (_storage == StorageType.Null) return ColumnBlock.Nulls(_count);
            ColumnBlock block = ColumnBlock.Flat(_storage, _values, _nulls ? _valid : null, _count);
            if (_storage == StorageType.Views)
            {
                block.Buffers = scratch.RentPointer<BytesBuffer>(1);
                *block.Buffers = new(_text, _textBytes);
                block.BufferCount = 1;
            }
            if (_parts.Length == 0) return block;
            block.Entries = scratch.RentPointer<ColumnBlock>(_parts.Length);
            for (int p = 0; p < _parts.Length; p++) block.Entries[p] = _parts[p].Block(scratch);
            if (_storage == StorageType.Struct) block.Width = _parts.Length;
            return block;
        }
    }
}
