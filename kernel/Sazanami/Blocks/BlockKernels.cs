using System.Numerics;
using System.Numerics.Tensors;
using System.Runtime.Intrinsics;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

/// <summary>
/// Kernels that move values between <see cref="ColumnBlock"/>s without looking at them: a block made flat, rows chosen
/// from two blocks, rows compacted by a mask. Results lie in the scratch given or in the memory of the blocks they came
/// from. Strings and binaries must be views (<see cref="ArrowBlocks"/> gives them so when asked).
/// </summary>
internal static unsafe partial class BlockKernels
{
    /// <summary>
    /// The rows of <paramref name="block"/> as a flat block of <paramref name="storage"/> (its own, or any for a block of
    /// nulls): itself when it is one; a constant repeated; a dictionary looked up. Null rows hold a zero where they are written.
    /// Nulls asked for as lists or structs stay the block of nulls they are.
    /// </summary>
    public static ColumnBlock Flatten(in ColumnBlock block, StorageType storage, BlockScratch scratch)
    {
        if (block.Storage != storage && block.Storage != StorageType.Null) throw new ArgumentException($"A block of {block.Storage} values is not one of {storage} values.");
        if (block.Storage == storage && (block.Encoding == BlockEncoding.Flat || storage == StorageType.Null)) return block;
        // Lists and structs are flat as they are; one whose rows are all null stays a block of nulls (no one knows its items here).
        if (StorageTypes.IsNested(storage)) return block.Storage == StorageType.Null ? block : throw Unsupported(storage);
        int length = block.Length, words = Masks.Words(length);
        ulong* valid = scratch.RentPointer<ulong>(words);
        var validWords = new Span<ulong>(valid, words);
        ColumnBlock flat = ColumnBlock.Flat(storage, null, block.LoadValid(validWords) ? null : valid, length);
        // The data buffers of a dictionary are its entries'.
        ref readonly ColumnBlock values = ref block.Encoding == BlockEncoding.Dictionary ? ref *block.Entries : ref block;
        flat.Buffers = values.Buffers;
        flat.BufferCount = values.BufferCount;
        flat.Bound = block.Storage == StorageType.Null ? (byte)1 : values.Bound; // null rows are written as zeros
        if (storage == StorageType.Bit)
        {
            var bits = new Span<ulong>(flat.Values = scratch.RentPointer<ulong>(words), words);
            if (block.Storage == StorageType.Null) bits.Clear();
            else if (block.Encoding == BlockEncoding.Constant) Masks.Fill(bits, length, (block.Bits[0] & 1) != 0);
            else
            {
                bits.Clear();
                ReadOnlySpan<ulong> entries = values.Bits;
                for (int row = 0; row < length; row++)
                {
                    if (flat.Valid != null && (valid[row >> 6] >> (row & 63) & 1) == 0) continue;
                    int entry = block.IndexOf(row);
                    bits[row >> 6] |= (entries[entry >> 6] >> (entry & 63) & 1) << (row & 63);
                }
            }
            return flat;
        }
        flat.Values = StorageTypes.Size(storage) switch
        {
            1 => Spread<byte>(block, flat.ValidWords, scratch),
            2 => Spread<ushort>(block, flat.ValidWords, scratch),
            4 => Spread<uint>(block, flat.ValidWords, scratch),
            8 => Spread<ulong>(block, flat.ValidWords, scratch),
            16 => Spread<Int128>(block, flat.ValidWords, scratch),
            _ => throw Unsupported(storage),
        };
        return flat;
    }

    /// <summary>The rows a boolean <paramref name="condition"/> is true for (not false, not null) as bits, into <paramref name="rows"/>.</summary>
    public static void LoadTrue(in ColumnBlock condition, Span<ulong> rows, BlockScratch scratch)
    {
        ColumnBlock flat = Flatten(condition, StorageType.Bit, scratch);
        flat.Bits.CopyTo(rows);
        if (flat.Valid != null) Masks.And(rows, flat.ValidWords);
    }

    /// <summary>Whether <see cref="Part"/> cuts a block: a flat one of values that lie by the row, or of structs of such.</summary>
    public static bool HasParts(in ColumnBlock block)
    {
        if (block.Storage == StorageType.Null) return true;
        if (block.Encoding != BlockEncoding.Flat || block.Storage == StorageType.List) return false;
        for (int f = 0; block.Storage == StorageType.Struct && f < block.Width; f++)
        {
            if (!HasParts(block.Entries[f])) return false;
        }
        return true;
    }

    /// <summary><paramref name="length"/> rows of a block that <see cref="HasParts"/>, from <paramref name="start"/> on, a multiple of 64: the same memory.</summary>
    public static ColumnBlock Part(in ColumnBlock block, int start, int length, BlockScratch scratch)
    {
        ColumnBlock part = block;
        part.Length = length;
        if (block.Storage == StorageType.Null) return part;
        if (block.Valid != null) part.Valid += start >> 6;
        if (block.Storage == StorageType.Struct)
        {
            part.Entries = scratch.RentPointer<ColumnBlock>(block.Width);
            for (int f = 0; f < block.Width; f++) part.Entries[f] = Part(block.Entries[f], start, length, scratch);
        }
        else part.Values = (byte*)block.Values + (block.Storage switch { StorageType.Bit => start >> 3, StorageType.FixedBytes => (long)start * block.Width, var storage => (long)start * StorageTypes.Size(storage) });
        return part;
    }

    /// <summary>
    /// The bytes of a flat block that lie outside its rows: of views the strings in the data buffers, of offsets the strings
    /// they span, of lists their items (the width of each, and what lies outside those in turn), of structs what lies outside
    /// their fields. Lists are counted by their two end offsets, whatever rows are null.
    /// </summary>
    public static long LongBytes(in ColumnBlock block)
    {
        switch (block.Storage)
        {
            case StorageType.Views:
            {
                long bytes = 0;
                for (int row = 0; row < block.Length; row++)
                {
                    int length = *(int*)((byte*)block.Values + 16L * row);
                    if (length > BytesTests.MaxInline && (block.Valid == null || (block.Valid[row >> 6] >> (row & 63) & 1) != 0)) bytes += length;
                }
                return bytes;
            }
            case StorageType.Offsets:
                return block.Length == 0 ? 0 : ((int*)block.Values)[block.Length] - ((int*)block.Values)[0];
            case StorageType.List:
            {
                ColumnBlock items = block.Items;
                return RowBytes(items) + LongBytes(items);
            }
            case StorageType.Struct:
            {
                long bytes = 0;
                for (int f = 0; f < block.Width; f++) bytes += LongBytes(block.Field(f));
                return bytes;
            }
            default:
                return 0;
        }

        // What the rows of a block take themselves: values, views, offsets, a struct's fields each.
        static long RowBytes(in ColumnBlock block)
        {
            switch (block.Storage)
            {
                case StorageType.Null: return 0;
                case StorageType.Bit: return (block.Length + 7) / 8;
                case StorageType.FixedBytes: return (long)block.Length * block.Width;
                case StorageType.Offsets or StorageType.List: return (long)block.Length * sizeof(int);
                case StorageType.Struct:
                {
                    long bytes = 0;
                    for (int f = 0; f < block.Width; f++) bytes += RowBytes(block.Field(f));
                    return bytes;
                }
                default: return (long)block.Length * StorageTypes.Size(block.Storage);
            }
        }
    }

    /// <summary>The rows valid in both blocks of as many rows (null: all of them), which may be a mask of theirs; a constant's own null is the caller's to look at.</summary>
    public static ulong* ValidInBoth(in ColumnBlock a, in ColumnBlock b, BlockScratch scratch)
    {
        ulong* x = a.Encoding == BlockEncoding.Constant ? null : a.Valid, y = b.Encoding == BlockEncoding.Constant ? null : b.Valid;
        if (x == null || y == null || x == y) return x == null ? y : x;
        int words = Masks.Words(a.Length);
        ulong* both = scratch.RentPointer<ulong>(words);
        for (int w = 0; w < words; w++) both[w] = x[w] & y[w];
        return both;
    }

    /// <summary>Booleans as numbers, 0 and 1.</summary>
    public static ColumnBlock FromBits<T>(in ColumnBlock block, BlockScratch scratch) where T : unmanaged, INumber<T>
    {
        ColumnBlock flat = Flatten(block, StorageType.Bit, scratch);
        T* target = scratch.RentPointer<T>(block.Length);
        ulong* bits = (ulong*)flat.Values;
        for (int row = 0; row < block.Length; row++) target[row] = T.CreateTruncating(bits[row >> 6] >> (row & 63) & 1);
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, flat.Valid, block.Length);
    }

    /// <summary>The whole numbers at or below the quotients of 64-bit or 32-bit integers by one <paramref name="divisor"/> above 1.</summary>
    public static ColumnBlock FloorDivide<T>(in ColumnBlock block, long divisor, BlockScratch scratch) where T : unmanaged, IBinaryInteger<T>
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(divisor, 2);
        ColumnBlock flat = Flatten(block, StorageTypes.Of<T>(), scratch);
        T* values = (T*)flat.Values, target = scratch.RentPointer<T>(block.Length); // every row is written, the null ones too
        ConstantDivisor by = new(divisor);
        for (int row = 0; row < block.Length; row++) target[row] = T.CreateTruncating(by.Floor(long.CreateTruncating(values[row])));
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, flat.Valid, block.Length);
    }

    /// <summary>Floating values rounded to <paramref name="digits"/> places, of a double up to 15, of a float up to 6 (<see cref="RoundToPlaces"/>).</summary>
    public static ColumnBlock Round<T>(in ColumnBlock block, int digits, MidpointRounding mode, BlockScratch scratch) where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        ColumnBlock flat = Flatten(block, StorageTypes.Of<T>(), scratch);
        T* target = scratch.RentPointer<T>(block.Length);
        ReadOnlySpan<T> values = flat.As<T>();
        if (digits == 0) TensorPrimitives.Round(values, mode, new(target, values.Length));
        else if (typeof(T) == typeof(float)) RoundToPlaces.Round(flat.As<float>(), digits, mode, new((float*)target, values.Length));
        else RoundToPlaces.Round(flat.As<double>(), digits, mode, new((double*)target, values.Length));
        return ColumnBlock.Flat(StorageTypes.Of<T>(), target, flat.Valid, block.Length);
    }

    private static T* Spread<T>(in ColumnBlock block, ReadOnlySpan<ulong> valid, BlockScratch scratch) where T : unmanaged
    {
        T* target = scratch.RentPointer<T>(block.Length);
        var values = new Span<T>(target, block.Length);
        if (block.Storage == StorageType.Null) values.Clear();
        else if (block.Encoding == BlockEncoding.Constant) values.Fill(*(T*)block.Values);
        else
        {
            T* entries = (T*)block.Entries->Values;
            for (int row = 0; row < values.Length; row++)
                values[row] = valid.IsEmpty || (valid[row >> 6] >> (row & 63) & 1) != 0 ? entries[block.IndexOf(row)] : default;
        }
        return target;
    }

    /// <summary>
    /// For each row the value (or null) of <paramref name="taken"/> where <paramref name="take"/> has its bit, else that
    /// of <paramref name="other"/>: a flat block of <paramref name="storage"/> (of lists or structs too). Both blocks have as many rows.
    /// </summary>
    public static ColumnBlock Choose(ReadOnlySpan<ulong> take, in ColumnBlock taken, in ColumnBlock other, StorageType storage, BlockScratch scratch)
    {
        int length = taken.Length, words = Masks.Words(length);
        if (other.Length != length) throw new ArgumentException($"Blocks of {length} and {other.Length} rows.");
        if (storage == StorageType.Null) return ColumnBlock.Nulls(length);
        if (StorageTypes.IsNested(storage)) return NestedBlocks.Choose(take, taken, other, scratch);
        take = take[..words];
        // Values or nulls (CASE WHEN .. THEN x END): the values stay where they are, fewer of them valid.
        if (IsNulls(other)) return Masked(Flatten(taken, storage, scratch), take, 0, scratch);
        if (IsNulls(taken)) return Masked(Flatten(other, storage, scratch), take, ulong.MaxValue, scratch);
        ColumnBlock a = Flatten(taken, storage, scratch), b = Flatten(other, storage, scratch);
        ColumnBlock result = ColumnBlock.Flat(storage, null, null, length);
        if (a.Valid != null || b.Valid != null)
        {
            result.Valid = scratch.RentPointer<ulong>(words);
            for (int w = 0; w < words; w++)
            {
                ulong rows = w == words - 1 ? Masks.LastWord(length) : ulong.MaxValue;
                result.Valid[w] = (a.Valid != null ? a.Valid[w] : rows) & take[w] | (b.Valid != null ? b.Valid[w] : rows) & ~take[w];
            }
        }
        if (a.Bound != 0 && b.Bound != 0) result.Bound = Math.Max(a.Bound, b.Bound);
        if (storage == StorageType.Bit)
        {
            ulong* bits = scratch.RentPointer<ulong>(words);
            for (int w = 0; w < words; w++) bits[w] = a.Bits[w] & take[w] | b.Bits[w] & ~take[w];
            result.Values = bits;
            return result;
        }
        if (storage == StorageType.Views) return Views(take, a, b, result, scratch);
        result.Values = StorageTypes.Size(storage) switch
        {
            1 => Pick<byte>(take, a, b, scratch),
            2 => Pick<ushort>(take, a, b, scratch),
            4 => Pick<uint>(take, a, b, scratch),
            8 => Pick<ulong>(take, a, b, scratch),
            16 => Pick<Int128>(take, a, b, scratch),
            _ => throw Unsupported(storage),
        };
        return result;
    }

    /// <summary>Whether every row is null, as a block alone tells.</summary>
    private static bool IsNulls(in ColumnBlock block) => block.Storage == StorageType.Null || block.Encoding == BlockEncoding.Constant && block.Valid != null && (block.Valid[0] & 1) == 0;

    /// <summary>A flat block whose rows are null too where <paramref name="take"/>, its bits turned by <paramref name="turn"/>, has none.</summary>
    private static ColumnBlock Masked(ColumnBlock flat, ReadOnlySpan<ulong> take, ulong turn, BlockScratch scratch)
    {
        ulong* valid = scratch.RentPointer<ulong>(take.Length);
        for (int w = 0; w < take.Length; w++) valid[w] = (take[w] ^ turn) & (flat.Valid != null ? flat.Valid[w] : w == take.Length - 1 ? Masks.LastWord(flat.Length) : ulong.MaxValue);
        flat.Valid = valid;
        return flat;
    }

    /// <summary>For two bits the masks of two values of 16 bytes.</summary>
    internal static readonly ulong[] PairMasks = [0, 0, 0, 0, ulong.MaxValue, ulong.MaxValue, 0, 0, 0, 0, ulong.MaxValue, ulong.MaxValue, ulong.MaxValue, ulong.MaxValue, ulong.MaxValue, ulong.MaxValue];

    /// <summary>For four bits the masks of four values of 8 bytes.</summary>
    internal static readonly ulong[] QuadMasks = [.. Enumerable.Range(0, 64).Select(static i => (i >> 2 >> (i & 3) & 1) != 0 ? ulong.MaxValue : 0)];

    /// <summary>The same as <see cref="Pick(ReadOnlySpan{ulong}, Int128*, Int128*, int, Int128*, int)"/> of values of 8 bytes, four at a time.</summary>
    internal static void Pick(ReadOnlySpan<ulong> take, ulong* x, ulong* y, int step, ulong* target, int length)
    {
        if (length == 0) return;
        int row = 0;
        Vector256<ulong> one = Vector256.Create(*y);
        fixed (ulong* masks = QuadMasks)
        fixed (ulong* bits = take)
        {
            for (; row + 4 <= length; row += 4)
            {
                Vector256<ulong> mask = Vector256.Load(masks + 4 * (bits[row >> 6] >> (row & 63) & 15));
                Vector256.ConditionalSelect(mask, Vector256.Load(x + row), step == 0 ? one : Vector256.Load(y + row)).Store(target + row);
            }
        }
        for (; row < length; row++) target[row] = (take[row >> 6] >> (row & 63) & 1) != 0 ? x[row] : y[row * step];
    }

    /// <summary>
    /// For each row the value of 16 bytes of <paramref name="x"/> where <paramref name="take"/> has its bit, else that of <paramref name="y"/>, one for every row where
    /// <paramref name="step"/> is 0. Two at a time, by a mask looked up: a choice by <c>?:</c> is a branch here, which rows in no pattern mislead.
    /// </summary>
    internal static void Pick(ReadOnlySpan<ulong> take, Int128* x, Int128* y, int step, Int128* target, int length)
    {
        if (length == 0) return;
        int row = 0;
        // (One value for all rows is put side by side with itself.)
        Int128* pair = stackalloc Int128[2] { *y, *y };
        fixed (ulong* masks = PairMasks)
        fixed (ulong* bits = take)
        {
            for (; row + 2 <= length; row += 2)
            {
                Vector256<ulong> mask = Vector256.Load(masks + 4 * (bits[row >> 6] >> (row & 63) & 3));
                Vector256.ConditionalSelect(mask, Vector256.Load((ulong*)(x + row)), Vector256.Load((ulong*)(step == 0 ? pair : y + row))).Store((ulong*)(target + row));
            }
        }
        if (row < length) target[row] = (take[row >> 6] >> (row & 63) & 1) != 0 ? x[row] : y[row * step];
    }

    private static T* Pick<T>(ReadOnlySpan<ulong> take, in ColumnBlock a, in ColumnBlock b, BlockScratch scratch) where T : unmanaged
    {
        T* target = scratch.RentPointer<T>(a.Length), x = (T*)a.Values, y = (T*)b.Values;
        if (sizeof(T) == 16)
        {
            Pick(take, (Int128*)x, (Int128*)y, 1, (Int128*)target, a.Length);
            return target;
        }
        if (sizeof(T) == 8)
        {
            Pick(take, (ulong*)x, (ulong*)y, 1, (ulong*)target, a.Length);
            return target;
        }
        for (int row = 0; row < a.Length; row++) target[row] = (take[row >> 6] >> (row & 63) & 1) != 0 ? x[row] : y[row];
        return target;
    }

    /// <summary>A block as <see cref="Pick(ColumnBlock[], int*, int*, int, StorageType, BlockScratch)"/> takes it: of <paramref name="storage"/>, not a dictionary.</summary>
    public static ColumnBlock Pickable(in ColumnBlock block, StorageType storage, BlockScratch scratch) =>
        block.Encoding == BlockEncoding.Constant && block.Storage == storage && !StorageTypes.IsNested(storage) ? block : Flatten(block, storage, scratch);

    /// <summary>
    /// <paramref name="count"/> values, each that of row <c>rows[i]</c> of the block <c>which[i]</c> of <paramref name="blocks"/> (<see cref="Pickable"/>):
    /// a flat block of <paramref name="storage"/>. Neither is checked.
    /// </summary>
    public static ColumnBlock Pick(ColumnBlock[] blocks, int* which, int* rows, int count, StorageType storage, BlockScratch scratch)
    {
        if (storage == StorageType.Null) return ColumnBlock.Nulls(count);
        if (StorageTypes.IsNested(storage)) return PickNested(blocks, which, rows, count, storage, scratch);
        // Of a constant every row is the first.
        void** values = (void**)scratch.RentPointer<nint>(blocks.Length);
        ulong** valid = (ulong**)scratch.RentPointer<nint>(blocks.Length);
        int* steps = scratch.RentPointer<int>(blocks.Length);
        bool nulls = false, bound = true;
        ColumnBlock result = ColumnBlock.Flat(storage, null, null, count);
        for (int b = 0; b < blocks.Length; b++)
        {
            ref readonly ColumnBlock block = ref blocks[b];
            values[b] = block.Values;
            valid[b] = block.Valid;
            steps[b] = block.Encoding == BlockEncoding.Constant ? 0 : 1;
            nulls |= block.Valid != null;
            bound &= block.Bound != 0;
            result.Bound = Math.Max(result.Bound, block.Bound);
            result.BufferCount += block.BufferCount;
        }
        if (!bound) result.Bound = 0;
        if (nulls)
        {
            result.Valid = scratch.RentPointer<ulong>(Masks.Words(count));
            new Span<ulong>(result.Valid, Masks.Words(count)).Clear();
            for (int i = 0; i < count; i++)
            {
                ulong* of = valid[which[i]];
                int row = rows[i] * steps[which[i]];
                result.Valid[i >> 6] |= (of == null ? 1 : of[row >> 6] >> (row & 63) & 1) << (i & 63);
            }
        }
        if (storage == StorageType.Bit)
        {
            ulong* bits = scratch.RentPointer<ulong>(Masks.Words(count));
            new Span<ulong>(bits, Masks.Words(count)).Clear();
            for (int i = 0; i < count; i++)
            {
                int row = rows[i] * steps[which[i]];
                bits[i >> 6] |= (((ulong*)values[which[i]])[row >> 6] >> (row & 63) & 1) << (i & 63);
            }
            result.Values = bits;
            return result;
        }
        result.Values = StorageTypes.Size(storage) switch
        {
            1 => Picked<byte>(values, steps, which, rows, count, scratch),
            2 => Picked<ushort>(values, steps, which, rows, count, scratch),
            4 => Picked<uint>(values, steps, which, rows, count, scratch),
            8 => Picked<ulong>(values, steps, which, rows, count, scratch),
            16 => Picked<Int128>(values, steps, which, rows, count, scratch),
            _ => throw Unsupported(storage),
        };
        if (storage != StorageType.Views || result.BufferCount == 0) return result;
        // The data buffers of all, one block's behind the other's; the long views renumbered (a null's may hold anything: left alone).
        result.Buffers = scratch.RentPointer<BytesBuffer>(result.BufferCount);
        int* first = scratch.RentPointer<int>(blocks.Length);
        for (int b = 0, at = 0; b < blocks.Length; at += blocks[b++].BufferCount)
        {
            first[b] = at;
            blocks[b].DataBuffers.CopyTo(new Span<BytesBuffer>(result.Buffers + at, blocks[b].BufferCount));
        }
        for (int i = 0; i < count; i++)
        {
            int* view = (int*)((Int128*)result.Values + i);
            if (view[0] > BytesTests.MaxInline && (result.Valid == null || (result.Valid[i >> 6] >> (i & 63) & 1) != 0)) view[2] += first[which[i]];
        }
        return result;
    }

    private static T* Picked<T>(void** values, int* steps, int* which, int* rows, int count, BlockScratch scratch) where T : unmanaged
    {
        T* target = scratch.RentPointer<T>(count);
        for (int i = 0; i < count; i++) target[i] = ((T*)values[which[i]])[rows[i] * steps[which[i]]];
        return target;
    }

    // Lists and structs: the rows taken of each block, and chosen from one after another.
    private static ColumnBlock PickNested(ColumnBlock[] blocks, int* which, int* rows, int count, StorageType storage, BlockScratch scratch)
    {
        ColumnBlock result = Take(blocks[0], rows, count, false, scratch);
        for (int b = 1; b < blocks.Length; b++)
        {
            Span<ulong> own = scratch.RentMask(count);
            own.Clear();
            for (int i = 0; i < count; i++) own[i >> 6] |= (which[i] == b ? 1UL : 0) << (i & 63);
            result = Choose(own, Take(blocks[b], rows, count, false, scratch), result, storage, scratch);
        }
        return result;
    }

    // Views of both blocks over the data buffers of both: those of `a` come after those of `b`, its long views renumbered.
    private static ColumnBlock Views(ReadOnlySpan<ulong> take, in ColumnBlock a, in ColumnBlock b, ColumnBlock result, BlockScratch scratch)
    {
        int length = a.Length;
        Int128* target = Pick<Int128>(take, a, b, scratch);
        result.Values = target;
        result.BufferCount = a.BufferCount + b.BufferCount;
        result.Buffers = scratch.RentPointer<BytesBuffer>(result.BufferCount);
        var buffers = new Span<BytesBuffer>(result.Buffers, result.BufferCount);
        b.DataBuffers.CopyTo(buffers);
        a.DataBuffers.CopyTo(buffers[b.BufferCount..]);
        if (a.BufferCount == 0 || b.BufferCount == 0) return result;
        ReadOnlySpan<ulong> valid = result.ValidWords;
        for (int w = 0; w < take.Length; w++)
        {
            // Null views may hold anything: they are left alone.
            for (ulong rows = valid.IsEmpty ? take[w] : take[w] & valid[w]; rows != 0; rows &= rows - 1)
            {
                int* view = (int*)(target + ((w << 6) + BitOperations.TrailingZeroCount(rows)));
                if (view[0] > BytesTests.MaxInline) view[2] += b.BufferCount;
            }
        }
        return result;
    }

    /// <summary>The <paramref name="kept"/> rows of <paramref name="block"/> that <paramref name="keep"/> has the bits of, in order; the encoding stays.</summary>
    public static ColumnBlock Compact(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch)
    {
        ColumnBlock result = block;
        result.Length = kept;
        if (kept == block.Length || block.Encoding == BlockEncoding.Constant || block.Storage == StorageType.Null) return result;
        int length = block.Length;
        keep = keep[..Masks.Words(length)];
        if (StorageTypes.IsNested(block.Storage) && block.Encoding != BlockEncoding.Dictionary) return CompactNested(block, keep, kept, scratch);
        result.Valid = CompactValid(block, keep, kept, scratch);
        result.Values = block.Encoding == BlockEncoding.Dictionary ? Values<uint>(block.Values, keep, length, kept, scratch)
            : block.Storage == StorageType.Bit ? Bits(block.Bits, keep, length, kept, scratch, out _)
            : StorageTypes.Size(block.Storage) switch
            {
                1 => Values<byte>(block.Values, keep, length, kept, scratch),
                2 => Values<ushort>(block.Values, keep, length, kept, scratch),
                4 => Values<uint>(block.Values, keep, length, kept, scratch),
                8 => Values<ulong>(block.Values, keep, length, kept, scratch),
                16 => Values<Int128>(block.Values, keep, length, kept, scratch),
                _ => throw Unsupported(block.Storage),
            };
        return result;
    }

    /// <summary>The validity of those rows of a flat block or a dictionary's; null when each is valid.</summary>
    public static ulong* CompactValid(in ColumnBlock block, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch)
    {
        if (block.Valid == null) return null;
        ulong* valid = Bits(block.ValidWords, keep, block.Length, kept, scratch, out int set);
        return set == kept ? null : valid;
    }

    private static T* Values<T>(void* values, ReadOnlySpan<ulong> keep, int length, int kept, BlockScratch scratch) where T : unmanaged
    {
        T* target = scratch.RentPointer<T>(kept);
        MaskCompact.Values(new ReadOnlySpan<T>(values, length), keep, default, length, new Span<T>(target, kept));
        return target;
    }

    private static ulong* Bits(ReadOnlySpan<ulong> bits, ReadOnlySpan<ulong> keep, int length, int kept, BlockScratch scratch, out int set)
    {
        ulong* target = scratch.RentPointer<ulong>(Masks.Words(kept));
        set = MaskCompact.Bits(bits, keep, length, new Span<ulong>(target, Masks.Words(kept)));
        return target;
    }

    private static InvalidOperationException Unsupported(StorageType storage) => new($"No kernel for a block of {storage} values.");
}
