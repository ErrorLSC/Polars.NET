using System.Numerics;
using System.Runtime.InteropServices;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Joining;

/// <summary>
/// Which values one column of a join's keys has on the build side: a bit for every whole number (or date, or time) between its least and its greatest. To ask it of a row
/// costs one look at a bit, where the whole key has to be hashed and searched for: of a key of several columns, the one with few of the values there are tells most rows
/// without a match by itself.
/// </summary>
internal sealed unsafe class KeyMarks : IDisposable
{
    /// <summary>The most numbers between the least and the greatest (8 MB of bits).</summary>
    private const long MostRange = 1L << 26;

    private readonly NativeArray<ulong> _bits;
    private readonly long _least;
    private readonly ulong _range; // the numbers from the least to the greatest; the bit behind them, which no value has, is for all others

    private KeyMarks(long least, ulong range)
    {
        (_least, _range) = (least, range);
        _bits = new((int)(range >> 6) + 1);
        _bits.Clear();
    }

    /// <summary>How many values there are.</summary>
    public int Distinct { get; private set; }

    /// <summary>The marks of a flat block's values; null where they are no whole numbers of 64 bits at most, lie too far apart, or there are none.</summary>
    public static KeyMarks? Of(in ColumnBlock column) => column.Storage switch
    {
        StorageType.Int8 => Of<sbyte>(column),
        StorageType.UInt8 => Of<byte>(column),
        StorageType.Int16 => Of<short>(column),
        StorageType.UInt16 => Of<ushort>(column),
        StorageType.Int32 => Of<int>(column),
        StorageType.UInt32 => Of<uint>(column),
        StorageType.Int64 => Of<long>(column),
        _ => null,
    };

    private static KeyMarks? Of<T>(in ColumnBlock column) where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
    {
        T* values = (T*)column.Values;
        ulong* valid = column.Valid;
        int length = column.Length;
        T least = T.MaxValue, greatest = T.MinValue;
        bool any = valid == null && length > 0;
        if (any) MinMax.Integers(new ReadOnlySpan<T>(values, length), out least, out greatest);
        else if (valid != null)
        {
            for (int i = 0; i < length; i++)
            {
                if (!Has(i)) continue;
                any = true;
                least = T.Min(least, values[i]);
                greatest = T.Max(greatest, values[i]);
            }
        }
        if (!any) return null;
        long from = long.CreateTruncating(least);
        ulong apart = (ulong)(long.CreateTruncating(greatest) - from);
        if (apart >= MostRange) return null;
        KeyMarks marks = new(from, apart + 1);
        Span<ulong> bits = marks._bits.Span;
        for (int i = 0; i < length; i++)
        {
            if (!Has(i)) continue;
            ulong at = (ulong)(long.CreateTruncating(values[i]) - from);
            bits[(int)(at >> 6)] |= 1UL << (int)at;
        }
        foreach (ulong word in bits) marks.Distinct += BitOperations.PopCount(word);
        return marks;

        bool Has(int row) => valid == null || (valid[row >> 6] >> (row & 63) & 1) != 0;
    }

    /// <summary>The values, each once, ascending.</summary>
    public long[] Values()
    {
        long[] values = new long[Distinct];
        int next = 0;
        Span<ulong> bits = _bits.Span;
        for (int w = 0; w < bits.Length; w++)
        {
            for (ulong left = bits[w]; left != 0; left &= left - 1) values[next++] = _least + 64L * w + BitOperations.TrailingZeroCount(left);
        }
        return values;
    }

    /// <summary>Clears in <paramref name="keep"/>, a bit for each row of a flat block, the rows whose value has no mark, and those without a value.</summary>
    public void Keep(in ColumnBlock column, Span<ulong> keep)
    {
        switch (column.Storage)
        {
            case StorageType.Int8: Keep<sbyte>(column, keep); break;
            case StorageType.UInt8: Keep<byte>(column, keep); break;
            case StorageType.Int16: Keep<short>(column, keep); break;
            case StorageType.UInt16: Keep<ushort>(column, keep); break;
            case StorageType.Int32: Keep<int>(column, keep); break;
            case StorageType.UInt32: Keep<uint>(column, keep); break;
            case StorageType.Int64: Keep<long>(column, keep); break;
            default: throw new ArgumentException($"Values stored as {column.Storage} have no marks.", nameof(column));
        }
    }

    private void Keep<T>(in ColumnBlock column, Span<ulong> keep) where T : unmanaged, IBinaryInteger<T>
    {
        T* values = (T*)column.Values;
        ulong* valid = column.Valid;
        int length = column.Length;
        ref ulong bits = ref MemoryMarshal.GetReference(_bits.Span);
        long least = _least;
        ulong range = _range;
        for (int w = 0; w << 6 < length; w++)
        {
            ulong word = keep[w];
            if (valid != null) word &= valid[w];
            if (word != 0)
            {
                T* at = values + (w << 6);
                int rows = Math.Min(64, length - (w << 6));
                ulong marked = 0;
                for (int i = 0; i < rows; i++)
                {
                    ulong place = (ulong)(long.CreateTruncating(at[i]) - least);
                    place = place < range ? place : range;
                    marked |= (System.Runtime.CompilerServices.Unsafe.Add(ref bits, (nint)(place >> 6)) >> (int)place & 1) << i;
                }
                word &= marked;
            }
            keep[w] = word;
        }
    }

    public void Dispose() => _bits.Dispose();
}
