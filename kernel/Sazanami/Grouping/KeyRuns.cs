using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.Intrinsics;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Sazanami.Grouping;

/// <summary>
/// Rows whose keys are stored as those of the row above them: tables are often written an order or a ticket at a time, and its customer and day are then the
/// keys of a dozen rows on end. One row of each run is looked up, the others have its group. Keys that are equal and stored otherwise (two zeros, a string in
/// another buffer) begin a run of their own, which costs a look more and changes nothing.
/// </summary>
internal static unsafe class KeyRuns
{
    /// <summary>
    /// The rows that begin a run (bits in <paramref name="starts"/>, those past the last row clear) of flat key columns; returns how many. As soon as some columns have more
    /// than <paramref name="most"/> the others are not looked at, and what is returned is more than that.
    /// </summary>
    public static int Starts(ReadOnlySpan<ColumnBlock> keys, int rows, Span<ulong> starts, int most)
    {
        starts.Clear();
        if (rows == 0) return 0;
        starts[0] = 1;
        int count = 1;
        foreach (ref readonly ColumnBlock key in keys)
        {
            switch (key.Storage)
            {
                case StorageType.Null: continue;
                case StorageType.Bit: Bits(key.Bits, rows, starts); break;
                case StorageType.List or StorageType.Struct: return int.MaxValue; // compared where they lie
                default:
                    switch (StorageTypes.Size(key.Storage))
                    {
                        case 1: Values((byte*)key.Values, rows, starts); break;
                        case 2: Values((ushort*)key.Values, rows, starts); break;
                        case 4: Values((uint*)key.Values, rows, starts); break;
                        case 8: Values((ulong*)key.Values, rows, starts); break;
                        case 16: Wide((ulong*)key.Values, rows, starts); break;
                        default: return int.MaxValue;
                    }
                    break;
            }
            if (key.Valid != null) Bits(key.ValidWords, rows, starts);
            count = 0;
            foreach (ulong word in starts) count += BitOperations.PopCount(word);
            if (count > most) return count;
        }
        return count;
    }

    /// <summary>The group of every row by those of the rows that begin a run.</summary>
    public static void Spread(ReadOnlySpan<ulong> starts, ReadOnlySpan<int> ofRuns, Span<int> groups)
    {
        fixed (int* of = ofRuns, to = groups)
        {
            int* run = of - 1; // the first row begins one
            for (int row = 0; row < groups.Length; row++)
            {
                run += starts[row >> 6] >> (row & 63) & 1;
                to[row] = *run;
            }
        }
    }

    private static void Bits(ReadOnlySpan<ulong> bits, int rows, Span<ulong> starts)
    {
        ulong above = bits[0] & 1; // the first row is as the one above it
        for (int w = 0; w < starts.Length; w++)
        {
            ulong word = bits[w];
            starts[w] |= (word ^ (word << 1 | above)) & Mask(rows - (w << 6));
            above = word >> 63;
        }
    }

    private static void Values<T>(T* values, int rows, Span<ulong> starts) where T : unmanaged, INumber<T>
    {
        int row = 1;
        for (; row < rows && ((row & 63) != 0 || !Vector256.IsHardwareAccelerated); row++) starts[row >> 6] |= One(values, row);
        for (; row + 64 <= rows; row += 64)
        {
            ulong same = 0;
            for (int i = 0; i < 64; i += Vector256<T>.Count)
                same |= (ulong)Vector256.Equals(Vector256.Load(values + row + i), Vector256.Load(values + row + i - 1)).ExtractMostSignificantBits() << i;
            starts[row >> 6] |= ~same;
        }
        for (; row < rows; row++) starts[row >> 6] |= One(values, row);

        // (The row's bit, where its value is another than the one above it.)
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static ulong One(T* values, int row) => (values[row] != values[row - 1] ? 1UL : 0) << (row & 63);
    }

    private static void Wide(ulong* values, int rows, Span<ulong> starts)
    {
        for (int row = 1; row < rows; row++)
        {
            ulong* value = values + 2 * row;
            starts[row >> 6] |= ((value[0] ^ value[-2] | value[1] ^ value[-1]) != 0 ? 1UL : 0) << (row & 63);
        }
    }

    private static ulong Mask(int rows) => rows >= 64 ? ulong.MaxValue : (1UL << rows) - 1;
}
