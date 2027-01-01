using System.Numerics;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Blocks;

// How far texts are from each other, or how alike they are.
internal static unsafe partial class TextBlocks
{
    /// <summary>The <paramref name="measure"/> of each text and <paramref name="other"/> (which is the first of the two where <paramref name="isFirst"/>), as <typeparamref name="T"/>: long for a count, double for a share; null where there is none.</summary>
    public static ColumnBlock Measured<T>(in ColumnBlock texts, ReadOnlyMemory<byte> other, bool isFirst, TextMeasure measure, BlockScratch scratch, MapMemo? memo = null, ReadOnlySpan<ulong> wanted = default) where T : unmanaged, INumberBase<T> =>
        MapKernel.OrNull(texts, StorageType.Views, new EachRead<T, MeasuredWith<T>>(new(other, isFirst, measure)), scratch, memo, wanted);

    private readonly struct MeasuredWith<T>(ReadOnlyMemory<byte> other, bool isFirst, TextMeasure measure) : IRead<T> where T : unmanaged, INumberBase<T>
    {
        public bool TryRead(ReadOnlySpan<byte> text, out T value)
        {
            bool has = isFirst ? TextSimilarity.TryOf(measure, other.Span, text, out double measured) : TextSimilarity.TryOf(measure, text, other.Span, out measured);
            value = T.CreateTruncating(measured);
            return has;
        }
    }

    /// <summary>
    /// The same of the two texts of each row; null too where either is. With <paramref name="least"/> (doubles) 0 for what is not as much as the row's, and null where that is.
    /// </summary>
    public static ColumnBlock Measured<T>(in ColumnBlock first, in ColumnBlock second, ColumnBlock* least, TextMeasure measure, ReadOnlySpan<ulong> wanted, BlockScratch scratch) where T : unmanaged, INumberBase<T>
    {
        ColumnBlock x = Flattened(first, second.Length, scratch), y = Flattened(second, first.Length, scratch);
        int rows = x.Length;
        x.Valid = BlockKernels.ValidInBoth(x, y, scratch);
        double* floor = null;
        if (least != null)
        {
            ColumnBlock flat = BlockKernels.Flatten(*least, StorageType.Float64, scratch);
            x.Valid = BlockKernels.ValidInBoth(x, flat, scratch);
            floor = (double*)flat.Values;
        }
        T* values = scratch.RentPointer<T>(rows); // every row is written
        ulong* valid = Bits(rows, scratch); // set by OR
        for (int row = 0; row < rows; row++)
        {
            values[row] = default;
            bool isAsked = IsSet(x.Valid, row) && (wanted.IsEmpty || (wanted[row >> 6] >> (row & 63) & 1) != 0);
            if (!isAsked || !TextSimilarity.TryOf(measure, x.Bytes(row), y.Bytes(row), out double measured)) continue;
            valid[row >> 6] |= 1UL << (row & 63);
            if (floor == null || measured >= floor[row]) values[row] = T.CreateTruncating(measured);
        }
        return ColumnBlock.Flat(StorageTypes.Of<T>(), values, valid, rows);
    }
}
