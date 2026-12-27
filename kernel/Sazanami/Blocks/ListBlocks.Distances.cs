using System.Numerics;
using System.Numerics.Tensors;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Sazanami.Blocks;

/// <summary>What is computed of two vectors.</summary>
internal enum VectorMeasure
{
    /// <summary>The root of the sum of the squares of the differences.</summary>
    Distance,

    /// <summary>The inner product over the product of the lengths, from -1 to 1.</summary>
    CosineSimilarity,

    /// <summary>The sum of the products.</summary>
    InnerProduct,
}

// Lists taken as vectors: a distance, a similarity or a product of two of them, one call of .NET's tensor kernels a row
// (as fast as memory gives the items from 16 of them on, and a few nanoseconds for fewer).
internal static unsafe partial class ListBlocks
{
    /// <summary>
    /// <paramref name="measure"/> of each list and the one of <paramref name="others"/> beside it, of <typeparamref name="T"/> items (or of floats for
    /// doubles: each list is widened as it is read, into one buffer, not all of them before): null where either is
    /// null, and for the similarity of lists without items (whose distance and product are 0). A row whose two lists have different lengths, or a null item,
    /// has none: its bit is set in <paramref name="failed"/> (null: there is no such row).
    /// </summary>
    public static ColumnBlock Measure<T>(in ColumnBlock lists, in ColumnBlock others, VectorMeasure measure, ReadOnlySpan<ulong> wanted, BlockScratch scratch, out ulong* failed)
        where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        failed = null;
        return lists.Storage == StorageType.Null || others.Storage == StorageType.Null ? ColumnBlock.Nulls(lists.Length)
            : Measured(new Vectors<T>(lists, scratch), new Vectors<T>(others, scratch), lists.Length, measure, wanted, scratch, out failed);
    }

    /// <summary><see cref="Measure{T}(in ColumnBlock, in ColumnBlock, VectorMeasure, ReadOnlySpan{ulong}, BlockScratch, out ulong*)"/> of each list and one vector.</summary>
    public static ColumnBlock Measure<T>(in ColumnBlock lists, ReadOnlySpan<T> vector, VectorMeasure measure, ReadOnlySpan<ulong> wanted, BlockScratch scratch, out ulong* failed)
        where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        failed = null;
        return lists.Storage == StorageType.Null ? ColumnBlock.Nulls(lists.Length) : Measured(new Vectors<T>(lists, scratch), new Vectors<T>(vector), lists.Length, measure, wanted, scratch, out failed);
    }

    private static ColumnBlock Measured<T>(Vectors<T> first, Vectors<T> second, int length, VectorMeasure measure, ReadOnlySpan<ulong> wanted, BlockScratch scratch, out ulong* failed)
        where T : unmanaged, IBinaryFloatingPointIeee754<T>
    {
        failed = null;
        int words = Masks.Words(length);
        T* results = scratch.RentPointer<T>(length);
        ulong* valid = scratch.RentPointer<ulong>(words);
        Masks.Fill(new(valid, words), length, true);
        bool allValid = true;
        for (int i = 0; i < length; i++)
        {
            results[i] = T.Zero;
            if (!Has(wanted, i)) continue;
            if (first.IsValid(i) && second.IsValid(i))
            {
                ReadOnlySpan<T> x = first[i], y = second[i];
                if (x.Length != y.Length || first.HasNull(i) || second.HasNull(i))
                {
                    if (failed == null)
                    {
                        failed = scratch.RentPointer<ulong>(words);
                        new Span<ulong>(failed, words).Clear();
                    }
                    failed[i >> 6] |= 1UL << (i & 63);
                }
                else if (!x.IsEmpty)
                {
                    results[i] = measure switch
                    {
                        VectorMeasure.Distance => TensorPrimitives.Distance(x, y),
                        VectorMeasure.InnerProduct => TensorPrimitives.Dot(x, y),
                        // (Rounded, the quotient may lie just past 1. A NaN stays one.)
                        _ => T.Clamp(TensorPrimitives.CosineSimilarity(x, y), T.NegativeOne, T.One),
                    };
                    continue;
                }
                else if (measure != VectorMeasure.CosineSimilarity) continue;
            }
            valid[i >> 6] &= ~(1UL << (i & 63));
            allValid = false;
        }
        return ColumnBlock.Flat(StorageTypes.Of<T>(), results, allValid ? null : valid, length);
    }

    /// <summary>How many items a list that is not null has, and the number, from 0, of the first null one (-1: none is).</summary>
    public static (int Count, int FirstNull) CountOf(in ColumnBlock lists, int row)
    {
        if (lists.Encoding == BlockEncoding.Dictionary) return CountOf(*lists.Entries, lists.IndexOf(row));
        int* offsets = (int*)lists.Values;
        int start = offsets[row] - offsets[0], end = offsets[row + 1] - offsets[0];
        ColumnBlock items = lists.Items;
        int at = items.Storage == StorageType.Null ? start : items.Valid == null ? end : Masks.NextClear(items.ValidWords, start, end);
        return (end - start, at < end ? at - start : -1);
    }

    // The lists of a block, not all null, by their rows (or by the rows of another block they are: BlockKernels.Refer), or one vector for every row.
    private readonly ref struct Vectors<T> where T : unmanaged
    {
        private readonly ColumnBlock _lists;
        private readonly int* _rows; // which of the lists each row's is; null: its own
        private readonly ulong* _has; // whether a row has one of them, where the rows are numbers; null: each does
        private readonly T* _items;
        private readonly int* _offsets;
        private readonly bool _allNull;
        private readonly ReadOnlySpan<ulong> _valid;
        private readonly ReadOnlySpan<T> _one;
        private readonly T* _wide; // room for the longest list, where the items are floats and are read as doubles

        public Vectors(in ColumnBlock block, BlockScratch scratch)
        {
            bool refers = block.Encoding == BlockEncoding.Dictionary;
            ColumnBlock lists = refers ? *block.Entries : block, items = lists.Items;
            _rows = refers ? (int*)block.Values : null;
            _has = refers ? block.Valid : null;
            _lists = lists;
            _offsets = (int*)lists.Values;
            _items = (T*)items.Values; // (floats, where they are widened)
            _allNull = items.Storage == StorageType.Null;
            _valid = _allNull ? default : items.ValidWords;
            if (typeof(T) != typeof(double) || items.Storage != StorageType.Float32) return;
            int most = 0;
            for (int i = 0; i < block.Length; i++) most = Math.Max(most, _offsets[At(i) + 1] - _offsets[At(i)]);
            _wide = scratch.RentPointer<T>(Math.Max(1, most));
        }

        public Vectors(ReadOnlySpan<T> one) => _one = one;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int At(int row) => _rows == null ? row : _rows[row];

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool IsValid(int row) => _offsets == null || (_has == null || (_has[row >> 6] >> (row & 63) & 1) != 0) && ListBlocks.IsValid(_lists, At(row));

        public ReadOnlySpan<T> this[int row]
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get
            {
                if (_offsets == null) return _one;
                int at = At(row);
                return _wide != null ? Widened(at) : new(_items + (_offsets[at] - _offsets[0]), _offsets[at + 1] - _offsets[at]);
            }
        }

        private ReadOnlySpan<T> Widened(int at)
        {
            int count = _offsets[at + 1] - _offsets[at];
            TensorPrimitives.ConvertTruncating(new ReadOnlySpan<float>((float*)_items + (_offsets[at] - _offsets[0]), count), new Span<double>((double*)_wide, count));
            return new(_wide, count);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool HasNull(int row) => (_allNull || !_valid.IsEmpty) && CountOf(_lists, At(row)).FirstNull >= 0;
    }
}
