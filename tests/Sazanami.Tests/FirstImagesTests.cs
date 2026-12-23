using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Ordering;

namespace Sazanami.Tests;

/// <summary>The bound of the first rows that several threads share, and the numbers of a block's values it is made of.</summary>
public sealed class FirstImagesTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(100)]
    [InlineData(5000)]
    public void TheBound_IsTheLastOfThoseAskedFor(int most)
    {
        Random random = new(most);
        ulong[] all = [.. Enumerable.Range(0, 40_000).Select(_ => (ulong)random.Next(30_000))];
        using FirstImages first = new(most);
        Assert.Equal(ulong.MaxValue, first.Bound);
        Parallel.For(0, 40, part =>
        {
            ulong before = first.Bound;
            first.Add(all[(part * 1000)..((part + 1) * 1000)]);
            Assert.True(first.Bound <= before);
        });
        Assert.Equal(all.Order().ElementAt(most - 1), first.Bound);
    }

    [Fact]
    public unsafe void Numbers_SortAsTheValuesDo_AndTellThem()
    {
        double[] values = [double.NegativeInfinity, double.MinValue, -1.5, -double.Epsilon, 0, double.Epsilon, 1, double.MaxValue, double.PositiveInfinity, double.NaN];
        long[] whole = [long.MinValue, -1, 0, 1, long.MaxValue - 1, long.MaxValue];
        Int128[] wide = [Int128.MinValue, -1, 0, 5, Int128.MaxValue];
        ulong* valid = stackalloc ulong[1];
        *valid = 0b1111_1101;
        foreach (bool descending in (bool[])[false, true])
        {
            SortKey order = new(descending, NullsFirst: true);
            Check(values, StorageType.Float64, static v => v.FloatValue);
            Check(whole, StorageType.Int64, static v => (long)v.IntegerValue);
            Check(wide, StorageType.Int128, static v => v.IntegerValue == long.MaxValue ? Int128.MaxValue : v.IntegerValue == long.MinValue ? Int128.MinValue : v.IntegerValue);
            fixed (long* numbers = whole)
            {
                ulong[] images = new ulong[whole.Length];
                OrderedPrefix.Write(ColumnBlock.Flat(StorageType.Int64, numbers, valid, whole.Length), order, images);
                Assert.Equal(0UL, images[1]);
                OrderedPrefix.Write(ColumnBlock.Flat(StorageType.Int64, numbers, valid, whole.Length), order with { NullsFirst = false }, images);
                Assert.Equal(ulong.MaxValue, images[1]);
            }

            void Check<T>(T[] ascending, StorageType storage, Func<StoredScalar, T> back) where T : unmanaged
            {
                ulong[] images = new ulong[ascending.Length];
                fixed (T* numbers = ascending) OrderedPrefix.Write(ColumnBlock.Flat(storage, numbers, null, ascending.Length), order, images);
                Assert.Equal(descending ? images.OrderDescending() : images.Order(), images);
                Assert.Equal(images.Length, images.Distinct().Count());
                Assert.Equal(ascending, images.Select(i => back(OrderedPrefix.Value(i, storage, descending))));
            }
        }
        // What stands for a null is no value's: the nearest one is told.
        Assert.Equal(sbyte.MinValue, (sbyte)OrderedPrefix.Value(0, StorageType.Int8, descending: false).IntegerValue);
        Assert.Equal(double.NegativeInfinity, OrderedPrefix.Value(0, StorageType.Float32, descending: false).FloatValue);
    }
}
