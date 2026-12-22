using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Arrow.Builders;

namespace Sazanami.Tests;

public class ArrowBoundsTests
{
    [Fact]
    public void BoundsAreThoseOfTheValuesThatAreNotNull()
    {
        Random random = new(7);
        for (int round = 0; round < 400; round++)
        {
            int length = random.Next(0, 300), offset = random.Next(0, 70);
            double nulls = random.Next(4) switch { 0 => 0, 1 => 1, 2 => 0.02, _ => 0.5 };
            Int64Array.Builder builder = new();
            List<long> kept = [];
            for (int i = 0; i < offset + length + 5; i++)
            {
                // Outside the slice, values beyond every bound.
                bool inside = i >= offset && i < offset + length;
                long value = inside ? random.Next(3) == 0 ? random.NextInt64(long.MinValue, long.MaxValue) : random.Next(-9, 9) : long.MaxValue;
                if (inside && random.NextDouble() < nulls) builder.AppendNull();
                else
                {
                    builder.Append(value);
                    if (inside) kept.Add(value);
                }
            }
            using Int64Array whole = builder.Build(PooledArrowAllocator.Instance);
            using ArrayData slice = whole.Data.SliceShared(offset, length);
            Assert.Equal(kept.Count == 0 ? null : (kept.Min(), kept.Max()), ArrowBounds.Of(slice));
        }
    }

    [Fact]
    public void UnsignedAndDatesReadAsWhatTheyAre()
    {
        using UInt64Array wide = new UInt64Array.Builder().Append(ulong.MaxValue).Append(1).Build(PooledArrowAllocator.Instance);
        Assert.Equal((1, ulong.MaxValue), ArrowBounds.Of(wide.Data));
        using Date32Array days = new Date32Array.Builder().Append(new DateOnly(1969, 12, 31)).AppendNull().Append(new DateOnly(1970, 1, 3)).Build(PooledArrowAllocator.Instance);
        Assert.Equal((-1, 2), ArrowBounds.Of(days.Data));
        Assert.True(ArrowBounds.Reads(Date32Type.Default));
        Assert.False(ArrowBounds.Reads(DoubleType.Default));
        using DoubleArray other = new DoubleArray.Builder().Append(1).Build(PooledArrowAllocator.Instance);
        Assert.Throws<ArgumentException>(() => ArrowBounds.Of(other.Data));
    }
}
