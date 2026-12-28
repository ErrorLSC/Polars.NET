using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Statistics;

namespace Sazanami.Tests;

/// <summary>What a sample says of a column, against the column.</summary>
public sealed class ColumnSampleTests
{
    private static Int64Array Longs(IEnumerable<long?> values)
    {
        Int64Array.Builder builder = new();
        foreach (long? value in values)
        {
            if (value is { } v) builder.Append(v);
            else builder.AppendNull();
        }
        return builder.Build();
    }

    [Fact]
    public void AllRows_AreCountedExactly()
    {
        using Int64Array column = Longs(Enumerable.Range(0, 1000).Select(static i => i % 10 == 0 ? (long?)null : i % 7));
        ColumnSample sample = ColumnSample.Of([column], 1000);
        Assert.True(sample.IsWhole);
        Assert.Equal(0.1, sample.NullFraction, 6);
        Assert.Equal(7, sample.Distinct);
        Assert.Equal(0.9, sample.Frequent.Sum(static f => f.Share), 6);
        Assert.Equal((0.0, 6.0), (sample.Numbers[0], sample.Numbers[^1]));
        Assert.Equal(sample.Numbers.Order(), sample.Numbers);
    }

    [Theory]
    [InlineData(25)]
    [InlineData(3_000)]
    [InlineData(100_000)]
    [InlineData(2_000_000)]
    public void DistinctValues_AreEstimatedFromASample(int distinct)
    {
        const int rows = 2_000_000;
        Random random = new(distinct);
        // Every value once in a cycle, or drawn at random: in several pieces.
        foreach (Func<int, long?> draw in (Func<int, long?>[])[i => i % distinct, _ => random.Next(distinct)])
        {
            IArrowArray[] pieces = [.. Enumerable.Range(0, 5).Select(p => Longs(Enumerable.Range(p * rows / 5, rows / 5).Select(draw)))];
            ColumnSample sample = ColumnSample.Of(pieces, rows);
            Assert.False(sample.IsWhole);
            Assert.InRange(sample.Distinct, distinct * 0.4, distinct * 1.6);
            Assert.InRange(sample.Numbers[16], distinct * 0.45 - 1, distinct * 0.55 + 1); // the median
            foreach (IArrowArray piece in pieces) piece.Dispose();
        }
    }

    [Fact]
    public void AFrequentText_IsFound()
    {
        Random random = new(5);
        StringArray.Builder builder = new();
        for (int i = 0; i < 100_000; i++) builder.Append(random.Next(4) == 0 ? "often" : $"text {i}");
        using StringArray column = builder.Build();
        ColumnSample sample = ColumnSample.Of([column], 100_000);
        Assert.Equal("often", sample.Frequent[0].Value);
        Assert.InRange(sample.Frequent[0].Share, 0.22, 0.28);
        Assert.Empty(sample.Numbers);
        Assert.InRange(sample.Distinct, 50_000, 100_000);
        Assert.False(ColumnSample.Reads(BooleanType.Default));
    }

    [Fact]
    public void ValuesInStretches_AreToldFromValuesSpread()
    {
        Random random = new(7);
        Assert.True(IsClustered(static (p, i) => Longs([p * 1000 + i])));
        Assert.False(IsClustered((_, _) => Longs([random.Next(100_000)])));
        Assert.True(IsClustered(static (p, _) => Texts([$"day {p}"])));
        Assert.False(IsClustered((_, _) => Texts([$"text {random.Next(9)}"])));
        // One piece alone with values: nothing to tell it by. No text met twice: no more to say of them than that.
        Assert.True(IsClustered(static (p, i) => Longs([p == 1 ? i : null])));
        Assert.False(IsClustered(static (p, i) => Texts([$"{p}.{i}"])));

        static StringArray Texts(string[] values) => new StringArray.Builder().AppendRange(values).Build();

        static bool IsClustered(Func<int, int, IArrowArray> value)
        {
            // (More pieces than bits, too.)
            bool[] said = [.. ((int[])[4, 100]).Select(pieces =>
            {
                IArrowArray[] all = [.. Enumerable.Range(0, pieces).Select(p => ArrowArrayConcatenator.Concatenate([.. Enumerable.Range(0, 300).Select(i => value(p, i))]))];
                ColumnSample.Of(all, 1_000_000, out bool clustered);
                foreach (IArrowArray piece in all) piece.Dispose();
                return clustered;
            })];
            Assert.Equal(said[0], said[1]);
            return said[0];
        }
    }

    [Fact]
    public void OfNumbers_ZerosAreOneValue_AndNaNsAreAnother()
    {
        using DoubleArray column = new DoubleArray.Builder().AppendRange([0.0, -0.0, double.NaN, double.NaN, double.PositiveInfinity, 3]).Build();
        ColumnSample sample = ColumnSample.Of([column], 6);
        Assert.Equal(4, sample.Distinct);
        Assert.Equal([0.0, double.NaN, double.PositiveInfinity, 3.0], sample.Frequent.Select(static f => f.Value));
        Assert.Equal((0.0, 3.0), (sample.Numbers[0], sample.Numbers[^1]));
    }
}
