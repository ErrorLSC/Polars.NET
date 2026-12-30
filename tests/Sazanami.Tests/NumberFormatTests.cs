using System.Globalization;
using System.Text;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary>Numbers by a format: .NET's own formats are the oracle where it has one, C's the rule elsewhere.</summary>
public sealed unsafe class NumberFormatTests
{
    private static double[] Doubles()
    {
        Random random = new(11);
        double[] some = [0, -0.0, 0.5, 1.5, 2.5, -0.001, 0.125, 9.995, 99.995, 999.9996, 1e15, 1e22, 123456789012345680, double.MaxValue, double.Epsilon, double.NaN, double.PositiveInfinity, double.NegativeInfinity];
        return [.. some, .. Enumerable.Range(0, 3000).Select(_ => (random.NextDouble() - 0.5) * Math.Pow(10, random.Next(-12, 24))), .. Enumerable.Range(0, 500).Select(_ => random.Next(-4000, 4000) / 8.0)];
    }

    // In a room of exactly the bytes a format says it takes at the most.
    private static string Of(NumberFormat format, double value)
    {
        int whole = double.IsFinite(value) && Math.Abs(value) >= 1 ? (int)Math.Log10(Math.Abs(value)) + 2 : 20;
        byte[] to = new byte[format.Most(Math.Max(whole, 20))];
        return Encoding.UTF8.GetString(to, 0, format.WriteFloating(value, to));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(7)]
    [InlineData(30)]
    public void FixedAndScientific_AreDotNets(int places)
    {
        NumberFormat plain = new() { Notation = NumberNotation.Fixed, Precision = places, NaN = [.. "NaN"u8], PositiveInfinity = [.. "Infinity"u8], NegativeInfinity = [.. "-Infinity"u8] };
        NumberFormat grouped = new() { Notation = NumberNotation.Fixed, Precision = places, Separator = [(byte)','], PositiveInfinity = plain.PositiveInfinity, NegativeInfinity = plain.NegativeInfinity };
        NumberFormat scientific = new() { Notation = NumberNotation.Scientific, Precision = places, PositiveInfinity = plain.PositiveInfinity, NegativeInfinity = plain.NegativeInfinity };
        foreach (double value in Doubles())
        {
            // (.NET rounds a tie away from zero, C to the even digit.)
            bool isTie = double.IsFinite(value) && Math.Abs(value) < 1e15 && places < 10 && Math.Abs(value * Math.Pow(10, places) % 1) == 0.5;
            if (isTie) continue;
            Assert.Equal(value.ToString($"F{places}", CultureInfo.InvariantCulture), Of(plain, value));
            Assert.Equal(value.ToString($"N{places}", CultureInfo.InvariantCulture), Of(grouped, value));
            string[] e = value.ToString($"e{places}", CultureInfo.InvariantCulture).Split('e');
            Assert.Equal(e.Length == 1 ? e[0] : $"{e[0]}e{e[1][0]}{Math.Abs(int.Parse(e[1], CultureInfo.InvariantCulture)):00}", Of(scientific, value));
        }
    }

    [Fact]
    public void Decimals_AreDotNets()
    {
        Random random = new(5);
        for (int round = 0; round < 20_000; round++)
        {
            int scale = random.Next(0, 20), places = random.Next(0, 24);
            long unscaled = random.NextInt64() >> random.Next(0, 63);
            if (random.Next(2) == 0) unscaled = -unscaled;
            decimal value = new(int.CreateTruncating(Math.Abs(unscaled)), (int)(Math.Abs(unscaled) >> 32), 0, unscaled < 0, (byte)scale);
            NumberFormat format = new() { Notation = NumberNotation.Fixed, Precision = places, Separator = [(byte)','] };
            byte[] to = new byte[format.Most(39 + scale)];
            string written = Encoding.UTF8.GetString(to, 0, format.WriteDecimal(unscaled, scale, to));
            Assert.Equal(value.ToString($"N{places}", CultureInfo.InvariantCulture), written);
        }
    }

    [Theory]
    [InlineData("General", 6, 1234567, "1.23457e+06")]
    [InlineData("General", 6, 123456, "123456")]
    [InlineData("General", 3, 0.00012, "0.00012")]
    [InlineData("General", 3, 0.000012, "1.2e-05")]
    [InlineData("General", 3, 999.6, "1e+03")]
    [InlineData("General", 0, 25, "2e+01")]
    [InlineData("General", 1, 0, "0")]
    [InlineData("Scientific", 0, 0, "0e+00")]
    [InlineData("Plain", 0, 1e20, "1e+20")]
    public void OtherNotations_AreCs(string notation, int precision, double value, string expected) =>
        Assert.Equal(expected, Of(new() { Notation = Enum.Parse<NumberNotation>(notation), Precision = precision }, value));

    [Fact]
    public void WidthsAndGroups()
    {
        NumberFormat format = new() { Notation = NumberNotation.Fixed, Precision = 1, Width = 12, Align = TextAlign.Center, Fill = [.. "日"u8] };
        Assert.Equal("日日-1234.5日日日", Of(format, -1234.5));
        // India's groups, and one of a size alone behind which the digits stay together.
        Assert.Equal("(12.34.56.789,0)", Of(new() { Notation = NumberNotation.Fixed, Precision = 1, NegativePrefix = [(byte)'('], NegativeSuffix = [(byte)')'], Point = [(byte)','], Separator = [(byte)'.'], GroupSizes = [3, 2] }, -123456789));
        Assert.Equal("123456.789", Of(new() { Notation = NumberNotation.Fixed, Separator = [(byte)'.'], GroupSizes = [3, 0] }, 123456789));
        Assert.Equal("123456789", Of(new() { Notation = NumberNotation.Fixed, Separator = [(byte)'.'], GroupSizes = [] }, 123456789));
    }

    /// <summary>A block has room for its longest numbers, and only for the rows asked for.</summary>
    [Fact]
    public void Blocks_WithTheLargestNumbers()
    {
        using BlockScratch scratch = new();
        double[] values = [1, double.MaxValue, double.MinValue, 0.5, double.NaN, -1];
        fixed (double* first = values)
        {
            ColumnBlock block = ColumnBlock.Flat(StorageType.Float64, first, null, values.Length);
            ColumnBlock texts = TextBlocks.NumbersFormed(block, Apache.Arrow.Types.DoubleType.Default, new() { Notation = NumberNotation.Fixed, Precision = 3, Separator = [(byte)','] }, scratch);
            Assert.Equal(values.Select(static v => v.ToString("N3", CultureInfo.InvariantCulture)), Enumerable.Range(0, values.Length).Select(row => Encoding.UTF8.GetString(texts.Bytes(row))));
        }
    }
}
