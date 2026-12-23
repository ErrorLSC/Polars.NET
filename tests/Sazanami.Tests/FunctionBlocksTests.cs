using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Text;

namespace Sazanami.Tests;

/// <summary>Years of dates and substrings, as blocks.</summary>
public sealed unsafe class FunctionBlocksTests
{
    [Fact]
    public void TheYearOfEveryDay_IsTheCalendars()
    {
        for (int day = -800_000; day < 4_000_000; day++)
        {
            if (TemporalBlocks.Year(day) != IsoTemporal.CivilFromDays(day).Year) Assert.Fail($"day {day}: {TemporalBlocks.Year(day)}");
        }
        foreach (int day in (int[])[int.MinValue, int.MinValue + 1, int.MaxValue, int.MaxValue - 1, 1_073_741_823 - 719_468, 1_073_741_824 - 719_468, 1_073_741_822 - 719_468, -719_468, -719_469])
            Assert.Equal(IsoTemporal.CivilFromDays(day).Year, TemporalBlocks.Year(day));
    }

    [Theory]
    [InlineData(TimeUnit.Second)]
    [InlineData(TimeUnit.Millisecond)]
    [InlineData(TimeUnit.Microsecond)]
    [InlineData(TimeUnit.Nanosecond)]
    public void TheYearOfATime_ChangesAtMidnight(TimeUnit unit)
    {
        using BlockScratch scratch = new();
        long perDay = 86_400 * (unit switch { TimeUnit.Second => 1L, TimeUnit.Millisecond => 1_000, TimeUnit.Microsecond => 1_000_000, _ => 1_000_000_000 });
        long[] values = [0, -1, 365 * perDay - 1, 365 * perDay, -365 * perDay, -365 * perDay - 1];
        fixed (long* first = values)
        {
            ColumnBlock years = TemporalBlocks.Years(ColumnBlock.Flat(StorageType.Int64, first, null, values.Length), new TimestampType(unit, (string?)null), scratch);
            Assert.Equal([1970, 1969, 1970, 1971, 1969, 1968], years.As<int>().ToArray());
        }
        Assert.False(TemporalBlocks.HasYears(new TimestampType(unit, "Europe/Paris")));
    }

    [Fact]
    public void ASubstring_CountsCharacters()
    {
        Random random = new(1);
        string[] letters = ["a", "b", "é", "漢", "\U0001F600", "0123456789abcdef"];
        string?[] texts = [.. Enumerable.Range(0, 500).Select(i => i % 7 == 0 ? null : string.Concat(Enumerable.Range(0, random.Next(12)).Select(_ => letters[random.Next(letters.Length)])))];
        StringViewArray.Builder builder = new();
        foreach (string? text in texts)
        {
            if (text is null) builder.AppendNull();
            else builder.Append(text);
        }
        using StringViewArray array = builder.Build();
        using ArrowBlocks blocks = new();
        using BlockScratch scratch = new();
        blocks.Open([array], views: true);
        foreach (long start in (long[])[0, 1, 5, 17, 40, long.MaxValue])
        {
            foreach (long count in (long[])[0, 1, 12, 13, 16, 33, long.MaxValue])
            {
                scratch.Reset();
                ColumnBlock cut = TextBlocks.Substring(blocks.Block(0, 0, texts.Length, scratch), start, count, scratch);
                for (int i = 0; i < texts.Length; i++)
                {
                    if (texts[i] is not { } text)
                    {
                        Assert.Equal(0UL, cut.Valid[i >> 6] >> (i & 63) & 1);
                        continue;
                    }
                    string expected = string.Concat(text.EnumerateRunes().Skip((int)Math.Min(start, int.MaxValue)).Take((int)Math.Min(count, int.MaxValue)));
                    Assert.Equal(expected, Encoding.UTF8.GetString(cut.Bytes(i)));
                    // The prefix a comparison looks at first is the text's own.
                    Assert.Equal(expected.Length == 0 ? 0 : Encoding.UTF8.GetBytes(expected)[0], ((byte*)cut.Values)[i * 16 + 4]);
                }
            }
        }
    }

    /// <summary>What the runtime's own Round gives, also where scaling by a power of ten would round twice.</summary>
    [Fact]
    public void FloatingValues_AreRoundedAsDotNetDoes()
    {
        Random random = new(4);
        double[] doubles = [2.675, 1.115, 647.515, 397.2, 3575079775683153.0, 4.4170437354673837E+17, -2.5, 0.5, double.NaN, double.NegativeInfinity, .. Enumerable.Range(0, 2000).Select(_ => random.Next(-10_000_000, 10_000_000) / 1000.0),
            // Beside the middle of two results and in it, any bits at all, and values past which the product with a power of ten is no exact number.
            .. Enumerable.Range(0, 8000).Select(i => (random.NextInt64(1L << random.Next(1, 53)) + 0.5) / Math.Pow(10, i % 15 + 1)), .. Enumerable.Range(0, 2000).Select(_ => random.NextInt64(1L << 53) / (double)(1L << random.Next(60))),
            .. Enumerable.Range(0, 2000).Select(_ => BitConverter.Int64BitsToDouble(random.NextInt64(long.MinValue, long.MaxValue)))];
        float[] floats = [8.615f, 61.535f, 79.795f, .. doubles.Select(static d => (float)d)];
        using BlockScratch scratch = new();
        fixed (double* d = doubles)
        fixed (float* f = floats)
        {
            foreach (MidpointRounding mode in (MidpointRounding[])[MidpointRounding.ToEven, MidpointRounding.AwayFromZero, MidpointRounding.ToZero])
            {
                for (int digits = 0; digits <= 15; digits++)
                {
                    Assert.Equal(doubles.Select(v => Math.Round(v, digits, mode)), BlockKernels.Round<double>(ColumnBlock.Flat(StorageType.Float64, d, null, doubles.Length), digits, mode, scratch).As<double>().ToArray());
                    if (digits <= 6) Assert.Equal(floats.Select(v => MathF.Round(v, digits, mode)), BlockKernels.Round<float>(ColumnBlock.Flat(StorageType.Float32, f, null, floats.Length), digits, mode, scratch).As<float>().ToArray());
                }
            }
        }
    }

    private static StringViewArray Texts(IEnumerable<string?> texts)
    {
        StringViewArray.Builder builder = new();
        foreach (string? text in texts)
        {
            if (text is null) builder.AppendNull();
            else builder.Append(text);
        }
        return builder.Build();
    }

    private static string?[] Read(in ColumnBlock block)
    {
        string?[] texts = new string?[block.Length];
        for (int i = 0; i < texts.Length; i++)
        {
            int at = block.IndexOf(i);
            if (block.Valid != null && (block.Valid[at >> 6] >> (at & 63) & 1) == 0) continue;
            ReadOnlySpan<byte> bytes = block.Bytes(at);
            // A view of up to 12 bytes holds them itself, zeros behind them; a longer one their first four.
            byte* view = (byte*)block.Values + at * 16;
            Assert.True(bytes.Length > 12 ? bytes[..4].SequenceEqual(new(view + 4, 4)) : new ReadOnlySpan<byte>(view + 4 + bytes.Length, 12 - bytes.Length).IndexOfAnyExcept((byte)0) < 0);
            texts[i] = Encoding.UTF8.GetString(bytes);
        }
        return texts;
    }

    /// <summary>Every character there is, alone and within a long string: as .NET maps them, also where that takes more bytes or fewer.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TheCaseOfEveryCharacter_IsDotNets(bool lower)
    {
        string[] all = [.. Enumerable.Range(0, 0x110000).Where(Rune.IsValid).Select(static c => new Rune(c).ToString())];
        string Expected(string text) => lower ? text.ToLowerInvariant() : text.ToUpperInvariant();
        using BlockScratch scratch = new();
        foreach (string[] some in all.Chunk(4096))
        {
            foreach (int repeated in (int[])[1, 7])
            {
                scratch.Reset();
                string[] texts = [.. some.Select(c => string.Concat(Enumerable.Repeat(c, repeated)))];
                using StringViewArray array = Texts(texts);
                using ArrowBlocks blocks = new();
                blocks.Open([array], views: true);
                Assert.Equal(texts.Select(Expected), Read(TextBlocks.Cased(blocks.Block(0, 0, array.Length, scratch), lower, scratch)));
            }
        }
    }

    [Fact]
    public void Case_OfNullsConstantsAndDictionaries()
    {
        using BlockScratch scratch = new();
        using StringViewArray array = Texts(["aZ{`@[", null, "Twelve bytes", "Thirteen byte", "Grüße an alle, die das lesen", ""]);
        using (ArrowBlocks blocks = new())
        {
            blocks.Open([array], views: true);
            ColumnBlock block = blocks.Block(0, 0, array.Length, scratch);
            string?[] upper = ["AZ{`@[", null, "TWELVE BYTES", "THIRTEEN BYTE", "GRÜßE AN ALLE, DIE DAS LESEN", ""];
            Assert.Equal(upper, Read(TextBlocks.Cased(block, false, scratch)));
            Assert.Equal((IEnumerable<string?>)["az{`@[", null, "twelve bytes", "thirteen byte", "grüße an alle, die das lesen", ""], Read(TextBlocks.Cased(block, true, scratch)));
            // As a dictionary's entries: fewer than the rows, and more.
            foreach (int rows in (int[])[100, 3])
            {
                int* indices = scratch.RentPointer<int>(rows);
                for (int i = 0; i < rows; i++) indices[i] = i * 5 % 6;
                ColumnBlock dictionary = ColumnBlock.Flat(StorageType.Views, indices, null, rows);
                (dictionary.Encoding, dictionary.EntriesId) = (BlockEncoding.Dictionary, 1);
                dictionary.Entries = &block;
                Assert.Equal(Enumerable.Range(0, rows).Select(i => upper[i * 5 % 6]), Read(TextBlocks.Cased(dictionary, false, scratch)));
            }
            ColumnBlock constant = block;
            (constant.Encoding, constant.Length) = (BlockEncoding.Constant, 50);
            ColumnBlock mapped = TextBlocks.Cased(constant, false, scratch);
            Assert.Equal(BlockEncoding.Constant, mapped.Encoding);
            Assert.Equal(Enumerable.Repeat("AZ{`@[", 50), Read(mapped));
        }
        // Bytes that are not UTF-8 stay.
        byte[] broken = [(byte)'a', 0xC3, (byte)'b', 0xFF, 0xE2, 0x82];
        UInt128 view = default;
        *(int*)&view = broken.Length;
        broken.CopyTo(new Span<byte>((byte*)&view + 4, 12));
        Assert.Equal([(byte)'A', 0xC3, (byte)'B', 0xFF, 0xE2, 0x82], TextBlocks.Cased(ColumnBlock.Flat(StorageType.Views, &view, null, 1), false, scratch).Bytes(0).ToArray());
    }

    [Fact]
    public void StringsBehindEachOther_ReadNullAsEmpty()
    {
        Random random = new(2);
        string?[] values = [null, "", "a", "twelve bytes", "é", "a value too long for a view"];
        using BlockScratch scratch = new();
        for (int round = 0; round < 200; round++)
        {
            scratch.Reset();
            int rows = random.Next(1, 200), count = random.Next(5);
            ColumnBlock[] pieces = new ColumnBlock[count];
            string?[][] texts = new string?[count][];
            ArrowBlocks[] blocks = [.. pieces.Select(static _ => new ArrowBlocks())];
            StringViewArray[] arrays = new StringViewArray[count];
            for (int p = 0; p < count; p++)
            {
                bool constant = random.Next(3) == 0;
                texts[p] = [.. Enumerable.Range(0, constant ? 1 : rows).Select(_ => values[random.Next(values.Length)])];
                blocks[p].Open([arrays[p] = Texts(texts[p])], views: true);
                pieces[p] = blocks[p].Block(0, 0, texts[p].Length, scratch);
                if (!constant) continue;
                (pieces[p].Encoding, pieces[p].Length) = (BlockEncoding.Constant, rows);
                texts[p] = [.. Enumerable.Repeat(texts[p][0], rows)];
            }
            ColumnBlock joined = TextBlocks.Concat(pieces, rows, scratch);
            Assert.True(joined.AllValid);
            Assert.Equal(Enumerable.Range(0, rows).Select(i => string.Concat(texts.Select(t => t[i]))), Read(joined));
            foreach (ArrowBlocks open in blocks) open.Dispose();
            foreach (StringViewArray array in arrays) array.Dispose();
        }
        ColumnBlock none = TextBlocks.Concat([ColumnBlock.Nulls(3), ColumnBlock.Nulls(3)], 3, scratch);
        Assert.Equal((IEnumerable<string?>)["", "", ""], Read(none));
    }

    /// <summary>However the values are split, the same but for the last bits; equal ones lie 0 apart.</summary>
    [Fact]
    public void Deviations_OfPiecesPutTogether_AreThoseOfAll()
    {
        Random random = new(3);
        using BlockScratch scratch = new();
        for (int round = 0; round < 300; round++)
        {
            int rows = random.Next(1, 300), groups = random.Next(1, 5);
            double origin = random.Next(3) switch { 0 => 0, 1 => 1e9, _ => -1e-3 };
            double[] values = [.. Enumerable.Range(0, rows).Select(_ => origin + random.NextDouble())];
            bool[] there = [.. values.Select(_ => random.Next(4) != 0)];
            ulong[] valid = new ulong[(rows + 63) / 64];
            for (int i = 0; i < rows; i++) valid[i >> 6] |= (there[i] ? 1UL : 0) << (i & 63);
            int[] groupOf = [.. values.Select(_ => random.Next(groups))];
            Deviation[] states = new Deviation[groups];
            Deviation whole = default, all = default;
            fixed (double* v = values)
            fixed (ulong* mask = valid)
            fixed (int* g = groupOf)
            fixed (Deviation* s = states)
            {
                AggregateKernels.Deviate(v, mask, g, rows, s, 1, scratch);
                AggregateKernels.Deviate(v, mask, null, rows, &whole, 1, scratch);
            }
            foreach (Deviation state in states) all.Merge(state);
            double[] kept = [.. values.Where((_, i) => there[i])];
            Assert.Equal(kept.Length, whole.Values);
            Assert.Equal(kept.Length, all.Values);
            if (kept.Length < 2) continue;
            double mean = kept.Average(), expected = kept.Sum(x => (x - mean) * (x - mean)) / (kept.Length - 1);
            foreach (Deviation state in (Deviation[])[whole, all])
            {
                Assert.True(state.Read(1, root: false, out double variance));
                Assert.InRange(variance, expected * (1 - 1e-6), expected * (1 + 1e-6));
            }
        }
        Deviation same = Deviation.Of([.. Enumerable.Repeat(0.1, 1001)]);
        same.Merge(Deviation.Of([0.1]));
        Assert.True(same.Read(1, root: true, out double none));
        Assert.Equal(0, none);
        Assert.False(Deviation.Of([1.0]).Read(1, root: true, out _));
        foreach (double odd in (double[])[double.NaN, double.PositiveInfinity, double.NegativeInfinity])
        {
            Assert.True(Deviation.Of([1, odd, 3]).Read(1, root: true, out double lost));
            Assert.Equal(double.NaN, lost);
        }
        // Squares beyond a double, one value after another or all at once.
        foreach (double[] far in (double[][])[[1e300, -1e300, 3e299], [1e300, 3e299, 7e299, 1.1e299], [1e308, -1e308]])
        {
            Deviation each = default;
            foreach (double value in far) each.Add(value);
            Assert.True(each.Read(1, root: true, out double one));
            Assert.True(Deviation.Of(far).Read(1, root: true, out double all));
            Assert.Equal((double.PositiveInfinity, double.PositiveInfinity), (one, all));
        }
        // Values whose sum is beyond a double.
        Assert.True(Deviation.Of([1e308, 1e308, 1e308]).Read(1, root: true, out double large));
        Assert.Equal(0, large);
    }
}
