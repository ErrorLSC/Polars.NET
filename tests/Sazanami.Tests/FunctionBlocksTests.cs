using System.Runtime.InteropServices;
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
            if (TemporalBlocks.Year(day) != Reference(day).Year) Assert.Fail($"day {day}: {TemporalBlocks.Year(day)}");
        }
        foreach (int day in (int[])[int.MinValue, int.MinValue + 1, int.MaxValue, int.MaxValue - 1, 1_073_741_823 - 719_468, 1_073_741_824 - 719_468, 1_073_741_822 - 719_468, -719_468, -719_469])
            Assert.Equal(Reference(day).Year, TemporalBlocks.Year(day));
    }

    /// <summary>Every day there is of the years 1 to 9999 is the calendar's, and no other is one; characters are counted alike at every length and place.</summary>
    [Fact]
    public void DaysOfParts_AndCharacters()
    {
        for (int year = -1; year <= 10_001; year++)
        {
            for (int month = -1; month <= 14; month++)
            {
                int most = year is >= 1 and <= 9999 && month is >= 1 and <= 12 ? DateTime.DaysInMonth(year, month) : 0;
                foreach (int day in (int[])[0, 1, 15, 28, 29, 30, 31, 32, -5])
                {
                    bool exists = day >= 1 && day <= most;
                    if (CivilDay.TryOf(year, month, day, out int days) != exists || exists && days != new DateOnly(year, month, day).DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber) Assert.Fail($"{year}-{month}-{day}: {days}");
                }
            }
        }
        Assert.False(CivilDay.TryOf(int.MinValue, int.MaxValue, int.MinValue, out _));
        Random random = new(5);
        for (int length = 0; length < 70; length++)
        {
            for (int round = 0; round < 50; round++)
            {
                string text = string.Concat(Enumerable.Range(0, length).Select(_ => ((string[])["a", "é", "日", "👨", "z"])[random.Next(round % 5 + 1)]));
                Assert.Equal(text.EnumerateRunes().Count(), Utf8Text.CodePoints(Encoding.UTF8.GetBytes(text)));
            }
        }
    }

    // Howard Hinnant's civil_from_days, for any day.
    private static (long Year, int Month, int Day) Reference(long days)
    {
        long z = days + 719_468, era = (z >= 0 ? z : z - 146_096) / 146_097, doe = z - era * 146_097;
        long yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365, doy = doe - (365 * yoe + yoe / 4 - yoe / 100), mp = (5 * doy + 2) / 153;
        int month = (int)(mp < 10 ? mp + 3 : mp - 9);
        return (yoe + era * 400 + (month <= 2 ? 1 : 0), month, (int)(doy - (153 * mp + 2) / 5 + 1));
    }

    /// <summary>Strings compared, and folded to be compared, as .NET itself does it: every pair of short ones of characters on both sides of each border there is.</summary>
    [Fact]
    public void StringsCompare_AsDotNetComparesThem()
    {
        string[] characters = ["a", "A", "z", "[", "ſ", "s", "S", "é", "É", "ß", "ı", "I", "\uD7FF", "\uE000", "\uFFFF", "😀", "😁", "𐐀", "𐐨", "日"];
        string?[] texts = [null, "", .. characters, .. characters.SelectMany(x => characters.Select(y => x + y)), "twelve bytes and more", "twelve bytes and More", "twelve bytes and morf", "twelve bytes", "twelve bytes ", "aéſ", "aéſb", "aéſ日"];
        string?[] left = [.. texts.SelectMany(x => texts.Select(_ => x))], right = [.. texts.SelectMany(_ => texts)];
        using BlockScratch scratch = new();
        using StringViewArray first = Texts(left), second = Texts(right);
        using ArrowBlocks x = new(), y = new();
        x.Open([first]);
        y.Open([second]);
        ColumnBlock a = x.Block(0, 0, left.Length, scratch), b = y.Block(0, 0, left.Length, scratch);
        int* ordinal = (int*)TextBlocks.Compared(a, b, false, scratch).Values, caseless = (int*)TextBlocks.Compared(a, b, true, scratch).Values;
        string?[] foldedLeft = Read(TextBlocks.Cased(a, TextCase.Folded, scratch)), foldedRight = Read(TextBlocks.Cased(b, TextCase.Folded, scratch));
        for (int i = 0; i < left.Length; i++)
        {
            if (ordinal[i] != string.CompareOrdinal(left[i], right[i]) || caseless[i] != string.Compare(left[i], right[i], StringComparison.OrdinalIgnoreCase)
                || (foldedLeft[i] == foldedRight[i]) != string.Equals(left[i], right[i], StringComparison.OrdinalIgnoreCase))
                Assert.Fail($"'{left[i]}' and '{right[i]}': {ordinal[i]}, not {string.CompareOrdinal(left[i], right[i])}; without case {caseless[i]}, not {string.Compare(left[i], right[i], StringComparison.OrdinalIgnoreCase)}; folded '{foldedLeft[i]}' and '{foldedRight[i]}'");
        }
    }

    /// <summary>Floating numbers become integers as .NET converts them: towards zero, no farther than the type goes, a NaN 0.</summary>
    [Fact]
    public void FloatingNumbers_BecomeTheNearestIntegers()
    {
        double[] values = [0, -0.0, 0.9, -0.9, 2.5, -2.5, 127.9, 128, -128.9, -129, 255.5, 256, 32767.5, 65536, int.MaxValue, 2147483648.5, -2147483649.0, uint.MaxValue, 1e18, long.MaxValue, 1.8e19, 1e20, -1e20, double.NaN, double.PositiveInfinity, double.NegativeInfinity, 1e-300];
        using BlockScratch scratch = new();
        fixed (double* first = values)
        {
            ColumnBlock block = ColumnBlock.Flat(StorageType.Float64, first, null, values.Length);
            Check<sbyte>(block);
            Check<byte>(block);
            Check<short>(block);
            Check<ushort>(block);
            Check<int>(block);
            Check<uint>(block);
            Check<long>(block);
            Check<ulong>(block);
        }

        void Check<T>(ColumnBlock block) where T : unmanaged, System.Numerics.INumber<T> =>
            Assert.Equal(values.Select(T.CreateSaturating), MathBlocks.Saturated<double, T>(block, scratch).As<T>().ToArray());
    }

    /// <summary>Every part of a day, and the day months from it, from before the year 0 to past 9999 and at both ends of what 32 bits do, where another arithmetic takes over.</summary>
    [Fact]
    public void EveryPartOfADay_IsTheCalendars()
    {
        int[] ends = [int.MinValue, int.MaxValue, 1_073_741_822 - 719_468, 1_073_741_823 - 719_468, 1_073_741_824 - 719_468, -719_468, -719_469, -719_162 - 366, -719_162, -719_163, 729_765_514, 729_765_515, 729_765_516];
        int[] days = [.. Enumerable.Range(-800_000, 4_800_000), .. ends];
        int[] by = [0, 1, -1, 11, -12, 13, 25, -1200, 1207, 24_000_000, -24_000_000];
        int[] months = [.. days.Select((_, i) => by[i % by.Length])];
        using BlockScratch scratch = new();
        fixed (int* first = days, moves = months)
        {
            ColumnBlock block = ColumnBlock.Flat(StorageType.Int32, first, null, days.Length);
            int* Part(DatePart part) => (int*)TemporalBlocks.Parts(block, Date32Type.Default, part, StorageType.Int32, scratch).Values;
            int* month = Part(DatePart.Month), day = Part(DatePart.Day), ordinal = Part(DatePart.OrdinalDay), weekday = Part(DatePart.Weekday);
            ColumnBlock moved = TemporalBlocks.OffsetMonths(block, ColumnBlock.Flat(StorageType.Int32, moves, null, days.Length), scratch);
            for (int i = 0; i < days.Length; i++)
            {
                var (y, m, d) = Reference(days[i]);
                long count = y * 12 + m - 1 + months[i], toYear = Math.DivRem(count, 12, out long rest);
                if (rest < 0) (toYear, rest) = (toYear - 1, rest + 12);
                int last = rest == 1 ? (toYear % 4 == 0 && (toYear % 100 != 0 || toYear % 400 == 0) ? 29 : 28) : rest is 3 or 5 or 8 or 10 ? 30 : 31;
                long to = IsoTemporal.DaysFromCivil(toYear, (int)rest + 1, Math.Min(d, last));
                bool holds = moved.Valid == null || (moved.Valid[i >> 6] >> (i & 63) & 1) != 0;
                if ((month[i], day[i], ordinal[i], weekday[i]) != (m, d, (int)(days[i] - IsoTemporal.DaysFromCivil(y, 1, 1)) + 1, (int)(((days[i] + 3L) % 7 + 7) % 7) + 1)
                    || IsoTemporal.CivilFromDays(days[i]) != (y, m, d) || holds != ((int)to == to) || holds && ((int*)moved.Values)[i] != to)
                    Assert.Fail($"day {days[i]} ({y}-{m}-{d}), {months[i]} months: {month[i]} {day[i]} {ordinal[i]} {weekday[i]}, {(holds ? ((int*)moved.Values)[i] : null)} for {to}");
            }
        }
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
        fixed (long* pinned = values)
        {
            long* first = pinned; // (for the local function)
            ColumnBlock years = TemporalBlocks.Years(ColumnBlock.Flat(StorageType.Int64, first, null, values.Length), new TimestampType(unit, (string?)null), scratch);
            Assert.Equal([1970, 1969, 1970, 1971, 1969, 1968], years.As<int>().ToArray());
            int[] Part(DatePart part) => TemporalBlocks.Parts(ColumnBlock.Flat(StorageType.Int64, first, null, values.Length), new TimestampType(unit, (string?)null), part, StorageType.Int32, scratch).As<int>().ToArray();
            Assert.Equal([1, 12, 12, 1, 1, 12], Part(DatePart.Month));
            Assert.Equal([1, 31, 31, 1, 1, 31], Part(DatePart.Day));
            Assert.Equal([1, 365, 365, 1, 1, 366], Part(DatePart.OrdinalDay));
            Assert.Equal([4, 3, 4, 5, 3, 2], Part(DatePart.Weekday));
            Assert.Equal([0, 23, 23, 0, 0, 23], Part(DatePart.Hour));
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

    /// <summary>The integers floating numbers are sorted by: in the order .NET compares the numbers in, a NaN first, the two zeros one.</summary>
    [Fact]
    public void FloatingOrderKeys_AreInDotNetsOrder()
    {
        Random random = new(7);
        double[] doubles = [double.NaN, -double.NaN, BitConverter.Int64BitsToDouble(0x7FF0_0000_0000_0001), BitConverter.Int64BitsToDouble(unchecked((long)0xFFFF_FFFF_FFFF_FFFF)), 0.0, -0.0, double.Epsilon, -double.Epsilon,
            double.PositiveInfinity, double.NegativeInfinity, double.MaxValue, double.MinValue, 1, -1, 1.5, -1.5,
            .. Enumerable.Range(0, 300).Select(_ => BitConverter.Int64BitsToDouble(random.NextInt64(long.MinValue, long.MaxValue))), .. Enumerable.Range(0, 100).Select(_ => (double)random.Next(-5, 5))];
        float[] floats = [.. doubles.Select(static d => (float)d), float.Epsilon, -float.Epsilon, float.MaxValue, float.MinValue];
        using BlockScratch scratch = new();
        // Some values are null: their keys are too, and no key is left unwritten for that.
        ulong[] valid = [.. Enumerable.Range(0, (floats.Length + 63) / 64).Select(_ => (ulong)random.NextInt64(long.MinValue, long.MaxValue))];
        fixed (double* d = doubles)
        fixed (float* f = floats)
        fixed (ulong* v = valid)
        {
            ColumnBlock ofDoubles = MathBlocks.OrderKeys<double>(ColumnBlock.Flat(StorageType.Float64, d, v, doubles.Length), scratch);
            ColumnBlock ofFloats = MathBlocks.OrderKeys<float>(ColumnBlock.Flat(StorageType.Float32, f, v, floats.Length), scratch);
            Assert.Equal(StorageType.Int64, ofDoubles.Storage);
            Assert.True(ofDoubles.Valid == v && ofFloats.Valid == v);
            long[] keys = ofDoubles.As<long>().ToArray(), narrow = ofFloats.As<long>().ToArray();
            for (int i = 0; i < doubles.Length; i++)
            {
                Assert.Equal(MathBlocks.OrderKey(doubles[i]), keys[i]);
                for (int j = 0; j < doubles.Length; j++)
                {
                    if (Math.Sign(Comparer<double>.Default.Compare(doubles[i], doubles[j])) != Math.Sign(keys[i].CompareTo(keys[j]))) Assert.Fail($"{doubles[i]:R} and {doubles[j]:R}: keys {keys[i]} and {keys[j]}");
                }
            }
            // A narrow number has the key of the same number as a double.
            Assert.Equal(floats.Select(static x => MathBlocks.OrderKey(x)), narrow);
            for (int i = 0; i < floats.Length; i++)
            {
                for (int j = 0; j < floats.Length; j++) Assert.Equal(Math.Sign(Comparer<float>.Default.Compare(floats[i], floats[j])), Math.Sign(narrow[i].CompareTo(narrow[j])));
            }
        }
        // As the native key has them, bit for bit.
        Assert.Equal(long.MinValue, MathBlocks.OrderKey(double.NaN));
        Assert.Equal(0, MathBlocks.OrderKey(-0.0));
        Assert.Equal(BitConverter.DoubleToInt64Bits(1.5), MathBlocks.OrderKey(1.5));
        Assert.Equal(BitConverter.DoubleToInt64Bits(-1.5) ^ long.MaxValue, MathBlocks.OrderKey(-1.5));
        Assert.Equal(long.MinValue + 0x000F_FFFF_FFFF_FFFF, MathBlocks.OrderKey(double.NegativeInfinity));
    }

    internal static StringViewArray Texts(IEnumerable<string?> texts)
    {
        StringViewArray.Builder builder = new();
        foreach (string? text in texts)
        {
            if (text is null) builder.AppendNull();
            else builder.Append(text);
        }
        return builder.Build();
    }

    internal static string?[] Read(in ColumnBlock block)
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ValuesAsText_OfNullsConstantsAndDictionaries(bool inRoom)
    {
        using BlockScratch scratch = new();
        using MapMemo? memo = inRoom ? new() : null;
        long* values = scratch.RentPointer<long>(5);
        ((ReadOnlySpan<long>)[5, -1234567890123, 77, long.MinValue, 1_700_000_000_123_456]).CopyTo(new(values, 5));
        ulong valid = 0b11011;
        ColumnBlock block = ColumnBlock.Flat(StorageType.Int64, values, &valid, 5);
        string?[] digits = ["5", "-1234567890123", null, "-9223372036854775808", "1700000000123456"];
        Assert.Equal(digits, Read(TextBlocks.Shown(block, Int64Type.Default, scratch, memo)));
        // The same counts as times: before 1970, a fraction without the zeros at its end, of every unit.
        Assert.Equal((IEnumerable<string?>)["1970-01-01 00:00:00.000005", "1969-12-17 17:03:52.109877", null, "-290308-12-21 19:59:05.224192", "2023-11-14 22:13:20.123456"],
            Read(TextBlocks.Shown(block, new TimestampType(TimeUnit.Microsecond, (string?)null), scratch, memo)));
        Assert.Equal((IEnumerable<string?>)["1970-01-01 00:00:00.000000005", "1969-12-31 23:39:25.432109877", null, "1677-09-21 00:12:43.145224192", "1970-01-20 16:13:20.000123456"],
            Read(TextBlocks.Shown(block, new TimestampType(TimeUnit.Nanosecond, (string?)null), scratch, memo)));
        Assert.Equal((IEnumerable<string?>)["1970-01-01 00:00:00.005", "1930-11-18 00:28:29.877", null], Read(TextBlocks.Shown(block, new TimestampType(TimeUnit.Millisecond, (string?)null), scratch, memo)).Take(3));
        Assert.Equal((IEnumerable<string?>)["1970-01-01 00:00:05", "-37152-02-06 18:57:57", null], Read(TextBlocks.Shown(block, new TimestampType(TimeUnit.Second, (string?)null), scratch, memo)).Take(3));
        // As a dictionary's entries: fewer than the rows, and more.
        foreach (int rows in (int[])[100, 3])
        {
            int* indices = scratch.RentPointer<int>(rows);
            for (int i = 0; i < rows; i++) indices[i] = i * 3 % 5;
            ColumnBlock dictionary = ColumnBlock.Flat(StorageType.Int64, indices, null, rows);
            (dictionary.Encoding, dictionary.EntriesId) = (BlockEncoding.Dictionary, ArrowBlocks.NextDictionary());
            dictionary.Entries = &block;
            Assert.Equal(Enumerable.Range(0, rows).Select(i => digits[i * 3 % 5]), Read(BlockKernels.Flatten(TextBlocks.Shown(dictionary, Int64Type.Default, scratch, memo), StorageType.Views, scratch)));
        }
        ColumnBlock constant = ColumnBlock.Flat(StorageType.Int64, values + 1, null, 1);
        (constant.Encoding, constant.Length) = (BlockEncoding.Constant, 50);
        ColumnBlock shown = TextBlocks.Shown(constant, Int64Type.Default, scratch, memo);
        Assert.Equal(BlockEncoding.Constant, shown.Encoding);
        Assert.Equal(Enumerable.Repeat("-1234567890123", 50), Read(shown));
        Assert.All(Read(TextBlocks.Shown(ColumnBlock.Nulls(7), DoubleType.Default, scratch, memo)), Assert.Null);
        // Truths, decimals with their places, the floating numbers that are none.
        ulong bits = 0b101;
        Assert.Equal((IEnumerable<string?>)["true", "false", null], Read(TextBlocks.Shown(ColumnBlock.Flat(StorageType.Bit, &bits, &valid, 3), BooleanType.Default, scratch, memo)));
        Int128* decimals = scratch.RentPointer<Int128>(3);
        (decimals[0], decimals[1], decimals[2]) = (-5, Int128.Parse("99999999999999999999999999999999999999"), 0);
        Assert.Equal((IEnumerable<string?>)["-0.05", "999999999999999999999999999999999999.99", "0.00"], Read(TextBlocks.Shown(ColumnBlock.Flat(StorageType.Int128, decimals, null, 3), new Decimal128Type(38, 2), scratch, memo)));
        Assert.Equal((IEnumerable<string?>)["-0.00000000000000000000000000000000000005"], Read(TextBlocks.Shown(ColumnBlock.Flat(StorageType.Int128, decimals, null, 1), new Decimal128Type(38, 38), scratch, memo)));
        double* floating = scratch.RentPointer<double>(5);
        ((ReadOnlySpan<double>)[double.NaN, double.NegativeInfinity, double.PositiveInfinity, -0.0, 5e-324]).CopyTo(new(floating, 5));
        Assert.Equal((IEnumerable<string?>)["NaN", "-inf", "inf", "-0.0", "5e-324"], Read(TextBlocks.Shown(ColumnBlock.Flat(StorageType.Float64, floating, null, 5), DoubleType.Default, scratch, memo)));
    }

    [Fact]
    public void TextAsValues_SaysWhichIsNone()
    {
        using BlockScratch scratch = new();
        using Made texts = new("12", null, "x", "-7", "1e3", "a text of more than twelve bytes", "2147483648", "+0");
        ColumnBlock read = TextBlocks.Read(texts.Block(), Int32Type.Default, scratch, out ulong* failed);
        Assert.Equal([12, 0, 0, -7, 1000, 0, 0, 0], read.As<int>().ToArray());
        Assert.Equal(0b0110_0100UL, failed[0]);
        Assert.Equal(0b1111_1101UL, read.Valid[0]);
        // Nothing but values: no rows are named.
        using Made truths = new("t", "FALSE", null, "1", "0", "Yes");
        ColumnBlock bits = TextBlocks.Read(truths.Block(), BooleanType.Default, scratch, out failed);
        Assert.True(failed == null);
        Assert.Equal(0b101001UL, bits.Bits[0] & 0b111011);
        // One text for every row.
        using Made one = new("2024-02-29 13:45");
        ColumnBlock days = TextBlocks.Read(one.Block(40), Date32Type.Default, scratch, out failed);
        Assert.True(failed == null);
        Assert.Equal((BlockEncoding.Constant, 40, 19782), (days.Encoding, days.Length, days.As<int>()[0]));
        using Made none = new("maybe");
        TextBlocks.Read(none.Block(70), BooleanType.Default, scratch, out failed);
        Assert.Equal((ulong[])[ulong.MaxValue, 0b111111], new Span<ulong>(failed, 2).ToArray());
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

    /// <summary>
    /// Strings as a block of views made by hand: the long ones one behind another in memory that ends at a page nobody may read, the last one right before it; a null row's
    /// view points nowhere.
    /// </summary>
    private sealed class Made : IDisposable
    {
        private readonly byte* _data;
        private readonly long _bytes;
        private readonly UInt128* _views;
        private readonly ulong* _valid;
        private readonly BytesBuffer* _buffer;

        public Made(params string?[] texts)
        {
            Texts = texts;
            byte[][] values = [.. texts.Select(static t => Encoding.UTF8.GetBytes(t ?? ""))];
            _bytes = values.Sum(static v => v.Length > 12 ? (long)v.Length : 0);
            _data = Kaminari.Sazanami.Buffers.GuardedMemory.Alloc(_bytes);
            _views = (UInt128*)NativeMemory.Alloc((nuint)texts.Length + 1, 16);
            _valid = (ulong*)NativeMemory.AllocZeroed((nuint)(texts.Length + 63) / 64 + 1, 8);
            _buffer = (BytesBuffer*)NativeMemory.Alloc((nuint)sizeof(BytesBuffer));
            *_buffer = new(_data, _bytes);
            int used = 0;
            for (int i = 0; i < texts.Length; i++)
            {
                int* view = (int*)(_views + i);
                if (texts[i] is null)
                {
                    (view[0], view[1], view[2], view[3]) = (int.MaxValue - i, -1, 9, -5);
                    continue;
                }
                _valid[i >> 6] |= 1UL << (i & 63);
                _views[i] = default;
                view[0] = values[i].Length;
                if (values[i].Length <= 12) values[i].CopyTo(new Span<byte>(view + 1, 12));
                else
                {
                    values[i].CopyTo(new Span<byte>(_data + used, values[i].Length));
                    (view[1], view[3]) = (BitConverter.ToInt32(values[i]), used);
                    used += values[i].Length;
                }
            }
        }

        public string?[] Texts { get; }

        /// <summary>The rows; as one value for <paramref name="rows"/> rows when that is given.</summary>
        public ColumnBlock Block(int rows = 0)
        {
            ColumnBlock block = ColumnBlock.Flat(StorageType.Views, _views, Texts.Contains(null) ? _valid : null, Texts.Length);
            block.Buffers = _buffer;
            block.BufferCount = 1;
            if (rows > 0) (block.Encoding, block.Length) = (BlockEncoding.Constant, rows);
            return block;
        }

        public string? At(int row) => Texts[Texts.Length == 1 ? 0 : row];

        public void Dispose()
        {
            Kaminari.Sazanami.Buffers.GuardedMemory.Free(_data, _bytes);
            NativeMemory.Free(_views);
            NativeMemory.Free(_valid);
            NativeMemory.Free(_buffer);
        }
    }

    private static string Letters(int length, int from) => string.Create(length, from, static (to, start) =>
    {
        for (int i = 0; i < to.Length; i++) to[i] = (char)('a' + (start + i) % 26);
    });

    private static void AssertJoined(Made[] pieces, int rows, BlockScratch scratch, TextRoom? room)
    {
        scratch.Reset();
        ColumnBlock[] blocks = [.. pieces.Select(p => p.Block(p.Texts.Length == 1 ? rows : 0))];
        ColumnBlock joined = TextBlocks.Concat(blocks, rows, scratch, room);
        Assert.True(joined.AllValid);
        string?[] actual = Read(joined);
        for (int row = 0; row < rows; row++)
        {
            string expected = string.Concat(pieces.Select(p => p.At(row)));
            if (expected != actual[row]) Assert.Fail($"row {row} of {string.Join(" + ", pieces.Select(p => p.Texts.Length == 1 ? $"'{p.Texts[0]}'" : "column"))}: '{actual[row]}', not '{expected}'");
        }
        // What is in the room is what the long ones take, and no more.
        long longOnes = Enumerable.Range(0, rows).Sum(row => pieces.Sum(p => (long)(p.At(row)?.Length ?? 0)) is > 12 and var size ? size : 0);
        if (joined.Encoding == BlockEncoding.Flat && longOnes > 0) Assert.Equal(longOnes, joined.Buffers->Length - RoomBefore(joined));

        static long RoomBefore(in ColumnBlock block)
        {
            long first = long.MaxValue;
            for (int row = 0; row < block.Length; row++)
            {
                int* view = (int*)block.Values + row * 4;
                if (view[0] > 12) first = Math.Min(first, view[3]);
            }
            return first;
        }
    }

    /// <summary>Two strings of every length up to 40 one behind the other, as columns, with one of them the same for every row, and with more around them; with rows that are null.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void StringsBehindEachOther_OfEveryLength(bool nulls, bool inRoom)
    {
        const int Most = 41, Rows = Most * Most;
        using BlockScratch scratch = new();
        using TextRoom? room = inRoom ? new() : null;
        using Made first = new([.. Enumerable.Range(0, Rows).Select(i => nulls && i % 3 == 0 ? null : Letters(i / Most, i))]);
        using Made second = new([.. Enumerable.Range(0, Rows).Select(i => nulls && i % 5 == 0 ? null : Letters(i % Most, i + 7))]);
        using Made none = new([null]);
        AssertJoined([first, second], Rows, scratch, room);
        AssertJoined([first], Rows, scratch, room); // one piece: with null rows it is written anew, an empty string for each
        AssertJoined([none], Rows, scratch, room);
        AssertJoined([none, first, none], Rows, scratch, room);
        AssertJoined([], Rows, scratch, room);
        AssertJoined([second, first, second], Rows, scratch, room);
        AssertJoined([first, none], Rows, scratch, room);
        AssertJoined([none, first, none, second], Rows, scratch, room);
        foreach (int length in (int[])[0, 1, 3, 4, 5, 8, 11, 12, 13, 15, 16, 17, 30, 31, 32, 33, 40])
        {
            using Made same = new(Letters(length, 3)), other = new(Letters(Most - 1 - length, 11));
            AssertJoined([same, first], Rows, scratch, room);
            AssertJoined([first, same], Rows, scratch, room);
            AssertJoined([first, same, second], Rows, scratch, room);
            AssertJoined([same, first, second, other], Rows, scratch, room);
            AssertJoined([same, other], Rows, scratch, room);
            AssertJoined([same, none, other, same], Rows, scratch, room);
        }
    }

    /// <summary>Rows whose strings are all short take no memory for long ones; one piece alone is given as it is, in the memory it has; a null row's piece counts as nothing, whatever its view says.</summary>
    [Fact]
    public void WhatNeedsNoMemory_TakesNone()
    {
        using BlockScratch scratch = new();
        using TextRoom room = new();
        using Made six = new([.. Enumerable.Range(0, 500).Select(i => Letters(i % 7, i))]), same = new("abcdef"), none = new([null]), empty = new("");
        using Made longOnes = new([.. Enumerable.Range(0, 500).Select(i => Letters(13 + i % 30, i))]), holes = new([.. Enumerable.Range(0, 500).Select(i => i % 2 == 0 ? null : Letters(i % 7, i))]);
        foreach (Made[] pieces in (Made[][])[[six, six], [same, six], [six, same], [six, none, six], [holes, six], [same, holes], [holes, holes, none]])
        {
            ColumnBlock joined = TextBlocks.Concat([.. pieces.Select(p => p.Block(p.Texts.Length == 1 ? 500 : 0))], 500, scratch, room);
            Assert.Equal(0, joined.BufferCount);
            Assert.Equal(Enumerable.Range(0, 500).Select(row => string.Concat(pieces.Select(p => p.At(row)))), Read(joined));
        }
        foreach (Made[] pieces in (Made[][])[[longOnes], [none, longOnes, empty], [empty, longOnes]])
        {
            ColumnBlock given = longOnes.Block(), joined = TextBlocks.Concat([.. pieces.Select(p => p.Block(p.Texts.Length == 1 ? 500 : 0))], 500, scratch, room);
            Assert.True(joined.Values == given.Values && joined.Buffers == given.Buffers);
        }
        ColumnBlock valid = same.Block(500);
        ulong bit = 1;
        valid.Valid = &bit; // said to be valid, where others say nothing
        ColumnBlock one = TextBlocks.Concat([none.Block(500), valid, empty.Block(500)], 500, scratch, room);
        Assert.True(one.Encoding == BlockEncoding.Constant && one.AllValid);
        Assert.True(TextBlocks.Concat([valid, six.Block()], 500, scratch, room).AllValid);
        Assert.Equal(Enumerable.Repeat("abcdef", 500), Read(one));
        // The memory taken is for the rows from the first long one on: 72 KB of short ones before it are not counted, the first memory of a room (64 KB) is enough.
        using Made late = new([.. Enumerable.Range(0, 6100).Select(i => Letters(i < 6000 ? 6 : 20, i))]);
        using TextRoom fresh = new();
        ColumnBlock tail = TextBlocks.Concat([late.Block(), late.Block()], 6100, scratch, fresh);
        Assert.Equal(100 * 40, tail.Buffers->Length);
        Assert.Equal(64 * 1024, ((Kaminari.Sazanami.Arrow.Interop.SharedBlock)tail.Buffers->Owner!).Capacity);
        using Made holesLate = new([.. Enumerable.Range(0, 6100).Select(i => i % 2 == 0 ? null : Letters(i < 6000 ? 6 : 20, i))]);
        tail = TextBlocks.Concat([holesLate.Block(), late.Block()], 6100, scratch, fresh);
        Assert.Equal(50 * 20L + 50 * 40, tail.Buffers->Length - ((int*)tail.Values)[6000 * 4 + 3]); // a null row's piece is empty
        Assert.Equal(64 * 1024, ((Kaminari.Sazanami.Arrow.Interop.SharedBlock)tail.Buffers->Owner!).Capacity);
    }

    /// <summary>A view that points outside its buffers is refused, and one whose length is not one is too: nothing is read or written where it points.</summary>
    [Fact]
    public void AViewOutsideItsBuffer_IsRefused()
    {
        using BlockScratch scratch = new();
        using Made column = new("a first long value", "short", "another long value, the last");
        using Made other = new("a second column's long value", "s", "t");
        foreach ((int field, int value) in ((int, int)[])[(2, 1), (2, -1), (3, 40), (3, -1), (3, int.MaxValue), (0, 60), (0, -1), (0, int.MinValue)])
        {
            foreach (int row in (int[])[0, 2])
            {
                int* view = (int*)column.Block().Values + row * 4;
                int before = view[field];
                view[field] = value;
                foreach (ColumnBlock[] pieces in (ColumnBlock[][])[[column.Block(), other.Block()], [other.Block(), column.Block()], [column.Block(), other.Block(), column.Block()]])
                {
                    scratch.Reset();
                    Assert.True(Record.Exception(() => TextBlocks.Concat(pieces, 3, scratch)) is InvalidDataException or NotSupportedException);
                }
                view[field] = before;
            }
        }
    }

    /// <summary>A long string that ends where its buffer does is read to its end and no further, wherever it stands among the pieces.</summary>
    [Fact]
    public void AStringAtTheEndOfItsBuffer_IsNotReadPast()
    {
        using BlockScratch scratch = new();
        using TextRoom room = new();
        using Made few = new("ab", "a text behind it", "c");
        for (int length = 13; length <= 70; length++)
        {
            using Made column = new("a first long value", "short", Letters(length, 1)), same = new(Letters(length, 2));
            foreach (Made[] pieces in (Made[][])[[column, column], [same, column], [column, same], [same, same], [few, column], [column, few], [few, same, column], [column, few, same]])
            {
                AssertJoined(pieces, 3, scratch, null);
                AssertJoined(pieces, 3, scratch, room);
            }
        }
    }

    /// <summary>However the pairs are split, what is read of them is that of all, also far from 0, where sums of products would cancel.</summary>
    [Fact]
    public void Regressions_OfPiecesPutTogether_AreThoseOfAll()
    {
        Random random = new(4);
        for (int round = 0; round < 300; round++)
        {
            int rows = random.Next(3, 300), groups = random.Next(1, 5);
            double origin = random.Next(3) switch { 0 => 0, 1 => 1e9, _ => -1e-3 };
            double[] x = [.. Enumerable.Range(0, rows).Select(i => origin + i % 3 + random.NextDouble())];
            double[] y = [.. x.Select(v => 5 - 2 * (v - origin) + random.NextDouble())];
            bool[] there = [.. x.Select((_, i) => i < 3 || random.Next(4) != 0)];
            ulong[] valid = new ulong[(rows + 63) / 64];
            for (int i = 0; i < rows; i++) valid[i >> 6] |= (there[i] ? 1UL : 0) << (i & 63);
            int[] groupOf = [.. x.Select(_ => random.Next(groups))];
            Regression[] states = new Regression[groups];
            Regression whole = default, all = default;
            fixed (double* first = y, second = x)
            fixed (ulong* mask = valid)
            fixed (int* g = groupOf)
            fixed (Regression* s = states)
            {
                AggregateKernels.Relate(first, second, mask, g, rows, s, 1);
                AggregateKernels.Relate(first, second, mask, null, rows, &whole, 1);
            }
            foreach (Regression state in states) all.Merge(state);
            // (Counted from the origin: the sums of this check cancel nothing.)
            (double Y, double X)[] kept = [.. Enumerable.Range(0, rows).Where(i => there[i]).Select(i => (y[i], x[i] - origin))];
            double meanY = kept.Average(static p => p.Y), meanX = kept.Average(static p => p.X);
            double products = kept.Sum(p => (p.Y - meanY) * (p.X - meanX)), squaresX = kept.Sum(p => (p.X - meanX) * (p.X - meanX)), squaresY = kept.Sum(p => (p.Y - meanY) * (p.Y - meanY));
            foreach (Regression state in (Regression[])[whole, all])
            {
                Assert.Equal(kept.Length, state.Pairs);
                Near(products, RegressionMeasure.Products);
                Near(squaresX, RegressionMeasure.SquaresX);
                Near(squaresY, RegressionMeasure.SquaresY);
                Near(products / kept.Length, RegressionMeasure.Covariance);
                Near(products / (kept.Length - 1), RegressionMeasure.SampleCovariance);
                Near(products / Math.Sqrt(squaresX * squaresY), RegressionMeasure.Correlation);
                Near(products / squaresX, RegressionMeasure.Slope);
                Near(products * products / squaresX / squaresY, RegressionMeasure.Determination);
                Near(meanY, RegressionMeasure.MeanY);
                Near(origin + meanX, RegressionMeasure.MeanX);
                Near(meanY - products / squaresX * (origin + meanX), RegressionMeasure.Intercept);

                void Near(double expected, RegressionMeasure measure)
                {
                    Assert.True(state.Read(measure, out double value));
                    Assert.True(Math.Abs(value - expected) <= 1e-5 * Math.Max(1e-3, Math.Abs(expected)), $"{measure}: {value}, not {expected}");
                }
            }
        }
    }

    /// <summary>However the values are split, skewness and kurtosis are those of their definitions; the median distance is that of the distances put in order.</summary>
    [Fact]
    public void Shapes_AndMedianDistances_AreThoseOfTheirDefinitions()
    {
        Random random = new(9);
        for (int round = 0; round < 100; round++)
        {
            int count = random.Next(4, 60), cut = random.Next(count + 1);
            double[] values = [.. Enumerable.Range(0, count).Select(_ => 1000 + random.Next(50) * random.NextDouble())];
            Shape shape = default, behind = default;
            foreach (double value in values[..cut]) shape.Add(value);
            foreach (double value in values[cut..]) behind.Add(value);
            shape.Merge(behind);
            double n = count, mean = values.Average(), second = Moment(2), skewness = Moment(3) / Math.Pow(second, 1.5), kurtosis = Moment(4) / (second * second) - 3;
            Same(NumberStatistic.Skewness, skewness * Math.Sqrt(n * (n - 1)) / (n - 2));
            Same(NumberStatistic.PopulationKurtosis, kurtosis);
            Same(NumberStatistic.Kurtosis, (n - 1) / ((n - 2) * (n - 3)) * ((n + 1) * kurtosis + 6));
            double median = Middle(values);
            values.Sort();
            Assert.Equal(Middle([.. values.Select(v => Math.Abs(v - median))]), AggregateKernels.MedianDistance<double>(values, 0), 1e-9);

            double Moment(int power) => values.Sum(v => Math.Pow(v - mean, power)) / n;

            void Same(NumberStatistic statistic, double expected)
            {
                Assert.True(shape.Read(statistic, out double value));
                Assert.Equal(expected, value, 1e-6 * Math.Max(1, Math.Abs(expected)));
            }
        }

        static double Middle(double[] values)
        {
            double[] sorted = [.. values.Order()];
            return (sorted[(sorted.Length - 1) / 2] + sorted[sorted.Length / 2]) / 2;
        }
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

    [Fact]
    public unsafe void Exponents_AreDotNets()
    {
        double[] values = [0, -0.0, double.NaN, double.PositiveInfinity, double.NegativeInfinity, double.Epsilon, -double.Epsilon, 2.2250738585072009E-308, 2.2250738585072014E-308, double.MaxValue, double.MinValue,
            1, -1, 0.1, 7.999999999999999, 8, 10, .. Enumerable.Range(-1074, 2098).Select(static e => Math.ScaleB(1.25, e))];
        using BlockScratch scratch = new();
        fixed (double* first = values)
        {
            ColumnBlock made = MathBlocks.Exponents<double>(ColumnBlock.Flat(StorageType.Float64, first, null, values.Length), scratch);
            Assert.Equal(values.Select(Math.ILogB), made.As<int>().ToArray());
        }
    }
}
