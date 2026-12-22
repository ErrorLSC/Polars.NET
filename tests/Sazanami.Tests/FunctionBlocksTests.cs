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
}
