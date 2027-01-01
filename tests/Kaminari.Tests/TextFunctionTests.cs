using System.Globalization;
using System.Linq.Expressions;
using System.Text.RegularExpressions;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>.NET's functions that read and write texts, each against LINQ to Objects row by row: where that throws, the row is null.</summary>
public sealed class TextFunctionTests
{
    private static readonly CultureInfo s_plain = CultureInfo.InvariantCulture, s_german = CultureInfo.GetCultureInfo("de-DE"), s_french = CultureInfo.GetCultureInfo("fr-FR");

    private static void Same<TRow, T>(TRow[] rows, Expression<Func<TRow, T>> of)
    {
        Func<TRow, T> own = of.Compile();
        List<T> found = rows.AsQuery().Select(of).ToList();
        Assert.Equal(rows.Length, found.Count);
        for (int i = 0; i < rows.Length; i++)
        {
            T? expected;
            try
            {
                expected = own(rows[i]);
            }
            catch (Exception e) when (e is FormatException or OverflowException or ArgumentException or NullReferenceException)
            {
                expected = default;
            }
            if (!EqualityComparer<T>.Default.Equals(expected, found[i])) Assert.Fail($"{of}: {expected}, not {found[i]}, for {rows[i]}");
        }
    }

    // --- Texts read ---

    private static readonly Words[] s_numbers =
    [
        .. ((string?[])[null, "", "12", " -5 ", "5-", "(5)", "1,234.5", "1.234,5", "1 234,5", "1e3", "¤7", "1.5000000000000000000", "1e25x", "inf", "Infinity", "NaN", "ff", "0x1F", "FFFFFFFF", "-ff", "1010",
            "80000000", "2147483648", "-2147483648", "+7", "-", "é", new string(' ', 300) + "7"]).Select(static (text, i) => new Words(text, ((int[])[10, 16, 2, 8, 7])[i % 5])),
    ];

    [Fact]
    public void NumbersAreRead_ByTheirStylesAndCulture()
    {
        Same(s_numbers, static x => (decimal?)decimal.Parse(x.Text!, s_plain));
        Same(s_numbers, static x => (decimal?)decimal.Parse(x.Text!, NumberStyles.Any, s_german));
        Same(s_numbers, static x => (double?)double.Parse(x.Text!, s_french));
        Same(s_numbers, static x => (double?)double.Parse(x.Text!, NumberStyles.None, s_plain));
        Same(s_numbers, static x => (float?)float.Parse(x.Text!, s_plain));
        Same(s_numbers, static x => (int?)int.Parse(x.Text!, NumberStyles.HexNumber, s_plain));
        Same(s_numbers, static x => (byte?)byte.Parse(x.Text!, NumberStyles.Any, s_plain));
        // (Convert has 0 for a null.)
        Same(s_numbers, static x => (decimal?)Convert.ToDecimal(x.Text, s_plain));
        Same(s_numbers, static x => (float?)Convert.ToSingle(x.Text, s_plain));
    }

    /// <summary>A number .NET reads and a decimal(38, 18) does not hold fails the query by name, on the rows that are reached; a text that is none is null.</summary>
    [Fact]
    public void ADecimalBeyondTheType_Fails()
    {
        foreach (string beyond in (string[])["0.1234567890123456789", "100000000000000000000"])
        {
            string[] texts = ["0.123456789012345678", "x", beyond];
            string told = Assert.Throws<OverflowException>(() => texts.AsQuery().Select(static x => (decimal?)decimal.Parse(x, s_plain)).ToList()).Message;
            Assert.StartsWith($"The text '{beyond}' is a number Decimal128(38, 18) does not hold exactly: at most 20 digits before the point and 18 behind it", told);
            Assert.Equal([0.123456789012345678m, null, -1], texts.AsQuery().Select(static x => x.Length > 20 || x.StartsWith("100") ? -1 : (decimal?)decimal.Parse(x, s_plain)).ToList());
            Assert.Equal([0.123456789012345678m], texts.AsQuery().Where(static x => x.EndsWith("678") && decimal.Parse(x, s_plain) > 0).Select(static x => decimal.Parse(x, s_plain)).ToList());
        }
    }

    /// <summary>A part behind the end of a text is none; one that starts within it is what there is of it.</summary>
    [Fact]
    public void APartBehindTheEnd_IsNull()
    {
        (string? Text, int At)[] rows = [("abc", 1), ("abc", 3), ("abc", 7), ("", 0), (null, 0), ("éb", 1)];
        Assert.Equal([("bc", "b", 'b', "c"), ("", null, null, "c"), (null, null, null, "c"), ("", null, null, null), (null, null, null, null), ("b", "b", 'b', "")], rows.AsQuery().Select(static x => new
        {
            A = (string?)x.Item1!.Substring(x.Item2), B = (string?)x.Item1!.Substring(x.Item2, 1), C = (char?)x.Item1![x.Item2], D = (string?)x.Item1!.Substring(2, x.Item2 + 1),
        }).ToList().Select(static x => (x.A, x.B, x.C, x.D)));
    }

    /// <summary>-1 is for a text that was searched.</summary>
    [Fact]
    public void AMissingText_IsNotSearched()
    {
        Piece[] rows = [new("a;b", 'b', 1, ";", 0), new(null, 'b', 1, ";", 0), new("ab", 'z', 1, null, 0)];
        Assert.Equal([(1, 1, 2, 1, 1), (null, null, null, null, null), (null, null, -1, -1, null)], rows.AsQuery().Select(static x => new
        {
            A = (int?)x.Text!.IndexOf(x.Parting!), B = (int?)x.Text!.LastIndexOf(x.Parting!), C = (int?)x.Text!.IndexOf(x.Letter, 1), D = (int?)x.Text!.IndexOfAny(new[] { ';', '?' }), E = (int?)x.Text!.IndexOf(x.Parting!, StringComparison.OrdinalIgnoreCase),
        }).ToList().Select(static x => (x.A, x.B, x.C, x.D, x.E)));
    }

    [Fact]
    public void IntegersAreRead_InTheDigitsOfABase()
    {
        // (.NET looks at the base of a null too.)
        Words[] texts = [.. s_numbers.Where(static x => x.Text is not null)];
        Same(texts, static x => (int?)Convert.ToInt32(x.Text, x.Base));
        Same(s_numbers, static x => (long?)Convert.ToInt64(x.Text, 16));
        Same(s_numbers, static x => (int?)Convert.ToInt32(x.Text, 10));
        Same(s_numbers, static x => (sbyte?)Convert.ToSByte(x.Text, 16));
        Same(s_numbers, static x => (ushort?)Convert.ToUInt16(x.Text, 2));
    }

    private static readonly Words[] s_times =
    [
        .. ((string?[])[null, "", "2024-02-29", "2023-02-29", "2024-02-29T01:02:03", "2024-02-29 01:02:03.123456", "2024-02-29T01:02:03+05:30", "02/03/2024", "02.03.2024", "29 Feb 2024", "20240229",
            " 2024-02-29 ", "01:02", "1:02 PM", "23:59:59.999999", "24:00", "abc"]).Select(static text => new Words(text, 0)),
    ];

    [Fact]
    public void TimesAreRead_ByTheirFormatsStylesAndCulture()
    {
        Same(s_times, static x => (DateTime?)DateTime.Parse(x.Text!, s_plain, DateTimeStyles.AdjustToUniversal | DateTimeStyles.NoCurrentDateDefault));
        Same(s_times, static x => (DateTime?)DateTime.Parse(x.Text!, s_german, DateTimeStyles.NoCurrentDateDefault));
        Same(s_times, static x => (DateOnly?)DateOnly.Parse(x.Text!, s_french));
        Same(s_times, static x => (TimeOnly?)TimeOnly.Parse(x.Text!, s_plain));
        Same(s_times, static x => (DateTime?)DateTime.ParseExact(x.Text!, "d", s_german));
        Same(s_times, static x => (DateTime?)DateTime.ParseExact(x.Text!, "yyyy-MM-dd", s_plain, DateTimeStyles.AllowWhiteSpaces));
        Same(s_times, static x => (DateOnly?)DateOnly.ParseExact(x.Text!, new[] { "yyyyMMdd", "d MMM yyyy" }, s_plain, DateTimeStyles.None));
        Same(s_times, static x => (TimeOnly?)TimeOnly.ParseExact(x.Text!, "HH:mm", s_plain));
    }

    // --- Numbers written ---

    private static readonly Values[] s_values =
    [
        .. ((double[])[0, -0.0, 1, 0.5, 2.5, 0.05, 1e-5, 1e-7, -1234567.891, 999999.999, 123456789012345678, 1e15, 1e22, 5e-324, double.MaxValue, double.NaN, double.PositiveInfinity, double.NegativeInfinity, -0.001])
            .Select(static x => new Values(x, (float)x, Math.Abs(x) < 1e15 ? (long)x : 0, Math.Abs(x) < 1e15 ? Math.Round((decimal)x, 9) : 0)),
    ];

    [Fact]
    public void NumbersAreWritten_ByTheirFormatAndCulture()
    {
        Same(s_values, static x => x.D.ToString(s_plain));
        Same(s_values, static x => x.F.ToString(s_german) + Convert.ToString(x.D, s_german));
        Same(s_values, static x => x.D.ToString("E2", s_plain) + x.F.ToString("G3", s_plain) + x.D.ToString("r", s_plain));
        Same(s_values, static x => x.D.ToString("P1", s_french) + x.M.ToString("P1", s_french) + x.L.ToString("P0", s_german));
        Same(s_values, static x => x.D.ToString("#,##0.00;(#,##0.00);'-'", s_plain) + x.F.ToString("0.0%", s_plain) + x.M.ToString("0,.0 €", s_german) + x.L.ToString("00000", s_plain));
        // (A character of two UTF-16 units among the text of a format, which .NET does not write in UTF-8.)
        Same(s_values, static x => x.D.ToString("😀0.0", s_plain));
    }

    // --- Texts made ---

    private static readonly Piece[] s_pieces =
    [
        new("a,b,,c", ',', 9, ";", 1.5), new(" xx a.b*[c]\t#", 'x', 3, null, null), new("", 'é', 2, ";", -2), new(null, 'a', 1, ";", 0), new("éabcé", 'é', -1, "-", 1e-7), new("a", ' ', 0, "", 1e20),
    ];

    [Fact]
    public void TextsAreFilledAndStripped_ByTheirRow()
    {
        Same(s_pieces, static x => x.Text!.PadLeft(x.Count));
        Same(s_pieces, static x => x.Text!.PadRight(x.Count, x.Letter));
        Same(s_pieces, static x => x.Text!.PadLeft(8, x.Letter));
        Same(s_pieces, static x => x.Text!.Trim(x.Letter));
        Same(s_pieces, static x => x.Text!.TrimStart(x.Letter));
        Same(s_pieces, static x => x.Text!.TrimEnd(x.Letter));
        Same(s_pieces, static x => x.Text!.Trim(new char[0]));
        Same(s_pieces, static x => new string(x.Letter, x.Count));
    }

    [Fact]
    public void TextsAreSearchedSplitAndEscaped()
    {
        Piece[] present = [.. s_pieces.Where(static x => x.Text is not null)];
        Same(present, static x => x.Text!.IndexOfAny(new[] { ',', 'b', 'é' }));
        Same(present, static x => x.Text!.Length < 4 ? 0 : x.Text!.IndexOfAny(new[] { 'b', '[' }, 2, 2));
        Same(s_pieces, static x => Regex.Escape(x.Text!));
        foreach (int count in (int[])[1, 2, 3, 9]) Assert.Equal(present.Select(x => x.Text!.Split(',', count)), present.AsQuery().Select(x => x.Text!.Split(',', count)).ToList());
        Assert.Equal(present.Select(static x => x.Text!.Split("b,", 2)), present.AsQuery().Select(static x => x.Text!.Split("b,", 2)).ToList());
    }

    [Fact]
    public void TextsAreMadeOfValues()
    {
        Same(s_pieces, static x => string.Format(s_plain, "{{{0}}} {1,8:F1}|{2,-7}|{1,3}", x.Count, x.Value, x.Text));
        Same(s_pieces, static x => string.Join(x.Parting, new object?[] { x.Text, x.Count, x.Letter }));
        Same(s_pieces, static x => string.Format(s_german, "{0} {1:0.00}", x.Value, x.Value));
    }

    internal sealed record Words(string? Text, int Base);

    internal sealed record Values(double D, float F, long L, decimal M);

    internal sealed record Piece(string? Text, char Letter, int Count, string? Parting, double? Value);
}
