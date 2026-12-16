using System.Globalization;
using System.Linq.Expressions;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// A value's text (string concatenation and interpolation, string.Format, string.Concat and string.Join, ToString(),
/// ToString(culture), Convert.ToString) is .NET's, under the current culture or the one given: doubles and floats as
/// .NET lays out their shortest round-trip digits, integers and decimals with the culture's signs and separator,
/// booleans as "True" / "False", dates and times by the culture's general patterns. The engine's own text differed
/// ("2.0", "1e+16", "true", "2023-12-31 10:05:00.000000").
/// </summary>
public class LinqValueTextTests
{
    private const string Native = "[Query Plan - 100% Native Pushdown]";

    public record TextRow(int Id, double D, float F, int I, long L, bool B, DateTime T, double? ND)
    {
        public DateOnly Day => DateOnly.FromDateTime(T);
        public TimeOnly Time => TimeOnly.FromDateTime(T);
    }

    private static readonly TextRow[] Rows = BuildRows();

    private static TextRow[] BuildRows()
    {
        var random = new Random(6);
        double[] specials =
        [
            2.0, 1e16, 1e17, 1.2345678901234568E+17, 0.0001, 1e-5, -0.0, 1e15, double.NaN, double.PositiveInfinity,
            double.NegativeInfinity, 0.1, -123.456, double.MaxValue, double.Epsilon,
            630179542433601.25, 630179542433601.75, // two shortest forms equally near: .NET writes the even one
        ];
        return
        [
            .. specials
                .Concat(Enumerable.Range(0, 2000).Select(_ => random.Next(3) == 0
                    ? BitConverter.Int64BitsToDouble(random.NextInt64())
                    : Math.Round((random.NextDouble() - 0.5) * Math.Pow(10, random.Next(-6, 20)), random.Next(0, 8))))
                .Select((d, i) => new TextRow(i, d, (float)d, random.Next(-1000, 1000), random.NextInt64(long.MinValue, long.MaxValue),
                    i % 2 == 0, new DateTime(2024, 1, 1).AddSeconds(random.Next(0, 300_000_000)), i % 5 == 0 ? null : d)),
        ];
    }

    private static void AssertSame<T>(Expression<Func<TextRow, T>> selector, bool native = true)
    {
        using var df = DataFrame.From(Rows);
        var query = df.AsQueryable<TextRow>().Select(selector);
        if (native) Assert.Contains(Native, query.Explain().Split('\n')[0]);
        Assert.Equal(Rows.Select(selector.Compile()), query.ToList());
    }

    private static void InCulture(string name, Action test)
    {
        var saved = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(name);
        try { test(); }
        finally { CultureInfo.CurrentCulture = saved; }
    }

    [Theory]
    [InlineData("en-US")]
    [InlineData("de-DE")]
    [InlineData("")]
    [InlineData("fr-FR")]
    [InlineData("ja-JP")]
    [InlineData("sv-SE")] // U+2212 MINUS SIGN as the negative sign
    public void Value_Text_Is_Dotnet_Text_Under_The_Current_Culture(string culture) => InCulture(culture, () =>
    {
        AssertSame(r => "v=" + r.D);
        AssertSame(r => $"{r.D}|{r.F}|{r.I}|{r.L}|{r.B}");
        AssertSame(r => r.D.ToString());
        AssertSame(r => r.F.ToString());
        AssertSame(r => r.I.ToString());
        AssertSame(r => r.L.ToString());
        AssertSame(r => r.B.ToString());
        AssertSame(r => Convert.ToString(r.D));
        AssertSame(r => Convert.ToString(r.L));
        AssertSame(r => r.ND.ToString());
        AssertSame(r => "n=" + r.ND);
        AssertSame(r => string.Concat(r.D));
        AssertSame(r => string.Join("/", new object[] { r.D, r.I, r.B }));
        AssertSame(r => "t=" + r.T);
        AssertSame(r => r.T.ToString());
        AssertSame(r => r.Day.ToString());
        AssertSame(r => r.Time.ToString());
        // A culture named in the call wins over the current one.
        AssertSame(r => r.D.ToString(CultureInfo.InvariantCulture));
        AssertSame(r => Convert.ToString(r.D, CultureInfo.GetCultureInfo("de-DE")));
        AssertSame(r => string.Format(CultureInfo.InvariantCulture, "{0};{1}", r.D, r.T));
    });

    [Fact]
    public void Runtime_Independent_Text_Of_Doubles()
    {
        InCulture("en-US", () =>
        {
            using var df = DataFrame.From(Rows);
            var texts = df.AsQueryable<TextRow>().Select(r => "v=" + r.D).ToList();
            Assert.Equal(
                ["v=2", "v=10000000000000000", "v=1E+17", "v=1.2345678901234568E+17", "v=0.0001", "v=1E-05", "v=-0", "v=1000000000000000", "v=NaN", "v=∞", "v=-∞", "v=0.1", "v=-123.456", "v=1.7976931348623157E+308", "v=5E-324", "v=630179542433601.2", "v=630179542433601.8"],
                texts.Take(17));
        });
    }

    // A culture whose dates the engine cannot write (non-English AM/PM, a calendar other than the Gregorian one) leaves
    // a date's text to .NET: right, as a UDF.
    [Theory]
    [InlineData("ko-KR")] // 오전 / 오후
    [InlineData("ar-SA")]
    [InlineData("th-TH")] // Buddhist era: 2024 is 2567
    [InlineData("fa-IR")] // Persian calendar
    public void Dates_Of_Other_Calendars_And_Designators_Run_As_Udf(string culture) => InCulture(culture, () =>
    {
        AssertSame(r => r.T.ToString(), native: false);
        AssertSame(r => "v=" + r.D);
    });

    public record PriceRow(int Id, decimal Price);

    // A decimal's text keeps the column's scale (.NET keeps each value's own): equal to .NET where every value has the
    // column's scale, as values read from a decimal(10, 2) column do.
    [Fact]
    public void Decimal_Text_Keeps_The_Column_Scale()
    {
        decimal[] prices = [360.80m, -1.00m, 0.05m, 1234567.89m];
        using var df = DataFrame.FromColumns(new { Id = new[] { 1, 2, 3, 4 }, Price = prices });
        foreach (var culture in new[] { "en-US", "de-DE", "sv-SE" })
        {
            InCulture(culture, () =>
            {
                var query = df.AsQueryable<PriceRow>().Select(r => "p=" + r.Price);
                Assert.Contains(Native, query.Explain().Split('\n')[0]);
                Assert.Equal(prices.Select(p => "p=" + p), query.ToList());
            });
        }
    }

    private record Optional(int Id, bool? Flag, decimal Price);

    private static readonly Optional[] Options =
        [new(1, true, 12.345m), new(2, null, 2.005m), new(3, false, -2.5m), new(4, null, 0.5m), new(5, true, -0.001m), new(6, null, 99999999.995m)];

    private static void Same(Expression<Func<Optional, string>> selector)
    {
        using var df = DataFrame.From<Optional>(Options);
        var query = df.AsQueryable<Optional>().Select(selector);
        Assert.Contains(Native, query.Explain().Split('\n')[0]);
        Assert.Equal(Options.Select(selector.Compile()), query.ToList());
    }

    /// <summary>It was "False".</summary>
    [Fact]
    public void A_null_bool_has_no_text()
    {
        Same(r => r.Flag.ToString());
        Same(r => $"{r.Flag}");
        Same(r => "a" + r.Flag);
        Same(r => string.Concat(r.Flag, "|"));
        Same(r => r.Flag.HasValue ? r.Flag.ToString() : "none");
    }

    /// <summary>Halves went to the even digit, the separator was always a dot, and any format that starts with an F was "F2".</summary>
    [Theory]
    [InlineData("")]
    [InlineData("de-DE")]
    [InlineData("sv-SE")]
    public void A_decimal_with_fixed_digits(string culture) => InCulture(culture, () =>
    {
        Same(r => r.Price.ToString("F2"));
        Same(r => r.Price.ToString("F0"));
        Same(r => r.Price.ToString("f1"));
        Same(r => r.Price.ToString("F"));
        Same(r => r.Price.ToString("F2", CultureInfo.InvariantCulture));
        Same(r => r.Price.ToString("N2"));
        Same(r => r.Price.ToString("n0"));
        Same(r => r.Price.ToString("N"));
        Same(r => r.Price.ToString("N3", CultureInfo.GetCultureInfo("hi-IN")));
        Same(r => $"{r.Price:N1}|{r.Price:F3}");
        using var df = DataFrame.From<Optional>(Options);
        Assert.Equal(Options.Select(r => r.Price.ToString("F2x")), df.AsQueryable<Optional>().Select(r => r.Price.ToString("F2x")).ToList());
        Assert.Equal(Options.Select(r => r.Price.ToString("F20")), df.AsQueryable<Optional>().Select(r => r.Price.ToString("F20")).ToList());
    });

    private static readonly string[] Cultures = ["en-US", "de-DE", "fr-FR", "hi-IN", "sv-SE", "ar-SA", "de-CH", "fa-IR"];

    /// <summary>
    /// "F" and "N" formats of doubles and floats run in the engine: the exact binary value rounded to the digits, ties to even
    /// (0.125 is "0.12", 2.675 "2.67"), the sign the sign bit's (-0.001 is "-0.00"), a float its own exact value; "N" groups
    /// the digits as the culture does (hi-IN 12,34,567) and "F" or "N" alone has its digits.
    /// </summary>
    [Fact]
    public void Fixed_point_formats_of_floating_values()
    {
        AssertSame(r => r.D.ToString("F2"));
        AssertSame(r => r.D.ToString("F0", CultureInfo.InvariantCulture));
        AssertSame(r => r.D.ToString("f", CultureInfo.InvariantCulture));
        AssertSame(r => r.D.ToString("F17", CultureInfo.InvariantCulture));
        AssertSame(r => r.D.ToString("N2", CultureInfo.InvariantCulture));
        AssertSame(r => r.D.ToString("n0", CultureInfo.InvariantCulture));
        AssertSame(r => r.F.ToString("F3", CultureInfo.InvariantCulture));
        AssertSame(r => r.F.ToString("N12", CultureInfo.InvariantCulture));
        AssertSame(r => r.ND.GetValueOrDefault().ToString("F1", CultureInfo.InvariantCulture));
        foreach (var name in Cultures)
        {
            var culture = CultureInfo.GetCultureInfo(name);
            AssertSame(r => r.D.ToString("N2", culture));
            AssertSame(r => r.F.ToString("F", culture));
            InCulture(name, () => AssertSame(r => r.D.ToString("N")));
        }
    }

    /// <summary>
    /// A culture of one's own: any negative pattern of "N" ("(n)", "- n", "n-", "n -") and any group sizes ([3, 0]: the rest
    /// is one group; [0] and []: none). Clones of one culture are told apart.
    /// </summary>
    [Fact]
    public void Fixed_point_formats_of_an_edited_culture()
    {
        (int Pattern, int[] Sizes)[] edits = [(0, [3]), (2, [3]), (3, [3, 0]), (4, [0]), (1, []), (1, [2, 1])];
        foreach (var (pattern, sizes) in edits)
        {
            var culture = (CultureInfo)CultureInfo.InvariantCulture.Clone();
            culture.NumberFormat.NumberNegativePattern = pattern;
            culture.NumberFormat.NumberGroupSizes = sizes;
            culture.NumberFormat.NumberGroupSeparator = "_";
            culture.NumberFormat.NegativeSign = "~";
            culture.NumberFormat.NumberDecimalSeparator = ";";
            AssertSame(r => r.D.ToString("N2", culture));
            AssertSame(r => r.L.ToString("N1", culture));
            AssertSame(r => r.F.ToString("F1", culture));
        }
    }

    /// <summary>Integers in the "F" and "N" formats: their digits, then zeros.</summary>
    [Fact]
    public void Fixed_point_formats_of_integers()
    {
        AssertSame(r => r.I.ToString("N0", CultureInfo.InvariantCulture));
        AssertSame(r => r.L.ToString("N2", CultureInfo.InvariantCulture));
        AssertSame(r => r.L.ToString("F3", CultureInfo.InvariantCulture));
        AssertSame(r => r.L.ToString("F18", CultureInfo.InvariantCulture));
        foreach (var name in Cultures)
            InCulture(name, () => AssertSame(r => r.L.ToString("N")));
    }

    /// <summary>A format specifier in an interpolation or string.Format is the value's ToString(specifier, culture): it ran as a callback.</summary>
    [Fact]
    public void Format_specifiers_in_interpolation()
    {
        AssertSame(r => $"{r.D:F2} / {r.I:N0} / {r.ND:N1}.");
        AssertSame(r => string.Format(CultureInfo.GetCultureInfo("de-DE"), "{0:N2}|{1:F3}|{2}|{0}", r.D, r.F, r.I));
        AssertSame(r => string.Format("{0 :x}-{1:D5}", r.I, r.L));
        InCulture("hi-IN", () => AssertSame(r => $"{r.L:N3}"));
        // A specifier the engine does not write as .NET keeps the callback.
        AssertSame(r => $"{r.D:E3}", native: false);
        AssertSame(r => $"{r.ND:E3}|{r.ND:0.00}", native: false);
        AssertSame(r => $"{r.ND:F2}|{r.T:yyyy/MM/dd HH:mm}", native: false);
        AssertSame(r => $"{r.D,8:F2}", native: false);
    }
}
