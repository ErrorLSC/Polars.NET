#nullable enable annotations
using System.Globalization;
using Polars.CSharp.Linq;
using Kaminari.Samidare;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Methods of .NET that ran as managed callbacks and run natively since 2026-12-16 (the fuzzer of .NET methods, each alone):
/// each one is computed by the engine, with no callback and no step in .NET, and gives what LINQ to Objects gives.
/// </summary>
public partial class LinqSemanticsRegressionTests
{
    public record BclRow(int Id, int I, int? NI, long L, short Sh, byte By, double D, double? ND, decimal M, char C, string S, string? NS,
        bool? NB, DateTime At, DateTime? NAt, TimeSpan Span, TimeOnly T);

    private static readonly BclRow[] BclRows =
    [
        new(0, 7, null, long.MaxValue, short.MinValue, 0, 0.5, null, 100m, 'a', "", null, null, new(2024, 2, 29, 13, 45, 30), null, TimeSpan.Zero, new(0, 0)),
        new(1, -1, 2, -3, 1, 255, -2.5, double.NaN, 0.125m, 'Z', "ab", "a", true, new(1999, 12, 31, 23, 59, 59), new(2024, 1, 1, 6, 0, 0), new(1, 30, 0), new(12, 30, 15)),
        new(2, int.MinValue, -3, 0, short.MaxValue, 7, double.NaN, -1.0, -0.5m, '0', "b", "", false, new(1970, 1, 1), null, -new TimeSpan(2, 3, 0, 0), new(23, 59, 59, 999)),
        new(3, 64, 0, 1L << 40, -1, 200, double.NegativeInfinity, 0.5, 12345.6789m, 'é', "Ab", "ab", null, new(2000, 3, 1, 12, 0, 0, 500), new(1999, 1, 1), TimeSpan.FromMilliseconds(-1), new(6, 7, 8, 123, 456)),
        new(4, 0, 7, 1, 300, 1, -0.0, 2.5, -2.25m, ' ', "a", "a", true, new(1970, 1, 1), new(1970, 1, 1), TimeSpan.FromDays(1), new(1, 0)),
    ];

    /// <summary>The selection over the frame runs whole in the engine and gives what it gives over the records in memory.</summary>
    private static void AssertNative<T>(System.Linq.Expressions.Expression<Func<BclRow, T>> selector)
    {
        using var frame = DataFrame.From(BclRows);
        var native = frame.AsQueryable<BclRow>().Select(selector);
        var plan = ((IQueryExplainable)native).InspectPlan(true);
        Assert.False(plan.HasUdf, $"{selector}: {string.Join("; ", plan.UdfExpressions)}");
        Assert.False(plan.HasClientProjection || plan.IsFullFallback, $"{selector} runs in .NET");
        Assert.Equal(BclRows.AsQueryable().Select(selector).ToList(), native.ToList());
    }

    [Fact]
    public void GetValueOrDefault_And_Nullable_Compare_Run_Natively()
    {
        AssertNative(x => x.NI.GetValueOrDefault());
        AssertNative(x => x.NI.GetValueOrDefault(-1));
        AssertNative(x => x.ND.GetValueOrDefault());
        AssertNative(x => x.NB.GetValueOrDefault());
        AssertNative(x => x.NAt.GetValueOrDefault(x.At));
        AssertNative(x => x.NAt.GetValueOrDefault());
        AssertNative(x => Nullable.Compare(x.NI, x.NI + 1));
        AssertNative(x => Nullable.Compare(x.NI, (int?)null));
        AssertNative(x => Nullable.Compare(x.ND, x.ND));
        // Equals, not ==: NaN equals NaN.
        AssertNative(x => Nullable.Equals(x.ND, x.ND));
        AssertNative(x => Nullable.Equals(x.NI, (int?)2));
        AssertNative(x => object.Equals(x.S, x.NS));
    }

    [Fact]
    public void Generic_Math_Statics_Run_As_Math_Does()
    {
        AssertNative(x => int.Max(x.I, 3));
        AssertNative(x => int.Sign(x.I));
        AssertNative(x => int.IsNegative(x.I));
        AssertNative(x => int.IsPositive(x.I));
        AssertNative(x => int.IsEvenInteger(x.I));
        AssertNative(x => long.IsOddInteger(x.L));
        AssertNative(x => int.IsPow2(x.I));
        AssertNative(x => long.IsPow2(x.L));
        AssertNative(x => int.PopCount(x.I));
        AssertNative(x => int.LeadingZeroCount(x.I));
        AssertNative(x => long.TrailingZeroCount(x.L));
        AssertNative(x => -int.TrailingZeroCount(x.I));
        AssertNative(x => -System.Numerics.BitOperations.PopCount((uint)x.I));
        AssertNative(x => double.Max(x.D, 0));
        AssertNative(x => double.Clamp(x.D, -1, 1));
        AssertNative(x => double.Floor(x.D));
        AssertNative(x => double.Round(x.D));
        AssertNative(x => decimal.IsNegative(x.M));
        AssertNative(x => decimal.IsInteger(x.M));
        AssertNative(x => decimal.Max(x.M, 1));
        AssertNative(x => decimal.Add(x.M, 1.5m));
        AssertNative(x => decimal.Multiply(x.M, x.M));
        AssertNative(x => decimal.Negate(x.M));
        AssertNative(x => decimal.Compare(x.M, 0.125m));
        AssertNative(x => x.M == 0 ? 0 : decimal.Remainder(10m, x.M));
        AssertNative(x => Math.BigMul(x.I, x.I));
        AssertNative(x => Math.BigMul((uint)x.By, uint.MaxValue));
    }

    [Fact]
    public void Rounding_Toward_An_Infinity_With_Digits_Runs_As_Math_Does()
    {
        AssertNative(x => Math.Round(x.D * 1.37, 1, MidpointRounding.ToNegativeInfinity));
        AssertNative(x => Math.Round(x.D * 1.37, 2, MidpointRounding.ToPositiveInfinity));
        AssertNative(x => Math.Round(x.M, 1, MidpointRounding.ToNegativeInfinity));
        AssertNative(x => Math.Round(x.M, 2, MidpointRounding.ToPositiveInfinity));
        AssertNative(x => Math.Round(x.M * 3, 0, MidpointRounding.ToNegativeInfinity));
        AssertNative(x => Math.Round(-x.M, 3, MidpointRounding.ToPositiveInfinity));
        // Near the twenty integer digits a frame's decimals have: no scaling up, which overflowed.
        AssertNative(x => Math.Round(x.M + 12345678901234567890m, 3, MidpointRounding.ToNegativeInfinity));
        AssertNative(x => Math.Round(x.M - 12345678901234567890m, 18, MidpointRounding.ToNegativeInfinity));
        AssertNative(x => Math.Round(x.M - 12345678901234567890m, 2, MidpointRounding.ToPositiveInfinity));
    }

    [Fact]
    public void Log_Of_A_Base_Is_NaN_Where_Math_Says_So()
    {
        // Math.Log(a, 1) is NaN, and so is a base of 0 or +Infinity unless a is 1; ln a / ln base gives infinities and zeros.
        AssertNative(x => Math.Log(x.D, 1));
        AssertNative(x => Math.Log(1.5, Math.Floor(x.D)));
        AssertNative(x => Math.Log(x.D, double.PositiveInfinity));
        AssertNative(x => Math.Log(1, Math.Floor(x.D) - Math.Floor(x.D)));
    }

    [Fact]
    public void Differences_Of_Small_Integers_And_Characters_Run_Natively()
    {
        // CompareTo of a byte, a short or a char gives the difference of the values, not its sign.
        AssertNative(x => x.By.CompareTo((byte)100));
        AssertNative(x => x.Sh.CompareTo((short)-5));
        AssertNative(x => Nullable.Compare((short?)x.Sh, (short?)2));
    }

    [Fact]
    public void Spans_And_Dates_Of_Methods_Run_As_Their_Operators()
    {
        AssertNative(x => x.At.Add(x.Span));
        AssertNative(x => x.At.Subtract(x.Span));
        AssertNative(x => x.At.Subtract(new DateTime(2000, 1, 1)));
        AssertNative(x => DateTime.Compare(x.At, new DateTime(2000, 1, 1)));
        AssertNative(x => x.Span.Add(x.Span));
        AssertNative(x => x.Span.Subtract(TimeSpan.FromHours(1)));
        AssertNative(x => x.Span.Negate());
        AssertNative(x => x.Span.Duration());
        AssertNative(x => TimeSpan.Compare(x.Span, TimeSpan.Zero));
    }

    [Fact]
    public void Text_Of_A_Char_Is_The_Char()
    {
        AssertNative(x => x.C.ToString());
        AssertNative(x => char.ToString(x.C));
        AssertNative(x => Convert.ToString(x.C));
        AssertNative(x => x.C.ToString().ToUpper() + x.S);
    }

    [Fact]
    public void Replace_With_A_Null_New_Value_Removes()
    {
        // String.Replace reads a null new value as "": the engine refused a null replacement.
        AssertNative(x => x.S.Length == 0 ? x.S : x.S.Replace(x.S, x.NS));
        AssertNative(x => x.S.Replace("a", x.NS));
        AssertNative(x => x.S.Replace("a", x.NS, StringComparison.Ordinal));
    }

    [Fact]
    public void Spans_And_Times_Of_A_Row_Run_Natively()
    {
        AssertNative(x => x.Span.Ticks);
        AssertNative(x => TimeSpan.FromTicks(x.L % 100_000_000_000 * 10));
        AssertNative(x => TimeSpan.FromMinutes(x.I % 1000));
        AssertNative(x => TimeSpan.FromHours((double)x.Sh));
        // NaN and the infinities throw in .NET (null here).
        AssertNative(x => TimeSpan.FromSeconds(double.IsFinite(x.D) ? x.D * 1000 : 0));
        AssertNative(x => TimeSpan.FromDays(x.I % 1000, x.Sh % 24));
        AssertNative(x => TimeSpan.FromMilliseconds(x.L % 100_000_000));
        AssertNative(x => x.T.ToTimeSpan());
        AssertNative(x => TimeOnly.FromTimeSpan(x.Span.Duration() < TimeSpan.FromDays(1) ? x.Span.Duration() : TimeSpan.Zero));
        AssertNative(x => x.T.Add(x.Span));
        AssertNative(x => x.T.AddHours(x.I % 30));
        AssertNative(x => x.T.AddMinutes(x.D));
        AssertNative(x => x.T.IsBetween(new TimeOnly(6, 0), new TimeOnly(13, 0)));
        AssertNative(x => x.T.IsBetween(new TimeOnly(13, 0), new TimeOnly(6, 0)));
        AssertNative(x => x.At.AddTicks(x.I % 1000 * 10));
        AssertNative(x => x.At.AddMicroseconds(x.Sh));
        AssertNative(x => DateTime.DaysInMonth(x.At.Year, x.At.Month));
        AssertNative(x => DateTime.IsLeapYear(x.At.Year));
        AssertNative(x => DateTime.DaysInMonth(2023, 1 + (x.By & 11)));
    }

    [Fact]
    public void Text_Searched_From_Its_End_And_Inserted_Into_Runs_Natively()
    {
        AssertNative(x => x.S.LastIndexOf('a'));
        AssertNative(x => x.S.LastIndexOf("b"));
        AssertNative(x => (x.S + x.S).LastIndexOf(x.S));
        AssertNative(x => x.S.LastIndexOf("A", StringComparison.OrdinalIgnoreCase));
        AssertNative(x => x.S.Insert(0, "<"));
        AssertNative(x => x.S.Insert(x.S.Length, x.NS ?? "-"));
    }

    private record GuidRow(int Id, Guid G);

    [Fact]
    public void Text_And_Order_Of_A_Guid_Run_Natively()
    {
        GuidRow[] rows =
        [
            new(0, Guid.Empty), new(1, new("00000000-0000-0000-0000-000000000001")), new(2, new("ffffffff-0000-0000-0000-000000000000")),
            new(3, new("12345678-9abc-def0-1234-56789abcdef0")), new(4, new("0000ff00-00ff-ff00-8000-000000000000")),
        ];
        using var frame = DataFrame.From(rows);
        void Same<T>(System.Linq.Expressions.Expression<Func<GuidRow, T>> selector)
        {
            var native = frame.AsQueryable<GuidRow>().Select(selector);
            var plan = ((IQueryExplainable)native).InspectPlan(true);
            Assert.False(plan.HasUdf || plan.HasClientProjection || plan.IsFullFallback, $"{selector} does not run in the engine");
            Assert.Equal(rows.AsQueryable().Select(selector).ToList(), native.ToList());
        }
        Same(x => x.G.ToString());
        Same(x => x.G.ToString("N"));
        Same(x => x.G.ToString("B").ToUpper());
        Same(x => x.G.ToString("p"));
        Same(x => x.G.CompareTo(rows[3].G));
        Same(x => x.G.CompareTo(new Guid("0000ff00-00ff-ff00-8000-000000000000")) < 0);
    }

    [Fact]
    public void Text_And_Totals_Of_A_TimeSpan_Are_Those_Of_DotNet()
    {
        AssertNative(x => x.Span.ToString());
        AssertNative(x => x.Span.ToString("c"));
        AssertNative(x => (x.Span * 3.7).ToString());
        AssertNative(x => (x.At - new DateTime(1900, 1, 1)).ToString());
        // A total is the ticks over the unit's, as a double: the engine's was a unit in the last place off.
        AssertNative(x => x.T.ToTimeSpan().TotalSeconds);
        AssertNative(x => TimeSpan.FromSeconds(x.T.ToTimeSpan().TotalSeconds));
        AssertNative(x => (x.At - new DateTime(1900, 1, 1)).TotalDays);
        AssertNative(x => x.Span.TotalMilliseconds + x.Span.TotalMicroseconds + x.Span.TotalNanoseconds);
        AssertNative(x => x.Span.Days * 1000 + x.Span.Hours * 100 + x.Span.Minutes + x.Span.Seconds + x.Span.Milliseconds + x.Span.Microseconds + x.Span.Nanoseconds);
    }

    [Fact]
    public void Codes_Of_Characters_Run_Natively()
    {
        AssertNative(x => (int)x.C);
        AssertNative(x => x.C - 'a');
        AssertNative(x => (char)(x.C + 1));
        AssertNative(x => (byte)x.C);
        AssertNative(x => (double)x.C / 2);
        AssertNative(x => (char)(97 + (x.I & 15)));
        AssertNative(x => (char)x.By);
        AssertNative(x => x.S.Length > 0 ? x.S[0] - '0' : -1);
        AssertNative(x => x.C.CompareTo('a'));
        AssertNative(x => char.IsBetween(x.C, 'a', 'z'));
        AssertNative(x => Convert.ToInt32(x.C));
        // OverflowException outside 0 to 65535 in .NET: null here.
        AssertNative(x => x.I >= 0 && x.I <= 65535 ? Convert.ToChar(x.I) : '-');
        AssertNative(x => new string(x.C, x.I & 7));
        AssertNative(x => new string('*', x.By & 3) + x.S);
        AssertNative(x => new string(x.S.Reverse().ToArray()));
        AssertNative(x => x.S.FirstOrDefault());
        AssertNative(x => x.S.LastOrDefault());
    }

    [Fact]
    public void A_Nul_Character_In_A_Literal_Is_Kept()
    {
        // A text literal went to the engine as a C string, which ends at the first NUL.
        AssertNative(x => (x.S + "\0b").Length);
        AssertNative(x => (char)(x.I & 0) == x.C);
        AssertNative(x => x.S.Replace("\0", "-") + "a\0b");
    }

    [Fact]
    public void Ordinal_Comparisons_Of_Text_Give_The_Values_Of_DotNet()
    {
        // The difference of the first UTF-16 units that differ (a text that ends reads as NUL where it has one unit), else
        // of the lengths; null before any text.
        AssertNative(x => string.CompareOrdinal(x.S, x.NS));
        AssertNative(x => string.CompareOrdinal(x.S, "abc"));
        AssertNative(x => string.CompareOrdinal("ab", x.S + "cd"));
        AssertNative(x => string.Compare(x.NS, x.S, StringComparison.Ordinal));
        AssertNative(x => string.CompareOrdinal(x.S, "\ud83d\ude00") < 0);
    }

    [Fact]
    public void Sign_Bits_And_Math_Of_The_C_Runtime_Run_Natively()
    {
        AssertNative(x => double.IsNegative(x.D));
        AssertNative(x => double.IsPositive(x.D));
        AssertNative(x => float.IsNegative((float)x.D));
        AssertNative(x => Math.CopySign(x.D + 1, x.D));
        AssertNative(x => Math.MaxMagnitude(x.D, -0.5));
        AssertNative(x => Math.MinMagnitude(x.D, 0.5));
        AssertNative(x => Math.MaxMagnitude(x.D, x.ND ?? double.NaN));
        // ln x / ln 10 was a unit in the last place off: 1000 gave 2.9999999999999996.
        AssertNative(x => Math.Log10(x.I * 10.0 + 1000));
        AssertNative(x => Math.Log2(x.D * x.D + 7));
        AssertNative(x => Math.Asinh(x.D));
        AssertNative(x => Math.Acosh(x.D + 3));
        AssertNative(x => Math.Atanh(x.D / 3));
    }

    [Fact]
    public void Decimal_Digits_Of_An_Integer_Run_Natively()
    {
        AssertNative(x => x.I.ToString("D"));
        AssertNative(x => x.I.ToString("D4"));
        AssertNative(x => x.L.ToString("d20"));
        AssertNative(x => x.Sh.ToString("D3") + x.By.ToString("D5"));
        AssertNative(x => ((uint)x.I).ToString("D12", System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public void Dates_Of_Parts_Of_Dates_Stay_Small()
    {
        // new DateOnly(y, m, d) wrote each part out a dozen times: two levels of dates of a date's parts took minutes.
        AssertNative(x => new DateOnly(new DateOnly(2024, 1 + (x.I & 7), 1 + (x.By & 15)).Year, new DateOnly(2024, 1 + (x.I & 7), 1 + (x.By & 15)).Month, 1).AddDays(1 - new DateOnly(new DateOnly(2024, 1 + (x.I & 7), 1 + (x.By & 15)).Year, new DateOnly(2024, 1 + (x.I & 7), 1 + (x.By & 15)).Month, 1).Day));
        // Null where .NET throws: February 30, month 13, year 0.
        AssertNative(x => x.I > 0 && x.I < 32 ? new DateOnly(2024, 2, x.I) : DateOnly.MinValue);
        AssertNative(x => new DateTime(2023 + (x.By & 1), 2, 28 + (x.By & 1)));
    }

    /// <summary>
    /// Over no rows, an operation of .NET the engine computes by a kernel of ours gives no rows, also when its first
    /// operand is a constant: the kernels took the longer operand's length, a constant's one, and `0.0 % x.D` after a
    /// Where that keeps nothing gave one null row (the fuzzer's case: "Double cannot hold the null").
    /// </summary>
    [Fact]
    public void A_constant_first_operand_over_no_rows_gives_no_rows()
    {
        using var frame = DataFrame.From(BclRows);
        var none = frame.AsQueryable<BclRow>().Where(x => false);
        Assert.Empty(none.Select(x => 0.0 % x.D).ToList());
        Assert.Empty(none.Select(x => 7 % x.I).ToList());
        Assert.Empty(none.Select(x => checked(7 / x.I)).ToList());
        Assert.Empty(none.Select(x => Math.Pow(2.0, x.D)).ToList());
        Assert.Empty(none.Select(x => string.CompareOrdinal("a", x.S)).ToList());
        Assert.Empty(none.Select(x => new DateOnly(2024, 1, 1 + (x.By & 15))).ToList());
        Assert.Empty(none.Select(x => 0.0 % x.D).Distinct().ToList());
        using var empty = DataFrame.From<BclRow>([]);
        Assert.Empty(empty.AsQueryable<BclRow>().Select(x => 0.0 % x.D).ToList());
        // With rows, the constant is repeated for each.
        Assert.Equal(BclRows.Select(x => 7 % (x.I | 1)).ToList(), frame.AsQueryable<BclRow>().Select(x => 7 % (x.I | 1)).ToList());
    }

    /// <summary>
    /// A constant fractional amount moves as .NET's AddUnits does: whole units, then the fraction's ticks cut toward zero
    /// (TimeSpan.FromDays rounds them: fuzz seed 33 case 824 was a microsecond late).
    /// </summary>
    [Fact]
    public void Constant_fractional_amounts_of_time()
    {
        // The engine keeps microseconds: compared there.
        AssertNative(x => x.At.AddDays(1439.9833333333333).Ticks / 10);
        AssertNative(x => x.At.AddDays(-0.3333333333333333).Ticks / 10);
        AssertNative(x => x.At.AddHours(0.12345678912345).Ticks / 10);
        AssertNative(x => x.At.AddHours(-7.777777777777777).Ticks / 10);
        AssertNative(x => x.At.AddMinutes(-1.0000000123).Ticks / 10);
        AssertNative(x => x.At.AddSeconds(0.00000123456).Ticks / 10);
        AssertNative(x => x.At.AddSeconds(-0.00000123456).Ticks / 10);
    }

    /// <summary>
    /// A lifted comparison whose operand folds to the null constant (a captured flag choosing the null branch) is false, as in
    /// C#; it was null, which a bool cannot hold (fuzz seed 35 case 1348).
    /// </summary>
    [Fact]
    public void A_comparison_with_a_folded_null_is_false()
    {
        var no = false;
        DateTime? none = null;
        int? noneI = null;
        AssertNative(x => (no ? x.At : (DateTime?)null) > none);
        AssertNative(x => (no ? x.NI : null) < noneI);
        AssertNative(x => (no ? x.NI : null) <= x.NI);
        AssertNative(x => (no ? x.NI : null) == noneI);
        AssertNative(x => new { x.Id, V = (no ? x.At : (DateTime?)null) >= none });
    }

    /// <summary>
    /// `&` and `|` of integers are bitwise, both sides computed: the guard of a checked node on the right took the left as a
    /// condition, as for `&&` (fuzz seed 36 case 1510: "expected Boolean, got i32").
    /// </summary>
    [Fact]
    public void Bitwise_operators_of_integers_are_no_conditions()
    {
        AssertNative(x => x.I & (x.I + 1));
        AssertNative(x => x.I | checked(x.Sh + 1));
        AssertNative(x => x.L & checked(x.I * 2L));
        AssertNative(x => (x.I ^ 3) + 1);
        AssertNative(x => (x.By | (x.I & 0xFF)) > 0 && x.I > 0);
        AssertNative(x => x.NI & 6);
        using var frame = DataFrame.From(BclRows);
        Assert.Equal(BclRows.Average(x => x.I & (x.I + 1)), frame.AsQueryable<BclRow>().Average(x => x.I & (x.I + 1)));
        Assert.Equal(BclRows.Where(x => (x.I & 1) == 1).Select(x => x.Id), frame.AsQueryable<BclRow>().Where(x => (x.I & 1) == 1).Select(x => x.Id).ToList());
    }

    public record TextOnly(string NS);

    /// <summary>A constant text with a replacement the row gives (fuzz seed 33 case 1626: the engine refused one text with a column of them).</summary>
    [Fact]
    public void A_constant_text_with_replacements_of_the_row()
    {
        AssertNative(x => "2.5".Replace("abc", x.NS));
        AssertNative(x => "a-b-a".Replace("a", x.S));
        AssertNative(x => "a-b-a".Replace("a", x.NS, StringComparison.Ordinal));
        AssertNative(x => "AbAb".Replace("a", x.S, StringComparison.OrdinalIgnoreCase));
        AssertNative(x => ("x" + "y").Replace("y", x.NS).Length);
        using var frame = DataFrame.From(BclRows);
        Assert.Equal(BclRows.Average(x => double.Parse("2.5".Replace("abc", x.NS), CultureInfo.InvariantCulture)),
            frame.AsQueryable<BclRow>().Average(x => double.Parse("2.5".Replace("abc", x.NS), CultureInfo.InvariantCulture)));
        // Through a callback (float.Parse), as the fuzzer found it.
        Assert.Equal(BclRows.Average(x => float.Parse("2.5".Replace("abc", x.NS))), frame.AsQueryable<BclRow>().Average(x => float.Parse("2.5".Replace("abc", x.NS))));
        TextOnly[] texts = [new(""), new("10"), new("ab"), new("ab")];
        using var textFrame = DataFrame.From(texts);
        Assert.Equal(texts.Average(x => float.Parse("2.5".Replace("abc", x.NS))), textFrame.AsQueryable<TextOnly>().Average(x => float.Parse("2.5".Replace("abc", x.NS))));
        Assert.Equal(BclRows.Max(x => "a-b".Replace("b", x.S)), frame.AsQueryable<BclRow>().Max(x => "a-b".Replace("b", x.S)));
    }

    [Fact]
    public void Hexadecimal_formats_of_integers_run_natively()
    {
        // A negative value is its two's complement in its type's width (-1 of an int is FFFFFFFF, of a short FFFF).
        AssertNative(x => x.I.ToString("X"));
        AssertNative(x => x.I.ToString("x8"));
        AssertNative(x => x.L.ToString("X"));
        AssertNative(x => x.L.ToString("x20"));
        AssertNative(x => x.Sh.ToString("X2"));
        AssertNative(x => x.By.ToString("x4"));
        AssertNative(x => ((uint)x.I).ToString("X"));
        AssertNative(x => ((sbyte)x.By).ToString("X"));
        AssertNative(x => x.NI.GetValueOrDefault().ToString("X3"));
    }

    /// <summary>
    /// "E", "G" and "R" of a double or float: the digits of the exact binary value, ties to even (0.125 is "1.2E-001" in
    /// E1), an exponent of three digits after E and of two after G, scientific in G where the exponent is below -4 or not
    /// below the precision.
    /// </summary>
    [Fact]
    public void Scientific_and_general_formats_of_floats_run_natively()
    {
        var invariant = CultureInfo.InvariantCulture;
        AssertNative(x => x.D.ToString("E2", invariant));
        AssertNative(x => (x.D / 4).ToString("E1", invariant));
        AssertNative(x => x.D.ToString("e", invariant));
        AssertNative(x => (x.D * 12345.678).ToString("G3", invariant));
        AssertNative(x => (x.D / 3).ToString("G17", invariant));
        AssertNative(x => (x.D * 1e17).ToString("R", invariant));
        AssertNative(x => (x.D * 1e-5).ToString("g", invariant));
        AssertNative(x => (x.D * 99.9).ToString("G2", invariant));
        AssertNative(x => ((float)x.D / 3).ToString("G9", invariant));
        AssertNative(x => ((float)x.D * 3e38f).ToString("E2", invariant));
        // The culture's separator and signs, in the exponent too.
        AssertNative(x => (x.D / 1000).ToString("E3", CultureInfo.GetCultureInfo("fa-IR")));
        AssertNative(x => (x.D * 1e20).ToString("G4", CultureInfo.GetCultureInfo("de-DE")));
        AssertNative(x => string.Format(invariant, "{0:E1}|{1:G2}", x.D, x.D * 7));
    }

    /// <summary>
    /// "P" of a number: a double or float is its exact value times 100, ties to even (0.125 is "12 %" in P0), a decimal
    /// rounds halves away from zero, an integer is exact; laid out by the culture's percent patterns and separators.
    /// </summary>
    [Fact]
    public void Percent_formats_run_natively()
    {
        var invariant = CultureInfo.InvariantCulture;
        AssertNative(x => x.D.ToString("P", invariant));
        AssertNative(x => (x.D / 4).ToString("P0", invariant));
        AssertNative(x => (x.D * 2469.1356).ToString("P1", invariant));
        AssertNative(x => ((float)x.D / 3).ToString("P3", invariant));
        AssertNative(x => x.M.ToString("P0", invariant));
        AssertNative(x => (x.M / 1000).ToString("P2", invariant));
        AssertNative(x => x.I.ToString("P1", invariant));
        AssertNative(x => x.L.ToString("P0", invariant));
        AssertNative(x => x.Sh.ToString("P", invariant));
        foreach (var name in new[] { "en-US", "tr-TR", "de-DE", "fr-FR", "fa-IR" })
        {
            var culture = CultureInfo.GetCultureInfo(name);
            AssertNative(x => (x.D * -1234.5).ToString("P1", culture));
            AssertNative(x => x.M.ToString("P", culture));
        }
        AssertNative(x => $"{x.D:P0} of {x.I}");
    }

    /// <summary>
    /// Custom numeric formats: a double rounds to 15 significant digits first and a float to 7, then halves away from
    /// zero; a decimal and an integer are exact. Sections, grouping, scaling commas, percent and per mille, text before
    /// and after the digits; a double keeps the sign of -0.0 with one section.
    /// </summary>
    [Fact]
    public void Custom_numeric_formats_run_natively()
    {
        var invariant = CultureInfo.InvariantCulture;
        string[] formats =
        [
            "0.00", "0", "#,##0.00", "0.##", "#.##", "#", "00.0#", "0000", "#,#", "0,0", "0,,", "#,##0,", "0,.00", "0%", "0.0%", "0‰",
            "0.00;(0.00)", "0;-0;'zero'", "0;;z", "+0;-0", @"\#0", "'abc'0.0", "#,##0.00 USD", "(0)", ".00", "0.##############",
            // A point alone writes digits as '#'; an empty section; a zero the negative section rounds to, in the first.
            ".", "x.", ";", ";;0", "x;;z", "00.00;-#,##0", "0.00‰;#",
        ];
        foreach (var format in formats)
        {
            AssertNative(x => x.D.ToString(format, invariant));
            AssertNative(x => (x.D * 2.675).ToString(format, invariant));
            AssertNative(x => ((float)x.D * 1.15f).ToString(format, invariant));
            AssertNative(x => x.M.ToString(format, invariant));
            AssertNative(x => x.I.ToString(format, invariant));
            AssertNative(x => x.L.ToString(format, invariant));
            AssertNative(x => x.By.ToString(format, invariant));
        }
        foreach (var name in new[] { "de-DE", "fr-FR", "en-IN", "fa-IR" })
        {
            var culture = CultureInfo.GetCultureInfo(name);
            AssertNative(x => (x.D * -1234567.891).ToString("#,##0.00", culture));
            AssertNative(x => x.M.ToString("0.0%;(0.0%)", culture));
        }
        AssertNative(x => $"{x.M:#,##0.00} / {x.I:0000}");
    }

    /// <summary>
    /// Fractions of a second of any length in a date's format: "f" cut, "F" without its trailing zeros and, when they all
    /// are, without the point before it; "O" of a DateTime and a TimeOnly.
    /// </summary>
    [Fact]
    public void Fractions_of_a_second_and_round_trip_formats_run_natively()
    {
        var invariant = CultureInfo.InvariantCulture;
        foreach (var format in new[] { "HH:mm:ss.f", "HH:mm:ss.ff", "ss.ffff", "ss.fffff", "ss.fffffff", "ss.F", "ss.FF", "ss.FFFF", "ss.FFFFFFF", "ss FFF", "fffffff", "'t'FF" })
        {
            AssertNative(x => x.At.ToString(format, invariant));
            AssertNative(x => x.At.AddTicks(1234560).ToString(format, invariant));
            AssertNative(x => x.T.ToString(format, invariant));
        }
        AssertNative(x => x.At.ToString("O"));
        AssertNative(x => x.At.AddTicks(9_876_540).ToString("o"));
        AssertNative(x => x.T.ToString("O"));
        AssertNative(x => $"{x.At:yyyy-MM-dd HH:mm:ss.FFF}");
    }

    /// <summary>
    /// TimeSpan's "g" and "G" with the culture's separator, and custom formats: the parts of its size (no sign), the
    /// fraction cut ("f") or without trailing zeros ("F", the point kept), text quoted or escaped.
    /// </summary>
    [Fact]
    public void Formats_of_a_TimeSpan_run_natively()
    {
        var invariant = CultureInfo.InvariantCulture;
        foreach (var format in new[] { "g", "G", @"hh\:mm", @"h\:m", @"hh\:mm\:ss", @"d\.hh\:mm\:ss", @"dd\.hh", "%d", "%h", "ddddd", @"mm\:ss\.fff", @"ss\.FFF", @"ss\.f", @"ss\.fffffff", @"ss\.FFFFFFF", "hh'h'mm", @"\-hh\:mm", "hhmm" })
        {
            AssertNative(x => x.Span.ToString(format, invariant));
            AssertNative(x => (x.Span + TimeSpan.FromTicks(1234560)).ToString(format, invariant));
        }
        AssertNative(x => x.Span.ToString("g", CultureInfo.GetCultureInfo("de-DE")));
        AssertNative(x => x.Span.ToString("G", CultureInfo.GetCultureInfo("fa-IR")));
        AssertNative(x => $@"{x.Span:hh\:mm} / {x.Span:g}");
    }

    /// <summary>
    /// Math.IEEERemainder, ScaleB, FusedMultiplyAdd and ILogB as .NET computes them, and the bits of integers: Log2,
    /// RotateLeft / RotateRight, int.CopySign; a constant shift count is taken modulo the width, as C# takes it.
    /// </summary>
    [Fact]
    public void Rare_math_and_bits_of_integers_run_natively()
    {
        AssertNative(x => Math.IEEERemainder(x.D * 7, 2.0));
        AssertNative(x => Math.IEEERemainder(x.I, x.D));
        AssertNative(x => Math.ScaleB(x.D, x.I & 2047));
        AssertNative(x => Math.ScaleB(x.D + 1, -1074));
        AssertNative(x => Math.FusedMultiplyAdd(x.D, 0.1, x.I));
        AssertNative(x => Math.ILogB(x.D * x.I));
        AssertNative(x => double.ILogB(x.D));
        AssertNative(x => int.Log2(x.I & int.MaxValue));
        AssertNative(x => long.Log2(x.L & long.MaxValue));
        AssertNative(x => uint.Log2((uint)x.I));
        AssertNative(x => int.RotateLeft(x.I, 3));
        AssertNative(x => int.RotateRight(x.I, 33));
        AssertNative(x => long.RotateLeft(x.L, 63));
        AssertNative(x => System.Numerics.BitOperations.RotateLeft((uint)x.I, 31));
        AssertNative(x => int.CopySign(x.I == int.MinValue ? 5 : x.I, -x.Id));
        AssertNative(x => int.CopySign(x.I, -1));
        AssertNative(x => x.I << 33);
        AssertNative(x => x.L >> 65);
        // .NET's own method on the rows: these have no twin in Math.
        using var frame = DataFrame.From(BclRows);
        Assert.Equal(BclRows.Select(x => (float.ILogB((float)x.D), ulong.Sign((ulong)(x.I & 1)))), frame.AsQueryable<BclRow>().Select(x => new { E = float.ILogB((float)x.D), S = ulong.Sign((ulong)(x.I & 1)) }).ToArray().Select(x => (x.E, x.S)));
        // Of two equal zeros Max is the positive one and Min the negative one (1 / -0.0 is -Infinity).
        AssertNative(x => 1 / Math.Max(x.D * 0, -0.0));
        AssertNative(x => 1 / Math.Max(-0.0, x.D * 0));
        AssertNative(x => 1 / Math.Min(x.D * 0, 0.0));
        AssertNative(x => 1 / Math.Min(0.0, x.D * 0));
        AssertNative(x => Math.Atan2(x.D * 0, Math.Max(-0.0, x.D * 0)));
    }

    /// <summary>int.Log2 of a negative value and int.CopySign of int.MinValue with a sign not negative throw as .NET does, only on
    /// the rows where .NET computes them.</summary>
    [Fact]
    public void Log2_of_a_negative_and_CopySign_beyond_the_range_throw()
    {
        using var frame = DataFrame.From(BclRows);
        var rows = frame.AsQueryable<BclRow>();
        var refused = Assert.Throws<ArgumentOutOfRangeException>(() => rows.Select(x => int.Log2(x.I)).ToList());
        Assert.Equal("value", refused.ParamName);
        Assert.Throws<ArgumentOutOfRangeException>(() => rows.Select(x => long.Log2(x.L - 4)).ToList());
        Assert.Throws<OverflowException>(() => rows.Select(x => int.CopySign(x.I, 1)).ToList());
        AssertNative(x => x.I >= 0 ? int.Log2(x.I) : -1);
        AssertNative(x => x.I != int.MinValue ? int.CopySign(x.I, x.Id - 2) : 0);
    }

    public record EarlyRow(int Id, DateTime At, DateTimeOffset Off);

    /// <summary>
    /// A column and a literal hold microseconds: the ticks below them are dropped to the floor, as .NET's Microsecond and
    /// its text read an instant before 1970 too (they were cut toward zero, to the next microsecond, before 2026-12-16).
    /// </summary>
    [Fact]
    public void An_Instant_Before_1970_Keeps_Its_Microsecond_Floored()
    {
        DateTime early = new DateTime(1969, 12, 31, 23, 59, 59).AddTicks(9_999_999);
        DateTime floored = new(1969, 12, 31, 23, 59, 59, 999, 999);
        DateTimeOffset earlyOffset = new(early, TimeSpan.Zero);
        using var frame = DataFrame.From<EarlyRow>([new(0, early, earlyOffset)]);
        var rows = frame.AsQueryable<EarlyRow>();

        Assert.Equal([(floored, 999, new DateTimeOffset(floored, TimeSpan.Zero))], rows.Select(r => ValueTuple.Create(r.At, r.At.Microsecond, r.Off)).ToList());
        Assert.Equal([0], rows.Where(r => r.At.Second == 59).Select(r => r.Id).ToList());
        // A literal is stored as a column is: the same microsecond.
        Assert.Equal([0], rows.Where(r => r.At == floored).Select(r => r.Id).ToList());
        Assert.Equal([floored], rows.Select(r => early).ToList());
        Assert.Equal([new DateTimeOffset(floored, TimeSpan.Zero)], rows.Select(r => earlyOffset).ToList());
    }
}
