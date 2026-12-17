#nullable enable annotations
using System.Linq.Expressions;
using Polars.CSharp.Linq;
using Kaminari.Samidare;

namespace Polars.CSharp.Tests.Linq;

/// <summary>Scalar expressions the fuzzer of .NET methods over values of every kind found wrong (2026-12-15).</summary>
public partial class LinqSemanticsRegressionTests
{
    public enum ScLevel { Low = 0, High = 5 }

    public record ScRow(int Id, int I, int? NI, double D, decimal M, float F, string S, string? NS, DateOnly Day, DateTime At);

    private static readonly ScRow[] ScRows =
    [
        new(0, 7, null, 0.5, 100m, 0.1f, "", null, new(2024, 2, 29), new(2024, 2, 29, 13, 45, 30)),
        new(1, -1, 2, -2.5, 0.125m, 0.1f, "ab", "a", new(1999, 12, 31), new(1999, 12, 31, 23, 59, 59)),
        new(2, 100, -3, 0, -0.5m, 0.1f, "b", "", new(2024, 1, 1), new(2024, 1, 1)),
        new(3, 2, 0, 1.5, 12345.6789m, 0.1f, "Ab", "zz", new(2000, 3, 1), new(2000, 3, 1, 12, 0, 0, 500)),
        new(4, 0, 7, -0.5, 2.25m, 0.1f, "a", "a", new(1970, 1, 1), new(1970, 1, 1)),
    ];

    /// <summary>The query over the frame, native, and over the records in memory, with the same result.</summary>
    private static void AssertScalars<T>(Func<IQueryable<ScRow>, IQueryable<T>> query, ScRow[]? rows = null)
    {
        rows ??= ScRows;
        using var frame = DataFrame.From(rows);
        var native = query(frame.AsQueryable<ScRow>());
        Assert.False(((IQueryExplainable)native).InspectPlan(true).IsFullFallback);
        Assert.Equal(query(rows.AsQueryable()).ToList(), native.ToList());
    }

    [Fact]
    public void AddMonths_Of_A_Column_Nested_Stays_Small()
    {
        // Each call read its date some forty times: two levels already took minutes in the engine's planner.
        AssertScalars(q => q.Select(x => x.Day.AddMonths(x.I % 24).AddMonths(x.I % 24).AddMonths(x.I % 24).AddMonths(x.I % 24)));
        AssertScalars(q => q.Select(x => x.Day.AddMonths(x.I % 24).AddDays(1 - x.Day.AddMonths(x.I % 24).Day)));
        AssertScalars(q => q.Select(x => x.At.AddYears(x.I % 5).AddMonths(-x.I % 13)));
        // A null count of months is a null offset, not an offset of no number.
        AssertScalars(q => q.Select(x => x.NI == null ? x.Day : x.Day.AddMonths(x.NI.Value % 24)));
        AssertScalars(q => q.Select(x => x.I > 5 ? x.Day : x.Day.AddMonths(x.NI.GetValueOrDefault(-1) % 24)));
    }

    private static int Zero = 0;

    [Fact]
    public void A_Key_Computed_Of_No_Column_Groups_No_Rows_Into_No_Group()
    {
        // A list operation over constants .NET does not evaluate first (it throws) is one value in the engine, which took
        // the rows of none for one group.
        ScRow[] none = [];
        AssertScalars(q => q.GroupBy(x => "abca".Count(c => c == (char)(97 + 1 / Zero))).Select(g => g.Count()), none);
        AssertScalars(q => q.GroupBy(x => new { x.S, K = "ab".Count(c => c > (char)(97 + 1 / Zero)) }).Select(g => g.Key.S), none);
        // A key of a column, or a constant one, as before.
        AssertScalars(q => q.GroupBy(x => 1).Select(g => g.Count()), none);
        AssertScalars(q => q.GroupBy(x => x.S.Length + "abca".Count(c => c == 'a')).Select(g => new { g.Key, N = g.Count() }));
    }

    [Fact]
    public void A_Shift_Or_An_Enum_Of_A_Comparison_Has_A_Type()
    {
        // A comparison is 1, -1 or 0 of literals, whose type the engine leaves open until a column meets them; the shift
        // and the check of an enum's values run as functions that must know their input's type.
        ScRow[][] frames = [ScRows, []];
        foreach (var rows in frames)
        {
            AssertScalars(q => q.Select(x => x.Day.CompareTo(x.Day) << 3), rows);
            AssertScalars(q => q.Select(x => x.Day.CompareTo(new DateOnly(2000, 1, 1)) >> 1), rows);
            AssertScalars(q => q.Select(x => (ScLevel)((Math.Sign(x.S.CompareTo("b")) & 1) * 5)), rows);
        }
    }

    [Fact]
    public void Sign_Of_A_Double_Is_An_Int()
    {
        AssertScalars(q => q.Select(x => Math.Sign(x.D) & 1));
        AssertScalars(q => q.Select(x => Math.Sign(x.D) | x.I));
        AssertScalars(q => q.Select(x => Math.Sign(x.D) >> 2));
    }

    [Fact]
    public void Average_Of_Rounded_Decimals_Is_A_Decimal()
    {
        // The engine's mean of decimals is a float (50.064999999999998); a rounded decimal is still a decimal.
        ScRow[] two = [ScRows[0], ScRows[1]];
        AssertScalars(q => q.GroupBy(x => 1).Select(g => g.Average(x => Math.Round(x.M, 2, MidpointRounding.AwayFromZero))), two);
        AssertScalars(q => q.GroupBy(x => 1).Select(g => g.Average(x => Math.Round(x.M, 2))), two);
        using var frame = DataFrame.From(two);
        Assert.Equal(50.065m, frame.AsQueryable<ScRow>().Average(x => Math.Round(x.M, 2, MidpointRounding.AwayFromZero)));
        Assert.Equal(two.Average(x => Math.Floor(x.M)), frame.AsQueryable<ScRow>().Average(x => Math.Floor(x.M)));
    }

    [Fact]
    public void A_Decimal_Beyond_96_Bits_Keeps_The_Digits_That_Fit()
    {
        // 1099511627775.958333333333333333 at the column's 18 places is more than a .NET decimal holds: its last places
        // are rounded off, as .NET rounds a result, instead of failing the read.
        using var frame = DataFrame.From(ScRows);
        var got = frame.AsQueryable<ScRow>().Select(x => 1099511627776m - x.M / 3).ToList();
        var want = ScRows.Select(x => 1099511627776m - x.M / 3).ToList();
        Assert.Equal(want.Select(v => Math.Round(v, 12)), got.Select(v => Math.Round(v, 12)));
        Assert.Equal(1099511627775.958333333333333m, Math.Round(got[1], 15));
    }

    [Fact]
    public void Checked_Arithmetic_Under_A_Repeated_Value_Stays_Small()
    {
        // The conditions above a checked operation are its guard; copied with their own guards, they doubled the
        // plan for each condition over a repeated value, past what the planner hashes in minutes.
        AssertScalars(q => q.Select(x => x.At.AddSeconds(checked(x.I + 1) % 1000).AddDays(1 - x.At.AddSeconds(checked(x.I + 1) % 1000).Day)));
        AssertScalars(q => q.Select(x => x.At.AddHours(x.I % 50).AddSeconds(checked(x.I + 1) % 1000)
            .AddDays(1 - x.At.AddHours(x.I % 50).AddSeconds(checked(x.I + 1) % 1000).Day)));
        AssertScalars(q => q.Select(x => checked(checked(checked(x.I * 2) + 1) - x.I)));
    }

    [Fact]
    public void Constant_Conversions_Follow_CSharp()
    {
        // The compiler folds such casts of literals itself; an expression built at run time (or by a library) holds them.
        var x = Expression.Parameter(typeof(ScRow), "x");
        Expression Number(Expression e) => Expression.Add(Expression.Convert(e, typeof(double)), Expression.Convert(Expression.Property(x, nameof(ScRow.I)), typeof(double)));
        var truncated = Expression.Lambda<Func<ScRow, double>>(Number(Expression.Convert(Expression.Constant(1.5), typeof(long))), x);
        var wrapped = Expression.Lambda<Func<ScRow, double>>(Number(Expression.Convert(Expression.Constant(300), typeof(byte))), x);
        var negative = Expression.Lambda<Func<ScRow, double>>(Number(Expression.Convert(Expression.Constant(-2.7), typeof(int))), x);
        AssertScalars(q => q.Select(truncated));
        AssertScalars(q => q.Select(wrapped));
        AssertScalars(q => q.Select(negative));
    }

    [Fact]
    public void Sum_Of_The_Smallest_Long_Constant()
    {
        using var empty = DataFrame.From<ScRow>([]);
        Assert.Equal(0L, empty.AsQueryable<ScRow>().Sum(x => long.MinValue));
        using var one = DataFrame.From<ScRow>([ScRows[0]]);
        Assert.Equal(long.MinValue, one.AsQueryable<ScRow>().Sum(x => long.MinValue));
    }

    [Fact]
    public void Floats_Are_Summed_In_A_Double()
    {
        // Added as floats, the small values next to 1e8 are lost; .NET adds them in a double and makes the sum a float: 1.3.
        float[] values = [0.1f, 0.2f, 0.3f, 1e8f, -1e8f, 0.7f, 0.1f, 1e8f, -1e8f, 0.3f];
        ScRow[] ten = [.. values.Select((f, i) => ScRows[0] with { Id = i, F = f })];
        using var frame = DataFrame.From(ten);
        Assert.Equal(ten.Sum(x => x.F), frame.AsQueryable<ScRow>().Sum(x => x.F));
        Assert.Equal(ten.Average(x => x.F), frame.AsQueryable<ScRow>().Average(x => x.F));
        AssertScalars(q => q.GroupBy(x => x.Id % 2).Select(g => new { g.Key, Sum = g.Sum(x => x.F), Mean = g.Average(x => x.F) }), ten);
    }

    [Fact]
    public void A_String_Compares_After_Null()
    {
        AssertScalars(q => q.Select(x => Math.Sign(x.S.CompareTo(x.NS))));
        AssertScalars(q => q.Where(x => x.S.CompareTo(x.NS) > 0).Select(x => x.Id));
    }
}
