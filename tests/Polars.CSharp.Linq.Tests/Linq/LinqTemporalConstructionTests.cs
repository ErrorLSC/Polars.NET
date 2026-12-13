using System.Linq.Expressions;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

/// <summary>Dates, times and durations built from numbers (or of a date and a time) in the engine, against .NET's.</summary>
public class LinqTemporalConstructionTests
{
    private record Parts(int Id, int A, int B, int C, int D, int E, int F);
    private record Moment(int Id, DateTime Stamp, DateOnly Date, TimeOnly Time, int Days, long Ticks, DateOnly? Maybe);

    private static readonly int[] Edges = [int.MinValue, -100, -1, 0, 1, 2, 12, 13, 23, 24, 28, 29, 31, 59, 60, 999, 1000, 2024, 9999, int.MaxValue];

    /// <summary>Plausible and impossible parts, the same on every run.</summary>
    private static Parts[] Samples()
    {
        var random = new Random(20250718);
        return [.. Enumerable.Range(0, 20_000).Select(i =>
        {
            int Part(int least, int greatest) => random.Next(12) == 0 ? Edges[random.Next(Edges.Length)] : random.Next(least, greatest + 1);
            return new Parts(i, Part(1, 9999), Part(1, 12), Part(1, 28), Part(0, 23), Part(0, 59), Part(0, 59));
        })];
    }

    private static readonly Moment[] Moments =
    [
        new(1, new(2024, 2, 29, 13, 5, 7, 123, 456), new(2024, 2, 29), new(13, 5, 7, 123, 456), 1, 0, null),
        new(2, new(1969, 12, 31, 23, 59, 59, 999, 999), new(1969, 12, 31), new(23, 59, 59, 999, 999), -719_000, 638_000_000_000_000_010, new(2025, 1, 1)),
        new(3, DateTime.MinValue, DateOnly.MinValue, TimeOnly.MinValue, 3_652_058, 10, DateOnly.MinValue),
        new(4, new(9999, 12, 31, 23, 59, 59, 999, 999), DateOnly.MaxValue, new(0, 0, 0, 0, 1), 1, -10, DateOnly.MaxValue),
        new(5, new(1970, 1, 1), new(1970, 1, 1), new(12, 0), -1, 863_999_999_990, null),
        new(6, new(2025, 7, 18), new(2025, 7, 18), new(0, 0), int.MaxValue, long.MaxValue / 10 * 10, null),
        new(7, new(2025, 7, 18), new(2025, 7, 18), new(0, 0), int.MinValue, 3_155_378_975_999_999_990, null),
    ];

    /// <summary>The engine gives what .NET does, and null where it throws, in the plan's middle as at its end.</summary>
    private static void Same<TRow, T>(TRow[] rows, Expression<Func<TRow, T>> value) where T : struct
    {
        using var df = DataFrame.From<TRow>(rows);
        Func<TRow, T> compiled = value.Compile();
        T?[] expected = [.. rows.Select(Expected)];

        ParameterExpression row = value.Parameters[0];
        var nullable = Expression.Lambda<Func<TRow, T?>>(Expression.Convert(value.Body, typeof(T?)), row);
        var query = df.AsQueryable<TRow>().Select(nullable);
        Assert.Contains("100% Native Pushdown]", query.Explain());
        T?[] actual = [.. query];
        Assert.Equal(expected.Length, actual.Length);
        for (int i = 0; i < expected.Length; i++)
            if (!Nullable.Equals(expected[i], actual[i])) Assert.Fail($"{value.Body} of {rows[i]}: {Show(expected[i])}, not {Show(actual[i])}");

        var distinct = df.AsQueryable<TRow>().Select(nullable).Distinct();
        Assert.Contains("100% Native Pushdown]", distinct.Explain());
        Assert.Equal(expected.Distinct().Count(), distinct.ToArray().Length);

        T? Expected(TRow r)
        {
            try { return compiled(r); }
            catch (Exception e) when (e is ArgumentException or OverflowException) { return null; }
        }

        static string Show(T? v) => v is IFormattable f ? f.ToString(v switch { TimeSpan => "c", int => "D", _ => "O" }, null) : "null";
    }

    private static void SameParts<T>(Expression<Func<Parts, T>> value) where T : struct => Same(Samples(), value);
    private static void SameMoments<T>(Expression<Func<Moment, T>> value) where T : struct => Same(Moments, value);

    [Fact]
    public void Date_times_of_parts()
    {
        SameParts(p => new DateTime(p.A, p.B, p.C));
        SameParts(p => new DateTime(p.A, p.B, p.C, p.D, p.E, p.F));
        SameParts(p => new DateTime(p.A, p.B, p.C, p.D, 0, 0));
        SameParts(p => new DateTime(2024, 2, 29, p.D, p.E, p.F, p.A));
        SameParts(p => new DateTime(p.A, 1, 1, p.D, p.E, p.F, p.E, p.A));
    }

    [Fact]
    public void Times_of_parts()
    {
        SameParts(p => new TimeOnly(p.D, p.E));
        SameParts(p => new TimeOnly(p.D, 30));
        SameParts(p => new TimeOnly(p.D, p.E, p.F));
        SameParts(p => new TimeOnly(p.D, p.E, p.F, p.A));
        SameParts(p => new TimeOnly(p.D, p.E, p.F, p.E, p.A));
    }

    [Fact]
    public void Durations_of_parts()
    {
        SameParts(p => new TimeSpan(p.A, p.B, p.C));
        SameParts(p => new TimeSpan(p.D, 0, 0));
        SameParts(p => new TimeSpan(p.A, p.B, p.C, p.D));
        SameParts(p => new TimeSpan(p.D, p.A, p.E, p.F, p.A));
        SameParts(p => new TimeSpan(p.D, p.A, p.E, p.F, p.A, p.A));
    }

    [Fact]
    public void Instants_of_parts()
    {
        var offset = TimeSpan.FromHours(8);
        SameParts(p => new DateTimeOffset(p.A == 1 ? 2 : p.A, p.B, p.C, p.D, p.E, p.F, offset));
    }

    [Fact]
    public void A_date_and_a_time()
    {
        SameMoments(m => new DateTime(m.Date, m.Time));
        SameMoments(m => m.Date.ToDateTime(m.Time));
        SameMoments(m => DateOnly.FromDateTime(m.Stamp));
        SameMoments(m => TimeOnly.FromDateTime(m.Stamp));
    }

    [Fact]
    public void Ticks()
    {
        SameMoments(m => new DateTime(m.Ticks));
        SameMoments(m => new TimeOnly(m.Ticks));
        SameMoments(m => new TimeSpan(m.Ticks));
    }

    private record Step(int Id, DateTime From, double Amount, int Whole, long Long, DateTimeOffset Instant);

    private static Step[] Steps()
    {
        var random = new Random(20250718);
        double[] edges =
        [
            double.NaN, double.PositiveInfinity, double.NegativeInfinity, double.MaxValue, 0, -0.0, 0.1, -0.1, 1e-9, -1e-9, 0.5, 1.5,
            3_652_058, 3_652_058.5, 3_652_059, -3_652_058.5, 87_649_415, 5_258_964_959, 315_537_897_599, 315_537_897_599_999,
        ];
        DateTime[] froms = [DateTime.MinValue, new(9999, 12, 31, 23, 59, 59, 999, 999), new(1969, 12, 31, 23, 59, 59, 999, 999), new(2024, 2, 29, 13, 5, 7, 123, 456)];
        return
        [
            .. from f in froms from a in edges select Of(f, a, int.MaxValue, long.MaxValue),
            .. froms.Select(f => Of(f, 1, int.MinValue, long.MinValue)),
            .. Enumerable.Range(0, 20_000).Select(i => Of(
                DateTime.MinValue.AddTicks(random.NextInt64(DateTime.MaxValue.Ticks) / 10 * 10),
                (random.NextDouble() - 0.5) * Math.Pow(10, random.Next(16)),
                random.Next(-4_000_000, 4_000_000),
                (long)((random.NextDouble() - 0.5) * Math.Pow(10, random.Next(16))))),
        ];

        static Step Of(DateTime from, double amount, int whole, long large) => new(0, from, amount, whole, large, new(from, TimeSpan.Zero));
    }

    /// <summary>The engine keeps microseconds: .NET's result, floored to them.</summary>
    private static DateTime Micros(DateTime t) => new(t.Ticks / 10 * 10);

    [Fact]
    public void Amounts_of_a_column_are_added_as_DotNet_adds_them()
    {
        SameSteps(s => s.From.AddDays(s.Amount));
        SameSteps(s => s.From.AddHours(s.Amount));
        SameSteps(s => s.From.AddMinutes(s.Amount));
        SameSteps(s => s.From.AddSeconds(s.Amount));
        SameSteps(s => s.From.AddMilliseconds(s.Amount));
        SameSteps(s => s.From.AddDays(s.Whole));
        SameSteps(s => s.From.AddHours(s.Whole));
        SameSteps(s => s.From.AddSeconds(s.Whole));
        SameSteps(s => s.From.AddDays(s.Long));
        SameSteps(s => s.From.AddMilliseconds(s.Long));
        SameSteps(s => s.From.AddMilliseconds(1.5));
        SameSteps(s => s.From.AddDays(-s.Whole / 2.0).AddHours(s.Whole % 24));

        static void SameSteps(Expression<Func<Step, DateTime>> value) => SameMoved(value, Micros);
    }

    [Fact]
    public void Amounts_of_a_column_are_added_to_instants()
    {
        SameSteps(s => s.Instant.AddDays(s.Amount));
        SameSteps(s => s.Instant.AddMinutes(s.Whole));
        SameSteps(s => s.Instant.AddMilliseconds(s.Amount));

        static void SameSteps(Expression<Func<Step, DateTimeOffset>> value) => SameMoved(value, t => new(Micros(t.DateTime), TimeSpan.Zero));
    }

    private static void SameMoved<T>(Expression<Func<Step, T>> value, Func<T, T> stored) where T : struct
    {
        Step[] steps = Steps();
        using var df = DataFrame.From<Step>(steps);
        Func<Step, T> compiled = value.Compile();
        var query = df.AsQueryable<Step>().Select(Expression.Lambda<Func<Step, T?>>(Expression.Convert(value.Body, typeof(T?)), value.Parameters[0]));
        Assert.Contains("100% Native Pushdown]", query.Explain());

        T?[] actual = [.. query];
        for (int i = 0; i < steps.Length; i++)
        {
            T? expected;
            try { expected = stored(compiled(steps[i])); }
            catch (ArgumentException) { expected = null; }
            if (!Nullable.Equals(expected, actual[i])) Assert.Fail($"{value.Body} of {steps[i]}: {expected:O}, not {actual[i]:O}");
        }
    }

    private record Due(int Id, DateTime From, DateOnly Day, DateTimeOffset Instant, int Months);

    /// <summary>Every day of years around the leap rules, moved by few months and by many, and the ends of the calendar.</summary>
    private static Due[] Dues()
    {
        var random = new Random(20250718);
        int[] edges = [0, 1, -1, 12, -12, 120_000, -120_000, 120_001, int.MaxValue, int.MinValue];
        DateTime[] ends = [DateTime.MinValue, new(1, 1, 31), new(1, 2, 28), new(9999, 12, 31, 23, 59, 59, 999, 999), new(9999, 11, 30), new(2024, 2, 29, 1, 2, 3), new(1969, 12, 31, 23, 59, 59, 999, 999)];
        return
        [
            .. from e in ends from n in edges select Of(e, n),
            .. from year in (int[])[1600, 1899, 1900, 1969, 2000, 2023, 2024, 2100]
               from d in Enumerable.Range(0, DateTime.IsLeapYear(year) ? 366 : 365)
               from n in (int[])[random.Next(-30, 31), random.Next(-30, 31), random.Next(-130_000, 130_000)]
               select Of(new DateTime(year, 1, 1).AddDays(d).AddTicks(random.NextInt64(TimeSpan.TicksPerDay) / 10 * 10), n),
        ];

        static Due Of(DateTime from, int months) => new(0, from, DateOnly.FromDateTime(from), new(from, TimeSpan.Zero), months);
    }

    [Fact]
    public void Months_and_years_of_a_column()
    {
        Due[] dues = Dues();
        Same(dues, d => d.From.AddMonths(d.Months));
        Same(dues, d => d.Day.AddMonths(d.Months));
        Same(dues, d => d.Instant.AddMonths(d.Months));
        Same(dues, d => d.From.AddYears(d.Months / 12));
        Same(dues, d => d.Day.AddYears(d.Months));
        Same(dues, d => d.From.AddMonths(d.Months % 12).AddDays(d.Months % 3));
    }

    [Fact]
    public void Constant_months_and_years()
    {
        Due[] dues = Dues();
        foreach (int n in (int[])[0, 1, -1, 11, 13, -25, 1200, 120_000, -120_001, int.MaxValue])
        {
            Same(dues, d => d.From.AddMonths(n));
            Same(dues, d => d.Day.AddMonths(n));
            Same(dues, d => d.Instant.AddMonths(n));
            Same(dues, d => d.From.AddYears(n));
            Same(dues, d => d.Day.AddYears(n));
        }
        Same(dues, d => new DateOnly(d.Day.Year, d.Day.Month, 1).AddMonths(1).AddDays(-1));
    }

    [Fact]
    public void Day_numbers()
    {
        SameMoments(m => m.Date.DayNumber);
        SameMoments(m => DateOnly.FromDayNumber(m.Days));
        SameMoments(m => DateOnly.FromDayNumber(m.Date.DayNumber - m.Date.DayNumber % 7));
        SameMoments(m => m.Date.AddDays(m.Days));
        SameMoments(m => m.Date.AddDays(-(((int)m.Date.DayOfWeek + 6) % 7)));
        SameParts(p => DateOnly.FromDayNumber(p.A));

        using var df = DataFrame.From<Moment>(Moments);
        Assert.Equal(Moments.Select(m => m.Maybe?.DayNumber), df.AsQueryable<Moment>().Select(m => m.Maybe == null ? (int?)null : m.Maybe.Value.DayNumber).ToArray());
        Assert.Equal([2], df.AsQueryable<Moment>().Where(m => m.Maybe!.Value.DayNumber == new DateOnly(2025, 1, 1).DayNumber).Select(m => m.Id).ToArray());
    }
}
