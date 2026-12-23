using System.Globalization;
#nullable enable annotations
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Decimal arithmetic past the query's decimals (Decimal(38, 18): twenty integer digits), where System.Decimal still
/// holds the value: an OverflowException that says so, not the engine's error (2026-12-16).
/// </summary>
public partial class LinqSemanticsRegressionTests
{
    public record DecRow(int Id, long L, decimal M, decimal Big);

    private static readonly DecRow[] DecRows =
    [
        new(0, long.MaxValue, 12345.6789m, 99999999999999999999m),
        new(1, 3, 2.5m, 1m),
        new(2, -7, 0.125m, -99999999999999999999m),
    ];

    private static void AssertDecimalOverflow(Action run, string operation)
    {
        var e = Assert.Throws<OverflowException>(run);
        Assert.Contains($"A decimal {operation}", e.Message);
        Assert.Contains("20 integer digits and 18 places", e.Message);
        Assert.Contains("(double)", e.Message);
        Assert.IsType<PolarsException>(e.InnerException);
    }

    [Fact]
    public void Decimal_Arithmetic_Past_Twenty_Integer_Digits_Throws_An_OverflowException()
    {
        using var frame = DataFrame.From(DecRows);
        var rows = frame.AsQueryable<DecRow>();
        AssertDecimalOverflow(() => rows.Select(x => (decimal)x.L * x.M).ToList(), "multiplication");
        AssertDecimalOverflow(() => rows.Select(x => x.Big + x.Big).ToList(), "addition");
        AssertDecimalOverflow(() => rows.Select(x => x.Big - -x.Big).ToList(), "subtraction");
        // A scalar terminal, a frame and an asynchronous enumeration run the same plan.
        AssertDecimalOverflow(() => rows.Max(x => x.Big + x.Big), "addition");
        AssertDecimalOverflow(() => rows.Select(x => new { V = x.Big + x.Big }).ToDataFrame().Dispose(), "addition");
        AssertDecimalOverflow(() => ReadAsync(rows.Select(x => x.Big + x.Big)).GetAwaiter().GetResult(), "addition");
    }

    public record DecPair(int Id, decimal A, decimal B);

    [Fact]
    public void A_Value_Past_The_Digits_Its_Quotient_Is_Widened_To_Is_Named()
    {
        // A product of two DECIMAL(15, 2) columns an earlier step selects is divided at 18 places (its column is taken for
        // one of twenty integer digits): a product of 22 fails, naming itself (it said "Arithmetic operation resulted in an
        // overflow."). A fixed-point engine cannot follow System.Decimal's floating places; the message says so.
        using var built = DataFrame.From<DecPair>([new(1, 99999999999.99m, 99999999999.99m)]);
        using var frame = built.WithColumns(Polars.Col("A").Cast(DataType.Decimal(15, 2)), Polars.Col("B").Cast(DataType.Decimal(15, 2)));
        var e = Assert.Throws<OverflowException>(() => frame.AsQueryable<DecPair>().Select(x => new { P = x.A * x.B }).Select(p => p.P / 3).ToList());
        Assert.Contains("The decimal 9999999999998000000000.0001 does not fit Decimal(38, 18)", e.Message);
        Assert.Contains("as a double", e.Message);
    }

    [Fact]
    public void A_Decimal_Sum_Past_The_Digits_And_A_Lookups_Key_Throw_An_OverflowException_Too()
    {
        using var frame = DataFrame.From(DecRows);
        var rows = frame.AsQueryable<DecRow>().Where(x => x.Id < 2);
        // A sum of the column's values (also the one an Average divides, and a group's) said the engine's words.
        foreach (var run in (Action[])[() => rows.Sum(x => x.Big), () => rows.Average(x => x.Big), () => rows.GroupBy(x => 1).Select(g => g.Sum(x => x.Big)).ToList()])
        {
            var e = Assert.Throws<OverflowException>(run);
            Assert.Contains("A decimal sum", e.Message);
            Assert.Contains("(double)", e.Message);
            Assert.IsType<PolarsException>(e.InnerException);
        }
        // ToLookup computes its key apart from the query's plan.
        AssertDecimalOverflow(() => frame.AsQueryable<DecRow>().ToLookup(x => x.Big * 10m), "multiplication");
    }

    private static async Task ReadAsync(IQueryable<decimal> query)
    {
        await foreach (var _ in (IAsyncEnumerable<decimal>)query) { }
    }

    [Fact]
    public void Decimal_Arithmetic_A_Condition_Keeps_Within_Range_Gives_The_Values()
    {
        // The rows a condition or a filter excludes are not computed: only those it keeps.
        using var frame = DataFrame.From(DecRows);
        var rows = frame.AsQueryable<DecRow>();
        Assert.Equal(DecRows.Select(x => x.L < 1000 ? (decimal)x.L * x.M : 0m), rows.Select(x => x.L < 1000 ? (decimal)x.L * x.M : 0m).ToList());
        Assert.Equal(DecRows.Where(x => x.L < 1000).Select(x => (decimal)x.L * x.M), rows.Where(x => x.L < 1000).Select(x => (decimal)x.L * x.M).ToList());
        Assert.Equal(DecRows.Select(x => x.Id == 1 ? x.Big + x.Big : 0m), rows.Select(x => x.Id == 1 ? x.Big + x.Big : 0m).ToList());
    }

    [Fact]
    public void Decimal_Products_Keep_Eighteen_Places()
    {
        // The engine keeps the larger of a product's operand scales: `(c ? 0.125m : 0.25m) * 1.5m` gave 0.188, silently.
        using var frame = DataFrame.From(DecRows);
        var rows = frame.AsQueryable<DecRow>();
        Assert.Equal(DecRows.Select(x => (x.Id > 0 ? 0.125m : 0.25m) * 1.5m), rows.Select(x => (x.Id > 0 ? 0.125m : 0.25m) * 1.5m).ToList());
        Assert.Equal(DecRows.Select(x => 0.5m * (x.Id > 1 ? 0.125m : 0.3m)), rows.Select(x => 0.5m * (x.Id > 1 ? 0.125m : 0.3m)).ToList());
        Assert.Equal(DecRows.Select(x => (decimal)x.Id * 0.125m * 0.5m), rows.Select(x => (decimal)x.Id * 0.125m * 0.5m).ToList());
        // A column's 18 places and a literal's 1 stay 18 (System.Decimal's 19 would leave 19 integer digits, too few here).
        Assert.Equal(DecRows.Select(x => Math.Round(x.Big * 0.5m, 18)), rows.Select(x => x.Big * 0.5m).ToList());
    }

    public record TinyText(int Id, string Price, string Rate);
    public record Tiny(int Id, decimal Price, decimal Rate);

    public record Priced(int Id, decimal Price, decimal Rate, decimal? Tax, int Count);

    /// <summary>
    /// A product of columns of few places (a file's DECIMAL(15, 2)) is exact at the sum of their places, and holds as many
    /// integer digits as that leaves: 99999999999.99 * 99999999999.99 needs 22 (Decimal(38, 18) holds 20).
    /// </summary>
    [Fact]
    public void Decimal_Products_Keep_The_Places_Of_Both_Operands()
    {
        Priced[] items =
        [
            new(1, 12345678901.25m, 0.07m, 3.5m, 2), new(2, 99999999999.99m, 99999999999.99m, null, -4),
            new(3, 0.05m, 0.05m, 0.01m, 7),
        ];
        using var built = DataFrame.From(items);
        using var frame = built.WithColumns(
            Polars.Col("Price").Cast(DataType.Decimal(15, 2)), Polars.Col("Rate").Cast(DataType.Decimal(15, 2)),
            Polars.Col("Tax").Cast(DataType.Decimal(15, 2)));
        var rows = frame.AsQueryable<Priced>();
        Assert.Equal(items.Select(x => x.Price * x.Rate), rows.Select(x => x.Price * x.Rate).ToList());
        Assert.Equal(items.Select(x => x.Price * x.Tax), rows.Select(x => x.Price * x.Tax).ToList());
        Assert.Equal(items.Select(x => x.Price * x.Rate + x.Price), rows.Select(x => x.Price * x.Rate + x.Price).ToList());
        Assert.Equal(items.Select(x => x.Count * x.Price), rows.Select(x => x.Count * x.Price).ToList());
        Assert.Equal(items.Select(x => x.Price * 0.125m), rows.Select(x => x.Price * 0.125m).ToList());
        Assert.Equal(items.Where(x => x.Id != 2).Select(x => x.Rate * x.Rate * x.Rate), rows.Where(x => x.Id != 2).Select(x => x.Rate * x.Rate * x.Rate).ToList());
        Assert.Equal(items.Sum(x => x.Price * x.Rate), rows.Sum(x => x.Price * x.Rate));
        Assert.Equal(items.ToLookup(x => x.Id, x => x.Price * x.Rate).SelectMany(g => g), rows.ToLookup(x => x.Id, x => x.Price * x.Rate).SelectMany(g => g));
        // The places of a choice or a fallback: the larger of its branches' (the IR took the first's, 0 and 2: the
        // product rounded the other's away).
        Assert.Equal(items.Select(x => (x.Id > 1 ? 2m : x.Price + 0.125m) * x.Rate), rows.Select(x => (x.Id > 1 ? 2m : x.Price + 0.125m) * x.Rate).ToList());
        Assert.Equal(items.Select(x => (x.Tax ?? 0.00125m) * x.Rate), rows.Select(x => (x.Tax ?? 0.00125m) * x.Rate).ToList());
        // A field of the objects, or an element of the lists, of a union holds the places of both sides (2 and 4).
        var small = items.Where(x => x.Id == 3).ToArray();
        Assert.Equal(
            small.Select(x => x.Price).Concat(small.Select(x => x.Price * x.Rate)).Select(a => a * 1000000000000000m),
            rows.Where(x => x.Id == 3).Select(x => new { P = new { A = x.Price } }).Concat(rows.Where(x => x.Id == 3).Select(x => new { P = new { A = x.Price * x.Rate } }))
                .Select(r => r.P.A * 1000000000000000m).ToList());
        Assert.Equal(
            small.Select(x => x.Price).Concat(small.Select(x => x.Price * x.Rate)).Select(a => a * 1000000000000000m),
            rows.Where(x => x.Id == 3).GroupBy(x => x.Id).Select(g => new { L = g.Select(x => x.Price).ToList() })
                .Concat(rows.Where(x => x.Id == 3).GroupBy(x => x.Id).Select(g => new { L = g.Select(x => x.Price * x.Rate).ToList() }))
                .Select(r => r.L.Max() * 1000000000000000m).ToList());
        // The places of an operand that is itself a sum of others: the larger of theirs (3 here, the literal's).
        Assert.Equal(items.Select(x => (x.Price + 0.125m) * x.Rate), rows.Select(x => (x.Price + 0.125m) * x.Rate).ToList());

        // Quotients and means of such values: 18 places where their integer digits leave room, 12 for a product of two
        // DECIMAL(15, 2) (26 integer digits). They gave null, or failed as an empty sequence, beyond 20 integer digits.
        Assert.Equal(items.Select(x => Math.Round(x.Price * x.Rate / 3m, 12)), rows.Select(x => x.Price * x.Rate / 3m).ToList());
        Assert.Equal(items.Select(x => Math.Round(x.Price / 7m, 18)), rows.Select(x => x.Price / 7m).ToList());
        // A product of three such columns (39 integer digits, more than a decimal holds) still has 9 places (a value .NET
        // holds, at most 29 integer digits, fits them), not its own 6.
        Assert.Equal(
            items.Where(x => x.Id != 2).Select(x => Math.Round(x.Rate * x.Rate * x.Rate / 3m, 9)),
            rows.Where(x => x.Id != 2).Select(x => x.Rate * x.Rate * x.Rate / 3m).ToList());
        // The digits of a choice, a fallback, a negation or a sum of such products: the most of theirs (one more for a sum).
        Assert.Equal(items.Select(x => Math.Round((x.Id > 0 ? x.Price * x.Rate : 0m) / 3m, 12)), rows.Select(x => (x.Id > 0 ? x.Price * x.Rate : 0m) / 3m).ToList());
        Assert.Equal(items.Select(x => Math.Round((x.Tax * x.Rate ?? x.Price * x.Rate) / 3m, 12)), rows.Select(x => (x.Tax * x.Rate ?? x.Price * x.Rate) / 3m).ToList());
        Assert.Equal(items.Select(x => Math.Round(-(x.Price * x.Rate) / 3m, 12)), rows.Select(x => -(x.Price * x.Rate) / 3m).ToList());
        Assert.Equal(items.Select(x => Math.Round((x.Price * x.Rate + x.Price) / 3m, 11)), rows.Select(x => (x.Price * x.Rate + x.Price) / 3m).ToList());
        Assert.Equal(items.Select(x => Math.Round(x.Price / x.Rate, 18)), rows.Select(x => x.Price / x.Rate).ToList());
        // A divisor of 22 integer digits (the null for a zero divisor has its type: it widened it to 18 places).
        Assert.Equal(items.Select(x => Math.Round(x.Price / (x.Price * x.Rate), 18)), rows.Select(x => x.Price / (x.Price * x.Rate)).ToList());
        Assert.Equal(Math.Round(items.Average(x => x.Price * x.Rate), 12), rows.Average(x => x.Price * x.Rate));
        Assert.Equal(Math.Round(items.Average(x => x.Price), 18), rows.Average(x => x.Price));

        // A product whose places one operand has already is not widened: 22 integer digits times 18 places fit (to 18).
        Assert.Equal(items.Select(x => Math.Round(x.Price * x.Price * 0.000000000000000001m, 18)), rows.Select(x => x.Price * x.Price * 0.000000000000000001m).ToList());
        // A quotient of a value the query made in an earlier step (whose digits it does not know) keeps 18 places; one
        // with more than 20 integer digits fails as .NET's overflow (a row a condition keeps out does not).
        Assert.Throws<OverflowException>(() => rows.Select(x => new { x.Id, V = x.Price * x.Rate }).Select(p => p.V / 3m).ToList());
        Assert.Equal(
            items.Select(x => x.Id == 2 ? 0m : Math.Round(x.Price * x.Rate / 3m, 18)),
            rows.Select(x => new { x.Id, V = x.Price * x.Rate }).Select(p => p.Id == 2 ? 0m : p.V / 3m).ToList());

        // A list of decimals of several places holds them at the largest: one too large for that fails as .NET's
        // overflow (the engine cast it silently, wrapping), the others keep their values.
        Assert.Equal(
            items.Where(x => x.Id != 2).Select(x => new[] { x.Price * x.Rate, 0.000000000000000001m }.Max()),
            rows.Where(x => x.Id != 2).Select(x => new[] { x.Price * x.Rate, 0.000000000000000001m }.Max()).ToList());
        Assert.Throws<OverflowException>(() => rows.Select(x => new[] { x.Price * x.Rate, 0.000000000000000001m }.Max()).ToList());
        // The mean of their sums is a decimal's (it was a double's).
        Assert.Equal(Math.Round(items.Average(x => new[] { x.Price, 0.125m }.Sum()), 18), rows.Average(x => new[] { x.Price, 0.125m }.Sum()));

        // An operand of more than 18 places keeps them (a product or quotient, at its 20, rounds half to even).
        TinyText[] texts = [new(1, "3", "0.00000000000000000007"), new(2, "0.5", "0.00000000000000000123")];
        using var textFrame = DataFrame.From(texts);
        using var tinyFrame = textFrame.WithColumns(
            Polars.Col("Price").Cast(DataType.Decimal(38, 1)), Polars.Col("Rate").Cast(DataType.Decimal(38, 20)));
        var tiny = texts.Select(t => new Tiny(t.Id, decimal.Parse(t.Price, CultureInfo.InvariantCulture), decimal.Parse(t.Rate, CultureInfo.InvariantCulture))).ToArray();
        Assert.Equal(tiny.Select(x => Math.Round(x.Rate / 3m, 20)), tinyFrame.AsQueryable<Tiny>().Select(x => x.Rate / 3m).ToList());
        Assert.Equal(tiny.Select(x => Math.Round(x.Rate * x.Price, 20)), tinyFrame.AsQueryable<Tiny>().Select(x => x.Rate * x.Price).ToList());

        // Two operands of 10 places: their product keeps 18 (System.Decimal's columns), not 20.
        TinyText[] tens = [new(1, "0.0000000003", "0.0000000007"), new(2, "12345678.0123456789", "-0.0000000001")];
        using var tensText = DataFrame.From(tens);
        using var tensFrame = tensText.WithColumns(
            Polars.Col("Price").Cast(DataType.Decimal(38, 10)), Polars.Col("Rate").Cast(DataType.Decimal(38, 10)));
        var tenRows = tens.Select(t => new Tiny(t.Id, decimal.Parse(t.Price, CultureInfo.InvariantCulture), decimal.Parse(t.Rate, CultureInfo.InvariantCulture))).ToArray();
        Assert.Equal(tenRows.Select(x => Math.Round(x.Price * x.Rate, 18)), tensFrame.AsQueryable<Tiny>().Select(x => x.Price * x.Rate).ToList());
    }

    public record Added(int K, decimal Amount, decimal Price);

    private static readonly Added[] AddedRows = [new(1, 900.25m, 3m), new(1, 850.50m, 7m), new(2, 10.10m, 3m), new(2, 20.20m, 11m), new(3, 1.11m, 13m)];

    /// <summary>A total may have more digits than the column it adds: beside that column (the empty side of a Concat gives the first types) it stays whole.</summary>
    [Fact]
    public void A_Total_Behind_An_Empty_Side_Of_Its_Column_Keeps_Its_Digits()
    {
        using var frame = DataFrame.From(AddedRows);
        using var narrow = frame.WithColumns(Polars.Col("Amount").Cast(DataType.Decimal(5, 2)), Polars.Col("Price").Cast(DataType.Decimal(5, 2)));
        var q = narrow.AsQueryable<Added>();
        bool raw = false;
        var totals = q.GroupBy(x => x.K).Select(g => new { K = g.Key, Total = g.Sum(y => y.Amount) });
        var expected = AddedRows.GroupBy(x => x.K).Select(g => new { K = g.Key, Total = g.Sum(y => y.Amount) }).ToList(); // 1750.75: past Decimal(5, 2)
        Assert.Equal(expected, q.Where(x => raw).Select(x => new { x.K, Total = x.Amount }).Concat(totals).OrderBy(x => x.K).ToList());
        Assert.Equal(expected, q.Take(0).Select(x => new { x.K, Total = x.Amount }).Concat(totals).OrderBy(x => x.K).ToList());
    }

    /// <summary>A quotient of totals has the places the summed columns' digits leave room for, wherever the totals were made.</summary>
    [Fact]
    public void A_Quotient_Of_Totals_Made_In_An_Earlier_Step_Keeps_Its_Places()
    {
        using var frame = DataFrame.From(AddedRows);
        using var narrow = frame.WithColumns(Polars.Col("Amount").Cast(DataType.Decimal(5, 2)), Polars.Col("Price").Cast(DataType.Decimal(5, 2)));
        var q = narrow.AsQueryable<Added>();
        var totals = q.GroupBy(x => x.K).Select(g => new { K = g.Key, Total = g.Sum(y => y.Amount), Other = g.Sum(y => y.Price), Top = g.Max(y => y.Price) }).OrderBy(x => x.K);
        var expected = AddedRows.GroupBy(x => x.K).Select(g => new { K = g.Key, Total = g.Sum(y => y.Amount), Other = g.Sum(y => y.Price), Top = g.Max(y => y.Price) }).ToList();
        Assert.Equal(expected.Select(x => Math.Round(x.Total * 100m / x.Other, 18)), totals.Select(x => x.Total * 100m / x.Other).ToList());
        Assert.Equal(expected.Select(x => Math.Round((x.Total - x.Other) / x.Other, 18)), totals.Select(x => (x.Total - x.Other) / x.Other).ToList());
        Assert.Equal(expected.Select(x => Math.Round(x.Total * x.Top / x.Other, 18)), totals.Select(x => x.Total * x.Top / x.Other).ToList());
        decimal all = AddedRows.Sum(x => x.Amount);
        Assert.Equal(AddedRows.Select(x => Math.Round(all * 100m / x.Price, 18)), q.Select(x => q.Sum(y => y.Amount) * 100m / x.Price).ToList());

        // Totals of a wide column (28 integer digits): fewer places, so that they fit.
        Added[] big = [new(1, 1_000_000_000_000_000_000_000_000m, 1m), new(1, 200_000_000_000_000_000_000_000m, 1m)];
        using var bigText = DataFrame.From(big.Select(x => new { x.K, Amount = x.Amount.ToString(CultureInfo.InvariantCulture), x.Price }).ToArray());
        using var wide = bigText.WithColumns(Polars.Col("Amount").Cast(DataType.Decimal(30, 2)));
        var grand = wide.AsQueryable<Added>().GroupBy(x => x.K).Select(g => new { K = g.Key, Total = g.Sum(y => y.Amount) });
        Assert.Equal([1_200_000_000_000_000_000_000_000m], grand.GroupBy(x => 1).Select(g => g.Average(y => y.Total)).ToList());
    }

    private sealed record WideText(string X);

    private sealed record WideValue(decimal X);

    /// <summary>
    /// A decimal of 37 digits rounded has 38, which are its own and not System.Decimal's 20 before the point: a quotient of it
    /// keeps as few places as one of the value itself.
    /// </summary>
    [Fact]
    public void ARoundedDecimalOf37Digits_IsDividedAsTheValueIs()
    {
        const decimal Large = 10_000_000_000_000_000_000_000_000m;
        using var text = DataFrame.From<WideText>([new("10000000000000000000000000")]);
        using var df = text.Select(Polars.Col("X").Cast(DataType.Decimal(37, 2)));
        var rows = df.AsQueryable<WideValue>();
        decimal third = rows.Select(x => x.X / 3m).Single();
        Assert.Equal(third, rows.Select(x => Math.Round(x.X, 1) / 3m).Single());
        Assert.Equal(third, rows.Select(x => Math.Floor(x.X) / 3m).Single());
        Assert.Equal(third, rows.Select(x => Math.Ceiling(x.X) / 3m).Single());
        Assert.Equal(Large, rows.Average(x => Math.Round(x.X, 1)));
    }
}
