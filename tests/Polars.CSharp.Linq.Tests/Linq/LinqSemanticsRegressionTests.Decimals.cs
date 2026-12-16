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
    }
}
