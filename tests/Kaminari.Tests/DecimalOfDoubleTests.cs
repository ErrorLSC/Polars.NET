using Kaminari.Linq;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Floating values made decimals: in LINQ as .NET does, null where it throws; in SQL rounded once, half away from zero, and the query fails.</summary>
public sealed class DecimalOfDoubleTests
{
    public sealed record Measure(int Id, double X, float F, double? Maybe);

    private static readonly Measure[] Measures =
        [.. Enumerable.Range(0, 200).Select(static i => new Measure(i, (i - 90) * 1.1 / 3, i * 0.3f, i % 5 == 0 ? null : i * 1e6 / 7))];

    // (A column of `decimal` has 18 places.)
    private static decimal Kept(decimal value) => Math.Round(value, 18);

    [Fact]
    public void InLinq_ItIsNets()
    {
        Query<Measure> query = Measures.AsQuery();
        Assert.Equal(Measures.Select(static m => Kept((decimal)m.X)), query.Select(static m => (decimal)m.X).ToList());
        Assert.Equal(Measures.Select(static m => Kept((decimal)m.F)), query.Select(static m => (decimal)m.F).ToList());
        Assert.Equal(Measures.Select(static m => m.Maybe is { } x ? Kept((decimal)x) : (decimal?)null), query.Select(static m => (decimal?)m.Maybe).ToList());
        Assert.Equal(Measures.Sum(static m => Kept((decimal)m.X)), query.Sum(static m => (decimal)m.X));
        Assert.Equal(Measures.Where(static m => (decimal)m.X > 10m).Select(static m => m.Id), query.Where(static m => (decimal)m.X > 10m).Select(static m => m.Id).ToList());
    }

    [Fact]
    public void InLinq_WhatNetHasNoDecimalOf_IsNull()
    {
        Measure[] rows = [new(1, double.NaN, 1, null), new(2, 1e30, 1, null), new(3, double.NegativeInfinity, 1, null), new(4, 2.5, 1, null)];
        Assert.Equal([null, null, null, 2.5m], rows.AsQuery().Select(static m => (decimal?)m.X).ToList());
        Assert.Equal([4], rows.AsQuery().Where(static m => (decimal)m.X > 0).Select(static m => m.Id).ToList());
    }

    /// <summary>A number .NET has a decimal for and a decimal(38, 18) does not hold is told of, where it is reached.</summary>
    [Fact]
    public void InLinq_WhatTheTypeDoesNotHold_Fails()
    {
        Measure[] rows = [new(1, 1e25, 1e22f, null), new(2, 2.5, 1, null), new(3, double.NaN, float.NaN, null), new(4, 7.9228162514264338e28, 1, null)];
        Assert.StartsWith("1E+25 does not fit Decimal(38, 18) (at most 20 digits before the point", Assert.Throws<OverflowException>(() => rows.AsQuery().Select(static m => (decimal?)m.X).ToList()).Message);
        Assert.Throws<OverflowException>(() => rows.AsQuery().Select(static m => (decimal?)new decimal(m.F)).ToList());
        Assert.Equal([-1, 2.5m, null, null], rows.AsQuery().Select(static m => m.Id == 1 ? -1 : (decimal?)m.X).ToList());
        Assert.Equal([2], rows.AsQuery().Where(static m => m.X < 100 && (decimal)m.X > 0).Select(static m => m.Id).ToList());
    }

    private static List<decimal?> Sql(string sql, params Measure[] rows)
    {
        SqlCatalog catalog = new();
        catalog.Add("t", rows.AsQuery());
        return catalog.Query(sql).ToList<decimal?>();
    }

    [Fact]
    public void InSql_ItIsRoundedOnce_HalfAwayFromZero()
    {
        Measure[] rows = [new(1, 0.125, 0.375f, null), new(2, -0.125, -0.375f, null), new(3, 1.005, 2.5f, null)];
        Assert.Equal([0.13m, -0.13m, 1.00m], Sql("SELECT CAST(X AS DECIMAL(10, 2)) FROM t ORDER BY Id", rows));
        Assert.Equal([0.13m, -0.13m, 1.00m], Sql("SELECT TRY_CAST(X AS DECIMAL(10, 2)) FROM t ORDER BY Id", rows));
        Assert.Equal([0.13m, -0.13m, 1.01m], Sql("SELECT TRY_CAST(CAST(X AS DECIMAL(10, 3)) AS DECIMAL(10, 2)) FROM t ORDER BY Id", rows));
        Assert.Equal([3m], Sql("SELECT TRY_CAST(CAST(2.5 AS DECIMAL(3, 1)) AS DECIMAL(3, 0))"));
        Assert.Equal([null], Sql("SELECT TRY_CAST(CAST(9.5 AS DECIMAL(3, 1)) AS DECIMAL(1, 0))"));
        Assert.Equal([0.38m, -0.38m, 2.50m], Sql("SELECT CAST(F AS DECIMAL(10, 2)) FROM t ORDER BY Id", rows));
        Assert.Equal([1m, 0m, 1m], Sql("SELECT CAST(X > 0 AS DECIMAL(3, 1)) FROM t ORDER BY Id", rows));
    }

    [Fact]
    public void InSql_WhatDoesNotFit_FailsACast_WhereItIsReached_AndIsNullInATryCast()
    {
        Measure[] rows = [new(1, 99.994, 1, null), new(2, 99.995000001, 1, null), new(3, double.NaN, 1, null)];
        Assert.Equal([99.99m, null, null], Sql("SELECT TRY_CAST(X AS DECIMAL(4, 2)) FROM t ORDER BY Id", rows));
        Assert.Contains("99.995000001 does not fit Decimal(4, 2)", Assert.Throws<InvalidCastException>(() => Sql("SELECT CAST(X AS DECIMAL(4, 2)) FROM t", rows)).Message);
        Assert.Equal([99.99m, 0m, 0m], Sql("SELECT CASE WHEN Id = 1 THEN CAST(X AS DECIMAL(4, 2)) ELSE 0 END FROM t ORDER BY Id", rows));
    }
}
