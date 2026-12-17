#nullable enable annotations
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Linq.Execution;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// A count has the type its method returns: Count an int (Int32), LongCount a long (Int64), however the engine counts
/// it (a row count, a count of values, a sum of a condition, a number of distinct values), so that counts of different
/// shapes compare and combine; past int.MaxValue a Count throws an OverflowException, as .NET's does (2026-12-17).
/// </summary>
public class LinqCountTypeTests
{
    public record Row(int K, int V, string? S);

    private static readonly Row[] Rows = [new(1, 10, "a"), new(1, 20, "b"), new(1, 30, "a"), new(2, 30, "a"), new(3, 5, null)];

    private static string[] TypesOf(DataFrame frame) => [.. frame.ColumnNames.Select(name => frame[name].DataType.ToString())];

    [Fact]
    public void A_Groups_Counts_Are_Int32_And_Its_LongCounts_Int64()
    {
        using var df = DataFrame.FromRows(Rows);
        var query = df.AsQueryable(Rows).GroupBy(x => x.K).OrderBy(g => g.Key).Select(g => new
        {
            g.Key,
            All = g.Count(),
            Long = g.LongCount(),
            Over = g.Count(x => x.V > 10),
            LongOver = g.LongCount(x => x.V > 10),
            Distinct = g.Select(x => x.S).Distinct().Count(),
            Set = g.Count(x => x.S != null),
        });
        using var frame = query.ToDataFrame();

        Assert.Equal(["i32", "i32", "i64", "i32", "i64", "i32", "i32"], TypesOf(frame));
        // Strict: a count past int.MaxValue fails, where a lenient cast would make it null.
        Assert.Contains("len().strict_cast(Int32)", query.Explain());
        Assert.Equal(
            Rows.GroupBy(x => x.K).OrderBy(g => g.Key).Select(g => new
            {
                g.Key,
                All = g.Count(),
                Long = g.LongCount(),
                Over = g.Count(x => x.V > 10),
                LongOver = g.LongCount(x => x.V > 10),
                Distinct = g.Select(x => x.S).Distinct().Count(),
                Set = g.Count(x => x.S != null),
            }),
            query.ToList());
    }

    [Fact]
    public void A_Correlated_Count_Is_Int32_And_Zero_Without_A_Match()
    {
        using var df = DataFrame.FromRows(Rows);
        var rows = df.AsQueryable(Rows);
        var query = rows.Select(x => new { x.K, x.V, Above = rows.Count(y => y.K == x.K && y.V > x.V), Long = rows.LongCount(y => y.K == x.K && y.V > 25) });
        using var frame = query.ToDataFrame();

        Assert.Equal(["i32", "i32", "i32", "i64"], TypesOf(frame));
        var expected = Rows.Select(x => new { x.K, x.V, Above = Rows.Count(y => y.K == x.K && y.V > x.V), Long = Rows.LongCount(y => y.K == x.K && y.V > 25) }).ToList();
        Assert.Equal(expected, query.ToList());
        Assert.Contains(expected, x => x.Above == 0 && x.Long == 0);
    }

    [Fact]
    public void A_Windows_Count_Of_Values_Is_Int32()
    {
        using var df = DataFrame.FromRows(Rows);
        var query = df.AsQueryable(Rows).Select(x => new { x.K, Values = x.S.Count().Over(x.K) });
        using var frame = query.ToDataFrame();

        Assert.Equal(["i32", "i32"], TypesOf(frame));
        Assert.Equal([3, 3, 3, 1, 0], query.Select(x => x.Values).ToList());
    }

    [Fact]
    public void Counts_Of_Different_Shapes_Compare_In_Set_Operations()
    {
        using var df = DataFrame.FromRows(Rows);
        var rows = df.AsQueryable(Rows);
        IQueryable<Counted> All(IQueryable<Row> source) => source.GroupBy(x => x.K).Select(g => new Counted(g.Key, new(g.Count())));
        IQueryable<Counted> Over(IQueryable<Row> source) => source.GroupBy(x => x.K).Select(g => new Counted(g.Key, new(g.Count(x => x.V >= 10))));
        IQueryable<Counted> Distinct(IQueryable<Row> source) => source.GroupBy(x => x.K).Select(g => new Counted(g.Key, new(g.Select(x => x.S).Distinct().Count())));
        var local = Rows.AsQueryable();

        Assert.Equal(All(local).Except(Over(local)).OrderBy(c => c.Key).ToList(), All(rows).Except(Over(rows)).OrderBy(c => c.Key).ToList());
        Assert.Equal(Over(local).Intersect(Distinct(local)).OrderBy(c => c.Key).ToList(), Over(rows).Intersect(Distinct(rows)).OrderBy(c => c.Key).ToList());
        Assert.Equal(All(local).Union(Distinct(local)).OrderBy(c => c.Key).ThenBy(c => c.In.N).ToList(), All(rows).Union(Distinct(rows)).OrderBy(c => c.Key).ThenBy(c => c.In.N).ToList());
    }

    /// <summary>
    /// A count past int.MaxValue needs 2^31 rows in a group: the engine's own strict cast of such a value, as a count's
    /// is, gives the error a query reports as an OverflowException.
    /// </summary>
    [Theory]
    [InlineData(3_000_000_000L, "u32")]
    [InlineData(3_000_000_000L, "i64")]
    public void A_Count_Past_IntMaxValue_Throws_An_OverflowException(long count, string engineType)
    {
        long[] values = [1L, count];
        using var df = DataFrame.FromColumns(new { N = values });
        var counted = engineType == "u32" ? Col("N").Cast(DataType.UInt32) : Col("N");
        var e = Assert.Throws<PolarsException>(() => df.Lazy().Select(counted.Cast(DataType.Int32, strict: true)).Collect().Dispose());

        var translated = Assert.IsType<OverflowException>(EngineErrors.AsDotNet(e));
        Assert.Contains($"A count of {count} is past int.MaxValue", translated.Message);
        Assert.Contains("LongCount()", translated.Message);
        Assert.Same(e, translated.InnerException);
    }

    public record Counted(int Key, Inner In);

    public record Inner(int N);
}
