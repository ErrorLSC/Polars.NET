#nullable enable annotations
using Polars.CSharp.Linq;
using Polars.NET.Core.Linq;
using Kaminari.Samidare;
using Polars.NET.Core.Exceptions;
using System.Text.RegularExpressions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Regression tests for LINQ semantics the TPC-DS audit found broken: results are compared with LINQ to Objects
/// (or with hand-computed values for Polars-only operators such as Rank and Std).
/// </summary>
public partial class LinqSemanticsRegressionTests
{
    public class Kv
    {
        public long K { get; set; }
        public long V { get; set; }
    }

    public class KnV
    {
        public long K { get; set; }
        public long? V { get; set; }
    }

    private static readonly Kv[] Left = [new() { K = 1, V = 10 }, new() { K = 2, V = 20 }, new() { K = 3, V = 30 }];
    private static readonly Kv[] Right = [new() { K = 1, V = 100 }, new() { K = 1, V = 5 }, new() { K = 2, V = 1 }];

    private static bool IsFullFallback<T>(IQueryable<T> query) =>
        ((IQueryExplainable)query).InspectPlan(true).IsFullFallback;

    // ---------------------------------------------------------------------------------------------
    // GroupJoin + SelectMany(g.<ops>.DefaultIfEmpty()): the group's operators used to be dropped.
    // ---------------------------------------------------------------------------------------------

    [Fact]
    public void Left_Join_With_Group_Filter_Applies_The_Filter()
    {
        using var l = DataFrame.From(Left);
        using var r = DataFrame.From(Right);
        var query = from a in l.AsQueryable<Kv>()
                    join b in r.AsQueryable<Kv>() on a.K equals b.K into g
                    from x in g.Where(b => b.V > 50).DefaultIfEmpty()
                    select new { a.K, xv = x == null ? (long?)null : x.V };
        var expected = from a in Left
                       join b in Right on a.K equals b.K into g
                       from x in g.Where(b => b.V > 50).DefaultIfEmpty()
                       select new { a.K, xv = x == null ? (long?)null : x.V };

        Assert.False(IsFullFallback(query));
        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void Left_Join_With_Group_Projection_Yields_Default_For_Missing_Matches()
    {
        using var l = DataFrame.From(Left);
        using var r = DataFrame.From(Right);
        var query = from a in l.AsQueryable<Kv>()
                    join b in r.AsQueryable<Kv>() on a.K equals b.K into g
                    from x in g.Select(b => b.V * 7).DefaultIfEmpty()
                    select new { a.K, x };
        var expected = from a in Left
                       join b in Right on a.K equals b.K into g
                       from x in g.Select(b => b.V * 7).DefaultIfEmpty()
                       select new { a.K, x };

        Assert.False(IsFullFallback(query));
        Assert.Equal(expected.OrderBy(t => t.K).ThenBy(t => t.x), query.ToList().OrderBy(t => t.K).ThenBy(t => t.x));
    }

    [Fact]
    public void Left_Join_With_Filter_Projection_And_Default_Value()
    {
        using var l = DataFrame.From(Left);
        using var r = DataFrame.From(Right);
        var query = from a in l.AsQueryable<Kv>()
                    join b in r.AsQueryable<Kv>() on a.K equals b.K into g
                    from x in g.Where(b => b.V < 50).Select(b => b.V + 1).DefaultIfEmpty(-1)
                    select new { a.K, x };
        var expected = from a in Left
                       join b in Right on a.K equals b.K into g
                       from x in g.Where(b => b.V < 50).Select(b => b.V + 1).DefaultIfEmpty(-1)
                       select new { a.K, x };

        Assert.Equal(expected.OrderBy(t => t.K), query.ToList().OrderBy(t => t.K));
    }

    [Fact]
    public void Left_Join_With_Correlated_Group_Filter_Is_Not_Translated()
    {
        using var l = DataFrame.From(Left);
        using var r = DataFrame.From(Right);
        // The filter reads the outer row, so it cannot run on the inner side before the join (it is a non-equi
        // left join). The query is not translated, and the default policy rejects the full fallback rather than
        // returning rows from a join without the filter.
        var query = from a in l.AsQueryable<Kv>()
                    join b in r.AsQueryable<Kv>() on a.K equals b.K into g
                    from x in g.Where(b => b.V > a.V).DefaultIfEmpty()
                    select new { a.K, xv = x == null ? (long?)null : x.V };

        Assert.True(IsFullFallback(query));
        Assert.Throws<PolarsPushdownException>(() => query.ToList());
    }

    // ---------------------------------------------------------------------------------------------
    // A join result selector that cannot be projected natively used to be dropped (members read as defaults).
    // ---------------------------------------------------------------------------------------------

    [Fact]
    public void Join_With_Untranslatable_Selector_Computes_Every_Member()
    {
        using var l = DataFrame.From(Left);
        using var r = DataFrame.From(Right);
        var query = from a in l.AsQueryable<Kv>()
                    join b in r.AsQueryable<Kv>() on a.K equals b.K
                    select new { a.K, z = new string('a', (int)b.V % 5), w = Tuple.Create(b.V).Item1 };
        var expected = from a in Left
                       join b in Right on a.K equals b.K
                       select new { a.K, z = new string('a', (int)b.V % 5), w = Tuple.Create(b.V).Item1 };

        Assert.False(IsFullFallback(query));
        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void Cross_Join_With_Untranslatable_Selector_Computes_Every_Member()
    {
        using var l = DataFrame.From(Left);
        using var r = DataFrame.From(Right);
        var query = from a in l.AsQueryable<Kv>()
                    from b in r.AsQueryable<Kv>()
                    select new { a.K, bk = b.K, z = new string('b', (int)(a.V + b.V) % 4) };
        var expected = from a in Left
                       from b in Right
                       select new { a.K, bk = b.K, z = new string('b', (int)(a.V + b.V) % 4) };

        Assert.Equal(expected.OrderBy(t => t.K).ThenBy(t => t.bk).ThenBy(t => t.z),
                     query.ToList().OrderBy(t => t.K).ThenBy(t => t.bk).ThenBy(t => t.z));
    }

    [Fact]
    public void Cross_Join_Of_Several_Counts_Keeps_Each_Count()
    {
        // Each count is a column of the same name: the third join used to give its column the name the second had. No row is
        // above 30: there is no group, and DefaultIfEmpty gives its count.
        using var l = DataFrame.From(Left);
        var rows = l.AsQueryable<Kv>();
        IQueryable<long> CountAbove(long v) => rows.Where(x => x.V > v).GroupBy(_ => 1).Select(g => g.LongCount()).DefaultIfEmpty();
        var (above0, above10, above20, above30) = (CountAbove(0), CountAbove(10), CountAbove(20), CountAbove(30));
        var query = from a in above0
                    from b in above10
                    from c in above20
                    from d in above30
                    select new { a, b, c, d };

        Assert.Equal([new { a = 3L, b = 2L, c = 1L, d = 0L }], query.ToList());
    }

    // ---------------------------------------------------------------------------------------------
    // Set operations return distinct elements (By forms: first element per key, in source order).
    // ---------------------------------------------------------------------------------------------

    private static readonly Kv[] Dupes =
        [new() { K = 1, V = 10 }, new() { K = 1, V = 11 }, new() { K = 2, V = 20 }, new() { K = 3, V = 30 }, new() { K = 3, V = 31 }];
    private static readonly Kv[] Keys = [new() { K = 2, V = 0 }, new() { K = 1, V = 0 }];

    [Fact]
    public void ExceptBy_Keeps_The_First_Element_Per_Key()
    {
        using var l = DataFrame.From(Dupes);
        using var r = DataFrame.From(Keys);
        var query = l.AsQueryable<Kv>().ExceptBy(r.AsQueryable<Kv>().Select(x => x.K), x => x.K).Select(x => new { x.K, x.V });
        var expected = Dupes.ExceptBy(Keys.Select(x => x.K), x => x.K).Select(x => new { x.K, x.V });

        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void ExceptBy_With_In_Memory_Keys_Keeps_The_First_Element_Per_Key()
    {
        using var l = DataFrame.From(Dupes);
        var query = l.AsQueryable<Kv>().ExceptBy([2], x => x.K).Select(x => new { x.K, x.V });
        var expected = Dupes.ExceptBy([2], x => x.K).Select(x => new { x.K, x.V });

        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void IntersectBy_Keeps_The_First_Element_Per_Key()
    {
        using var l = DataFrame.From(Dupes);
        using var r = DataFrame.From(Keys);
        var query = l.AsQueryable<Kv>().IntersectBy(r.AsQueryable<Kv>().Select(x => x.K), x => x.K).Select(x => new { x.K, x.V });
        var expected = Dupes.IntersectBy(Keys.Select(x => x.K), x => x.K).Select(x => new { x.K, x.V });

        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void Except_And_Intersect_Return_Distinct_Rows()
    {
        long[] a = [1, 1, 2, 3, 3, 4];
        long[] b = [2, 4, 4];
        using var dfA = DataFrame.FromColumns(new { V = a });
        using var dfB = DataFrame.FromColumns(new { V = b });
        var qa = dfA.AsQueryable<Kv>().Select(x => x.V);
        var qb = dfB.AsQueryable<Kv>().Select(x => x.V);

        Assert.Equal(a.Except(b), [.. qa.Except(qb)]);
        Assert.Equal(a.Intersect(b), [.. qa.Intersect(qb)]);
    }

    // ---------------------------------------------------------------------------------------------
    // Group-by: where (having) runs before select; a let before the where sees every group.
    // ---------------------------------------------------------------------------------------------

    private static readonly KnV[] Groups =
    [
        new() { K = 1, V = 1 }, new() { K = 2, V = 2 }, new() { K = 3, V = 3 }, new() { K = 4, V = 4 }, new() { K = 5, V = 5 },
    ];

    [Fact]
    public void Rank_In_Group_Select_Is_Computed_After_The_Having_Filter()
    {
        using var df = DataFrame.From(Groups);
        var query = from x in df.AsQueryable<KnV>()
                    group x by x.K into g
                    let s = g.Average(x => (double?)x.V)
                    where s > 2.0
                    select new { k = g.Key, rnk = (long)s.Rank(RankMethod.Min, false) };

        var rows = query.ToList().OrderBy(r => r.k).ToList();
        Assert.Equal([3L, 4L, 5L], rows.Select(r => r.k));
        Assert.Equal([1L, 2L, 3L], rows.Select(r => r.rnk));
    }

    [Fact]
    public void Window_In_A_Let_Before_The_Where_Sees_Every_Group()
    {
        using var df = DataFrame.From(Groups);
        // The average over all five groups is 3; only groups above it are kept, still carrying 3.
        var query = from x in df.AsQueryable<KnV>()
                    group x by x.K into g
                    let s = g.Sum(x => x.V)
                    let avgAll = s.Average().Over(1)
                    where s > avgAll
                    select new { k = g.Key, avgAll };

        var rows = query.ToList().OrderBy(r => r.k).ToList();
        Assert.False(IsFullFallback(query));
        Assert.Equal([4L, 5L], rows.Select(r => r.k));
        Assert.All(rows, r => Assert.Equal(3.0, r.avgAll));
    }

    /// <summary>
    /// A window in a let before a join of the groups is of every group; read after the join and the where it would be of the
    /// rows left (4.5, not 3), so the query is refused.
    /// </summary>
    [Fact]
    public void Window_In_A_Let_Before_A_Join_Of_Groups_Is_Refused()
    {
        using var df = DataFrame.From(Groups);
        using var twice = DataFrame.From<KnV>([.. Groups, .. Groups]);
        var query = from x in df.AsQueryable<KnV>()
                    group x by x.K into g
                    let s = g.Sum(x => x.V)
                    let avgAll = s.Average().Over(1)
                    join z in twice.AsQueryable<KnV>() on g.Key equals z.K
                    where s > avgAll
                    select new { k = g.Key, avgAll };
        Assert.Throws<PolarsPushdownException>(() => query.ToList());
    }

    [Fact]
    public void Filter_Is_Not_Pushed_Below_A_Rank_Projection()
    {
        using var df = DataFrame.From(Groups);
        var query = df.AsQueryable<KnV>()
            .Select(x => new { x.K, rnk = (long)((double?)x.V).Rank(RankMethod.Min, false) })
            .Where(x => x.K >= 4);

        // Ranks are over all five rows, not over the two that pass the filter.
        Assert.Equal([4L, 5L], query.ToList().OrderBy(r => r.K).Select(r => r.rnk));
    }

    [Fact]
    public void Group_Orderby_On_A_Composite_Let_Reuses_The_Result_Column()
    {
        KnV[] rows = [new() { K = 1, V = null }, new() { K = 1, V = null }, new() { K = 2, V = 3 }, new() { K = 3, V = 1 }];
        using var df = DataFrame.From(rows);
        var query = from x in df.AsQueryable<KnV>()
                    group x.V by x.K into g
                    let s = g.Count(v => v != null) > 0 ? g.Sum() : null
                    orderby s, g.Key
                    select new { k = g.Key, s };
        var expected = from x in rows
                       group x.V by x.K into g
                       let s = g.Count(v => v != null) > 0 ? g.Sum() : null
                       orderby s, g.Key
                       select new { k = g.Key, s };

        Assert.Equal(expected, [.. query]);
    }

    // ---------------------------------------------------------------------------------------------
    // Ordering, statistics and materialization of nulls.
    // ---------------------------------------------------------------------------------------------

    [Fact]
    public void Descending_Nulls_First_Idiom_Keeps_Nulls_First()
    {
        KnV[] rows = [new() { K = 1, V = 5 }, new() { K = 2, V = null }, new() { K = 3, V = 7 }, new() { K = 4, V = null }];
        using var df = DataFrame.From(rows);
        var query = from x in df.AsQueryable<KnV>()
                    orderby x.V == null descending, x.V descending, x.K
                    select new { x.K, x.V };
        var expected = from x in rows
                       orderby x.V == null descending, x.V descending, x.K
                       select new { x.K, x.V };

        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void Std_And_Var_Are_Null_With_Fewer_Values_Than_Ddof_Plus_One()
    {
        KnV[] rows = [new() { K = 1, V = 5 }, new() { K = 2, V = 7 }, new() { K = 2, V = null }, new() { K = 3, V = 2 }, new() { K = 3, V = 4 }];
        using var df = DataFrame.From(rows);
        var query = from x in df.AsQueryable<KnV>()
                    group x by x.K into g
                    orderby g.Key
                    select new { k = g.Key, sd = g.Std(x => (double?)x.V), vr = g.Var(x => (double?)x.V) };

        var result = query.ToList();
        Assert.Null(result[0].sd);
        Assert.Null(result[1].sd);
        Assert.Null(result[1].vr);
        Assert.Equal(Math.Sqrt(2.0), result[2].sd!.Value, 9);
        Assert.Equal(2.0, result[2].vr!.Value, 9);
    }

    [Fact]
    public void Null_In_A_Non_Nullable_Value_Member_Throws()
    {
        KnV[] rows = [new() { K = 1, V = 5 }, new() { K = 2, V = null }];
        using var df = DataFrame.From(rows);
        var query = df.AsQueryable<KnV>().Select(x => new { x.K, v = (long)x.V! });

        var ex = Assert.Throws<InvalidOperationException>(() => query.ToList());
        Assert.Contains("non-nullable", ex.Message);
    }

    // ---------------------------------------------------------------------------------------------
    // Uncorrelated scalar subqueries run inside the plan (a one-row join), not eagerly at compile time.
    // ---------------------------------------------------------------------------------------------

    private static readonly Kv[] Facts =
        [new() { K = 1, V = 10 }, new() { K = 2, V = 40 }, new() { K = 3, V = 25 }, new() { K = 4, V = 5 }, new() { K = 5, V = 60 }];
    private static readonly Kv[] Others = [new() { K = 7, V = 20 }, new() { K = 8, V = 40 }, new() { K = 9, V = 120 }];

    private static string LogicalPlanOf<T>(IQueryable<T> query) =>
        (string)query.GetType().GetMethod("ExplainLogicalPlan")!.Invoke(query, null)!;

    // The column the Decorrelation pass attaches a planned scalar subquery as.
    [GeneratedRegex(@"__sq\d+_(agg|scalar|value)")]
    private static partial Regex PlannedScalarColumn { get; }

    private static void AssertScalarIsPlanned<T>(IQueryable<T> query)
    {
        Assert.False(IsFullFallback(query));
        Assert.Matches(PlannedScalarColumn, LogicalPlanOf(query));
    }

    [Fact]
    public void Uncorrelated_Aggregate_In_A_Filter_Is_A_Plan_Join()
    {
        using var f = DataFrame.From(Facts);
        using var o = DataFrame.From(Others);
        var others = o.AsQueryable<Kv>();
        var query = f.AsQueryable<Kv>().Where(x => x.V > others.Average(y => (double)y.V) * 0.5).Select(x => new { x.K, x.V });
        var expected = Facts.Where(x => x.V > Others.Average(y => (double)y.V) * 0.5).Select(x => new { x.K, x.V });

        AssertScalarIsPlanned(query);
        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void Uncorrelated_Any_And_First_In_A_Filter_Are_Plan_Joins()
    {
        using var f = DataFrame.From(Facts);
        using var o = DataFrame.From(Others);
        var others = o.AsQueryable<Kv>();
        var query = f.AsQueryable<Kv>()
            .Where(x => others.Any(y => y.V > 100) && x.V < others.OrderBy(y => y.V).Select(y => y.V).First())
            .Select(x => new { x.K, x.V });
        var expected = Facts
            .Where(x => Others.Any(y => y.V > 100) && x.V < Others.OrderBy(y => y.V).Select(y => y.V).First())
            .Select(x => new { x.K, x.V });

        AssertScalarIsPlanned(query);
        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void Uncorrelated_Aggregate_In_A_Projection_Is_A_Plan_Join()
    {
        using var f = DataFrame.From(Facts);
        using var o = DataFrame.From(Others);
        var others = o.AsQueryable<Kv>();
        var query = f.AsQueryable<Kv>().Select(x => new { x.K, share = (double)x.V / others.Sum(y => y.V) });
        var expected = Facts.Select(x => new { x.K, share = (double)x.V / Others.Sum(y => y.V) }).ToList();

        AssertScalarIsPlanned(query);
        var actual = query.ToList();
        Assert.Equal(expected.Select(e => e.K), actual.Select(a => a.K));
        Assert.All(expected.Zip(actual), p => Assert.Equal(p.First.share, p.Second.share, 12));
    }

    [Fact]
    public void Uncorrelated_Aggregate_In_A_Having_Is_A_Plan_Join()
    {
        using var f = DataFrame.From(Facts);
        using var o = DataFrame.From(Others);
        var others = o.AsQueryable<Kv>();
        var query = from x in f.AsQueryable<Kv>()
                    group x by x.K % 2 into g
                    let total = g.Sum(x => x.V)
                    where total > others.Max(y => y.V) * 0.5
                    orderby g.Key
                    select new { k = g.Key, total };
        var expected = from x in Facts
                       group x by x.K % 2 into g
                       let total = g.Sum(x => x.V)
                       where total > Others.Max(y => y.V) * 0.5
                       orderby g.Key
                       select new { k = g.Key, total };

        AssertScalarIsPlanned(query);
        Assert.Equal(expected, [.. query]);
    }

    // ---------------------------------------------------------------------------------------------
    // C# null semantics (as EF Core's default): `==` / `!=` between two nullable operands treat null as equal
    // to null; an explicit join still never matches null keys (as Enumerable.Join).
    // ---------------------------------------------------------------------------------------------

    public class Ab
    {
        public long Id { get; set; }
        public string A { get; set; }
        public string B { get; set; }
    }

    private static readonly Ab[] Pairs =
    [
        new() { Id = 1, A = "x", B = "x" }, new() { Id = 2, A = "x", B = "y" }, new() { Id = 3, A = null, B = "y" },
        new() { Id = 4, A = "x", B = null }, new() { Id = 5, A = null, B = null },
    ];

    [Fact]
    public void Equality_Between_Nullable_Columns_Treats_Null_As_Equal()
    {
        using var df = DataFrame.From(Pairs);
        var eq = df.AsQueryable<Ab>().Where(x => x.A == x.B).Select(x => x.Id);
        var ne = df.AsQueryable<Ab>().Where(x => x.A != x.B).Select(x => x.Id);
        var proj = df.AsQueryable<Ab>().Select(x => new { x.Id, same = x.A == x.B });

        Assert.Equal(Pairs.Where(x => x.A == x.B).Select(x => x.Id), [.. eq]);
        Assert.Equal(Pairs.Where(x => x.A != x.B).Select(x => x.Id), [.. ne]);
        Assert.Equal(Pairs.Select(x => new { x.Id, same = x.A == x.B }), [.. proj]);
    }

    [Fact]
    public void Equality_With_A_Captured_Null_Is_A_Null_Check()
    {
        using var df = DataFrame.From(Pairs);
        string missing = null;
        var query = df.AsQueryable<Ab>().Where(x => x.A == missing).Select(x => x.Id);

        Assert.Equal(Pairs.Where(x => x.A == missing).Select(x => x.Id), [.. query]);
    }

    [Fact]
    public void Correlated_Equality_Matches_Null_With_Null()
    {
        using var df = DataFrame.From(Pairs);
        using var other = DataFrame.From(Pairs);
        var others = other.AsQueryable<Ab>();
        var query = df.AsQueryable<Ab>().Where(x => others.Any(y => y.B == x.A && y.Id != x.Id)).Select(x => x.Id);
        var expected = Pairs.Where(x => Pairs.Any(y => y.B == x.A && y.Id != x.Id)).Select(x => x.Id);

        Assert.False(IsFullFallback(query));
        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void Explicit_Join_Never_Matches_Null_Keys()
    {
        using var l = DataFrame.From(Pairs);
        using var r = DataFrame.From(Pairs);
        var query = from x in l.AsQueryable<Ab>()
                    join y in r.AsQueryable<Ab>() on x.A equals y.B
                    select new { x = x.Id, y = y.Id };
        var expected = from x in Pairs
                       join y in Pairs on x.A equals y.B
                       select new { x = x.Id, y = y.Id };

        Assert.Equal(expected.OrderBy(t => t.x).ThenBy(t => t.y), query.ToList().OrderBy(t => t.x).ThenBy(t => t.y));
    }

    // ---------------------------------------------------------------------------------------------
    // Lifted comparisons follow C#: `a > b` over a null operand is false (not null), `a != lit` is true on a
    // null `a`, and NOT over either keeps that. A filter drops the compensation where null and false agree.
    // ---------------------------------------------------------------------------------------------

    private static readonly KnV[] Nullables =
        [new() { K = 1, V = 10 }, new() { K = 2, V = null }, new() { K = 3, V = 30 }, new() { K = 4, V = null }];

    [Fact]
    public void Lifted_Comparison_In_A_Projection_Is_False_On_Null()
    {
        using var df = DataFrame.From(Nullables);
        var query = df.AsQueryable<KnV>().Select(x => new { x.K, gt = x.V > 15, le = x.V <= 15, notGt = !(x.V > 15), eq = x.V == 10 });
        var expected = Nullables.Select(x => new { x.K, gt = x.V > 15, le = x.V <= 15, notGt = !(x.V > 15), eq = x.V == 10 });

        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void Negated_Lifted_Comparison_In_A_Filter_Keeps_Null_Rows()
    {
        using var df = DataFrame.From(Nullables);
        var notGt = df.AsQueryable<KnV>().Where(x => !(x.V > 15)).Select(x => x.K);
        var notEq = df.AsQueryable<KnV>().Where(x => x.V != 10).Select(x => x.K);
        var notEqNeg = df.AsQueryable<KnV>().Where(x => !(x.V == 10)).Select(x => x.K);

        Assert.Equal(Nullables.Where(x => !(x.V > 15)).Select(x => x.K), [.. notGt]);
        Assert.Equal(Nullables.Where(x => x.V != 10).Select(x => x.K), [.. notEq]);
        Assert.Equal(Nullables.Where(x => !(x.V == 10)).Select(x => x.K), [.. notEqNeg]);
    }

    [Fact]
    public void Lifted_Comparison_In_All_And_Count_Is_False_On_Null()
    {
        using var df = DataFrame.From(Nullables);
        var q = df.AsQueryable<KnV>();

        Assert.Equal(Nullables.All(x => x.V > 5), q.All(x => x.V > 5));
        Assert.Equal(Nullables.Count(x => !(x.V > 15)), q.Count(x => !(x.V > 15)));
    }

    [Fact]
    public void Filter_Keeps_Plain_Comparisons_Where_Null_And_False_Agree()
    {
        using var df = DataFrame.From(Nullables);
        var query = df.AsQueryable<KnV>().Where(x => x.V > 5 && (x.V == 10 || x.V >= 30)).Select(x => x.K);
        var plan = LogicalPlanOf(query);

        Assert.DoesNotContain("COALESCE", plan);
        Assert.DoesNotContain("<=>", plan);
        Assert.Equal(Nullables.Where(x => x.V > 5 && (x.V == 10 || x.V >= 30)).Select(x => x.K), [.. query]);
    }

    // ---------------------------------------------------------------------------------------------
    // A condition on the outer row inside a correlated subquery predicate is decorrelated, not a fallback:
    // `Any(y => p && q(x))` is `q(x) && Any(y => p)`.
    // ---------------------------------------------------------------------------------------------

    private static readonly KnV[] Outer =
        [new() { K = 1, V = 10 }, new() { K = 1, V = null }, new() { K = 2, V = 5 }, new() { K = 3, V = null }, new() { K = 4, V = 7 }];

    [Fact]
    public void Outer_Only_Condition_In_Any_Is_Hoisted()
    {
        using var o = DataFrame.From(Outer);
        using var i = DataFrame.From(Right);
        var inner = i.AsQueryable<Kv>();
        var any = o.AsQueryable<KnV>().Where(x => inner.Any(y => y.K == x.K && x.V != null)).Select(x => new { x.K, x.V });
        var notAny = o.AsQueryable<KnV>().Where(x => !inner.Any(y => y.K == x.K && x.V != null)).Select(x => new { x.K, x.V });
        var withTheta = o.AsQueryable<KnV>().Where(x => inner.Any(y => y.K == x.K && y.V > x.V && x.V > 6)).Select(x => new { x.K, x.V });

        Assert.False(IsFullFallback(any));
        Assert.False(IsFullFallback(notAny));
        Assert.False(IsFullFallback(withTheta));
        Assert.Equal(Outer.Where(x => Right.Any(y => y.K == x.K && x.V != null)).Select(x => new { x.K, x.V }), [.. any]);
        Assert.Equal(Outer.Where(x => !Right.Any(y => y.K == x.K && x.V != null)).Select(x => new { x.K, x.V }), [.. notAny]);
        Assert.Equal(Outer.Where(x => Right.Any(y => y.K == x.K && y.V > x.V && x.V > 6)).Select(x => new { x.K, x.V }), [.. withTheta]);
    }

    [Fact]
    public void Outer_Only_Condition_In_A_Correlated_Count_Is_Part_Of_The_Predicate()
    {
        using var o = DataFrame.From(Outer);
        using var i = DataFrame.From(Right);
        var inner = i.AsQueryable<Kv>();
        var query = o.AsQueryable<KnV>().Select(x => new { x.K, x.V, n = inner.Count(y => y.K == x.K && x.V != null) });
        var expected = Outer.Select(x => new { x.K, x.V, n = Right.Count(y => y.K == x.K && x.V != null) });

        Assert.False(IsFullFallback(query));
        Assert.Equal(expected, [.. query]);
    }

    // ---------------------------------------------------------------------------------------------
    // .NET string building reads null as the empty string (String.Concat / Format / Join), and Contains over
    // an in-memory collection matches a null item to a null element.
    // ---------------------------------------------------------------------------------------------

    public class Strs
    {
        public long Id { get; set; }
        public string A { get; set; }
        public string B { get; set; }
        public long? N { get; set; }
        public List<string> Tags { get; set; } = [];
    }

    private static readonly Strs[] StrRows =
    [
        new() { Id = 1, A = "x", B = null, N = 5, Tags = ["a", null, "b"] },
        new() { Id = 2, A = null, B = "y", N = null, Tags = ["c"] },
        new() { Id = 3, A = null, B = null, N = null, Tags = [null] },
    ];

    [Fact]
    public void String_Concatenation_Reads_Null_As_Empty()
    {
        using var df = DataFrame.From(StrRows);
        var query = df.AsQueryable<Strs>().Select(x => new
        {
            plus = x.A + x.B,
            mixed = x.A + "-" + x.N,
            concat = string.Concat(x.A, x.B),
            format = string.Format("{0}|{1}", x.A, x.B),
            interpolated = $"{x.A}:{x.N}",
            joinArgs = string.Join(",", new[] { x.A, x.B }),
            joinList = string.Join(",", x.Tags),
        });
        var expected = StrRows.Select(x => new
        {
            plus = x.A + x.B,
            mixed = x.A + "-" + x.N,
            concat = string.Concat(x.A, x.B),
            format = string.Format("{0}|{1}", x.A, x.B),
            interpolated = $"{x.A}:{x.N}",
            joinArgs = string.Join(",", [x.A, x.B]),
            joinList = string.Join(",", x.Tags),
        });

        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void Contains_Over_A_Collection_Matches_Null_To_Null()
    {
        using var df = DataFrame.From(StrRows);
        string[] withNull = ["x", null];
        string[] withoutNull = ["x"];
        var q = df.AsQueryable<Strs>();

        Assert.Equal(StrRows.Where(x => withNull.Contains(x.A)).Select(x => x.Id), [.. q.Where(x => withNull.Contains(x.A)).Select(x => x.Id)]);
        Assert.Equal(StrRows.Where(x => !withNull.Contains(x.A)).Select(x => x.Id), [.. q.Where(x => !withNull.Contains(x.A)).Select(x => x.Id)]);
        Assert.Equal(StrRows.Where(x => !withoutNull.Contains(x.A)).Select(x => x.Id), [.. q.Where(x => !withoutNull.Contains(x.A)).Select(x => x.Id)]);
        Assert.Equal(StrRows.Select(x => x.Tags.Contains(null)), [.. q.Select(x => x.Tags.Contains(null))]);
    }

    // ---------------------------------------------------------------------------------------------
    // Uncorrelated First / Single / ElementAt run inside the plan; a wrong row count raises LINQ's exception
    // while the query runs (not while it compiles), and OrDefault yields default(T).
    // ---------------------------------------------------------------------------------------------

    private static Exception Caught(Action action)
    {
        try { action(); return null; }
        catch (Exception e) { return e; }
    }

    private static void AssertSameFailure(Action linqToObjects, Action polars)
    {
        var expected = Caught(linqToObjects);
        var actual = Caught(polars);
        Assert.NotNull(expected);
        Assert.NotNull(actual);
        Assert.IsType(expected!.GetType(), actual);
        Assert.Equal(expected.Message, actual!.Message);
    }

    public record Pw(int Id, double X, double E, float F, string? S, int? N);

    private static readonly Pw[] Powers =
    [
        new(1, double.NegativeInfinity, 0.5, -2.5f, "a", 1), new(2, -0.0, 0.5, 1.1f, null, null), new(3, 1.1, 3, 3.3f, "b", 2),
        new(4, 7.77, 7, -0.0f, "a", null), new(5, double.NaN, 2, float.NegativeInfinity, "c", 1), new(6, -8, 1.0 / 3, 0.5f, "b", 3),
    ];

    /// <summary>
    /// Math.Pow is the C library's pow: the engine took a constant exponent of 0.5 as a square root ((-inf)^0.5 is +inf,
    /// (-0)^0.5 is +0) and small integer ones as repeated products, rounded at every step.
    /// </summary>
    [Fact]
    public void Math_Pow_Is_DotNets()
    {
        using var df = DataFrame.From(Powers);
        var q = df.AsQueryable<Pw>();
        static string Bits(IEnumerable<double> values) => string.Join(",", values.Select(v => BitConverter.DoubleToInt64Bits(v)));
        static string SingleBits(IEnumerable<float> values) => string.Join(",", values.Select(v => BitConverter.SingleToInt32Bits(v)));
        Assert.Equal(Bits(Powers.Select(x => Math.Pow(x.X, 0.5))), Bits(q.Select(x => Math.Pow(x.X, 0.5)).ToList()));
        foreach (var e in (double[])[2, 3, 5, 9, 0.25, -1, 1.0 / 3])
            Assert.Equal(Bits(Powers.Select(x => Math.Pow(x.X + 0.123, e))), Bits(q.Select(x => Math.Pow(x.X + 0.123, e)).ToList()));
        Assert.Equal(Bits(Powers.Select(x => Math.Pow(x.X, x.E))), Bits(q.Select(x => Math.Pow(x.X, x.E)).ToList()));
        Assert.Equal(SingleBits(Powers.Select(x => MathF.Pow(x.F, 0.5f))), SingleBits(q.Select(x => MathF.Pow(x.F, 0.5f)).ToList()));
        Assert.Equal(SingleBits(Powers.Select(x => MathF.Pow(x.F, 3f))), SingleBits(q.Select(x => MathF.Pow(x.F, 3f)).ToList()));
    }

    /// <summary>
    /// CountBy takes no null key, as LINQ: text or a nullable value that is null throws ArgumentNullException where the
    /// keys are read.
    /// </summary>
    [Fact]
    public void CountBy_Of_A_Null_Key_Throws()
    {
        using var df = DataFrame.From(Powers);
        var q = df.AsQueryable<Pw>();
        AssertSameFailure(() => Powers.CountBy(x => x.S).ToList(), () => q.CountBy(x => x.S).ToList());
        AssertSameFailure(() => Powers.CountBy(x => x.N).ToList(), () => q.CountBy(x => x.N).ToList());
        // A check is evaluated where its value is read (SEMANTICS.md, AssertCount): counting the keys reads none of them.
        Assert.Equal(4, q.CountBy(x => x.N).Count());
        Assert.Equal(Powers.Where(x => x.S != null).CountBy(x => x.S).ToList(), q.Where(x => x.S != null).CountBy(x => x.S).ToList());
        Assert.Equal(Powers.Where(x => x.N != null).CountBy(x => x.N).ToList(), q.Where(x => x.N != null).CountBy(x => x.N).ToList());
        Assert.Equal(Powers.CountBy(x => x.N ?? 0).ToList(), q.CountBy(x => x.N ?? 0).ToList());
    }

    public record Tx(int Id, string S);

    private static readonly Tx[] Texts = [new(1, "abc"), new(2, "de"), new(3, ""), new(4, "fghij"), new(5, "k")];

    /// <summary>
    /// Characters of a text: Take, TakeLast and Reverse keep them text (counted by its characters), Skip and Where make a
    /// list of them; each operator after them reads the form it has. Take(n).Count() read the text as a list and failed.
    /// </summary>
    [Fact]
    public void Characters_Of_A_Text_Are_Read_In_Their_Form()
    {
        using var df = DataFrame.From(Texts);
        var q = df.AsQueryable<Tx>();
        Assert.Equal(Texts.Select(x => x.S.Take(2).Count()).ToList(), q.Select(x => x.S.Take(2).Count()).ToList());
        Assert.Equal(Texts.Select(x => x.S.Take(3).Take(2).Count()).ToList(), q.Select(x => x.S.Take(3).Take(2).Count()).ToList());
        Assert.Equal(Texts.Select(x => x.S.TakeLast(2).Any()).ToList(), q.Select(x => x.S.TakeLast(2).Any()).ToList());
        Assert.Equal(Texts.Select(x => x.S.Skip(1).Take(2).Count()).ToList(), q.Select(x => x.S.Skip(1).Take(2).Count()).ToList());
        Assert.Equal(Texts.Select(x => x.S.Where(c => c != 'a').Count()).ToList(), q.Select(x => x.S.Where(c => c != 'a').Count()).ToList());
        Assert.Equal(Texts.Select(x => x.S.Take(2).Contains('e')).ToList(), q.Select(x => x.S.Take(2).Contains('e')).ToList());
        Assert.Equal(Texts.Where(x => x.S.Length > 0).Select(x => x.S.Take(3).Last()).ToList(), q.Where(x => x.S.Length > 0).Select(x => x.S.Take(3).Last()).ToList());
        Assert.Equal(Texts.Select(x => new string(x.S.Reverse().Take(2).ToArray())).ToList(), q.Select(x => new string(x.S.Reverse().Take(2).ToArray())).ToList());
        Assert.Equal(Texts.Select(x => x.S.Skip(1).Count()).ToList(), q.Select(x => x.S.Skip(1).Count()).ToList());
        Assert.Equal(Texts.Select(x => x.S.Skip(1).Contains('e')).ToList(), q.Select(x => x.S.Skip(1).Contains('e')).ToList());
        // Text kept as text is counted in the engine, without a callback.
        string plan = ((IQueryExplainable)q.Select(x => x.S.Take(2).Count())).Explain(true);
        Assert.Contains("len_chars", plan);
        Assert.DoesNotContain(".map(", plan);
    }

    public record KeyWithComputed(int A) { public int Twice => A * 2; }

    /// <summary>
    /// A property a key's record computes is no part of the key: a group reading it is refused with the fix (it read a column
    /// of the property's name and failed in the engine); the key's own parts, and the key whole, read as before.
    /// </summary>
    [Fact]
    public void A_Computed_Property_Of_A_Key_Is_Refused()
    {
        using var df = DataFrame.From(Texts);
        var q = df.AsQueryable<Tx>();
        var refusal = Assert.Throws<PolarsPushdownException>(() => q.GroupBy(x => new KeyWithComputed(x.Id % 2)).Select(g => new { g.Key.Twice, N = g.Count() }).ToList());
        Assert.Contains("g.Key.Twice is a property KeyWithComputed computes", refusal.Message);
        Assert.Equal(
            Texts.GroupBy(x => new KeyWithComputed(x.Id % 2)).Select(g => new { g.Key.A, N = g.Count() }).ToList(),
            q.GroupBy(x => new KeyWithComputed(x.Id % 2)).Select(g => new { g.Key.A, N = g.Count() }).ToList());
        Assert.Equal(
            Texts.GroupBy(x => new KeyWithComputed(x.Id % 2)).Select(g => g.Key.Twice).ToList(),
            q.GroupBy(x => new KeyWithComputed(x.Id % 2)).Select(g => g.Key).ToList().Select(k => k.Twice).ToList());
    }

    public record Wide(int Id, int K, string S, Guid G, int? O);

    private static readonly Wide[] Wides =
    [
        new(1, 1, "abc", new("11111111-2222-3333-4444-555555555555"), null),
        new(2, 1, "de", new("21111111-2222-3333-4444-555555555555"), 3),
        new(3, 2, "", new("31111111-2222-3333-4444-555555555555"), 1),
        new(4, 2, "fghij", new("41111111-2222-3333-4444-555555555555"), null),
        new(5, 3, "k", new("51111111-2222-3333-4444-555555555555"), 2),
    ];

    /// <summary>
    /// A tuple of more than seven elements holds the eighth on in its Rest, a tuple (`t.Item8` is `t.Rest.Item1`).
    /// ValueTuple.Create and Tuple.Create of eight read Rest.Item1 as Item1 (the wrong rows) and their rows failed to build;
    /// a nested `new ValueTuple<..., ValueTuple<...>>` failed to build its rows.
    /// </summary>
    [Fact]
    public void Tuples_Of_More_Than_Seven_Elements_Keep_The_Rest()
    {
        using var df = DataFrame.From(Wides);
        var q = df.AsQueryable<Wide>();
        Assert.Equal(
            Wides.Select(x => ValueTuple.Create(x.Id, x.K, x.S, x.Id, x.K, x.S, x.Id, x.K)).ToList(),
            q.Select(x => ValueTuple.Create(x.Id, x.K, x.S, x.Id, x.K, x.S, x.Id, x.K)).ToList());
        Assert.Equal(
            Wides.Select(x => Tuple.Create(x.Id, x.K, x.S, x.Id, x.K, x.S, x.Id, x.K)).ToList(),
            q.Select(x => Tuple.Create(x.Id, x.K, x.S, x.Id, x.K, x.S, x.Id, x.K)).ToList());
        Assert.Equal(
            Wides.Select(x => ValueTuple.Create(x.Id, x.K, x.S, x.Id, x.K, x.S, x.Id, x.K)).Where(t => t.Rest.Item1 > 1).Select(t => t.Item8 * 10 + t.Item1).ToList(),
            q.Select(x => ValueTuple.Create(x.Id, x.K, x.S, x.Id, x.K, x.S, x.Id, x.K)).Where(t => t.Rest.Item1 > 1).Select(t => t.Item8 * 10 + t.Item1).ToList());
        Assert.Equal(
            Wides.Select(x => new ValueTuple<int, int, string, int, int, string, int, ValueTuple<int, string>>(x.Id, x.K, x.S, x.Id, x.K, x.S, x.Id, new ValueTuple<int, string>(x.K, x.S))).ToList(),
            q.Select(x => new ValueTuple<int, int, string, int, int, string, int, ValueTuple<int, string>>(x.Id, x.K, x.S, x.Id, x.K, x.S, x.Id, new ValueTuple<int, string>(x.K, x.S))).ToList());
        Assert.Equal(
            Wides.Select(x => new ValueTuple<int, int, string, int, int, string, int, ValueTuple<int, string>>(x.Id, x.K, x.S, x.Id, x.K, x.S, x.Id, new ValueTuple<int, string>(x.K, x.S))).Where(t => t.Item8 > 1).Select(t => t.Item9).ToList(),
            q.Select(x => new ValueTuple<int, int, string, int, int, string, int, ValueTuple<int, string>>(x.Id, x.K, x.S, x.Id, x.K, x.S, x.Id, new ValueTuple<int, string>(x.K, x.S))).Where(t => t.Item8 > 1).Select(t => t.Item9).ToList());
    }

    /// <summary>
    /// Rows of a tuple of nine read from its flat columns, Item8 and Item9 after the seventh: the Rest is built of them.
    /// </summary>
    [Fact]
    public void A_Tuple_Of_Nine_Reads_Its_Rest_From_The_Columns_After_The_Seventh()
    {
        using var df = DataFrame.From<NineColumns>([new(1, 2, 3, 4, 5, 6, 7, 8, 9), new(9, 8, 7, 6, 5, 4, 3, 2, 1)]);
        var rows = df.AsEnumerable<ValueTuple<int, int, int, int, int, int, int, ValueTuple<int, int>>>().ToList();
        Assert.Equal(2, rows.Count);
        Assert.Equal((1, 2, 3, 4, 5, 6, 7, 8, 9), rows[0]);
        Assert.Equal((9, 8, 7, 6, 5, 4, 3, 2, 1), rows[1]);
    }

    public record NineColumns(int Item1, int Item2, int Item3, int Item4, int Item5, int Item6, int Item7, int Item8, int Item9);

    /// <summary>
    /// Min and Max of tuples are the first of the tuples sorted by their members, as Comparer&lt;T&gt;.Default orders them:
    /// value tuples (none throws), reference tuples (none is null), nulls in an element (least), texts, eight elements, and
    /// Max() of a sequence of tuples. They failed converting the engine's value.
    /// </summary>
    [Fact]
    public void Min_And_Max_Of_Tuples_Are_Those_Of_Linq_To_Objects()
    {
        using var df = DataFrame.From(Wides);
        var q = df.AsQueryable<Wide>();
        Assert.Equal(Wides.Max(x => ValueTuple.Create(x.K, x.Id)), q.Max(x => ValueTuple.Create(x.K, x.Id)));
        Assert.Equal(Wides.Min(x => ValueTuple.Create(x.K, x.S)), q.Min(x => ValueTuple.Create(x.K, x.S)));
        Assert.Equal(Wides.Min(x => ValueTuple.Create(x.S, x.Id)), q.Min(x => ValueTuple.Create(x.S, x.Id)));
        Assert.Equal(Wides.Min(x => ValueTuple.Create(x.O, x.Id)), q.Min(x => ValueTuple.Create(x.O, x.Id)));
        Assert.Equal(Wides.Max(x => ValueTuple.Create(x.O, x.Id)), q.Max(x => ValueTuple.Create(x.O, x.Id)));
        Assert.Equal(Wides.Max(x => Tuple.Create(x.K, x.S)), q.Max(x => Tuple.Create(x.K, x.S)));
        Assert.Equal(Wides.Select(x => ValueTuple.Create(x.K, x.S)).Max(), q.Select(x => ValueTuple.Create(x.K, x.S)).Max());
        Assert.Equal(
            Wides.Min(x => ValueTuple.Create(x.K, x.S, x.Id, x.K, x.K, x.K, x.K, -x.Id)),
            q.Min(x => ValueTuple.Create(x.K, x.S, x.Id, x.K, x.K, x.K, x.K, -x.Id)));
        Assert.Null(q.Where(x => x.Id > 99).Max(x => Tuple.Create(x.K, x.S)));
        Assert.Throws<InvalidOperationException>(() => q.Where(x => x.Id > 99).Max(x => ValueTuple.Create(x.K, x.Id)));
    }

    private static (int, int)? PairOf(int k) => k > 1 ? (k, k * 2) : null;

    private static Tuple<int, string> TupleOf(int k) => k > 1 ? Tuple.Create(k, "s") : null;

    /// <summary>
    /// A whole row that is bytes, or a tuple that may be missing (a method's `(int, int)?` or `Tuple&lt;int, string&gt;`, a
    /// conditional `(int, int)?`): the rows failed to build, finding no member named as the one column.
    /// </summary>
    [Fact]
    public void A_Whole_Row_Of_Bytes_Or_Of_A_Missing_Tuple_Is_Read()
    {
        using var df = DataFrame.From(Wides);
        var q = df.AsQueryable<Wide>();
        Assert.Equal(Wides.Select(x => x.G.ToByteArray()).ToList(), q.Select(x => x.G.ToByteArray()).ToList());
        Assert.Equal(Wides.Select(x => PairOf(x.K)).ToList(), q.Select(x => PairOf(x.K)).ToList());
        Assert.Equal(Wides.Select(x => TupleOf(x.K)).ToList(), q.Select(x => TupleOf(x.K)).ToList());
        Assert.Equal(
            Wides.Select(x => x.O == null ? (ValueTuple<int, int>?)null : new ValueTuple<int, int>(x.Id, x.O.Value)).ToList(),
            q.Select(x => x.O == null ? (ValueTuple<int, int>?)null : new ValueTuple<int, int>(x.Id, x.O.Value)).ToList());
    }

    private static void AssertInEngine(IQueryable query)
    {
        var report = ((IQueryExplainable)query).InspectPlan(true);
        Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection || report.HasUdf, report.FormatReport());
    }

    public record Moment(int Id, DateTime At, DateTimeOffset Instant, TimeOnly Time);

    private static readonly Moment[] Moments =
    [
        new(1, new(2024, 1, 2, 3, 4, 5, DateTimeKind.Utc), new(2024, 1, 2, 3, 4, 5, TimeSpan.Zero), new(3, 4, 5, 6)),
        new(2, new DateTime(1969, 12, 31, 23, 59, 59, 999, DateTimeKind.Utc).AddTicks(9990), new(1024, 7, 8, 9, 10, 11, TimeSpan.Zero), new(23, 59, 59, 999)),
        new(3, new(1, 1, 1, 0, 0, 0, DateTimeKind.Utc), new(9999, 12, 31, 23, 59, 59, TimeSpan.Zero), TimeOnly.MinValue),
        new(4, new(9999, 12, 31, 23, 59, 59, 999, DateTimeKind.Utc), new(1970, 1, 1, 0, 0, 0, TimeSpan.Zero), new(12, 0)),
    ];

    /// <summary>
    /// Ticks of a DateTime, a DateTimeOffset (its UTC ticks) and a TimeOnly, and a DateTimeOffset's DateTime, UtcDateTime
    /// and Offset (a UTC instant: its UTC clock, an offset of zero) run in the engine, before 1970 and at the ends of the
    /// range too. A Where reading them was refused; a Select computed them in .NET.
    /// </summary>
    [Fact]
    public void Ticks_And_The_Clock_Of_An_Instant_Run_In_The_Engine()
    {
        using var df = DataFrame.From(Moments);
        var q = df.AsQueryable<Moment>();
        var ticks = q.Select(x => new { x.Id, x.At.Ticks, Instant = x.Instant.Ticks, x.Instant.UtcTicks, Time = x.Time.Ticks });
        AssertInEngine(ticks);
        Assert.Equal(Moments.Select(x => new { x.Id, x.At.Ticks, Instant = x.Instant.Ticks, x.Instant.UtcTicks, Time = x.Time.Ticks }).ToList(), ticks.ToList());
        var clock = q.Select(x => new { x.Id, x.Instant.DateTime, x.Instant.UtcDateTime, x.Instant.Offset });
        AssertInEngine(clock);
        Assert.Equal(Moments.Select(x => new { x.Id, x.Instant.DateTime, x.Instant.UtcDateTime, x.Instant.Offset }).ToList(), clock.ToList());
        long epoch = DateTime.UnixEpoch.Ticks;
        Assert.Equal(Moments.Where(x => x.At.Ticks < epoch).Select(x => x.Id).ToList(), q.Where(x => x.At.Ticks < epoch).Select(x => x.Id).ToList());
        var noon = new DateTime(2000, 1, 1, 12, 0, 0);
        Assert.Equal(Moments.Where(x => x.Instant.DateTime > noon).Select(x => x.Id).ToList(), q.Where(x => x.Instant.DateTime > noon).Select(x => x.Id).ToList());
        Assert.Equal(Moments.Where(x => x.Instant.Offset == TimeSpan.Zero).Select(x => x.Id).ToList(), q.Where(x => x.Instant.Offset == TimeSpan.Zero).Select(x => x.Id).ToList());
    }

    public record Counts(int Id, int N, long L, uint U);

    private static readonly Counts[] Numbers = [new(1, 1, 1, 1), new(2, -5, 4_000_000_000L, 2), new(3, int.MaxValue - 1, -3, 7), new(4, 0, long.MinValue / 2, 0)];

    /// <summary>
    /// Checked integer arithmetic (`checked(x + 1)`, `-`, `*`, negation) of int, long and uint runs in the engine, computed
    /// wide and narrowed back: OverflowException where .NET throws, in a Where too, and not on a row a condition does not
    /// reach. It was refused in a Where and computed in .NET in a Select.
    /// </summary>
    [Fact]
    public void Checked_Arithmetic_Throws_Where_Net_Does()
    {
        using var df = DataFrame.From(Numbers);
        var q = df.AsQueryable<Counts>();
        var values = q.Select(x => new { A = checked(x.N + 1), B = checked(x.L * 2), C = checked(-x.N), D = checked(x.L - 5) });
        AssertInEngine(values);
        Assert.Equal(Numbers.Select(x => new { A = checked(x.N + 1), B = checked(x.L * 2), C = checked(-x.N), D = checked(x.L - 5) }).ToList(), values.ToList());
        Assert.Equal(Numbers.Where(x => x.N < 100 && checked(x.N * 2) > 0).Select(x => x.Id).ToList(), q.Where(x => x.N < 100 && checked(x.N * 2) > 0).Select(x => x.Id).ToList());
        Assert.Throws<OverflowException>(() => q.Where(x => checked(x.N + 2) > 0).Select(x => x.Id).ToList());
        Assert.Throws<OverflowException>(() => q.Select(x => checked(x.L * 3)).ToList());
        Assert.Throws<OverflowException>(() => q.Select(x => checked(x.U - 1)).ToList());
        Assert.Throws<OverflowException>(() => q.Select(x => checked(-(x.N - int.MaxValue - 2))).ToList());
        // The overflowing branch is not reached: nothing throws.
        Assert.Equal(
            Numbers.Where(x => (x.N > int.MaxValue - 1 ? checked(x.N + 2) : 0) == 0).Select(x => x.Id).ToList(),
            q.Where(x => (x.N > int.MaxValue - 1 ? checked(x.N + 2) : 0) == 0).Select(x => x.Id).ToList());
    }

    public record Shop(int Id, string Name);
    public record Sale(int Id, int ShopId);
    public record SaleShop(int Sale, int Shop);

    /// <summary>
    /// A member that cannot hold null read of a left join's missing element (`select k.Id`) fails naming what the query
    /// reads, not the column the engine made of it (`Id_right`), and says how to read it; LINQ to Objects throws
    /// NullReferenceException there.
    /// </summary>
    [Fact]
    public void A_member_of_a_missing_element_fails_naming_it()
    {
        using var sales = DataFrame.From<Sale>([new(1, 1), new(2, 9)]);
        using var shops = DataFrame.From<Shop>([new(1, "one")]);
        var q = sales.AsQueryable<Sale>();
        var y = shops.AsQueryable<Shop>();
        void Fails<T>(Func<IEnumerable<T>> run)
        {
            var e = Assert.Throws<InvalidOperationException>(() => run().ToList());
            Assert.StartsWith("`k.Id` has no value at row 1: `k` is the element of an outer join", e.Message);
            Assert.Contains("(`k == null ? 0 : k.Id`)", e.Message);
            Assert.Contains("(`(int?)k.Id`)", e.Message);
            Assert.Contains("cannot hold the null", e.InnerException!.Message);
        }
        Fails(() => from x in q join k in y on x.ShopId equals k.Id into ks from k in ks.DefaultIfEmpty() select k.Id);
        Fails(() => from x in q join k in y on x.ShopId equals k.Id into ks from k in ks.DefaultIfEmpty() select new { x.Id, KId = k.Id });
        Fails(() => from x in q join k in y on x.ShopId equals k.Id into ks from k in ks.DefaultIfEmpty() select k.Id + 1);
        Fails(() => from x in q join k in y on x.ShopId equals k.Id into ks from k in ks.DefaultIfEmpty() select new SaleShop(x.Id, k.Id));
        Fails(() => q.LeftJoin(y, x => x.ShopId, k => k.Id, (x, k) => k.Id));
        // Tested first, or read as nullable, it is LINQ to Objects' value.
        Assert.Equal([1, 0], (from x in q join k in y on x.ShopId equals k.Id into ks from k in ks.DefaultIfEmpty() select k == null ? 0 : k.Id).ToList());
        Assert.Equal([1, null], (from x in q join k in y on x.ShopId equals k.Id into ks from k in ks.DefaultIfEmpty() select (int?)k.Id).ToList());
    }

    /// <summary>
    /// A check over values of the query alone (`checked(big + 1)` of a captured `big`) throws only where a row computes it:
    /// over no rows there is nothing to compute, as in LINQ to Objects (the engine computed it once before it had rows).
    /// </summary>
    [Fact]
    public void A_check_of_constants_over_no_rows_does_not_throw()
    {
        int big = int.MaxValue;
        long wide = long.MaxValue;
        using var df = DataFrame.From(Numbers);
        var q = df.AsQueryable<Counts>();
        using var empty = DataFrame.From<Counts>([]);
        var none = empty.AsQueryable<Counts>();
        Assert.Empty(none.Select(x => checked(big + 1)).ToList());
        Assert.Empty(q.Where(x => x.Id > 100).Select(x => checked(big + 1)).ToList());
        Assert.Empty(none.Where(x => checked(big + 1) > 0).ToList());
        Assert.Empty(none.Select(x => checked(wide * 2)).ToList());
        Assert.Throws<OverflowException>(() => q.Select(x => checked(big + 1)).ToList());
        Assert.Throws<OverflowException>(() => q.Where(x => checked(big + 1) > 0).ToList());
        Assert.Throws<OverflowException>(() => q.Select(x => checked(wide * 2)).ToList());
        // In groups too: a group has rows.
        Assert.Throws<OverflowException>(() => q.GroupBy(x => x.Id % 2).Select(g => checked(g.Count() + big)).ToList());
    }

    /// <summary>
    /// DistinctBy and GroupBy by a key that holds a subquery run over rows holding the key beside them, the form of a
    /// projection's subquery; they fell back to LINQ to Objects.
    /// </summary>
    [Fact]
    public void Distinct_And_Groups_By_A_Subquery_Key()
    {
        using var lo = DataFrame.From(COuter);
        using var li = DataFrame.From(CInner);
        var o = lo.AsQueryable<CorrOuter>();
        var i = li.AsQueryable<CorrInner>();
        var distinct = o.DistinctBy(x => i.Count(y => y.K == x.K)).OrderBy(x => x.N).Select(x => x.N);
        AssertInEngine(distinct);
        Assert.Equal(COuter.DistinctBy(x => CInner.Count(y => y.K == x.K)).OrderBy(x => x.N).Select(x => x.N).ToList(), distinct.ToList());
        var groups = o.GroupBy(x => i.Count(y => y.K == x.K)).Select(g => new { g.Key, N = g.Count(), M = g.Max(x => x.N) }).OrderBy(g => g.Key);
        AssertInEngine(groups);
        Assert.Equal(COuter.GroupBy(x => CInner.Count(y => y.K == x.K)).Select(g => new { g.Key, N = g.Count(), M = g.Max(x => x.N) }).OrderBy(g => g.Key).ToList(), groups.ToList());
        Assert.Equal(
            COuter.GroupBy(x => CInner.Any(y => y.K == x.K), x => x.N).Select(g => new { g.Key, S = g.Sum() }).OrderBy(g => g.Key).ToList(),
            o.GroupBy(x => i.Any(y => y.K == x.K), x => x.N).Select(g => new { g.Key, S = g.Sum() }).OrderBy(g => g.Key).ToList());
    }

    /// <summary>
    /// Whole entities of joined rows listed per group (`g.Select(t => t.x).ToList()`), of either side, missing ones of a
    /// left join as null: each a struct of the entity, imploded. They fell back to LINQ to Objects.
    /// </summary>
    [Fact]
    public void Whole_Entities_Of_Joined_Rows_Are_Listed_Per_Group()
    {
        using var lo = DataFrame.From(COuter);
        using var li = DataFrame.From(CInner);
        var o = lo.AsQueryable<CorrOuter>();
        var i = li.AsQueryable<CorrInner>();
        static string Shown<T>(IEnumerable<T> rows, Func<T, string> text) => string.Join(";", rows.Select(r => r is null ? "null" : text(r)));
        static string OuterText(CorrOuter x) => $"{x.K}/{x.V}/{x.D}/{x.N}";
        static string InnerText(CorrInner y) => $"{y.K}/{y.V}/{y.D}";
        var outer = (from x in o join y in i on x.K equals y.K select new { x, y }).GroupBy(t => t.y.K).Select(g => new { g.Key, Xs = g.Select(t => t.x).ToList() }).OrderBy(g => g.Key);
        AssertInEngine(outer);
        Assert.Equal(
            (from x in COuter join y in CInner on x.K equals y.K select new { x, y }).GroupBy(t => t.y.K).Select(g => new { g.Key, Xs = Shown(g.Select(t => t.x), OuterText) }).OrderBy(g => g.Key).ToList(),
            outer.ToList().Select(g => new { g.Key, Xs = Shown(g.Xs, OuterText) }).ToList());
        var missing = (from x in o join y in i on x.K equals y.K into ys from y in ys.DefaultIfEmpty() select new { x, y }).GroupBy(t => t.x.K).Select(g => new { g.Key, Ys = g.Select(t => t.y).ToArray() }).OrderBy(g => g.Key);
        Assert.Equal(
            (from x in COuter join y in CInner on x.K equals y.K into ys from y in ys.DefaultIfEmpty() select new { x, y }).GroupBy(t => t.x.K).Select(g => new { g.Key, Ys = Shown(g.Select(t => t.y), InnerText) }).OrderBy(g => g.Key).ToList(),
            missing.ToList().Select(g => new { g.Key, Ys = Shown(g.Ys, InnerText) }).ToList());
    }

    private static (int, int) PairAlways(int k) => (k, k * 2);

    /// <summary>
    /// Steps after a tuple a method returns (a callback's struct): `p != null`, `p.Value.Item2`, `p.GetValueOrDefault().Item2`,
    /// ordering by it, Min and Max
    /// of it, and a member of the call itself in a Where, read the struct in the engine; only the call runs in .NET. They were
    /// refused (Max threw InvalidCastException).
    /// </summary>
    [Fact]
    public void Steps_After_A_Tuple_A_Method_Returns_Read_Its_Struct()
    {
        using var df = DataFrame.From(Wides);
        var q = df.AsQueryable<Wide>();
        static void NoClientStep(IQueryable query)
        {
            var report = ((IQueryExplainable)query).InspectPlan(true);
            Assert.False(report.IsFullFallback || report.HasClientPredicates || report.HasClientProjection, report.FormatReport());
        }
        var present = q.Select(x => PairOf(x.K)).Where(p => p != null).Select(p => p.Value.Item2);
        NoClientStep(present);
        Assert.Equal(Wides.Select(x => PairOf(x.K)).Where(p => p != null).Select(p => p.Value.Item2).ToList(), present.ToList());
        var ordered = q.Select(x => PairOf(x.K)).Where(p => p.HasValue).OrderByDescending(p => p.Value).Select(p => p.Value.Item1);
        NoClientStep(ordered);
        Assert.Equal(Wides.Select(x => PairOf(x.K)).Where(p => p.HasValue).OrderByDescending(p => p.Value).Select(p => p.Value.Item1).ToList(), ordered.ToList());
        var tuples = q.Select(x => TupleOf(x.K)).Where(t => t != null).Select(t => t.Item1 * 10);
        NoClientStep(tuples);
        Assert.Equal(Wides.Select(x => TupleOf(x.K)).Where(t => t != null).Select(t => t.Item1 * 10).ToList(), tuples.ToList());
        var inline = q.Where(x => PairAlways(x.K).Item1 > 1).Select(x => x.Id);
        NoClientStep(inline);
        Assert.Equal(Wides.Where(x => PairAlways(x.K).Item1 > 1).Select(x => x.Id).ToList(), inline.ToList());
        var defaults = q.Select(x => PairOf(x.K)).Select(p => p.GetValueOrDefault().Item2);
        NoClientStep(defaults);
        Assert.Equal(Wides.Select(x => PairOf(x.K)).Select(p => p.GetValueOrDefault().Item2).ToList(), defaults.ToList());
        Assert.Equal(Wides.Max(x => PairOf(x.K)), q.Max(x => PairOf(x.K)));
        Assert.Equal(Wides.Min(x => PairOf(x.K)), q.Min(x => PairOf(x.K)));
        Assert.Equal(Wides.Max(x => TupleOf(x.K)), q.Max(x => TupleOf(x.K)));
        Assert.Null(q.Where(x => x.Id > 99).Max(x => PairOf(x.K)));
    }

    public enum Hue { Red = 0, Blue = 5, Green = 2 }

    public record Painted(int Id, int K, Hue H);

    public record Holder(Painted A, Painted? C);

    private static readonly Painted[] Paints = [new(1, 2, Hue.Blue), new(2, 0, Hue.Red), new(3, 2, Hue.Green)];

    /// <summary>
    /// An object with an enum member, missing in a row the query builds (`new Holder(x, null)`): its null is typed as the struct
    /// the object is (an Enum field and all), so its members read as null and it can be tested, joined on and read whole. The
    /// null had no type: reading a member failed in the engine ("struct.field operation not supported for dtype null").
    /// </summary>
    [Fact]
    public void A_Missing_Object_With_An_Enum_Member_Is_A_Typed_Null()
    {
        using var df = DataFrame.From(Paints);
        var q = df.AsQueryable<Painted>();
        var members = q.Select(x => new Holder(x, null)).Select(r => new { r.A.Id, C = r.C == null ? (int?)null : r.C.K, H = r.C == null ? (Hue?)null : r.C.H });
        Assert.Equal(Paints.Select(x => new Holder(x, null)).Select(r => new { r.A.Id, C = r.C == null ? (int?)null : r.C.K, H = r.C == null ? (Hue?)null : r.C.H }).ToList(), members.ToList());
        var joined = q.Select(x => new Holder(x, null)).Join(q, r => r.C == null ? (int?)null : r.C.K, z => (int?)z.K, (r, z) => new Holder(r.A, z));
        Assert.Equal(Paints.Select(x => new Holder(x, null)).Join(Paints, r => r.C == null ? (int?)null : r.C.K, z => (int?)z.K, (r, z) => new Holder(r.A, z)).ToList(), joined.ToList());
        var ordered = q.Select(x => new Holder(x, null)).OrderBy(r => r.C == null ? -1 : r.C.Id).ThenByDescending(r => r.A.Id);
        Assert.Equal(Paints.Select(x => new Holder(x, null)).OrderBy(r => r.C == null ? -1 : r.C.Id).ThenByDescending(r => r.A.Id).ToList(), ordered.ToList());
        var left = from x in q join z in q on x.K equals z.Id into zs from z in zs.DefaultIfEmpty() select new Holder(x, z);
        Assert.Equal((from x in Paints join z in Paints on x.K equals z.Id into zs from z in zs.DefaultIfEmpty() select new Holder(x, z)).ToList(), left.Select(r => new Holder(r.A, r.C == null ? null : r.C)).ToList());
    }

    private static readonly Painted Unpainted = new(-1, 9, Hue.Green);

    /// <summary>
    /// One of two objects, one an entity rows of a record hold (`r.A`), the other an object given (a static field) or built
    /// in place, where the rows may be missing (the outer side of a RightJoin): a struct either way. The held entity was not
    /// taken for an object, so the choice was refused, and every step after it.
    /// </summary>
    [Fact]
    public void A_Held_Entity_Or_A_Given_Object_Is_Chosen_In_The_Engine()
    {
        using var df = DataFrame.From(Paints);
        var q = df.AsQueryable<Painted>();
        var given = q.Select(x => new Holder(x, null)).RightJoin(q, r => r.A.K, z => z.Id, (r, z) => new Holder(r == null ? Unpainted : r.A, z)).Where(r => r.A.K > 0);
        AssertInEngine(given);
        Assert.Equal(Paints.Select(x => new Holder(x, null)).RightJoin(Paints, r => r.A.K, z => z.Id, (r, z) => new Holder(r == null ? Unpainted : r.A, z)).Where(r => r.A.K > 0).ToList(), given.ToList());
        var built = q.Select(x => new Holder(x, null)).RightJoin(q, r => r.A.K, z => z.Id, (r, z) => new Holder(z.H == Hue.Red ? new Painted(0, 0, Hue.Blue) : r.A, z)).Where(r => r.C != null);
        AssertInEngine(built);
        Assert.Equal(Paints.Select(x => new Holder(x, null)).RightJoin(Paints, r => r.A.K, z => z.Id, (r, z) => new Holder(z.H == Hue.Red ? new Painted(0, 0, Hue.Blue) : r?.A!, z)).Where(r => r.C != null).ToList(), built.ToList());
    }

    /// <summary>The query with each query a closure holds embedded as a constant, as F# quotations and expression builders embed one.</summary>
    private static IQueryable<T> Embedded<T>(IQueryable<T> query) =>
        query.Provider.CreateQuery<T>(new QueryEmbedder().Visit(query.Expression));

    private sealed class QueryEmbedder : System.Linq.Expressions.ExpressionVisitor
    {
        protected override System.Linq.Expressions.Expression VisitMember(System.Linq.Expressions.MemberExpression node) =>
            node.Expression is System.Linq.Expressions.ConstantExpression closure && typeof(IQueryable).IsAssignableFrom(node.Type)
                ? System.Linq.Expressions.Expression.Constant(((System.Reflection.FieldInfo)node.Member).GetValue(closure.Value))
                : base.VisitMember(node);
    }

    /// <summary>
    /// A query of a table embedded as a constant inside a lambda (F#, expression builders), the first rows of it for each row:
    /// its own operators (a Where, a Concat, a Select) were dropped and the root table read instead, silently. As written in
    /// place, it runs in the engine.
    /// </summary>
    [Fact]
    public void An_Embedded_Query_Keeps_Its_Operators()
    {
        using var lo = DataFrame.From(COuter);
        using var li = DataFrame.From(CInner);
        var o = lo.AsQueryable<CorrOuter>();
        var i = li.AsQueryable<CorrInner>();
        IQueryable<CorrInner> chosen = i.Where(y => y.V != null), doubled = i.Concat(i), scaled = i.Select(y => new CorrInner { K = y.K, V = y.V * 10, D = y.D });
        IQueryable<CorrInner> chosenRef = CInner.AsQueryable().Where(y => y.V != null), doubledRef = CInner.AsQueryable().Concat(CInner), scaledRef = CInner.AsQueryable().Select(y => new CorrInner { K = y.K, V = y.V * 10, D = y.D });
        foreach (var (inner, reference) in new[] { (chosen, chosenRef), (doubled, doubledRef), (scaled, scaledRef) })
        {
            var first = Embedded(o.SelectMany(x => inner.Where(y => y.K == x.K).OrderByDescending(y => y.V).ThenBy(y => y.D).Take(1), (x, y) => new { x.N, y.V }));
            AssertInEngine(first);
            Assert.Equal(
                COuter.AsQueryable().SelectMany(x => reference.Where(y => y.K == x.K).OrderByDescending(y => y.V).ThenBy(y => y.D).Take(1), (x, y) => new { x.N, y.V }).ToList(),
                first.ToList());
        }
    }

    /// <summary>First, Last and the least or greatest value tuple of no rows throw .NET's message.</summary>
    [Fact]
    public void No_Rows_Throw_The_Message_Of_Linq()
    {
        using var df = DataFrame.From(Numbers);
        var none = df.AsQueryable<Counts>().Where(x => x.Id > 99);
        Assert.Equal("Sequence contains no elements", Assert.Throws<InvalidOperationException>(() => none.First()).Message);
        Assert.Equal("Sequence contains no elements", Assert.Throws<InvalidOperationException>(() => none.Max(x => ValueTuple.Create(x.N, x.Id))).Message);
    }

    public class PlainPoint { public int A { get; set; } }

    public record PointRecord(int A);

    /// <summary>
    /// Contains over elements of a class that keeps object's Equals compares references, which the query's new objects never
    /// match: refused, with the fix. A record, an anonymous object or a comparer compare values.
    /// </summary>
    [Fact]
    public void Contains_Of_Objects_Compared_By_Reference_Is_Refused()
    {
        using var df = DataFrame.From(Powers);
        var q = df.AsQueryable<Pw>();
        var refusal = Assert.Throws<PolarsPushdownException>(() => q.Select(x => new PlainPoint { A = x.Id }).Contains(new PlainPoint { A = 2 }));
        Assert.Contains("by reference", refusal.Message);
        Assert.Contains("record", refusal.Message);
        Assert.True(q.Select(x => new PointRecord(x.Id)).Contains(new PointRecord(2)));
        Assert.False(q.Select(x => new PointRecord(x.Id)).Contains(new PointRecord(9)));
        Assert.True(q.Select(x => new { A = x.Id }).Contains(new { A = 2 }));
    }

    /// <summary>
    /// A part that reads no row is computed in .NET before the query runs. One that throws there (`float.Parse("Ab")`)
    /// stays a step in .NET; where that step cannot run in .NET (a Take after it), the refusal says what threw.
    /// </summary>
    [Fact]
    public void A_Constant_That_Throws_Is_Named_In_The_Refusal()
    {
        using var df = DataFrame.From(Powers);
        var q = df.AsQueryable<Pw>();
        var refusal = Assert.Throws<PolarsPushdownException>(() => q.Select(x => float.Parse("Ab")).Take(4).ToList());
        Assert.Contains("Parse(\"Ab\")' reads no row", refusal.Message);
        Assert.Contains("FormatException", refusal.Message);
        Assert.Empty(q.Where(x => x.Id > 99).Select(x => float.Parse("Ab")).ToList());
    }

    [Fact]
    public void Single_First_And_ElementAt_In_A_Filter_Are_Plan_Joins()
    {
        using var f = DataFrame.From(Facts);
        using var o = DataFrame.From(Others);
        var others = o.AsQueryable<Kv>();
        var single = f.AsQueryable<Kv>().Where(x => x.V > others.Single(y => y.K == 8).V).Select(x => x.K);
        var first = f.AsQueryable<Kv>().Where(x => x.V < others.OrderBy(y => y.V).First().V).Select(x => x.K);
        var elementAt = f.AsQueryable<Kv>().Where(x => x.V < others.Select(y => y.V).ElementAt(1)).Select(x => x.K);

        AssertScalarIsPlanned(single);
        AssertScalarIsPlanned(first);
        AssertScalarIsPlanned(elementAt);
        Assert.Equal(Facts.Where(x => x.V > Others.Single(y => y.K == 8).V).Select(x => x.K), [.. single]);
        Assert.Equal(Facts.Where(x => x.V < Others.OrderBy(y => y.V).First().V).Select(x => x.K), [.. first]);
        Assert.Equal(Facts.Where(x => x.V < Others.Select(y => y.V).ElementAt(1)).Select(x => x.K), [.. elementAt]);
    }

    [Fact]
    public void Wrong_Row_Count_Raises_The_Linq_Exception_When_The_Query_Runs()
    {
        using var f = DataFrame.From(Facts);
        using var o = DataFrame.From(Others);
        var others = o.AsQueryable<Kv>();
        var q = f.AsQueryable<Kv>();

        var none = q.Where(x => x.V > others.Single(y => y.K == 99).V).Select(x => x.K);
        var many = q.Where(x => x.V > others.Single(y => y.K > 7).V).Select(x => x.K);
        var manyNoPredicate = q.Where(x => x.V > others.Select(y => y.V).Single()).Select(x => x.K);
        var firstNone = q.Where(x => x.V > others.First(y => y.K == 99).V).Select(x => x.K);
        var orDefaultMany = q.Where(x => x.V > others.Select(y => y.V).SingleOrDefault()).Select(x => x.K);
        var outOfRange = q.Where(x => x.V > others.Select(y => y.V).ElementAt(5)).Select(x => x.K);

        // Compiling (Explain) does not run the subquery.
        Assert.Matches(PlannedScalarColumn, LogicalPlanOf(none));

        AssertSameFailure(() => Facts.Where(x => x.V > Others.Single(y => y.K == 99).V).ToList(), () => none.ToList());
        AssertSameFailure(() => Facts.Where(x => x.V > Others.Single(y => y.K > 7).V).ToList(), () => many.ToList());
        AssertSameFailure(() => Facts.Where(x => x.V > Others.Select(y => y.V).Single()).ToList(), () => manyNoPredicate.ToList());
        AssertSameFailure(() => Facts.Where(x => x.V > Others.First(y => y.K == 99).V).ToList(), () => firstNone.ToList());
        AssertSameFailure(() => Facts.Where(x => x.V > Others.Select(y => y.V).SingleOrDefault()).ToList(), () => orDefaultMany.ToList());
        AssertSameFailure(() => Facts.Where(x => x.V > Others.Select(y => y.V).ElementAt(5)).ToList(), () => outOfRange.ToList());
    }

    [Fact]
    public void OrDefault_Over_No_Rows_Is_The_Default_Value()
    {
        using var f = DataFrame.From(Facts);
        using var o = DataFrame.From(Others);
        var others = o.AsQueryable<Kv>();
        var q = f.AsQueryable<Kv>();

        var first = q.Where(x => x.V > others.Where(y => y.K == 99).Select(y => y.V).FirstOrDefault()).Select(x => x.K);
        var single = q.Where(x => x.V > others.Where(y => y.K == 99).Select(y => y.V).SingleOrDefault()).Select(x => x.K);
        var elementAt = q.Where(x => x.V > others.Select(y => y.V).ElementAtOrDefault(7)).Select(x => x.K);

        AssertScalarIsPlanned(first);
        Assert.Equal(Facts.Where(x => x.V > Others.Where(y => y.K == 99).Select(y => y.V).FirstOrDefault()).Select(x => x.K), [.. first]);
        Assert.Equal(Facts.Where(x => x.V > Others.Where(y => y.K == 99).Select(y => y.V).SingleOrDefault()).Select(x => x.K), [.. single]);
        Assert.Equal(Facts.Where(x => x.V > Others.Select(y => y.V).ElementAtOrDefault(7)).Select(x => x.K), [.. elementAt]);
    }

    [Fact]
    public void Last_Reads_The_Row_Order_And_Raises_On_No_Rows()
    {
        using var f = DataFrame.From(Facts);
        using var o = DataFrame.From(Others);
        var others = o.AsQueryable<Kv>();
        var q = f.AsQueryable<Kv>();

        var last = q.Where(x => x.V < others.Last().V).Select(x => x.K);
        var lastMatching = q.Where(x => x.V > others.Last(y => y.V < 100).V).Select(x => x.K);
        // Groups keep first-appearance order (LINQ), so the last group key is that of the last new key.
        var lastGroup = q.Where(x => x.K == others.GroupBy(y => y.K - 5).Select(g => g.Key).Last()).Select(x => x.K);
        var orDefault = q.Where(x => x.V > others.Where(y => y.K == 99).Select(y => y.V).LastOrDefault()).Select(x => x.K);
        var none = q.Where(x => x.V > others.Last(y => y.K == 99).V).Select(x => x.K);

        AssertScalarIsPlanned(last);
        AssertScalarIsPlanned(lastGroup);
        Assert.Equal(Facts.Where(x => x.V < Others.Last().V).Select(x => x.K), [.. last]);
        Assert.Equal(Facts.Where(x => x.V > Others.Last(y => y.V < 100).V).Select(x => x.K), [.. lastMatching]);
        Assert.Equal(Facts.Where(x => x.K == Others.GroupBy(y => y.K - 5).Select(g => g.Key).Last()).Select(x => x.K), [.. lastGroup]);
        Assert.Equal(Facts.Where(x => x.V > Others.Where(y => y.K == 99).Select(y => y.V).LastOrDefault()).Select(x => x.K), [.. orDefault]);
        AssertSameFailure(() => Facts.Where(x => x.V > Others.Last(y => y.K == 99).V).ToList(), () => none.ToList());
    }

    // ---------------------------------------------------------------------------------------------
    // .NET floating semantics (double, float, Half): a comparison involving NaN is false (`!=` true), ordering
    // puts NaN before every number (after null), and Min is NaN as soon as one value is NaN.
    // ---------------------------------------------------------------------------------------------

    public class Floats
    {
        public long Id { get; set; }
        public double? D { get; set; }
        public double? E { get; set; }
        public float F { get; set; }
        public Half? H { get; set; }
    }

    private static readonly Floats[] FloatRows =
    [
        new() { Id = 1, D = double.NaN, E = double.NaN, F = float.NaN, H = Half.NaN },
        new() { Id = 2, D = double.NaN, E = 1.0, F = 2f, H = (Half)2 },
        new() { Id = 3, D = 1.0, E = null, F = 7f, H = null },
        new() { Id = 4, D = null, E = double.NaN, F = float.NaN, H = (Half)7 },
        new() { Id = 5, D = 7.0, E = 7.0, F = 0.5f, H = (Half)0.5 },
    ];

    [Fact]
    public void Comparisons_Involving_NaN_Follow_DotNet()
    {
        using var df = DataFrame.From(FloatRows);
        var query = df.AsQueryable<Floats>().Select(x => new
        {
            x.Id,
            eq = x.D == x.E, ne = x.D != x.E, lt = x.D < x.E, le = x.D <= x.E, gt = x.D > x.E, ge = x.D >= x.E,
            gtLit = x.D > 5.0, ltLit = x.D < 5.0, eqNaN = x.D == double.NaN,
            fGt = x.F > 1f, fLe = x.F <= 1f, hGt = x.H > (Half)1, hEq = x.H == x.H,
        });
        var expected = FloatRows.Select(x => new
        {
            x.Id,
            eq = x.D == x.E, ne = x.D != x.E, lt = x.D < x.E, le = x.D <= x.E, gt = x.D > x.E, ge = x.D >= x.E,
            gtLit = x.D > 5.0, ltLit = x.D < 5.0, eqNaN = x.D == double.NaN,
            fGt = x.F > 1f, fLe = x.F <= 1f, hGt = x.H > (Half)1, hEq = x.H == x.H,
        });

        Assert.Equal(expected, [.. query]);
        Assert.Equal(FloatRows.Where(x => x.D > 5.0).Select(x => x.Id), [.. df.AsQueryable<Floats>().Where(x => x.D > 5.0).Select(x => x.Id)]);
        Assert.Equal(FloatRows.Where(x => x.D != x.E).Select(x => x.Id), [.. df.AsQueryable<Floats>().Where(x => x.D != x.E).Select(x => x.Id)]);
        Assert.Equal(FloatRows.Where(x => x.H > (Half)1).Select(x => x.Id), [.. df.AsQueryable<Floats>().Where(x => x.H > (Half)1).Select(x => x.Id)]);
    }

    [Fact]
    public void Ordering_Puts_NaN_Before_Numbers_After_Null()
    {
        using var df = DataFrame.From(FloatRows);
        var q = df.AsQueryable<Floats>();

        Assert.Equal(FloatRows.OrderBy(x => x.D).ThenBy(x => x.Id).Select(x => x.Id), [.. q.OrderBy(x => x.D).ThenBy(x => x.Id).Select(x => x.Id)]);
        Assert.Equal(FloatRows.OrderByDescending(x => x.D).ThenBy(x => x.Id).Select(x => x.Id), [.. q.OrderByDescending(x => x.D).ThenBy(x => x.Id).Select(x => x.Id)]);
        Assert.Equal(FloatRows.OrderBy(x => x.F).Select(x => x.Id), [.. q.OrderBy(x => x.F).Select(x => x.Id)]);
        Assert.Equal(FloatRows.OrderByDescending(x => x.H).Select(x => x.Id), [.. q.OrderByDescending(x => x.H).Select(x => x.Id)]);
        Assert.Equal(
            FloatRows.GroupBy(x => x.D).Select(g => new { g.Key, n = g.Count() }).OrderBy(r => r.Key),
            [.. q.GroupBy(x => x.D).Select(g => new { g.Key, n = g.Count() }).OrderBy(r => r.Key)]);
    }

    [Fact]
    public void Min_Is_NaN_When_A_Value_Is_NaN()
    {
        using var df = DataFrame.From(FloatRows);
        var q = df.AsQueryable<Floats>();

        Assert.Equal(FloatRows.Min(x => x.D), q.Min(x => x.D));
        Assert.Equal(FloatRows.Max(x => x.D), q.Max(x => x.D));
        Assert.Equal(FloatRows.Where(x => x.Id > 2).Min(x => x.D), q.Where(x => x.Id > 2).Min(x => x.D));
        Assert.Equal(
            FloatRows.GroupBy(x => x.Id % 2).Select(g => new { g.Key, min = g.Min(x => x.F), max = g.Max(x => x.F) }).OrderBy(r => r.Key),
            [.. q.GroupBy(x => x.Id % 2).Select(g => new { g.Key, min = g.Min(x => x.F), max = g.Max(x => x.F) }).OrderBy(r => r.Key)]);
    }

    [Fact]
    public void Group_Sequence_Ordering_Places_Null_And_NaN_As_Linq()
    {
        using var df = DataFrame.From(FloatRows);
        var query = df.AsQueryable<Floats>().GroupBy(x => x.Id % 2).Select(g => new
        {
            g.Key,
            asc = g.OrderBy(x => x.D).Select(x => x.Id).First(),
            desc = g.OrderByDescending(x => x.D).Select(x => x.Id).First(),
            lowest = g.Select(x => x.F).Order().First(),
        }).OrderBy(r => r.Key);
        var expected = FloatRows.GroupBy(x => x.Id % 2).Select(g => new
        {
            g.Key,
            asc = g.OrderBy(x => x.D).Select(x => x.Id).First(),
            desc = g.OrderByDescending(x => x.D).Select(x => x.Id).First(),
            lowest = g.Select(x => x.F).Order().First(),
        }).OrderBy(r => r.Key);

        Assert.Equal(expected, [.. query]);
    }

    [Fact]
    public void MinBy_And_MaxBy_Treat_NaN_As_The_Least_Key()
    {
        using var df = DataFrame.From(FloatRows);
        var q = df.AsQueryable<Floats>();

        Assert.Equal(FloatRows.MinBy(x => x.D)!.Id, q.MinBy(x => x.D)!.Id);
        Assert.Equal(FloatRows.MaxBy(x => x.D)!.Id, q.MaxBy(x => x.D)!.Id);
        Assert.Equal(FloatRows.MinBy(x => x.F)!.Id, q.MinBy(x => x.F)!.Id);
        Assert.Equal(FloatRows.MaxBy(x => x.H)!.Id, q.MaxBy(x => x.H)!.Id);
    }

    [Fact]
    public void Window_Ordering_Places_Null_And_NaN_As_Linq()
    {
        using var df = DataFrame.From(FloatRows);
        var query = df.AsQueryable<Floats>().Select(x => new { x.Id, running = x.Id.CumSum().Over(1, x.D) });
        // The running sum of Id in LINQ order of D (null, NaN, numbers), read back per row.
        var ordered = FloatRows.OrderBy(x => x.D).ToList();
        var running = ordered.Select((x, i) => (x.Id, sum: ordered.Take(i + 1).Sum(y => y.Id))).ToDictionary(t => t.Id, t => t.sum);

        Assert.Equal(FloatRows.Select(x => new { x.Id, running = running[x.Id] }), [.. query]);
    }

    // ---------------------------------------------------------------------------------------------
    // .NET arithmetic: `/` over integers and `%` over any number truncate toward zero (the engine floors),
    // and decimal division keeps 18 fractional digits (not the dividend's scale).
    // ---------------------------------------------------------------------------------------------

    public class Nums
    {
        public long Id { get; set; }
        public int I { get; set; }
        public int J { get; set; }
        public long? L { get; set; }
        public double D { get; set; }
        public decimal M { get; set; }
    }

    private static readonly Nums[] NumRows =
    [
        new() { Id = 1, I = -7, J = 2, L = -9, D = -7.5, M = 2.5m },
        new() { Id = 2, I = 7, J = -2, L = null, D = 7.5, M = -1.125m },
        new() { Id = 3, I = -8, J = -3, L = 9, D = -0.5, M = 0.125m },
        new() { Id = 4, I = 0, J = 5, L = -1, D = 4.0, M = 10m },
    ];

    [Fact]
    public void Integer_Division_And_Remainder_Truncate_Toward_Zero()
    {
        using var df = DataFrame.From(NumRows);
        var query = df.AsQueryable<Nums>().Select(x => new
        {
            x.Id, div = x.I / x.J, rem = x.I % x.J, divLit = x.I / 3, remLit = x.I % 3, ldiv = x.L / 2, lrem = x.L % 4,
            drem = x.D % 2.0, scaled = x.I / x.J * 1.0,
        });
        var expected = NumRows.Select(x => new
        {
            x.Id, div = x.I / x.J, rem = x.I % x.J, divLit = x.I / 3, remLit = x.I % 3, ldiv = x.L / 2, lrem = x.L % 4,
            drem = x.D % 2.0, scaled = x.I / x.J * 1.0,
        });

        Assert.Equal(expected, query.ToList());
        Assert.Equal(NumRows.Where(x => x.I % 2 == -1).Select(x => x.Id), df.AsQueryable<Nums>().Where(x => x.I % 2 == -1).Select(x => x.Id).ToList());
    }

    [Fact]
    public void Decimal_Division_Keeps_Eighteen_Fractional_Digits()
    {
        using var df = DataFrame.From(NumRows);
        var result = df.AsQueryable<Nums>().Select(x => x.M / 3).ToList();

        Assert.Equal(NumRows.Select(x => Math.Round(x.M / 3, 18)), result);
    }

    // Contract: native string order is ordinal (code point), not culture.
    [Fact]
    public void Strings_Order_And_Compare_Ordinally()
    {
        Text2[] rows = [new() { Id = 1, S = "äpfel", T = "zebra" }, new() { Id = 2, S = "apple", T = "Apple" }, new() { Id = 3, S = "Banana", T = "banana" }];
        using var df = DataFrame.From(rows);
        var q = df.AsQueryable<Text2>();

        Assert.Equal(rows.OrderBy(x => x.S, StringComparer.Ordinal).Select(x => x.Id), q.OrderBy(x => x.S).Select(x => x.Id).ToList());
        Assert.Equal(rows.Select(x => Math.Sign(string.CompareOrdinal(x.S, x.T))), q.Select(x => x.S.CompareTo(x.T)).ToList());
    }

    public class Text2
    {
        public long Id { get; set; }
        public string S { get; set; } = "";
        public string T { get; set; } = "";
    }

    // ---------------------------------------------------------------------------------------------
    // C# short-circuit evaluation: a UDF on the right of `&&` / `||` / `??`, or in a `?:` branch, runs only on
    // the rows that reach it, so a guard such as `x.S != null && F(x.S)` protects the function.
    // ---------------------------------------------------------------------------------------------

    public class Guarded
    {
        public long Id { get; set; }
        public string S { get; set; }
        public int N { get; set; }
    }

    private static readonly Guarded[] GuardedRows =
        [new() { Id = 1, S = "1ab", N = 5 }, new() { Id = 2, S = null, N = 0 }, new() { Id = 3, S = "", N = 2 }, new() { Id = 4, S = "x", N = -1 }];

    public static bool StartsWithDigit(string s) => char.IsDigit(s[0]);
    public static int Hundredth(int n) => 100 / n;
    public static string Third(string s) => s.Substring(2, 1);
    public static string NullFor(int n) => n > 0 ? null : "neg";

    [Fact]
    public void Udfs_Never_See_Rows_A_Filter_Beneath_Removed()
    {
        // Hundredth throws for N = 0: the rows with it are filtered out before the UDF's filter or projection.
        using var df = DataFrame.From(GuardedRows);
        var q = df.AsQueryable<Guarded>();

        Assert.Equal(
            GuardedRows.Where(x => x.N != 0).Where(x => Hundredth(x.N) > 10).Select(x => x.Id),
            q.Where(x => x.N != 0).Where(x => Hundredth(x.N) > 10).Select(x => x.Id).ToList());
        Assert.Equal(
            GuardedRows.Where(x => x.N != 0).Select(x => new { x.Id, H = Hundredth(x.N) }).Where(x => x.H > 10).Select(x => x.Id),
            q.Where(x => x.N != 0).Select(x => new { x.Id, H = Hundredth(x.N) }).Where(x => x.H > 10).Select(x => x.Id).ToList());
    }

    [Fact]
    public void Udfs_Run_Only_Where_Short_Circuit_Evaluation_Reaches_Them()
    {
        using var df = DataFrame.From(GuardedRows);
        var q = df.AsQueryable<Guarded>();

        Assert.Equal(
            GuardedRows.Where(x => x.S != null && x.S.Length > 0 && StartsWithDigit(x.S)).Select(x => x.Id),
            q.Where(x => x.S != null && x.S.Length > 0 && StartsWithDigit(x.S)).Select(x => x.Id).ToList());
        Assert.Equal(
            GuardedRows.Where(x => x.N != 0 && Hundredth(x.N) > 10).Select(x => x.Id),
            q.Where(x => x.N != 0 && Hundredth(x.N) > 10).Select(x => x.Id).ToList());
        Assert.Equal(
            GuardedRows.Where(x => x.N == 0 || Hundredth(x.N) > 10).Select(x => x.Id),
            q.Where(x => x.N == 0 || Hundredth(x.N) > 10).Select(x => x.Id).ToList());
        Assert.Equal(
            GuardedRows.Select(x => x.S != null && x.S.Length >= 3 ? Third(x.S) : "-"),
            q.Select(x => x.S != null && x.S.Length >= 3 ? Third(x.S) : "-").ToList());
        Assert.Equal(
            GuardedRows.Select(x => x.N == 0 ? 0 : Hundredth(x.N)),
            q.Select(x => x.N == 0 ? 0 : Hundredth(x.N)).ToList());
        Assert.Equal(
            GuardedRows.Select(x => x.N != 0 ? (x.N > 0 ? Hundredth(x.N) : -Hundredth(x.N)) : 0),
            q.Select(x => x.N != 0 ? (x.N > 0 ? Hundredth(x.N) : -Hundredth(x.N)) : 0).ToList());
        Assert.Equal(
            GuardedRows.Select(x => x.S ?? Third("ab" + x.N)),
            q.Select(x => x.S ?? Third("ab" + x.N)).ToList());
        Assert.Equal(
            GuardedRows.Select(x => NullFor(x.N) ?? "pos"),
            q.Select(x => NullFor(x.N) ?? "pos").ToList());
    }

    [Fact]
    public void Udfs_Without_Short_Circuit_Skip_The_Rows_Another_Conjunct_Removes()
    {
        using var df = DataFrame.From(GuardedRows);
        var q = df.AsQueryable<Guarded>();

        // `&` evaluates both sides in C#, so LINQ to Objects throws on N = 0. The IR has one AND, and the conjuncts of a
        // filter that cannot fail filter first (SEMANTICS.md, Rows a raising expression sees): the function never
        // sees N = 0, as with `&&`.
        Assert.ThrowsAny<Exception>(() => GuardedRows.Where(x => x.N != 0 & Hundredth(x.N) > 10).ToList());
        Assert.Equal(
            GuardedRows.Where(x => x.N != 0 && Hundredth(x.N) > 10).Select(x => x.Id),
            q.Where(x => x.N != 0 & Hundredth(x.N) > 10).Select(x => x.Id).ToList());
        // A projection runs it on every row.
        Assert.Equal(GuardedRows.Select(x => Third(x.S + "___")), q.Select(x => Third(x.S + "___")).ToList());
    }

    public class Edge
    {
        public long Id { get; set; }
        public double? D { get; set; }
        public decimal M { get; set; }
        public decimal N { get; set; }
    }

    private static readonly Edge[] Edges =
    [
        new() { Id = 1, D = 0.0, M = -7.5m, N = 2m },
        new() { Id = 2, D = double.NegativeInfinity, M = 7.25m, N = -2m },
        new() { Id = 3, D = double.NaN, M = -0.5m, N = 0.3m },
        new() { Id = 4, D = -0.0, M = 9m, N = 4m },
        new() { Id = 5, D = null, M = 1m, N = 1m },
        new() { Id = 6, D = double.PositiveInfinity, M = -9m, N = -4m },
        new() { Id = 7, D = -1.5, M = 0m, N = 3m },
    ];

    [Fact]
    public void Float_Order_Key_Matches_Comparer_Default_And_Decimal_Remainder_Truncates()
    {
        using var df = DataFrame.From(Edges);
        var q = df.AsQueryable<Edge>();

        // -0.0 and 0.0 compare equal, so a stable sort keeps their input order.
        Assert.Equal(Edges.OrderBy(x => x.D).Select(x => x.Id), q.OrderBy(x => x.D).Select(x => x.Id).ToList());
        Assert.Equal(Edges.OrderByDescending(x => x.D).Select(x => x.Id), q.OrderByDescending(x => x.D).Select(x => x.Id).ToList());
        Assert.Equal(Edges.Where(x => x.D >= double.NegativeInfinity).Select(x => x.Id), q.Where(x => x.D >= double.NegativeInfinity).Select(x => x.Id).ToList());
        Assert.Equal(Edges.Where(x => x.D < double.PositiveInfinity).Select(x => x.Id), q.Where(x => x.D < double.PositiveInfinity).Select(x => x.Id).ToList());
        Assert.Equal(Edges.Select(x => x.M % x.N), q.Select(x => x.M % x.N).ToList());
    }

    // ---------------------------------------------------------------------------------------------
    // Findings of the differential fuzzer (Polars.NET.Linq.Fuzz) and the aggregation probe.
    // ---------------------------------------------------------------------------------------------

    public class Fz
    {
        public long Id { get; set; }
        public int I { get; set; }
        public double D { get; set; }
        public decimal M { get; set; }
        public string S { get; set; } = "";
        public bool B { get; set; }
        public bool? NB { get; set; }
        public List<int> Xs { get; set; } = [];
    }

    private static readonly Fz[] FzRows =
    [
        new() { Id = 0, I = 7, D = double.NaN, M = 2.5m, S = "ab", B = true, NB = true, Xs = [1, 2] },
        new() { Id = 1, I = -7, D = 2.5, M = 0m, S = "", B = false, NB = null, Xs = [] },
        new() { Id = 2, I = 0, D = double.PositiveInfinity, M = -1m, S = "zz", B = true, NB = false, Xs = [3] },
        new() { Id = 3, I = 3, D = double.NegativeInfinity, M = 10m, S = "a", B = false, NB = false, Xs = [4, 5, 6] },
        new() { Id = 4, I = -1, D = -2.7, M = 0.125m, S = "abc", B = true, NB = null, Xs = [] },
    ];

    [Fact]
    public void Constant_False_Filter_Keeps_The_Columns_Above_It()
    {
        using var df = DataFrame.From(FzRows);
        var q = df.AsQueryable<Fz>();

        Assert.Empty(q.Where(x => false).OrderBy(x => x.Id).Select(x => x.Id).ToList());
        Assert.Empty(q.Where(x => "ab".Contains("zz")).Select(x => x.D).ToList());
        Assert.Empty(q.Where(x => false).Select(x => 0.5).Distinct().ToList());
        Assert.Equal(0, q.Where(x => false).Count());
    }

    [Fact]
    public void Constant_Sort_Keys_Keep_The_Order()
    {
        using var df = DataFrame.From(FzRows);
        var q = df.AsQueryable<Fz>();

        Assert.Equal(FzRows.OrderBy(x => 1).ThenBy(x => x.S).Select(x => x.Id), q.OrderBy(x => 1).ThenBy(x => x.S).Select(x => x.Id).ToList());
        Assert.Equal(FzRows.Select(x => x.Id), q.OrderBy(x => "a").Select(x => x.Id).ToList());
    }

    [Fact]
    public void Lengths_Are_Ints_And_Can_Be_Negated()
    {
        using var df = DataFrame.From(FzRows);
        var q = df.AsQueryable<Fz>();

        Assert.Equal(FzRows.Select(x => -x.S.Length), q.Select(x => -x.S.Length).ToList());
        Assert.Equal(FzRows.Select(x => -x.Xs.Count), q.Select(x => -x.Xs.Count).ToList());
        Assert.Equal(FzRows.OrderBy(x => -x.S.Length).ThenBy(x => x.Id).Select(x => x.Id), q.OrderBy(x => -x.S.Length).ThenBy(x => x.Id).Select(x => x.Id).ToList());
    }

    [Fact]
    public void Arithmetic_On_Literal_Conditionals_And_Typed_Nulls()
    {
        using var df = DataFrame.From(FzRows);
        var q = df.AsQueryable<Fz>();

        Assert.Equal(FzRows.Select(x => (x.B ? 2 : 0) / 3), q.Select(x => (x.B ? 2 : 0) / 3).ToList());
        Assert.Equal(FzRows.Select(x => (x.B ? 7 : 5) % 3), q.Select(x => (x.B ? 7 : 5) % 3).ToList());
        Assert.Equal(FzRows.Select(x => (x.B ? 2.0 : 0.0) % 3.0), q.Select(x => (x.B ? 2.0 : 0.0) % 3.0).ToList());
        Assert.Equal(FzRows.Select(x => -(x.B ? (int?)null : (int?)null)), q.Select(x => -(x.B ? (int?)null : (int?)null)).ToList());
        Assert.Equal(FzRows.Select(x => !(x.B ? (bool?)null : (bool?)null)), q.Select(x => !(x.B ? (bool?)null : (bool?)null)).ToList());
        Assert.Equal(
            FzRows.Where(x => ((bool?)null & x.NB) ?? false).Select(x => x.Id),
            q.Where(x => ((bool?)null & x.NB) ?? false).Select(x => x.Id).ToList());
    }

    [Fact]
    public void Floating_To_Integer_Conversion_Saturates_And_Math_Min_Keeps_NaN()
    {
        using var df = DataFrame.From(FzRows);
        var q = df.AsQueryable<Fz>();

        Assert.Equal(FzRows.Select(x => (int)x.D), q.Select(x => (int)x.D).ToList());
        Assert.Equal(FzRows.Select(x => (long)x.D), q.Select(x => (long)x.D).ToList());
        Assert.Equal(FzRows.Select(x => (byte)x.D), q.Select(x => (byte)x.D).ToList());
        Assert.Equal(FzRows.Select(x => (short)x.D), q.Select(x => (short)x.D).ToList());
        // Literal expectations (NaN, 2.5, +Inf, -Inf, -2.7), .NET 11 saturating semantics, runtime-independent.
        Assert.Equal([0, 2, sbyte.MaxValue, sbyte.MinValue, -2], q.Select(x => (sbyte)x.D).ToList());
        Assert.Equal([0, 2, byte.MaxValue, 0, 0], q.Select(x => (byte)x.D).ToList());
        Assert.Equal([0, 2, short.MaxValue, short.MinValue, -2], q.Select(x => (short)x.D).ToList());
        Assert.Equal([0, 2, ushort.MaxValue, 0, 0], q.Select(x => (ushort)x.D).ToList());
        Assert.Equal([0, 2, uint.MaxValue, 0, 0], q.Select(x => (uint)x.D).ToList());
        Assert.Equal([0, 2, ulong.MaxValue, 0, 0], q.Select(x => (ulong)x.D).ToList());
        Assert.Equal([0, 2, long.MaxValue, long.MinValue, -2], q.Select(x => (long)x.D).ToList());
        // Finite values beyond the narrow range (I * 100.5 = 703.5, -703.5, 0, 301.5, -100.5).
        Assert.Equal([255, 0, 0, 255, 0], q.Select(x => (byte)(x.I * 100.5)).ToList());
        Assert.Equal([sbyte.MaxValue, sbyte.MinValue, 0, sbyte.MaxValue, -100], q.Select(x => (sbyte)(x.I * 100.5)).ToList());
        // Unchecked integer narrowing wraps.
        Assert.Equal(FzRows.Select(x => (byte)(x.I * 100)), q.Select(x => (byte)(x.I * 100)).ToList());
        Assert.Equal(FzRows.Select(x => (sbyte)(x.I * 100)), q.Select(x => (sbyte)(x.I * 100)).ToList());
        Assert.Equal(FzRows.Where(x => (int)x.D == 0).Select(x => x.Id), q.Where(x => (int)x.D == 0).Select(x => x.Id).ToList());
        Assert.Equal(FzRows.Select(x => Math.Min(x.D, 0.5)), q.Select(x => Math.Min(x.D, 0.5)).ToList());
        Assert.Equal(FzRows.Select(x => Math.Min(0.5, x.D)), q.Select(x => Math.Min(0.5, x.D)).ToList());
        Assert.Equal(FzRows.Select(x => Math.Max(x.D, 0.5)), q.Select(x => Math.Max(x.D, 0.5)).ToList());
    }

    [Fact]
    public void Decimal_Division_By_Zero_Is_Null_And_Average_Stays_Decimal()
    {
        using var df = DataFrame.From(FzRows);
        var q = df.AsQueryable<Fz>();

        // C# short-circuits the division; the provider must not fail on the rows it would not reach.
        Assert.Equal(FzRows.Where(x => x.I == x.I || x.M / 0m > 1m).Select(x => x.Id), q.Where(x => x.I == x.I || x.M / 0m > 1m).Select(x => x.Id).ToList());
        Assert.Equal(Math.Round(FzRows.Average(x => x.M), 18), q.Average(x => x.M));
        Assert.Equal(
            FzRows.GroupBy(x => x.B).Select(g => new { g.Key, a = Math.Round(g.Average(x => x.M), 18) }).OrderBy(r => r.Key),
            q.GroupBy(x => x.B).Select(g => new { g.Key, a = g.Average(x => x.M) }).OrderBy(r => r.Key).ToList());
    }

    [Fact]
    public void Empty_Aggregates_Raise_Linq_Messages()
    {
        using var df = DataFrame.From(FzRows);
        var q = df.AsQueryable<Fz>();

        AssertSameFailure(() => FzRows.Where(x => x.Id > 100).Average(x => x.I), () => q.Where(x => x.Id > 100).Average(x => x.I));
        AssertSameFailure(() => FzRows.Where(x => x.Id > 100).Min(x => x.I), () => q.Where(x => x.Id > 100).Min(x => x.I));
    }

    // A comparison lifted to null (VB / hand-built trees: `bool?` result, null on a null operand) is not
    // translated natively, so it is never answered with C#'s two-valued result.
    [Fact]
    public void Comparison_Lifted_To_Null_Keeps_Its_Null_Result()
    {
        KnV[] rows = [new KnV { K = 1, V = 5 }, new KnV { K = 2, V = null }, new KnV { K = 3, V = 7 }];
        using var df = DataFrame.From(rows);
        var x = System.Linq.Expressions.Expression.Parameter(typeof(KnV), "x");
        var v = System.Linq.Expressions.Expression.Property(x, nameof(KnV.V));
        var five = System.Linq.Expressions.Expression.Constant(5L, typeof(long?));
        Func<System.Linq.Expressions.Expression, System.Linq.Expressions.Expression, System.Linq.Expressions.BinaryExpression>[] makes = [
            (a, b) => System.Linq.Expressions.Expression.Equal(a, b, true, null),
            (a, b) => System.Linq.Expressions.Expression.NotEqual(a, b, true, null),
            (a, b) => System.Linq.Expressions.Expression.GreaterThan(a, b, true, null),
        ];
        foreach (var make in makes)
        {
            var lambda = System.Linq.Expressions.Expression.Lambda<Func<KnV, bool?>>(make(v, five), x);
            Assert.Equal(rows.Select(lambda.Compile()), [.. df.AsQueryable<KnV>().Select(lambda)]);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Checked sums: Sum of int / long and Average of long throw OverflowException when the exact sum leaves
    // the type's range, as Enumerable.Sum (the engine wraps).
    // ---------------------------------------------------------------------------------------------

    public class Num
    {
        public long K { get; set; }
        public int I { get; set; }
        public long L { get; set; }
        public int? NI { get; set; }
    }

    private static readonly Num[] Overflowing =
    [
        new() { K = 1, I = int.MaxValue, L = long.MaxValue, NI = int.MaxValue },
        new() { K = 1, I = int.MaxValue, L = long.MaxValue, NI = null },
        new() { K = 1, I = 1, L = 1, NI = int.MaxValue },
        new() { K = 2, I = 3, L = 3, NI = 3 },
    ];

    private static readonly Num[] NearTheLimit =
    [
        new() { K = 1, I = int.MaxValue, L = long.MaxValue, NI = int.MinValue },
        new() { K = 1, I = -5, L = -5, NI = null },
        new() { K = 1, I = 3, L = 3, NI = 1 },
        new() { K = 2, I = int.MinValue, L = long.MinValue, NI = 0 },
    ];

    [Fact]
    public void Integer_Sums_Throw_On_Overflow()
    {
        using var df = DataFrame.From(Overflowing);
        var q = df.AsQueryable<Num>();
        Assert.False(IsFullFallback(q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => x.I) })));
        Assert.False(IsFullFallback(q.Where(x => q.Where(y => y.K == x.K).Sum(y => y.I) > 0)));
        AssertSameFailure(() => Overflowing.Sum(x => x.I), () => q.Sum(x => x.I));
        AssertSameFailure(() => Overflowing.Sum(x => x.L), () => q.Sum(x => x.L));
        AssertSameFailure(() => Overflowing.Sum(x => x.NI), () => q.Sum(x => x.NI));
        AssertSameFailure(() => Overflowing.Average(x => x.L), () => q.Average(x => x.L));
        AssertSameFailure(() => Overflowing.Select(x => x.I).Distinct().Sum(), () => q.Select(x => x.I).Distinct().Sum());
        AssertSameFailure(
            () => Overflowing.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => x.I) }).ToList(),
            () => q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => x.I) }).ToList());
        // Per group: long, nullable int, distinct values (one exact sum each, narrowed back; a long's in the engine's
        // 128-bit integers, not its decimals).
        Assert.Contains("Int128", q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => x.L) }).Explain());
        AssertSameFailure(
            () => Overflowing.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => x.L) }).ToList(),
            () => q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => x.L) }).ToList());
        AssertSameFailure(
            () => Overflowing.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => x.NI) }).ToList(),
            () => q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => x.NI) }).ToList());
        AssertSameFailure(
            () => Overflowing.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Select(x => x.L).Distinct().Sum() }).ToList(),
            () => q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Select(x => x.L).Distinct().Sum() }).ToList());
        AssertSameFailure(
            () => Overflowing.GroupBy(x => x.K).Select(g => new { g.Key, A = g.Average(x => x.L) }).ToList(),
            () => q.GroupBy(x => x.K).Select(g => new { g.Key, A = g.Average(x => x.L) }).ToList());
        AssertSameFailure(
            () => Overflowing.Where(x => Overflowing.Where(y => y.K == x.K).Sum(y => y.I) > 0).ToList(),
            () => q.Where(x => q.Where(y => y.K == x.K).Sum(y => y.I) > 0).ToList());
    }

    [Fact]
    public void Integer_Sums_Near_The_Limit_Are_Exact()
    {
        using var df = DataFrame.From(NearTheLimit);
        var q = df.AsQueryable<Num>();
        Assert.Equal(NearTheLimit.Sum(x => x.I), q.Sum(x => x.I));
        Assert.Equal(NearTheLimit.Sum(x => x.L), q.Sum(x => x.L));
        Assert.Equal(NearTheLimit.Sum(x => x.NI), q.Sum(x => x.NI));
        Assert.Equal(NearTheLimit.Average(x => x.I), q.Average(x => x.I));
        Assert.Equal(
            NearTheLimit.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => x.I), T = g.Sum(x => x.L) }).OrderBy(x => x.Key),
            [.. q.GroupBy(x => x.K).Select(g => new { g.Key, S = g.Sum(x => x.I), T = g.Sum(x => x.L) }).OrderBy(x => x.Key)]);
        // The sum per group is an int again: int arithmetic over it wraps at 32 bits, as .NET's.
        Assert.Equal(
            NearTheLimit.GroupBy(x => x.K).Select(g => new { g.Key, D = g.Sum(x => x.I) * 2 }).OrderBy(x => x.Key),
            [.. q.GroupBy(x => x.K).Select(g => new { g.Key, D = g.Sum(x => x.I) * 2 }).OrderBy(x => x.Key)]);
        // Nullable values (a group of nulls only sums to 0) and distinct values per group.
        Assert.Equal(
            NearTheLimit.GroupBy(x => x.K).Select(g => new { g.Key, N = g.Sum(x => x.NI), D = g.Select(x => x.L).Distinct().Sum() }).OrderBy(x => x.Key),
            [.. q.GroupBy(x => x.K).Select(g => new { g.Key, N = g.Sum(x => x.NI), D = g.Select(x => x.L).Distinct().Sum() }).OrderBy(x => x.Key)]);
        Assert.Equal(
            NearTheLimit.Where(x => NearTheLimit.Where(y => y.K == x.K).Sum(y => y.L) > 0).Select(x => x.I),
            [.. q.Where(x => q.Where(y => y.K == x.K).Sum(y => y.L) > 0).Select(x => x.I)]);
    }

    public class Avg
    {
        public long K { get; set; }
        public long L { get; set; }
        public long? NL { get; set; }
    }

    // A double sum loses the 1 beside 2^62; the exact long sum keeps it.
    private static readonly Avg[] Averaged =
    [
        new() { K = 1, L = 1L << 62, NL = null },
        new() { K = 1, L = 1, NL = null },
        new() { K = 1, L = -(1L << 62), NL = null },
        new() { K = 2, L = 1L << 53, NL = 5 },
        new() { K = 2, L = 1, NL = null },
        new() { K = 2, L = 3, NL = -2 },
    ];

    [Fact]
    public void Average_Of_Long_Is_The_Exact_Sum_Over_The_Count()
    {
        using var df = DataFrame.From(Averaged);
        var q = df.AsQueryable<Avg>();
        // As .NET: the exact long sum as a double over the count of values; a group of nulls only averages to null.
        Assert.Equal(Averaged.Average(x => x.L), q.Average(x => x.L));
        Assert.Equal(Averaged.Average(x => x.NL), q.Average(x => x.NL));
        // No values: long throws as .NET does (no elements), long? is null.
        AssertSameFailure(() => Averaged.Where(x => x.K > 5).Average(x => x.L), () => q.Where(x => x.K > 5).Average(x => x.L));
        Assert.Null(q.Where(x => x.K > 5).Average(x => x.NL));
        Assert.Null(q.Where(x => x.K == 1).Average(x => x.NL));
        Assert.Contains("Int128", q.GroupBy(x => x.K).Select(g => new { g.Key, A = g.Average(x => x.L) }).Explain());
        Assert.Equal(
            Averaged.GroupBy(x => x.K).Select(g => new { g.Key, A = g.Average(x => x.L), N = g.Average(x => x.NL), D = g.Select(x => x.NL).Distinct().Average() }),
            [.. q.GroupBy(x => x.K).Select(g => new { g.Key, A = g.Average(x => x.L), N = g.Average(x => x.NL), D = g.Select(x => x.NL).Distinct().Average() }).OrderBy(x => x.Key)]);
        // Under a scalar terminal, and per row through a correlated subquery.
        Assert.Equal(
            Averaged.GroupBy(x => x.K).Select(g => g.Average(x => x.L)).Max(),
            q.GroupBy(x => x.K).Select(g => g.Average(x => x.L)).Max());
        Assert.Equal(
            Averaged.Select(x => new { x.L, A = Averaged.Where(y => y.K == x.K).Average(y => y.L) }),
            [.. q.Select(x => new { x.L, A = q.Where(y => y.K == x.K).Average(y => y.L) })]);
        // Distinct values per group overflow too.
        using var overflowing = DataFrame.From(Overflowing);
        var o = overflowing.AsQueryable<Num>();
        AssertSameFailure(
            () => Overflowing.GroupBy(x => x.K).Select(g => new { g.Key, A = g.Select(x => x.L).Distinct().Average() }).ToList(),
            () => o.GroupBy(x => x.K).Select(g => new { g.Key, A = g.Select(x => x.L).Distinct().Average() }).ToList());
    }

    // ---------------------------------------------------------------------------------------------
    // Checked conversions (checked((int)x)) give null where .NET throws OverflowException (the value leaves the
    // target's range, or is NaN); the engine's cast would wrap. They cannot throw: the engine evaluates both sides of
    // `&&` and `?:` and merges filters, so a throwing conversion would fail on rows a guard excludes.
    // ---------------------------------------------------------------------------------------------

    public class Conv
    {
        public long L { get; set; }
        public int I { get; set; }
        public double D { get; set; }
        public long? NL { get; set; }
        public ulong U { get; set; }
    }

    private static readonly Conv[] InRange =
    [
        new() { L = int.MaxValue, I = 5, D = 2.9, NL = null, U = 7 },
        new() { L = int.MinValue, I = 0, D = -2147483648.9, NL = -3, U = (ulong)long.MaxValue },
    ];

    [Fact]
    public void Checked_Conversions_Keep_The_Values_In_Range()
    {
        using var df = DataFrame.From(InRange);
        var q = df.AsQueryable<Conv>();
        // Truncated toward zero; null stays null; a widening is a plain cast.
        Assert.Equal(
            InRange.Select(x => new { A = checked((int)x.L), B = checked((uint)x.I), C = checked((int)x.D), N = checked((int?)x.NL), W = checked((long)x.I), S = checked((long)x.U) }),
            [.. q.Select(x => new { A = checked((int)x.L), B = checked((uint)x.I), C = checked((int)x.D), N = checked((int?)x.NL), W = checked((long)x.I), S = checked((long)x.U) })]);
    }

    [Fact]
    public void Checked_Conversions_Give_Null_Where_Dotnet_Throws()
    {
        Overflows(new() { L = (long)int.MaxValue + 1 }, x => checked((int)x.L), null);
        Overflows(new() { L = long.MinValue }, x => checked((int)x.L), null);
        Overflows(new() { I = -1 }, x => checked((uint)x.I), null);
        Overflows(new() { U = ulong.MaxValue }, x => checked((long)x.U), null);
        Overflows(new() { NL = -1 }, x => checked((byte?)x.NL) ?? 0, 0);
        Overflows(new() { D = double.NaN }, x => checked((int)x.D), null);
        Overflows(new() { D = double.NegativeInfinity }, x => checked((long)x.D), null);
        Overflows(new() { D = 2147483648.0 }, x => checked((int)x.D), null);
        Overflows(new() { D = 9.2233720368547758E18 }, x => checked((long)x.D), null); // long.MaxValue as a double: 2^63

        static void Overflows(Conv row, System.Linq.Expressions.Expression<Func<Conv, long?>> selector, long? expected)
        {
            Conv[] rows = [row];
            using var df = DataFrame.From(rows);
            Assert.Throws<OverflowException>(() => rows.Select(selector.Compile()).ToList());
            Assert.Equal([expected], df.AsQueryable<Conv>().Select(selector).ToList());
        }
        // Into a non-nullable member, the null fails materialization.
        Conv[] bad = [new() { L = long.MinValue }];
        using var badDf = DataFrame.From(bad);
        Assert.Throws<InvalidOperationException>(() => badDf.AsQueryable<Conv>().Select(x => checked((int)x.L)).ToList());
    }

    // A conversion .NET would fail on, guarded by `&&`, `?:` or an earlier Where, is never failed on: the rows the guard
    // excludes give null, which the guard discards (the engine evaluates every row; HEAD of 1e921846 threw here).
    [Fact]
    public void Guarded_Conversions_Run_As_In_Dotnet()
    {
        Mix[] rows = [new() { Id = 1, D = 1.5, M = 2.5m, F = 3.5f }, new() { Id = 2, D = double.NaN, M = 3e9m, F = float.NaN }, new() { Id = 3, D = 1e300, M = -3e10m, F = float.PositiveInfinity }];
        using var df = DataFrame.From(rows);
        var q = df.AsQueryable<Mix>();
        Assert.Equal(rows.Where(x => x.Id == 1 && (decimal)x.D > 0m).Select(x => x.Id), [.. q.Where(x => x.Id == 1 && (decimal)x.D > 0m).Select(x => x.Id)]);
        Assert.Equal(rows.Where(x => x.Id == 1).Where(x => (decimal)x.D > 0m).Select(x => x.Id), [.. q.Where(x => x.Id == 1).Where(x => (decimal)x.D > 0m).Select(x => x.Id)]);
        Assert.Equal(rows.Select(x => double.IsFinite(x.D) && x.D < 1e20 ? (decimal)x.D : 0m), [.. q.Select(x => double.IsFinite(x.D) && x.D < 1e20 ? (decimal)x.D : 0m)]);
        Assert.Equal(rows.Where(x => x.M < 1e9m && x.M > -1e9m && (int)x.M > 0).Select(x => x.Id), [.. q.Where(x => x.M < 1e9m && x.M > -1e9m && (int)x.M > 0).Select(x => x.Id)]);
        Assert.Equal(rows.Select(x => x.Id == 1 ? checked((int)x.D) : -1), [.. q.Select(x => x.Id == 1 ? checked((int)x.D) : -1)]);
        Assert.Equal(rows.Select(x => float.IsNaN(x.F) || float.IsInfinity(x.F) ? 0 : Convert.ToInt32(x.F)), [.. q.Select(x => float.IsNaN(x.F) || float.IsInfinity(x.F) ? 0 : Convert.ToInt32(x.F))]);
    }

    // ---------------------------------------------------------------------------------------------
    // Conversions between decimals and floating values follow .NET 11 on every runtime (the engine's casts round
    // otherwise): a decimal as a double or a float is correctly rounded, once; a double or a float as a decimal is
    // System.Decimal's value of its exact binary value, held at the provider's scale 18 rounded half to even
    // (Math.Round(value, 18)). NaN, infinities and values from 1e20 up (beyond 20 integer digits) give null.
    // ---------------------------------------------------------------------------------------------

    public class Mix
    {
        public int Id { get; set; }
        public float F { get; set; }
        public double D { get; set; }
        public decimal M { get; set; }
        public double? ND { get; set; }
        public decimal? NM { get; set; }
    }

    private static readonly Mix[] MixRows = BuildMixRows();

    private static Mix[] BuildMixRows()
    {
        var random = new Random(17);
        Mix[] edges =
        [
            new() { Id = -1, F = 0.1f, D = 0.1, M = 0.1m },
            // The nearest double to M is the midpoint of 1 and the next float, which would tie to 1: (float)M is not
            // (float)(double)M. System.Decimal keeps D to 19 fractional digits, ending in a 5 that ties to even at 18.
            new() { Id = -2, F = 16777216f, D = 945001529.969741, M = 1.000000059604644776m, ND = -0.0, NM = -1.000000059604644776m },
            new() { Id = -3, F = float.Epsilon, D = 99999999999999983616.0, M = -79228162514264.337593543950335m, ND = 1e-30, NM = 0.000000000000000001m },
        ];
        return
        [
            .. edges,
            .. Enumerable.Range(0, 4000).Select(i => new Mix
            {
                Id = i,
                F = (float)((random.NextDouble() - 0.5) * Math.Pow(10, random.Next(-3, 8))),
                D = Math.Round((random.NextDouble() - 0.5) * Math.Pow(10, random.Next(-3, 12)), random.Next(1, 16)),
                M = decimal.Round(new decimal(random.NextInt64(-999_999_999_999_999, 999_999_999_999_999)) / (decimal)Math.Pow(10, random.Next(0, 16)), 15),
                ND = i % 3 == 0 ? null : random.NextDouble() * 1e6,
                NM = i % 4 == 0 ? null : new decimal(random.NextInt64(-999_999_999_999, 999_999_999_999)) / 1_000_000m,
            }),
        ];
    }

    private static decimal Scale18(decimal value) => Math.Round(value, 18);
    private static decimal? Scale18(decimal? value) => value is { } v ? Math.Round(v, 18) : null;

    [Fact]
    public void Decimal_To_Floating_Is_Correctly_Rounded()
    {
        using var df = DataFrame.From(MixRows);
        var q = df.AsQueryable<Mix>();

        Assert.Equal(MixRows.Select(x => (double)x.M), [.. q.Select(x => (double)x.M)]);
        Assert.Equal(MixRows.Select(x => (float)x.M), [.. q.Select(x => (float)x.M)]);
        Assert.Equal(MixRows.Select(x => (double?)x.NM), [.. q.Select(x => (double?)x.NM)]);
        Assert.Equal(MixRows.Select(x => (float?)x.NM), [.. q.Select(x => (float?)x.NM)]);
        Assert.Equal(MixRows.Select(x => decimal.ToDouble(x.M * 3m)), [.. q.Select(x => decimal.ToDouble(x.M * 3m))]);
        Assert.Equal(MixRows.Where(x => (double)x.M < x.D).Select(x => x.Id), [.. q.Where(x => (double)x.M < x.D).Select(x => x.Id)]);
        Assert.Equal(
            MixRows.GroupBy(x => x.Id % 5).Select(g => new { g.Key, Max = g.Max(x => (double)x.M) }).OrderBy(r => r.Key),
            [.. q.GroupBy(x => x.Id % 5).Select(g => new { g.Key, Max = g.Max(x => (double)x.M) }).OrderBy(r => r.Key)]);
        // Runtime-independent: rounded once, not through the double (which ties to 1).
        Assert.Equal([1.0000001f], [.. q.Where(x => x.Id == -2).Select(x => (float)x.M)]);
        Assert.Equal([(float?)-1.0000001f], [.. q.Where(x => x.Id == -2).Select(x => (float?)x.NM)]);
    }

    [Fact]
    public void Floating_To_Decimal_Is_The_Dotnet_Value_At_Scale_18()
    {
        using var df = DataFrame.From(MixRows);
        var q = df.AsQueryable<Mix>();

        Assert.Equal(MixRows.Select(x => Scale18((decimal)x.D)), [.. q.Select(x => (decimal)x.D)]);
        Assert.Equal(MixRows.Select(x => Scale18((decimal)x.F)), [.. q.Select(x => (decimal)x.F)]);
        Assert.Equal(MixRows.Select(x => Scale18((decimal?)x.ND)), [.. q.Select(x => (decimal?)x.ND)]);
        Assert.Equal(MixRows.Select(x => Scale18((decimal)(x.D + x.F))), [.. q.Select(x => (decimal)(x.D + x.F))]);
        Assert.Equal(MixRows.Where(x => (decimal)x.D > x.M).Select(x => x.Id), [.. q.Where(x => (decimal)x.D > x.M).Select(x => x.Id)]);
        Assert.Equal(MixRows.Where(x => (decimal)x.F == 0.1m).Select(x => x.Id), [.. q.Where(x => (decimal)x.F == 0.1m).Select(x => x.Id)]);
        Assert.Equal(
            MixRows.GroupBy(x => x.Id % 5).Select(g => new { g.Key, Min = Scale18(g.Min(x => (decimal)x.F)) }).OrderBy(r => r.Key),
            [.. q.GroupBy(x => x.Id % 5).Select(g => new { g.Key, Min = g.Min(x => (decimal)x.F) }).OrderBy(r => r.Key)]);
        // Runtime-independent (.NET 10 rounded to 15 significant digits: 0.1, 945001529.969741): the exact values,
        // System.Decimal's 19th digit tying to even at 18 for 945001529.969741 (one rounding would end in 645).
        Assert.Equal(
            [0.100000000000000006m, 945001529.969740986824035644m, 99999999999999983616m],
            [.. q.Where(x => x.Id < 0).OrderByDescending(x => x.Id).Select(x => (decimal)x.D)]);
        Assert.Equal([0.100000001490116119m], [.. q.Where(x => x.Id == -1).Select(x => (decimal)x.F)]);
    }

    [Fact]
    public void Floating_To_Decimal_Gives_Null_On_NaN_Infinity_And_Beyond_20_Digits()
    {
        // .NET throws for the first four; System.Decimal holds the last three, the provider's decimal (20 integer
        // digits) does not.
        double[] values = [double.NaN, double.PositiveInfinity, double.NegativeInfinity, 8e28, 1e20, -1e20, 7e28];
        Mix[] rows = [.. values.Select((d, i) => new Mix { Id = i, D = d })];
        using var df = DataFrame.From(rows);
        Assert.Equal(values.Select(_ => (decimal?)null), [.. df.AsQueryable<Mix>().Select(x => (decimal?)x.D)]);
        // A null converts to null; a NaN in a row a filter drops before the projection is never converted.
        Mix[] mixed = [new() { Id = 1, D = 1.5, ND = null }, new() { Id = 2, D = double.NaN }];
        using var mixedDf = DataFrame.From(mixed);
        Assert.Equal([(decimal?)null], [.. mixedDf.AsQueryable<Mix>().Where(x => x.Id == 1).Select(x => (decimal?)x.ND)]);
        Assert.Equal([1.5m], [.. mixedDf.AsQueryable<Mix>().Where(x => x.Id == 1).Select(x => (decimal)x.D)]);
    }

    // ---------------------------------------------------------------------------------------------
    // A subquery held in a variable keeps its operators when a Select / Distinct follows it (the Where and Take
    // of `ob` used to be dropped under `ob.Select(..).Contains(..)`).
    // ---------------------------------------------------------------------------------------------

    [Fact]
    public void Captured_Subquery_Keeps_Its_Operators_Under_Select_And_Distinct()
    {
        using var l = DataFrame.From(Facts);
        using var r = DataFrame.From(Others);
        var q = l.AsQueryable<Kv>();
        var others = r.AsQueryable<Kv>();
        // Each operator removes the row that would match (V = 40, K = 8) or changes the count.
        var filtered = others.Where(y => y.K != 8);
        var last = others.OrderByDescending(y => y.K).Take(1);
        var filteredRows = Others.Where(y => y.K != 8).ToArray();
        var lastRows = Others.OrderByDescending(y => y.K).Take(1).ToArray();

        // Each query runs twice: the second run may reuse a cached plan.
        for (int run = 0; run < 2; run++)
        {
            Assert.Equal(
                Facts.Where(x => filteredRows.Select(y => y.V).Contains(x.V)).Select(x => x.K),
                [.. q.Where(x => filtered.Select(y => y.V).Contains(x.V)).Select(x => x.K)]);
            Assert.Equal(
                Facts.Where(x => !filteredRows.Select(y => y.V).Contains(x.V)).Select(x => x.K),
                [.. q.Where(x => !filtered.Select(y => y.V).Contains(x.V)).Select(x => x.K)]);
            Assert.Equal(
                Facts.Where(x => lastRows.Select(y => y.V).Contains(x.V)).Select(x => x.K),
                [.. q.Where(x => last.Select(y => y.V).Contains(x.V)).Select(x => x.K)]);
            Assert.Equal(
                Facts.Where(x => filteredRows.Select(y => y.K).Distinct().Count() > x.K).Select(x => x.K),
                [.. q.Where(x => filtered.Select(y => y.K).Distinct().Count() > x.K).Select(x => x.K)]);
        }
    }

    [Fact]
    public void Query_Rooted_On_A_Composed_Query_Constant_Keeps_Its_Operators()
    {
        using var r = DataFrame.From(Others);
        var others = r.AsQueryable<Kv>();
        var filtered = others.Where(y => y.K != 8);
        var y = System.Linq.Expressions.Expression.Parameter(typeof(Kv), "y");
        var sel = System.Linq.Expressions.Expression.Lambda<Func<Kv, long>>(System.Linq.Expressions.Expression.Property(y, "V"), y);
        var call = System.Linq.Expressions.Expression.Call(typeof(Queryable), "Select", [typeof(Kv), typeof(long)],
            System.Linq.Expressions.Expression.Constant(filtered, typeof(IQueryable<Kv>)), System.Linq.Expressions.Expression.Quote(sel));
        var q = others.Provider.CreateQuery<long>(call);
        Assert.Equal([20, 120], q.ToArray());

        var count = System.Linq.Expressions.Expression.Call(typeof(Queryable), "Count", [typeof(Kv)],
            System.Linq.Expressions.Expression.Constant(filtered, typeof(IQueryable<Kv>)));
        Assert.Equal(2, others.Provider.Execute<int>(count));
    }

    // ---------------------------------------------------------------------------------------------
    // GroupJoin result selectors: every aggregate of the group, with or without a predicate, under any member
    // name (a name shared with a source column used to read that column), and the group held in a row.
    // ---------------------------------------------------------------------------------------------

    public class Gj
    {
        public long Id { get; set; }
        public string S { get; set; } = "";
        public int I { get; set; }
        public bool B { get; set; }
        public int? NI { get; set; }
    }

    public record GjOut
    {
        public long A { get; init; }
        public long B { get; init; }
    }

    private static readonly Gj[] GjOuter =
    [
        new() { Id = 0, S = "a", I = 1, B = true, NI = 1 }, new() { Id = 1, S = "b", I = 2, B = false, NI = null },
        new() { Id = 2, S = "a", I = 3, B = true, NI = 3 }, new() { Id = 3, S = "c", I = 2, B = false, NI = null },
    ];

    private static readonly Gj[] GjInner =
    [
        new() { Id = 0, S = "a", I = 1, B = true, NI = 1 }, new() { Id = 1, S = "b", I = 2, B = false, NI = null },
        new() { Id = 2, S = "a", I = 3, B = false, NI = 3 }, new() { Id = 3, S = "z", I = 9, B = false, NI = null },
    ];

    private static void AssertGroupJoin<T>(Func<IQueryable<Gj>, IQueryable<Gj>, IQueryable<T>> query, bool native = true)
    {
        using var o = DataFrame.From(GjOuter);
        using var i = DataFrame.From(GjInner);
        var expected = query(GjOuter.AsQueryable(), GjInner.AsQueryable()).ToList();
        var actual = query(o.AsQueryable<Gj>(), i.AsQueryable<Gj>());
        if (native) Assert.False(IsFullFallback(actual), ((IQueryExplainable)actual).InspectPlan(true).FormatReport());
        Assert.Equal(expected, actual.ToList());
    }

    [Fact]
    public void GroupJoin_Aggregates_Under_Any_Member_Name()
    {
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a.Id, B = g.Count() }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a.Id, I = g.Count() }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a.Id, S = g.LongCount() }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new GjOut { A = a.Id, B = g.Count() }).OrderBy(x => x.A));
    }

    [Fact]
    public void GroupJoin_Aggregates_Keep_Their_Predicates_And_Selectors()
    {
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a.Id, N = g.Count(b => b.B) }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a.Id, N = g.LongCount(b => b.I > 100) }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a.Id, N = g.Where(b => b.I > 1).Count() }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a.Id, N = g.Sum(b => b.I) }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a.Id, N = g.Max(b => b.NI) }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a.Id, N = g.Any() }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a.Id, N = g.Any(b => b.B), M = g.Count() }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) =>
            from a in s
            join b in o on a.S equals b.S into g
            orderby a.Id
            select new { a.Id, N = g.Count(b => b.B) });
    }

    [Fact]
    public void GroupJoin_Never_Matches_Null_Keys()
    {
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.NI, b => b.NI, (a, g) => new { a.Id, N = g.Count() }).OrderBy(x => x.Id));
    }

    [Fact]
    public void GroupJoin_Row_Holding_The_Group_Is_Composed_Into_Later_Stages()
    {
        AssertGroupJoin((s, o) =>
            s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a, g }).Select(t => new { t.a.Id, N = t.g.Count() }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) =>
            s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a, g }).Select(t => new GjOut { A = t.a.Id, B = t.g.Sum(b => (long)b.I) }).OrderBy(x => x.A));
        AssertGroupJoin((s, o) =>
            from a in s
            join b in o on a.S equals b.S into g
            where g.Count() > 0
            orderby a.Id descending
            select new { a.Id, N = g.Count(b => b.B) });
    }

    // ---------------------------------------------------------------------------------------------
    // Set operations over objects whose sides assign different members: an unassigned member holds its
    // default, and the sides are matched by member, never by position.
    // ---------------------------------------------------------------------------------------------

    public record SetRow
    {
        public long A { get; init; }
        public long? B { get; init; }
        public string C { get; init; }
        public double D { get; init; }
        public bool E { get; init; }
    }

    private static void AssertSetOp<T>(Func<IQueryable<Gj>, IQueryable<Gj>, IQueryable<T>> query)
    {
        using var o = DataFrame.From(GjOuter);
        using var i = DataFrame.From(GjInner);
        var expected = query(GjOuter.AsQueryable(), GjInner.AsQueryable()).ToList();
        var actual = query(o.AsQueryable<Gj>(), i.AsQueryable<Gj>());
        Assert.False(IsFullFallback(actual), ((IQueryExplainable)actual).InspectPlan(true).FormatReport());
        Assert.Equal(expected, actual.ToList());
    }

    [Fact]
    public void Set_Operations_Match_Sides_By_Member()
    {
        AssertSetOp((s, o) => s.Select(x => new SetRow { C = x.S, D = x.I }).Concat(o.Select(x => new SetRow { A = x.I, C = x.S })));
        AssertSetOp((s, o) => s.Select(x => new SetRow { A = x.Id, C = x.S }).Concat(o.Select(x => new SetRow { A = x.Id, B = x.NI })));
        AssertSetOp((s, o) => s.Select(x => new SetRow { A = x.I, E = x.B }).Union(o.Select(x => new SetRow { A = x.I, B = x.Id })));
        AssertSetOp((s, o) => s.Select(x => new SetRow { A = x.I }).Intersect(o.Select(x => new SetRow { A = x.I, B = null })));
        AssertSetOp((s, o) => s.Select(x => new SetRow { A = x.I }).Except(o.Select(x => new SetRow { A = x.I, E = x.B })));
        AssertSetOp((s, o) => s.Select(x => new SetRow { B = x.Id, A = x.I }).Concat(o.Select(x => new SetRow { A = x.I, B = x.Id })));
    }

    // ---------------------------------------------------------------------------------------------
    // A comparison over a floating aggregate follows .NET NaN semantics, as over a column.
    // ---------------------------------------------------------------------------------------------

    public class Fl
    {
        public string S { get; set; } = "";
        public double D { get; set; }
    }

    [Fact]
    public void Comparisons_Of_Floating_Aggregates_Follow_NaN_Semantics()
    {
        Fl[] rows = [new() { S = "a", D = double.NaN }, new() { S = "a", D = double.NaN }, new() { S = "b", D = 2.5 }, new() { S = "b", D = 0.5 }];
        using var df = DataFrame.From(rows);
        var q = df.AsQueryable<Fl>();

        Assert.Equal(
            rows.GroupBy(x => x.S).Where(g => g.Max(x => x.D) > 1).Select(g => g.Key),
            [.. q.GroupBy(x => x.S).Where(g => g.Max(x => x.D) > 1).Select(g => g.Key).OrderBy(k => k)]);
        Assert.Equal(
            rows.GroupBy(x => x.S).Select(g => new { g.Key, M = g.Max(x => x.D) > 1, S = g.Sum(x => x.D) > 1, L = g.Average(x => x.D) < 10 }),
            [.. q.GroupBy(x => x.S).Select(g => new { g.Key, M = g.Max(x => x.D) > 1, S = g.Sum(x => x.D) > 1, L = g.Average(x => x.D) < 10 }).OrderBy(x => x.Key)]);
        Assert.Equal(
            rows.GroupBy(x => x.S, x => x.D).Select(g => new { g.Key, M = g.Max() > 1 }),
            [.. q.GroupBy(x => x.S, x => x.D).Select(g => new { g.Key, M = g.Max() > 1 }).OrderBy(x => x.Key)]);
    }

    [Fact]
    public void Group_And_Decorrelated_Expressions_Follow_CSharp_Arithmetic_And_Nulls()
    {
        KnV[] rows = [new() { K = 1, V = -7 }, new() { K = 1, V = null }, new() { K = 2, V = 5 }, new() { K = 3, V = null }];
        using var df = DataFrame.From(rows);
        var q = df.AsQueryable<KnV>();

        // Truncating division and a nullable comparison in a group result selector and in a having.
        Assert.Equal(
            rows.GroupBy(x => x.K).Select(g => new { g.Key, H = g.Sum(x => x.V) / 2, P = g.Max(x => x.V) != 5 }),
            [.. q.GroupBy(x => x.K).Select(g => new { g.Key, H = g.Sum(x => x.V) / 2, P = g.Max(x => x.V) != 5 }).OrderBy(x => x.Key)]);
        Assert.Equal(
            rows.GroupBy(x => x.K).Where(g => g.Max(x => x.V) != 5).Select(g => g.Key),
            [.. q.GroupBy(x => x.K).Where(g => g.Max(x => x.V) != 5).Select(g => g.Key).OrderBy(k => k)]);
        Assert.Equal(
            rows.GroupBy(x => x.K).Where(g => g.Sum(x => x.V) / 2 == -3).Select(g => g.Key),
            [.. q.GroupBy(x => x.K).Where(g => g.Sum(x => x.V) / 2 == -3).Select(g => g.Key)]);

        // A correlated aggregate scaled by a literal divisor truncates.
        Assert.Equal(
            rows.Where(x => x.K == 1 && -3 == rows.Where(y => y.K == x.K).Sum(y => y.V) / 2).Select(x => x.V),
            [.. q.Where(x => x.K == 1 && -3 == q.Where(y => y.K == x.K).Sum(y => y.V) / 2).Select(x => x.V)]);
    }

    // ---------------------------------------------------------------------------------------------
    // A group key member may share its name with a result member that holds something else.
    // ---------------------------------------------------------------------------------------------

    [Fact]
    public void Group_Key_Members_May_Share_Names_With_Other_Result_Members()
    {
        AssertGroupJoin((s, _) => s.GroupBy(x => new { x.B }).Select(h => new GjOut { A = h.Count(), B = h.Sum(x => (long)x.I) }).OrderBy(x => x.B));
        AssertGroupJoin((s, _) => s.GroupBy(x => new { A = x.I, x.S }).Select(h => new GjOut { A = h.Count(), B = h.Key.A }).OrderBy(x => x.B).ThenBy(x => x.A));
        AssertGroupJoin((s, _) => s.GroupBy(x => new { x.S, x.B }).Select(h => new { B = h.Count(), h.Key.S, K = h.Key.B }).OrderBy(x => x.S).ThenBy(x => x.K));
        AssertGroupJoin((s, _) => s.GroupBy(x => new { x.B, x.NI }).Select(h => new { NI = h.Key.B, B = h.Key.NI, N = h.Count() }).OrderBy(x => x.NI).ThenBy(x => x.B));
    }

    // ---------------------------------------------------------------------------------------------
    // Several correlated subqueries in one projection, some of which the plan cannot hold, and a correlated
    // subquery reading a key column of a composite-key correlation.
    // ---------------------------------------------------------------------------------------------

    [Fact]
    public void Projection_Mixing_Planned_And_Unplanned_Correlated_Subqueries()
    {
        AssertGroupJoin((s, o) => s.Select(a => new { a.Id, N = o.Where(b => b.S == a.S).Count(b => b.B), E = o.Where(b => b.S == a.S).All(b => b.NI != null) }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => a.S, b => b.S, (a, g) => new { a, g }).Select(t => new { t.a.Id, N = t.g.Count(b => b.B), E = t.g.All(b => b.NI != null) }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.Where(a => o.Where(b => b.S == a.S).All(b => b.B)).Select(a => a.Id));
        AssertGroupJoin((s, o) => s.Where(a => !o.All(b => b.I != a.I)).Select(a => a.Id));
        AssertGroupJoin((s, o) =>
            s.GroupJoin(o, a => new { k = a.S.Length, a.B }, b => new { k = b.I % 4, b.B }, (a, g) => new { a, g })
                .Select(t => new { t.a.Id, N = t.g.Count(b => b.B), E = t.g.All(b => b.NI != null) }).OrderBy(x => x.Id));
        // A theta-decorrelated filter leaves the outer rows' columns only, so a later correlated join can suffix again.
        AssertGroupJoin((s, o) => s.Where(a => o.All(b => b.I != a.I || b.B)).Select(a => new { a.Id, N = o.Where(b => b.I == a.I).Count(b => b.B) }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.Where(a => o.All(b => b.I != a.I || b.B)).Select(a => new { a.Id, N = o.Where(b => b.I == a.I && b.Id > a.Id).Count() }).OrderBy(x => x.Id));
    }

    [Fact]
    public void Correlated_Aggregate_Reads_A_Key_Column_Of_A_Composite_Correlation()
    {
        AssertGroupJoin((s, o) => s.Select(a => new { a.Id, N = o.Where(b => b.I == a.I && b.S == a.S && b.Id != a.Id).Sum(b => (long)b.I) }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.GroupJoin(o, a => new { a.I, a.S }, b => new { b.I, b.S }, (a, g) => new { a.Id, N = g.Sum(b => (long)b.I) }).OrderBy(x => x.Id));
        // A computed key named like a column of the inner side (`b.I % 2` is named I), and one not idempotent.
        AssertGroupJoin((s, o) => s.Select(a => new { a.Id, N = o.Where(b => b.I * 2 == a.I).Count() }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.Where(a => o.Where(b => b.I * 2 == a.I).Sum(b => b.I) > 0).Select(a => a.Id));
        AssertGroupJoin((s, o) => s.Select(a => new { a.Id, N = o.Where(b => b.I % 2 == a.I % 2 && b.Id != a.Id).Sum(b => (long)b.I) }).OrderBy(x => x.Id));
        AssertGroupJoin((s, o) => s.Where(a => !o.Any(b => b.I % 2 == a.I % 2 && b.I > a.I)).Select(a => a.Id));
    }

    // The long check splits each value into 32-bit halves; the total decides, at both ends of the range.
    [Theory]
    [InlineData(new[] { long.MaxValue, 1L })]
    [InlineData(new[] { long.MinValue, -1L })]
    [InlineData(new[] { long.MaxValue, long.MaxValue, long.MinValue })]
    [InlineData(new[] { long.MinValue, long.MinValue, long.MaxValue, 1L })]
    [InlineData(new[] { long.MaxValue, 0L })]
    [InlineData(new[] { long.MinValue, 0L })]
    [InlineData(new[] { long.MaxValue, long.MaxValue, long.MaxValue })]
    [InlineData(new[] { -1L, -1L, 4294967295L, -4294967296L, 4294967296L })]
    [InlineData(new[] { 4611686018427387904L, 4611686018427387904L })]
    [InlineData(new[] { 4611686018427387904L, 4611686018427387903L })]
    public void Long_Sum_Is_Checked_On_The_Exact_Total(long[] values)
    {
        var rows = values.Select((v, i) => new Num { K = i % 2, L = v }).ToArray();
        using var df = DataFrame.From(rows);
        var q = df.AsQueryable<Num>();
        var total = values.Aggregate(System.Numerics.BigInteger.Zero, (acc, v) => acc + v);
        bool fits = total >= long.MinValue && total <= long.MaxValue;

        if (fits)
        {
            Assert.Equal((long)total, q.Sum(x => x.L));
            Assert.Equal((double)(decimal)total / values.Length, q.Average(x => x.L), 6);
        }
        else
        {
            Assert.Throws<OverflowException>(() => q.Sum(x => x.L));
            Assert.Throws<OverflowException>(() => q.Average(x => x.L));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Outer joins: an unmatched struct side is default(T) (members 0 / null), not a null row.
    // ---------------------------------------------------------------------------------------------

    public readonly record struct SKv(long K, long V);
    public readonly record struct SKnV(long K, long? V);

    private static readonly SKv[] SLeft = [new(1, 10), new(2, 20), new(3, 30)];
    private static readonly SKv[] SRight = [new(1, 100), new(1, 5), new(2, 1), new(4, 7)];

    [Fact]
    public void LeftJoin_Unmatched_Struct_Inner_Is_Default()
    {
        using var l = DataFrame.From(SLeft);
        using var r = DataFrame.From(SRight);
        var expected = SLeft.LeftJoin(SRight, a => a.K, b => b.K, (a, b) => new { a.K, b.V, InnerK = b.K }).OrderBy(x => x.K).ThenBy(x => x.V).ToList();
        var actual = l.AsQueryable(SLeft).LeftJoin(r.AsQueryable(SRight), a => a.K, b => b.K, (a, b) => new { a.K, b.V, InnerK = b.K }).OrderBy(x => x.K).ThenBy(x => x.V);
        Assert.Equal(expected, actual.ToList());
        Assert.False(IsFullFallback(actual), ((IQueryExplainable)actual).InspectPlan(true).FormatReport());
    }

    [Fact]
    public void RightJoin_Unmatched_Struct_Outer_Is_Default()
    {
        using var l = DataFrame.From(SLeft);
        using var r = DataFrame.From(SRight);
        var expected = SLeft.RightJoin(SRight, a => a.K, b => b.K, (a, b) => new { OuterK = a.K, OuterV = a.V, b.K, b.V }).OrderBy(x => x.K).ThenBy(x => x.V).ToList();
        var actual = l.AsQueryable(SLeft).RightJoin(r.AsQueryable(SRight), a => a.K, b => b.K, (a, b) => new { OuterK = a.K, OuterV = a.V, b.K, b.V }).OrderBy(x => x.K).ThenBy(x => x.V);
        Assert.Equal(expected, actual.ToList());
    }

    [Fact]
    public void FullJoin_Unmatched_Struct_Sides_Are_Default_Whole_Entities()
    {
        using var l = DataFrame.From(SLeft);
        using var r = DataFrame.From(SRight);
        var expected = SLeft.FullJoin(SRight, a => a.K, b => b.K, (a, b) => new { a, b }).OrderBy(x => x.a.K).ThenBy(x => x.b.K).ThenBy(x => x.b.V).ToList();
        var actual = l.AsQueryable(SLeft).FullJoin(r.AsQueryable(SRight), a => a.K, b => b.K, (a, b) => new { a, b }).ToList()
            .OrderBy(x => x.a.K).ThenBy(x => x.b.K).ThenBy(x => x.b.V).ToList();
        Assert.Equal(expected, actual);
    }

    [Fact]
    public void LeftJoin_Unmatched_Struct_Nullable_Member_Stays_Null()
    {
        SKnV[] right = [new(1, null), new(2, 3)];
        using var l = DataFrame.From(SLeft);
        using var r = DataFrame.From(right);
        var expected = SLeft.LeftJoin(right, a => a.K, b => b.K, (a, b) => new { a.K, b.V, InnerK = b.K }).OrderBy(x => x.K).ToList();
        var actual = l.AsQueryable(SLeft).LeftJoin(r.AsQueryable(right), a => a.K, b => b.K, (a, b) => new { a.K, b.V, InnerK = b.K }).OrderBy(x => x.K).ToList();
        Assert.Equal(expected, actual);
    }

    // ---------------------------------------------------------------------------------------------
    // Aggregates over DefaultIfEmpty in correlated subqueries (GroupJoin groups).
    // ---------------------------------------------------------------------------------------------

    [Fact]
    public void GroupJoin_DefaultIfEmpty_Aggregates_Run_Natively()
    {
        using var l = DataFrame.From(Left);
        using var r = DataFrame.From(Right);
        Kv[] left = [.. Left, new() { K = 9, V = 90 }];
        using var l2 = DataFrame.From(left);
        var expected = left.GroupJoin(Right, a => a.K, b => b.K, (a, g) => new
        {
            a.K,
            Max = g.Select(b => b.V).DefaultIfEmpty().Max(),
            Min = g.Select(b => b.V).DefaultIfEmpty(-1).Min(),
            Avg = g.Select(b => b.V).DefaultIfEmpty().Average(),
            Sum = g.Select(b => b.V).DefaultIfEmpty().Sum(),
        }).OrderBy(x => x.K).ToList();
        var actual = l2.AsQueryable<Kv>().GroupJoin(r.AsQueryable<Kv>(), a => a.K, b => b.K, (a, g) => new
        {
            a.K,
            Max = g.Select(b => b.V).DefaultIfEmpty().Max(),
            Min = g.Select(b => b.V).DefaultIfEmpty(-1).Min(),
            Avg = g.Select(b => b.V).DefaultIfEmpty().Average(),
            Sum = g.Select(b => b.V).DefaultIfEmpty().Sum(),
        }).OrderBy(x => x.K);
        Assert.Equal(expected, actual.ToList());
        Assert.False(IsFullFallback(actual), ((IQueryExplainable)actual).InspectPlan(true).FormatReport());
    }

    [Fact]
    public void GroupJoin_DefaultIfEmpty_Max_Over_Nullable_Elements()
    {
        KnV[] right = [new() { K = 1, V = null }, new() { K = 2, V = 4 }, new() { K = 2, V = null }];
        using var l = DataFrame.From(Left);
        using var r = DataFrame.From(right);
        var expected = Left.GroupJoin(right, a => a.K, b => b.K, (a, g) => new { a.K, Max = g.Select(b => b.V).DefaultIfEmpty().Max() }).OrderBy(x => x.K).ToList();
        var actual = l.AsQueryable<Kv>().GroupJoin(r.AsQueryable<KnV>(), a => a.K, b => b.K, (a, g) => new { a.K, Max = g.Select(b => b.V).DefaultIfEmpty().Max() }).OrderBy(x => x.K).ToList();
        Assert.Equal(expected, actual);
    }

    [Fact]
    public void Correlated_DefaultIfEmpty_Max_In_Filter()
    {
        using var l = DataFrame.From(Left);
        using var r = DataFrame.From(Right);
        var rq = r.AsQueryable<Kv>();
        var expected = Left.Where(a => Right.Where(b => b.K == a.K).Select(b => b.V).DefaultIfEmpty().Max() < 50).Select(a => a.K).ToList();
        var actual = l.AsQueryable<Kv>().Where(a => rq.Where(b => b.K == a.K).Select(b => b.V).DefaultIfEmpty().Max() < 50).Select(a => a.K).OrderBy(k => k).ToList();
        Assert.Equal(expected, actual);
    }

    // ---------------------------------------------------------------------------------------------
    // The row itself as a null target: `x.HasValue` / `x != null` on a single-entity row.
    // ---------------------------------------------------------------------------------------------

    public readonly record struct AllNullable(long? A, string? B);

    private static void AssertNativeEqual<T>(IEnumerable<T> expected, IQueryable<T> actual)
    {
        Assert.Equal(expected, actual.ToList());
        Assert.Contains("100% Native Pushdown", actual.Explain());
    }

    [Fact]
    public void Row_HasValue_And_Null_Checks_Run_Natively()
    {
        using var df = DataFrame.From(SLeft);
        var q = df.AsQueryable(SLeft);

        AssertNativeEqual(SLeft.Select(x => (SKv?)x).Select(x => x.HasValue), q.Select(x => (SKv?)x).Select(x => x.HasValue));
        AssertNativeEqual(SLeft.Select(x => (SKv?)x).Where(x => x.HasValue).Select(x => x.Value.K), q.Select(x => (SKv?)x).Where(x => x.HasValue).Select(x => x.Value.K));
        AssertNativeEqual(SLeft.Select(x => (SKv?)x).Where(x => x != null).Select(x => x!.Value.V), q.Select(x => (SKv?)x).Where(x => x != null).Select(x => x!.Value.V));

        using var dfc = DataFrame.From(Left);
        var qc = dfc.AsQueryable<Kv>();
        AssertNativeEqual(Left.Where(x => x != null).Select(x => x.K), qc.Where(x => x != null).Select(x => x.K));
        AssertNativeEqual(Left.Select(x => x == null), qc.Select(x => x == null));
    }

    [Fact]
    public void Row_HasValue_After_Conditional_Null_Row_Matches_Linq()
    {
        using var df = DataFrame.From(SLeft);
        var q = df.AsQueryable(SLeft);
        var expected = SLeft.Select(x => x.K > 1 ? (SKv?)x : null).Select(x => x.HasValue).ToList();
        Assert.Equal(expected, q.Select(x => x.K > 1 ? (SKv?)x : null).Select(x => x.HasValue).ToList());
    }

    [Fact]
    public void Row_HasValue_Without_A_Non_Nullable_Member_Is_Not_Probed()
    {
        // No member column can tell the row's presence, so the projection runs on the client. The rows of a table are all
        // there, also one of nulls alone.
        AllNullable[] rows = [new(1, "a"), new(null, null)];
        using var df = DataFrame.From(rows);
        var q = df.AsQueryable(rows).Select(x => (AllNullable?)x).Select(x => x.HasValue);
        Assert.DoesNotContain("100% Native Pushdown", q.Explain());
        Assert.Equal([true, true], q.ToList());
    }

    [Fact]
    public void Row_HasValue_Reads_A_Null_In_A_Non_Nullable_Member_As_Absent()
    {
        // Accepted deviation (2026-11-08): the row's presence is probed through a non-nullable member's column, so
        // a null there (data LINQ to Objects cannot hold) reads as an absent row instead of failing materialization.
        using var df = DataFrame.FromColumns(new { K = new long?[] { 1, null }, V = new long?[] { 10, 20 } });
        var q = df.AsQueryable<SKv>();
        Assert.Equal([true, false], q.Select(x => (SKv?)x).Select(x => x.HasValue).ToList());
    }

    // ---------------------------------------------------------------------------------------------
    // Correlated subqueries (2026-11-25 probes): a negated comparison with a correlated aggregate, NaN correlation
    // keys, and nested collections of unmatched rows.
    // ---------------------------------------------------------------------------------------------

    public class CorrOuter
    {
        public long K { get; set; }
        public long? V { get; set; }
        public double D { get; set; }
        public int N { get; set; }
    }

    public class CorrInner
    {
        public long K { get; set; }
        public long? V { get; set; }
        public double D { get; set; }
    }

    private static readonly CorrOuter[] COuter =
    [
        new() { K = 1, V = 4, D = 0.5, N = 1 },
        new() { K = 1, V = null, D = double.NaN, N = 9 },
        new() { K = 2, V = 30, D = 5.0, N = 0 },
        new() { K = 2, V = null, D = 1.0, N = 5 },
        new() { K = 3, V = 7, D = double.NaN, N = 2 },
        new() { K = 4, V = 1, D = 1.0, N = 3 },
    ];

    private static readonly CorrInner[] CInner =
    [
        new() { K = 1, V = 5, D = 1.0 },
        new() { K = 1, V = null, D = double.NaN },
        new() { K = 2, V = 20, D = 2.0 },
        new() { K = 3, V = null, D = 3.0 },
    ];

    private static void AssertCorrelated(Func<IQueryable<CorrOuter>, IQueryable<CorrInner>, IQueryable<CorrOuter>> build)
    {
        using var lo = DataFrame.From(COuter);
        using var li = DataFrame.From(CInner);
        var query = build(lo.AsQueryable<CorrOuter>(), li.AsQueryable<CorrInner>());
        var expected = build(COuter.AsQueryable(), CInner.AsQueryable()).AsEnumerable().Select(x => (x.K, x.N)).ToList();
        var plan = ((IQueryExplainable)query).InspectPlan(true);
        Assert.False(plan.IsFullFallback);
        Assert.False(plan.HasClientPredicates);
        Assert.Equal(expected, [.. query.Select(x => new { x.K, x.N }).AsEnumerable().Select(x => (x.K, x.N))]);
    }

    [Fact]
    public void Negated_Comparison_With_A_Correlated_Aggregate_Keeps_Null_Rows()
    {
        // `!(a < agg)` used to become `a >= agg`, which drops the rows where a side is null (C# `!(null < x)` is true).
        AssertCorrelated((o, i) => o.Where(x => !(x.V < i.Where(y => y.K == x.K).Max(y => y.V))));
        AssertCorrelated((o, i) => o.Where(x => !(x.V >= i.Where(y => y.K == x.K).Sum(y => y.V))));
        AssertCorrelated((o, i) => o.Where(x => !(i.Where(y => y.K == x.K).Max(y => y.V) > x.V)));
        // with a theta condition
        AssertCorrelated((o, i) => o.Where(x => !(x.V < i.Where(y => y.K == x.K && y.D < x.D).Max(y => y.V))));
    }

    [Fact]
    public void Negated_Comparison_With_A_Correlated_Aggregate_Keeps_NaN_Rows()
    {
        // K = 4 has no inner rows, where LINQ's non-nullable Max throws: it is left out.
        AssertCorrelated((o, i) => o.Where(x => x.K < 4).Where(x => !(x.D < i.Where(y => y.K == x.K).Max(y => y.D))));
        AssertCorrelated((o, i) => o.Where(x => x.K < 4).Where(x => !(x.D >= i.Where(y => y.K == x.K).Max(y => y.D))));
    }

    public class NanKey
    {
        public long Id { get; set; }
        public double A { get; set; }
        public double? B { get; set; }
    }

    [Fact]
    public void NaN_Correlation_Key_Never_Matches()
    {
        // C# `NaN == NaN` is false; a join key matches equal NaNs, so NaN inner keys are filtered out.
        NanKey[] rows = [new() { Id = 1, A = 1, B = 1 }, new() { Id = 2, A = double.NaN, B = double.NaN }, new() { Id = 3, A = 3, B = null }];
        using var df = DataFrame.From(rows);
        var q = df.AsQueryable<NanKey>();
        var r = rows.AsQueryable();
        void Check(Func<IQueryable<NanKey>, IQueryable<NanKey>> build)
        {
            var query = build(q);
            Assert.False(((IQueryExplainable)query).InspectPlan(true).IsFullFallback);
            Assert.Equal(build(r).Select(x => x.Id).ToList(), query.Select(x => x.Id).ToList());
        }
        Check(s => s.Where(x => s.Any(y => y.A == x.A && y.Id != 0)));
        Check(s => s.Where(x => !s.Any(y => y.A == x.A && y.Id != 0)));
        Check(s => s.Where(x => s.Count(y => y.A == x.A) > 0));
        Check(s => s.Where(x => s.Any(y => y.B == x.B)));
        Check(s => s.Where(x => !s.Any(y => y.B == x.A)));
        Check(s => s.Where(x => s.Any(y => y.A == x.A && y.Id < x.Id)));
    }

    [Fact]
    public void Correlated_Collection_Of_An_Unmatched_Row_Is_Empty()
    {
        // The left join leaves no list for a row without matches; ToList / ToArray never yield null.
        using var lo = DataFrame.From(COuter);
        using var li = DataFrame.From(CInner);
        var o = lo.AsQueryable<CorrOuter>();
        var i = li.AsQueryable<CorrInner>();
        var lists = o.Select(x => new { x.K, x.N, Vs = i.Where(y => y.K == x.K).Select(y => y.V).ToList() }).ToList();
        var expectedLists = COuter.Select(x => new { x.K, x.N, Vs = CInner.Where(y => y.K == x.K).Select(y => y.V).ToList() }).ToList();
        Assert.Equal(expectedLists.Select(x => (x.K, x.N, string.Join(",", x.Vs))), lists.Select(x => (x.K, x.N, string.Join(",", x.Vs))));
        Assert.All(lists, x => Assert.NotNull(x.Vs));
        var arrays = o.Select(x => new { x.K, Ds = i.Where(y => y.K == x.K && y.D < x.D).Select(y => y.D).ToArray() }).ToList();
        var expectedArrays = COuter.Select(x => new { x.K, Ds = CInner.Where(y => y.K == x.K && y.D < x.D).Select(y => y.D).ToArray() }).ToList();
        Assert.Equal(expectedArrays.Select(x => (x.K, string.Join(",", x.Ds))), arrays.Select(x => (x.K, string.Join(",", x.Ds))));
        Assert.All(arrays, x => Assert.NotNull(x.Ds));
    }

    [Fact]
    public void Subquery_With_Its_Own_Let_Reads_The_Outer_Let()
    {
        // C# query syntax names the transparent identifiers of an outer and an inner `let` alike: inside the
        // subquery, the outer one must still read the outer row.
        using var lo = DataFrame.From(COuter);
        using var li = DataFrame.From(CInner);
        static IQueryable<long> Filtered(IQueryable<CorrOuter> outer, IQueryable<CorrInner> inner) =>
            from x in outer
            let limit = x.N * 2
            where (from y in inner let w = y.K * 10 where y.K == x.K && w > limit select y).Any()
            select x.K * 100 + x.N;
        static IQueryable<long> Counted(IQueryable<CorrOuter> outer, IQueryable<CorrInner> inner) =>
            from x in outer
            let limit = x.N * 2
            select x.K * 1000 + (from y in inner let w = y.K * 10 where y.K == x.K && w > limit select y).Count();
        Assert.Equal(Filtered(COuter.AsQueryable(), CInner.AsQueryable()).ToList(), Filtered(lo.AsQueryable<CorrOuter>(), li.AsQueryable<CorrInner>()).ToList());
        Assert.Equal(Counted(COuter.AsQueryable(), CInner.AsQueryable()).ToList(), Counted(lo.AsQueryable<CorrOuter>(), li.AsQueryable<CorrInner>()).ToList());
    }

    private record Readings(int Id, double[] D, float[] F, double?[] O);

    /// <summary>
    /// .NET's Min of a list of floating values is NaN as soon as one is (Max passes NaN over); the engine's min of the list
    /// passed it over, silently (2026-12-17).
    /// </summary>
    [Fact]
    public void Min_Of_A_List_Of_Floating_Values_Is_NaN_As_Soon_As_One_Is()
    {
        Readings[] rows =
        [
            new(1, [1.5, double.NaN, -2], [1.5f, float.NaN], [null, double.NaN, 3]), new(2, [double.NaN], [float.NaN], [null]),
            new(3, [0.5, double.PositiveInfinity], [2f], [4, 1]), new(4, [], [], []),
        ];
        using var frame = DataFrame.From<Readings>(rows);
        static IQueryable<string> Query(IQueryable<Readings> q) => q.Where(x => x.Id != 4).OrderBy(x => x.Id).Select(x =>
            $"{x.Id}:{x.D.Min()},{x.D.Max()},{x.F.Min()},{x.O.Min()},{x.D.Min(v => v * 2)},{x.D.Select(v => v + 1).Min()}");
        Assert.Equal(Query(rows.AsQueryable()).ToList(), Query(frame.AsQueryable<Readings>()).ToList());
        // A list without elements has no Min: null where nulls are allowed.
        Assert.Equal([null], frame.AsQueryable<Readings>().Where(x => x.Id == 4).Select(x => x.O.Min()).ToList());
    }
}
