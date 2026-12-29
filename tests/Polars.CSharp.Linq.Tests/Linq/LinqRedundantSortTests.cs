using Polars.CSharp.Linq;
using static Polars.CSharp.Tests.LinqNullRowTests;

namespace Polars.CSharp.Tests;

/// <summary>
/// A sort of rows that come in its order already is taken out of the plan (KnownOrder): the rows, and what the steps
/// and ends after it give, are those of LINQ to Objects, which sorts.
/// </summary>
public class LinqRedundantSortTests
{
    private static readonly NrOther[] Others = [new(1, "c"), new(2, "a"), new(3, "zz")];

    private static int Sorts<T>(Func<IQueryable<NrRow>, IQueryable<NrOther>, IQueryable<T>> query)
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        using var others = DataFrame.From<NrOther>(Others);
        return query(rows.AsQueryable<NrRow>(), others.AsQueryable<NrOther>()).ExplainLogicalPlan().Split("Sort: [").Length - 1;
    }

    [Fact]
    public void A_Sort_Of_Rows_In_Its_Order_Is_Not_In_The_Plan()
    {
        // The second sort's key leads what the first gave; the rows between them were only taken away.
        Assert.Equal(1, Sorts((q, r) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key)));
        Assert.Equal(1, Sorts((q, r) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Skip(1).Take(4).OrderBy(x => x.Key).ThenBy(x => x.Id)));
        Assert.Equal(1, Sorts((q, r) => q.OrderByDescending(x => x.Key).Take(5).Select(x => new { K = x.Key, x.Id }).OrderByDescending(x => x.K)));
        // Not in its order: another direction, another key first, a key more than is known.
        Assert.Equal(2, Sorts((q, r) => q.OrderBy(x => x.Key).Take(5).OrderByDescending(x => x.Key)));
        Assert.Equal(2, Sorts((q, r) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Id)));
        Assert.Equal(2, Sorts((q, r) => q.OrderBy(x => x.Key).Take(5).OrderBy(x => x.Key).ThenBy(x => x.V)));
        // Through a join that keeps its left rows' order, and a distinct that keeps its rows'.
        Assert.Equal(1, Sorts((q, r) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(6).Join(r, x => x.Name, y => y.Name, (x, y) => new { x.Key, x.Id, Other = y.Id }).OrderBy(x => x.Key)));
        Assert.Equal(1, Sorts((q, r) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(6).Select(x => new { x.Key, x.Name }).Distinct().OrderBy(x => x.Key)));
        // Groups come in the order of their keys' first rows: by Key, the leading one, when the rows are. (Sorted by all
        // its keys a grouping keeps no order at all, nor do distinct rows by all their columns, and the sort stays: it is what orders them.)
        Assert.Equal(1, Sorts((q, r) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(6).GroupBy(x => new { x.Key, x.Name }).Select(g => new { g.Key.Key, g.Key.Name, N = g.Count() }).OrderBy(x => x.Key)));
        Assert.Equal(2, Sorts((q, r) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(6).GroupBy(x => x.Key).Select(g => new { g.Key, N = g.Count() }).OrderBy(x => x.Key)));
        Assert.Equal(2, Sorts((q, r) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(6).Select(x => x.Key).Distinct().OrderBy(k => k)));
        // The key is computed after the first sort: nothing is known of it.
        Assert.Equal(2, Sorts((q, r) => q.OrderBy(x => x.Key).Take(5).Select(x => new { K = x.Key * -1, x.Id }).OrderBy(x => x.K)));
    }

    [Fact]
    public void Rows_Are_Those_Of_The_Sorts_As_Written()
    {
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key));
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Skip(1).Take(4).OrderBy(x => x.Key).ThenBy(x => x.Id));
        AssertSame((q, _) => q.OrderByDescending(x => x.Key).Take(5).Select(x => new { K = x.Key, x.Id }).OrderByDescending(x => x.K));
        // Ties of the second sort stand as the first left them (by V, not by Id).
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenByDescending(x => x.V).Take(6).OrderBy(x => x.Key).Select(x => x.Id));
        AssertSame((q, _) => q.OrderBy(x => x.Key).Take(5).OrderByDescending(x => x.Key));
        AssertSame((q, _) => q.OrderBy(x => x.Key).Take(5).OrderBy(x => x.Key).ThenBy(x => x.V));
        // Nulls first in both sorts.
        AssertSame((q, _) => q.OrderBy(x => x.Opt).ThenBy(x => x.Id).Take(6).OrderBy(x => x.Opt).Select(x => x.Id));
        // Through a join that keeps its left rows' order, a grouping in order of its keys and a distinct.
        AssertSame((q, r) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(6).Join(r, x => x.Name, y => y.Name, (x, y) => new { x.Key, x.Id, Other = y.Id }).OrderBy(x => x.Key));
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(6).GroupBy(x => x.Key).Select(g => new { g.Key, N = g.Count(), First = g.First().Id }).OrderBy(x => x.Key));
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(6).Select(x => x.Key).Distinct().OrderBy(k => k));
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(6).Select(x => new { x.Key, x.Name }).Distinct().OrderBy(x => x.Key));
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(6).GroupBy(x => new { x.Key, x.Name }).Select(g => new { g.Key.Key, g.Key.Name, N = g.Count() }).OrderBy(x => x.Key));
    }

    [Fact]
    public void Ends_Over_The_Sort_Taken_Out_Read_Its_Order()
    {
        // First, Last, ElementAt, Skip / Take and TakeLast read the order; Count, Sum and Any only that the end stands on
        // the plan without the sort.
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key).First());
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key).Last());
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key).First(x => x.V < 10));
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key).Last(x => x.V < 10));
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key).Count());
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key).Select(x => x.V).Sum());
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key).Select(x => x.Id).ElementAt(2));
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key).Skip(1).Take(2));
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key).TakeLast(2));
        AssertSame((q, _) => q.OrderBy(x => x.Key).ThenBy(x => x.Id).Take(5).OrderBy(x => x.Key).Any(x => x.V > 15));
    }
}
