#nullable enable annotations
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// A SelectMany over a query of its own whose operators read the outer row (the first rows of each, a grouping, ...):
/// the whole query runs in the engine and gives the rows LINQ to Objects does, in its order.
/// </summary>
public class LinqLateralTests
{
    private record Pair(int X, int Y);
    private record Maybe(int X, int? Y);
    private readonly record struct Point(int A, int B, int C);
    private record Item(int Id, double? Price, DayOfWeek Day, string? Name);
    private record Reading(int Id, double Value, int? Key);

    private static readonly ClashRow[] Rows =
    [
        new(1, 2, 3), new(2, 1, 3), new(3, 3, 1), new(1, 1, 2), new(2, 3, 2), new(1, 2, 3), new(4, 1, 5), new(5, 4, 4), new(2, 5, 1), new(4, 5, 2), new(3, 2, 7), new(6, 6, 3),
    ];
    private static readonly ClashRow[] Others = [new(7, 1, 9), new(8, 2, 4), new(9, 1, 4), new(7, 2, 6), new(8, 1, 2), new(1, 3, 3), new(2, 2, 6), new(3, 9, 1)];

    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>, IQueryable<Pair>>> Pairs = new()
    {
        ["the first two"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2) select new Pair(x.C, y.A),
        ["the first two, of itself"] = (q, r) => from x in q from y in q.Where(y => y.B == x.A).OrderByDescending(y => y.C).ThenBy(y => y.A).Take(2) select new Pair(x.C, y.C),
        ["the first two, by a range"] = (q, r) => from x in q from y in r.Where(y => y.C > x.C).OrderBy(y => y.A).Take(2) select new Pair(x.A, y.A),
        ["the first two, by a key and a range"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A && y.C >= x.B).Take(2) select new Pair(x.A, y.A),
        ["the second"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Skip(1).Take(1) select new Pair(x.A, y.A),
        ["the last"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).TakeLast(1) select new Pair(x.A, y.A),
        ["all but the last"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).SkipLast(1) select new Pair(x.A, y.A),
        ["ordered"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderByDescending(y => y.C) select new Pair(x.A, y.A),
        ["ordered by the row"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).OrderBy(y => y.C * (x.B - 2)).Take(2) select new Pair(x.A, y.A),
        ["reversed"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Reverse() select new Pair(x.A, y.A),
        ["distinct values"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).Select(y => y.C).Distinct() select new Pair(x.A, y),
        ["distinct by"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).DistinctBy(y => y.C) select new Pair(x.A, y.A),
        ["values that read the row"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Take(2).Select(y => y.C * 10 + x.B) select new Pair(x.A, y),
        ["values that read the row, first"] = (q, r) => from x in q from y in r.Select(y => new { K = y.B, V = y.C + x.B }).Where(y => y.K == x.A).OrderBy(y => y.V).Take(2) select new Pair(x.A, y.V),
        ["a limit, then a condition"] = (q, r) => from x in q from y in r.OrderBy(y => y.C).Take(5).Where(y => y.B == x.A) select new Pair(x.A, y.A),
        ["a condition after the limit"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2) where y.A > x.C select new Pair(x.A, y.A),
        ["groups"] = (q, r) => from x in q from g in r.Where(y => y.B <= x.A).GroupBy(y => y.B).Select(g => new { g.Key, N = g.Count() }) select new Pair(x.A, g.Key * 100 + g.N),
        ["groups of a join"] = (q, r) => from x in q from v in r.Where(y => y.B == x.A).Join(q, y => y.C, z => z.A, (y, z) => new { y.A, z.B }).OrderBy(v => v.B).ThenBy(v => v.A).Take(2) select new Pair(x.A, v.A * 10 + v.B),
        ["two parts"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Select(y => y.C).Concat(q.Where(z => z.B == x.A).Select(z => z.A)) select new Pair(x.A, y),
        ["the condition on the row alone"] = (q, r) => from x in q from y in r.Where(y => x.A > 2).OrderBy(y => y.C).Take(2) select new Pair(x.A, y.A),
        ["a subquery inside"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A && q.Any(z => z.C == y.C && z.B == x.B)).OrderBy(y => y.A).Take(2) select new Pair(x.A, y.A),
        ["two in a row"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2) from z in q.Where(z => z.C >= y.B && z.B == x.B).OrderBy(z => z.C).Take(1) select new Pair(x.A * 10 + y.A, z.C),
        ["the second reads the first alone"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Take(2) from z in q.Where(z => z.A == y.B).Take(1) select new Pair(x.A * 10 + y.A, z.C),
        ["one in another"] = (q, r) => from x in q from v in r.Where(y => y.B == x.A).SelectMany(y => q.Where(z => z.B <= y.B && z.C <= x.C).OrderBy(z => z.A).Take(1), (y, z) => new { y.A, z.C }).Take(3) select new Pair(x.A, v.A * 10 + v.C),
        ["after a let"] = (q, r) => from x in q let k = x.A + 1 from y in r.Where(y => y.B == k).OrderBy(y => y.C).Take(1) select new Pair(x.A + k, y.A),
        ["after an object a let builds"] = (q, r) => from x in q let key = new { x.A, B = x.B + 1 } from y in r.Where(y => y.B == key.A && y.C > key.B).OrderBy(y => y.C).Take(1) select new Pair(key.B, y.A),
        ["after a filter and an order"] = (q, r) => from x in q where x.A < 4 orderby x.C, x.B from y in r.Where(y => y.B == x.A).Take(1) select new Pair(x.C, y.A),
        ["after a join"] = (q, r) => from x in q join w in r on x.A equals w.B from y in r.Where(y => y.B == w.B && y.C <= x.C + 1).OrderBy(y => y.A).Take(1) select new Pair(x.A * 10 + w.A, y.A),
        ["over groups"] = (q, r) => from g in q.GroupBy(x => x.A).Select(g => new { g.Key, N = g.Count() }) from y in r.Where(y => y.B == g.Key).OrderBy(y => y.C).Take(OfEach) select new Pair(g.Key * 10 + g.N, y.A),
        ["ordered afterwards"] = (q, r) => (from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2) orderby y.A descending, x.C select new Pair(x.C, y.A)).Take(4),
        ["grouped afterwards"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2) group new { x, y } by y.A into g select new Pair(g.Key, g.Sum(p => p.x.C)),
        ["in a subquery, whose row the chosen rows alone read"] = (q, r) => from x in q select new Pair(x.A, r.SelectMany(y => q.Where(z => z.C >= y.B && z.B <= x.B).OrderBy(z => z.C).Take(2), (y, z) => z.C).Sum()),
        ["in a subquery"] = (q, r) => from x in q select new Pair(x.A, (from y in r where y.B == x.A from z in q.Where(z => z.C >= y.B && z.B <= x.B).OrderBy(z => z.C).Take(2) select z.C).Sum()),
    };

    private const int OfEach = 1;
    private static readonly ClashRow Nothing = new(-1, -2, -3);

    /// <summary>Counts read from the outer row, 0 and below among them (A is 1 to 6).</summary>
    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>, IQueryable<Pair>>> Counts = new()
    {
        ["take"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(x.B) select new Pair(x.A, y.A),
        ["take, below 1 too"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).OrderBy(y => y.C).ThenBy(y => y.A).Take(x.C - 3) select new Pair(x.A, y.A),
        ["skip, below 1 too"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).OrderBy(y => y.C).ThenBy(y => y.A).Skip(x.C - 3) select new Pair(x.A, y.A),
        ["take the last"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).OrderBy(y => y.C).ThenBy(y => y.A).TakeLast(x.B - 1) select new Pair(x.A, y.A),
        ["skip the last"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).OrderBy(y => y.C).ThenBy(y => y.A).SkipLast(x.B - 1) select new Pair(x.A, y.A),
        ["a page"] = (q, r) => from x in q from y in r.Where(y => y.C > 1).OrderBy(y => y.C).ThenBy(y => y.A).Skip(x.A - 1).Take(x.B) select new Pair(x.A, y.A),
        ["of a table, no condition"] = (q, r) => from x in q from y in r.Take(x.A) select new Pair(x.A, y.A),
        ["then a condition"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Take(x.B) where y.C > 3 select new Pair(x.A, y.C),
        ["then more"] = (q, r) => from x in q from y in r.Where(y => y.B <= x.A).Take(x.B).Select(y => y.C).Distinct() select new Pair(x.A, y),
        ["in a subquery"] = (q, r) => q.Select(x => new Pair(x.A, r.Where(y => y.B <= x.A).OrderBy(y => y.C).ThenBy(y => y.A).Take(x.B).Sum(y => y.A))),
        ["in a subquery's test"] = (q, r) => q.Where(x => r.Where(y => y.B <= x.A).Skip(x.B).Any()).Select(x => new Pair(x.A, x.B)),
    };

    /// <summary>A value for the rows without any.</summary>
    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>, IQueryable<Pair>>> Given = new()
    {
        ["a number"] = (q, r) => from x in q from v in r.Where(y => y.B == x.A).OrderBy(y => y.C).Select(y => y.C).Take(1).DefaultIfEmpty(-1) select new Pair(x.A, v),
        ["a number of the row"] = (q, r) => from x in q from v in r.Where(y => y.B == x.A).OrderBy(y => y.C).Select(y => y.C).Take(1).DefaultIfEmpty(x.C * -10) select new Pair(x.A, v),
        ["a captured row"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2).DefaultIfEmpty(Nothing) select new Pair(x.A, y.A * 100 + y.C),
        ["a row built of the row"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2).DefaultIfEmpty(new ClashRow(x.C, -x.B, 0)) select new Pair(y.A, y.B),
        ["the whole row given"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Take(1).DefaultIfEmpty(Nothing) where y.A < 0 || y.C > 3 select new Pair(x.A, y.B),
        ["by a key alone"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).DefaultIfEmpty(Nothing) select new Pair(x.A, y.A),
        ["by a range"] = (q, r) => from x in q from y in r.Where(y => y.C > x.C + 2).OrderBy(y => y.A).Take(2).DefaultIfEmpty(Nothing) select new Pair(x.A, y.A),
        ["by the row alone"] = (q, r) => from x in q from y in r.Where(y => x.A > 2).OrderBy(y => y.C).Take(1).DefaultIfEmpty(Nothing) select new Pair(x.A, y.A),
        ["a count of the row too"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(x.B - 1).DefaultIfEmpty(Nothing) select new Pair(x.A, y.A),
        ["two in a row"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Take(1).DefaultIfEmpty(Nothing) from v in q.Where(z => z.A == y.A).Select(z => z.C).Take(1).DefaultIfEmpty(y.C) select new Pair(x.A, v),
    };

    /// <summary>For each group, rows of another query that its key or its aggregates choose.</summary>
    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>, IQueryable<Pair>>> OfGroups = new()
    {
        ["by the key"] = (q, r) => q.GroupBy(x => x.A).SelectMany(g => r.Where(y => y.B == g.Key).OrderBy(y => y.C).Take(1), (g, y) => new Pair(g.Key, y.A)),
        ["by the key alone"] = (q, r) => q.GroupBy(x => x.A).SelectMany(g => r.Where(y => y.B == g.Key), (g, y) => new Pair(g.Key, y.A)),
        ["an aggregate in the result"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key).Take(2) select new Pair(g.Key * 100 + g.Count(), g.Sum(x => x.C) * 100 + y.A),
        ["an aggregate in the condition"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.C > g.Max(x => x.C)).OrderBy(y => y.A).ThenBy(y => y.C).Take(2) select new Pair(g.Key, y.A),
        ["as many as the group"] = (q, r) => from x in q group x by x.A into g from y in r.OrderBy(y => y.C).ThenBy(y => y.A).Take(g.Count()) select new Pair(g.Key, y.A),
        ["of a key of two"] = (q, r) => from x in q group x by new { x.A, x.B } into g from y in r.Where(y => y.B == g.Key.A && y.C >= g.Key.B).Take(1) select new Pair(g.Key.A * 10 + g.Key.B, y.A),
        ["groups filtered first"] = (q, r) => from x in q group x by x.A into g where g.Count() > 1 from y in r.Where(y => y.B == g.Key).Take(1) select new Pair(g.Key, y.A),
        ["or nothing"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key).Take(1).DefaultIfEmpty(Nothing) select new Pair(g.Key, y.A),
        ["an aggregate with a condition"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key).Take(1) select new Pair(g.Count(x => x.B > 1), y.A),
        ["an aggregate of another query"] = (q, r) => q.GroupBy(x => x.A).SelectMany(g => r.Where(y => y.B == g.Key && y.C > q.Where(z => z.A == g.Key).Min(z => z.B)).Take(1), (g, y) => new Pair(g.Key, y.A * 10 + r.Count(z => z.B == g.Key))),
        ["no result selector"] = (q, r) => q.GroupBy(x => x.A).SelectMany(g => r.Where(y => y.B == g.Key).OrderBy(y => y.C).Take(1)).Select(y => new Pair(y.A, y.B)),
        ["ordered afterwards"] = (q, r) => from x in q group x by x.A into g select new { g.Key, N = g.Count() } into g from y in r.Where(y => y.B == g.Key).Take(2) orderby y.C, g.Key select new Pair(g.Key * 10 + g.N, y.C),
    };

    /// <summary>The group read by clauses after the rows chosen for it: query syntax keeps it beside them.</summary>
    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>, IQueryable<Pair>>> GroupsKept = new()
    {
        ["ordered by its key"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key).Take(2) orderby y.C descending, g.Key select new Pair(g.Key, y.C),
        ["filtered by an aggregate"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key).Take(2) where g.Count() > 1 && y.A > 1 select new Pair(g.Key, y.C),
        ["a let of an aggregate"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key).Take(2) let s = g.Sum(x => x.C) + y.C where s > 5 select new Pair(g.Key * 100 + s, y.A),
        ["another query after it"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key).Take(1) from z in q.Where(z => z.C > y.B && z.A == g.Key).OrderBy(z => z.C).ThenBy(z => z.B).Take(2) orderby g.Max(x => x.B), g.Key, z.C select new Pair(g.Key * 10 + y.A, z.C * 10 + g.Count()),
        ["joined after it"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key).Take(1) join z in q on g.Key equals z.B orderby g.Key, z.C, z.A select new Pair(g.Key * 10 + y.A, z.C + g.Min(x => x.C)),
        ["grouped again"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key).Take(2) group g.Count() by y.C into h orderby h.Key select new Pair(h.Key, h.Sum()),
        ["by a key of two"] = (q, r) => from x in q group x by new { x.A, x.B } into g from y in r.Where(y => y.B == g.Key.A).Take(1) orderby g.Key.B, g.Key.A select new Pair(g.Key.A, g.Key.B),
        ["a limit after it"] = (q, r) => (from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key) orderby g.Key descending, y.C select new Pair(g.Key, y.C)).Skip(1).Take(3),
        ["or nothing"] = (q, r) => from x in q group x by x.A into g from y in r.Where(y => y.B == g.Key).Take(1).DefaultIfEmpty() orderby g.Key select new Pair(g.Key, y == null ? -1 : y.A),
        ["kept by a member"] = (q, r) => q.GroupBy(x => x.A).SelectMany(g => r.Where(y => y.B == g.Key).Take(2), (g, y) => new { Group = g, y.C }).Where(t => t.Group.Count() < 3).Select(t => new Pair(t.Group.Key, t.C)),
    };

    public static TheoryData<string> GroupKeptShapes => [.. GroupsKept.Keys];

    [Theory]
    [MemberData(nameof(GroupKeptShapes))]
    public void A_group_read_after_the_rows_chosen_for_it(string shape) => Same(Rows, Others, GroupsKept[shape]);

    public static TheoryData<string> GroupShapes => [.. OfGroups.Keys];

    [Theory]
    [MemberData(nameof(GroupShapes))]
    public void Each_group_with_the_rows_chosen_for_it(string shape) => Same(Rows, Others, OfGroups[shape]);

    public static TheoryData<string> CountShapes => [.. Counts.Keys];
    public static TheoryData<string> GivenShapes => [.. Given.Keys];

    [Theory]
    [MemberData(nameof(CountShapes))]
    public void As_many_rows_as_the_row_says(string shape) => Same(Rows, Others, Counts[shape]);

    [Theory]
    [MemberData(nameof(GivenShapes))]
    public void A_row_without_any_comes_with_the_value_given(string shape) => Same(Rows, Others, Given[shape]);

    private class Settable
    {
        public int A { get; set; }
        public int B { get; set; } = 5;
    }

    /// <summary>A member the given object's initializer leaves out has a value only its constructor knows.</summary>
    [Fact]
    public void A_given_object_lacking_a_member_is_refused()
    {
        using var frame = DataFrame.From<ClashRow>(Rows);
        IQueryable<ClashRow> q = frame.AsQueryable<ClashRow>();
        var items = q.Select(x => new Settable { A = x.A, B = x.B });

        string message = Assert.Throws<PolarsPushdownException>(() =>
            q.SelectMany(x => items.Where(y => y.B == x.A + 3).Take(1).DefaultIfEmpty(new Settable { A = x.C }), (x, y) => new Pair(x.A, y.B)).ToArray()).Message;
        Assert.Contains("the value of DefaultIfEmpty does not give every member", message);
    }

    [Fact]
    public void A_count_below_1_is_0()
    {
        Same(Rows, Others, (q, r) => q.Take(-1));
        Same(Rows, Others, (q, r) => q.Skip(-1).Take(3));
        Same(Rows, Others, (q, r) => q.TakeLast(-2));
        Same(Rows, Others, (q, r) => q.SkipLast(-2));
        Same(Rows, Others, (q, r) => q.TakeLast(0));
    }

    /// <summary>A null in the rows chosen is theirs, not a missing row; a null given is one; enums and text are given as any value.</summary>
    [Fact]
    public void A_given_value_with_nulls_enums_and_text()
    {
        Item[] items = [new(1, null, DayOfWeek.Friday, null), new(2, 2.5, DayOfWeek.Monday, "two")];

        Same(Rows, items, (q, r) => from x in q from y in r.Where(y => y.Id == x.A).Take(1).DefaultIfEmpty(new Item(0, 9.5, DayOfWeek.Sunday, "none")) select new { x.A, y.Id, y.Price, y.Day, y.Name });
        Same(Rows, items, (q, r) => from x in q from y in r.Where(y => y.Id == x.A).Take(1).DefaultIfEmpty(new Item(x.B, null, DayOfWeek.Tuesday, null)) select new { x.A, y.Id, y.Price, y.Day, y.Name });
        Same(Rows, items, (q, r) => from x in q from y in r.Where(y => y.Id == x.A).Take(1).DefaultIfEmpty(null) select new { x.A, Id = y == null ? -1 : y.Id });
        Same(Rows, items, (q, r) => from x in q from v in r.Where(y => y.Id == x.A).Select(y => y.Price).Take(1).DefaultIfEmpty(7.5) select new { x.A, v });
    }

    private static readonly Dictionary<string, Func<IQueryable<ClashRow>, IQueryable<ClashRow>, IQueryable<Maybe>>> OrNothing = new()
    {
        ["the first"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).DefaultIfEmpty() select new Maybe(x.A, y == null ? null : y.A),
        ["the first two, by a range"] = (q, r) => from x in q from y in r.Where(y => y.C > x.C + 2).OrderBy(y => y.A).Take(2).DefaultIfEmpty() select new Maybe(x.A, y == null ? null : y.A),
        ["by a key and the row alone"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A && x.C > 2).OrderBy(y => y.C).Take(1).DefaultIfEmpty() select new Maybe(x.A, y == null ? null : y.A),
        ["a range without a limit"] = (q, r) => from x in q from y in r.Where(y => y.C > x.C + 2).DefaultIfEmpty() select new Maybe(x.A, y == null ? null : y.A),
        ["the row alone"] = (q, r) => from x in q from y in r.Where(y => x.A > 2).OrderBy(y => y.C).Take(2).DefaultIfEmpty() select new Maybe(x.A, y == null ? null : y.A),
        ["two in a row"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).Take(1).DefaultIfEmpty() from z in r.Where(z => z.A == x.C).Take(1).DefaultIfEmpty() select new Maybe(x.A, z == null ? (y == null ? null : y.A) : z.C),
        ["without a row"] = (q, r) => from x in q where !r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).Any() select new Maybe(x.A, null),
        ["a missing row filtered"] = (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).DefaultIfEmpty() where y == null select new Maybe(x.A, null),
        ["numbers, 0 for none"] = (q, r) => from x in q from v in r.Where(y => y.B == x.A).OrderBy(y => y.C).Select(y => y.C).Take(1).DefaultIfEmpty() select new Maybe(x.A, v),
    };

    public static TheoryData<string> PairShapes => [.. Pairs.Keys];
    public static TheoryData<string> OrNothingShapes => [.. OrNothing.Keys];

    [Theory]
    [MemberData(nameof(PairShapes))]
    public void Each_row_with_the_rows_chosen_for_it(string shape) => Same(Rows, Others, Pairs[shape]);

    [Theory]
    [MemberData(nameof(OrNothingShapes))]
    public void A_row_without_any_comes_once(string shape) => Same(Rows, Others, OrNothing[shape]);

    [Fact]
    public void Over_no_rows()
    {
        foreach (var query in Pairs.Values.Concat(Counts.Values).Concat(Given.Values).Concat(OfGroups.Values).Concat(GroupsKept.Values))
        {
            Same([], Others, query);
            Same(Rows, [], query);
        }
        foreach (var query in OrNothing.Values)
        {
            Same([], Others, query);
            Same(Rows, [], query);
        }
    }

    [Fact]
    public void Whole_rows_in_the_result()
    {
        Same(Rows, Others, (q, r) => q.SelectMany(x => r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2)));
        Same(Rows, Others, (q, r) => q.SelectMany(x => r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(2), (x, y) => new { x, y }));
        Same(Rows, Others, (q, r) => q.SelectMany(x => r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).DefaultIfEmpty(), (x, y) => new { x, y }));
        Same(Rows, Others, (q, r) => q.SelectMany(x => r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1), (x, y) => x));
    }

    /// <summary>The element of a struct is never null: a row without any has its default.</summary>
    [Fact]
    public void A_missing_struct_is_its_default()
    {
        Point[] points = [new(7, 1, 9), new(8, 2, 4), new(9, 1, 4), new(7, 2, 6)];

        Same(Rows, points, (q, r) => from x in q from y in r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).DefaultIfEmpty() select new { x.A, y.C, y.B });
        Same(Rows, points, (q, r) => q.SelectMany(x => r.Where(y => y.B == x.A).OrderBy(y => y.C).Take(1).DefaultIfEmpty()));
    }

    /// <summary>== of the rows decides, as LINQ to Objects': a null key matches a null, a NaN nothing, 0 matches -0.</summary>
    [Fact]
    public void Keys_that_are_null_NaN_or_a_negative_zero()
    {
        Reading[] readings = [new(1, double.NaN, null), new(2, 0.0, 1), new(3, -0.0, 1), new(4, double.NaN, null), new(5, 1.5, 2)];

        Same(readings, readings, (q, r) => from x in q from y in r.Where(y => y.Key == x.Key).OrderByDescending(y => y.Id).Take(1) select new Pair(x.Id, y.Id));
        Same(readings, readings, (q, r) => from x in q from y in r.Where(y => y.Value == x.Value).OrderByDescending(y => y.Id).Take(1).DefaultIfEmpty() select new { x.Id, Other = y == null ? 0 : y.Id });
        Same(readings, readings, (q, r) => from x in q from y in r.Where(y => y.Value <= x.Value && y.Key == x.Key).OrderByDescending(y => y.Id).Take(2) select new Pair(x.Id, y.Id));
    }

    /// <summary>A key of several values is an object in the result, its members values of the row.</summary>
    [Fact]
    public void A_group_key_of_several_values_read_whole()
    {
        Same(Rows, Others, (q, r) => from x in q group x by new { x.A, x.B } into g from y in r.Where(y => y.B == g.Key.A).Take(1) select new { g.Key, y.C });
        Same(Rows, Others, (q, r) => from x in q group x by new { x.A, x.B } into g from y in r.Where(y => y.B == g.Key.A).Take(2) orderby y.C, g.Key.B select new { g.Key, N = g.Count(), y.C });
    }

    /// <summary>What has no plan says so, instead of failing on the outer row's name.</summary>
    [Fact]
    public void What_does_not_translate_is_named()
    {
        using var left = DataFrame.From<ClashRow>(Rows);
        IQueryable<ClashRow> q = left.AsQueryable<ClashRow>();

        Refused(q.SelectMany(x => q.Where(y => y.B == x.A).OrderBy(y => y.C, Comparer<int>.Default).Take(1), (x, y) => new Pair(x.A, y.A)), "The sequence of a SelectMany reads the outer row", "OrderBy");
        Refused(q.SelectMany(x => q.Where(y => y.B == x.A).Take(1).DefaultIfEmpty(Other(x)), (x, y) => new Pair(x.A, y.A)), "the value of DefaultIfEmpty", "Other(x)");
        Refused(q.GroupBy(x => x.A).SelectMany(g => q.Where(y => g.Any(x => x.B == y.B)).Take(1), (g, y) => new Pair(g.Key, y.A)), "reads the group itself", ".Select(g => new { g.Key");
        Refused(from x in q group x by x.A into g from y in q.Where(y => y.B == g.Key).Take(2) where g.Any(x => x.B == y.B) select new Pair(g.Key, y.C), "reads the group itself", "into g");
        // An aggregate that reads another row too, and groups of the same type from elsewhere.
        Refused(from x in q group x by x.A into g from y in q.Where(y => y.B == g.Key).Take(2) orderby y.C select new Pair(g.Sum(x => x.B * y.B), y.C));
        Refused(from x in q group x by x.A into g from y in q.Where(y => y.B == g.Key).Take(2) orderby y.C select new Pair(q.GroupBy(x => x.A).Where(h => h.Key > g.Key).Count(), y.C));
        Refused(from x in q group x by x.A into g from h in q.GroupBy(x => x.B).Where(h => h.Key == g.Key) select new Pair(g.Count(), h.Count()));
        Refused(from x in q group x by x.A into g from y in q.Where(y => y.B == g.Key).Take(2) orderby y.C select new Pair(g.Select(x => x.B + y.B).Sum(), y.C), "reads the group itself");

        Refused(from x in q group x by x.A into g from y in q.Where(y => y.B == g.Key).Take(2) select new { g, y.C }, "reads the group itself");

        static void Refused<T>(IQueryable<T> query, params string[] reasons)
        {
            string message = Assert.Throws<PolarsPushdownException>(() => query.ToArray()).Message;
            Assert.All(reasons, reason => Assert.Contains(reason, message));
        }
    }

    private static ClashRow Other(ClashRow row) => row with { A = -1 };

    private static void Same<T, U, R>(T[] rows, U[] others, Func<IQueryable<T>, IQueryable<U>, IQueryable<R>> query)
    {
        using var left = DataFrame.From<T>(rows);
        using var right = DataFrame.From<U>(others);
        var overFrames = query(left.AsQueryable<T>(), right.AsQueryable<U>());

        Assert.Contains("100% Native Pushdown]", overFrames.Explain());
        Assert.Equal(query(rows.AsQueryable(), others.AsQueryable()).ToArray(), overFrames.ToArray());
    }
}
