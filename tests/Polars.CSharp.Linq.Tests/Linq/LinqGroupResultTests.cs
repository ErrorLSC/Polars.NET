using System.Collections;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;
using Kaminari.Samidare;

namespace Polars.CSharp.Tests;

public record GrRow(int Id, string Name, int V, int? Opt);

public record GrOther(int Id, string Name);

/// <summary>
/// Queries whose elements are groups. The plan ends at the GroupBy, and the steps after it run over the groups: the rows
/// of the result are those of LINQ to Objects, where the steps used to run over the rows to group (Take(1) gave one row).
/// </summary>
public class LinqGroupResultTests
{
    private static readonly GrRow[] Rows =
    [
        new(1, "c", 10, null), new(2, "b", 20, 1), new(3, "a", 5, null), new(4, "d", 7, 2),
        new(5, "c", 1, 1), new(6, "a", 5, 2), new(7, "e", 5, null), new(8, "c", 3, 2),
    ];

    // Two outer rows of equal values, and one without any match.
    private static readonly GrOther[] Others = [new(1, "c"), new(2, "a"), new(2, "a"), new(3, "zz")];

    private static bool IsOdd(int n) => n % 2 == 1;

    /// <summary>The elements as text, groups as key and members.</summary>
    private static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        GrRow r => $"#{r.Id}",
        GrOther o => $"~{o.Id}",
        ITuple t => "(" + string.Join(",", Enumerable.Range(0, t.Length).Select(i => Text(t[i]))) + ")",
        _ when value.GetType().Name.Contains("AnonymousType") => "{" + string.Join(",", value.GetType().GetProperties().Select(p => Text(p.GetValue(value)))) + "}",
        IEnumerable e => KeyOf(e) + "[" + string.Join(" ", e.Cast<object>().Select(Text)) + "]",
        _ => value.ToString(),
    };

    private static string KeyOf(object value) =>
        value.GetType().GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IGrouping<,>)) is { } grouping
            ? Text(grouping.GetProperty("Key").GetValue(value)) + ":"
            : "";

    private static void AssertSame<T>(Func<IQueryable<GrRow>, IQueryable<GrOther>, T> query)
    {
        using var rows = DataFrame.From<GrRow>(Rows);
        using var others = DataFrame.From<GrOther>(Others);
        Assert.Equal(Text(query(Rows.AsQueryable(), Others.AsQueryable())), Text(query(rows.AsQueryable<GrRow>(), others.AsQueryable<GrOther>())));
    }

    private static void AssertRefused<T>(Func<IQueryable<GrRow>, IQueryable<GrOther>, T> query, string reason)
    {
        using var rows = DataFrame.From<GrRow>(Rows);
        using var others = DataFrame.From<GrOther>(Others);
        var refusal = Assert.ThrowsAny<Exception>(() => Text(query(rows.AsQueryable<GrRow>(), others.AsQueryable<GrOther>())));
        Assert.Contains("PushdownException", refusal.GetType().Name);
        Assert.Contains(reason, refusal.Message);
    }

    [Fact]
    public void Slices_Take_Groups_Not_Rows()
    {
        AssertSame((q, _) => q.GroupBy(x => x.Name).Take(2));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Skip(1));
        AssertSame((q, _) => q.GroupBy(x => x.Name).TakeLast(2));
        AssertSame((q, _) => q.GroupBy(x => x.Name).SkipLast(2));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Take(1..^1));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Take(^3..4));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Reverse());
        AssertSame((q, _) => q.GroupBy(x => x.Name).Chunk(2));
    }

    [Fact]
    public void Conditions_Read_The_Group()
    {
        // Key is not the table's first column: it was read for it.
        AssertSame((q, _) => q.GroupBy(x => x.V).Where(g => g.Key > 5));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Where(g => g.Count() > 1));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Where((g, i) => g.Count() > 1 && i > 0));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Where((g, i) => i % 2 == 0));
        AssertSame((q, _) => q.GroupBy(x => x.V).TakeWhile(g => g.Key >= 5));
        AssertSame((q, _) => q.GroupBy(x => x.V).SkipWhile(g => g.Key >= 10));
        AssertSame((q, _) => from x in q group x by x.Name into g let n = g.Count() where n > 1 orderby g.Key select g);
        AssertSame((q, _) => q.GroupBy(x => x.Name).DistinctBy(g => g.Count()));
    }

    [Fact]
    public void Orders_Are_Applied_In_Their_Place()
    {
        AssertSame((q, _) => q.GroupBy(x => x.Name).OrderBy(g => g.Count()).ThenByDescending(g => g.Key));
        AssertSame((q, _) => q.GroupBy(x => x.Name).OrderByDescending(g => g.Key).OrderBy(g => g.Count()));
        AssertSame((q, _) => q.GroupBy(x => x.Name).OrderByDescending(g => g.Sum(x => x.V)).Take(2));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Take(3).OrderBy(g => g.Key));
        AssertSame((q, _) => q.GroupBy(x => x.Name).OrderByDescending(g => g.Key).Where(g => g.Key != "d").Skip(1));
        AssertSame((q, _) => from x in q group x by x.Name into g let n = g.Count() orderby n descending, g.Key select g);
    }

    [Fact]
    public void Steps_Before_The_GroupBy_Choose_And_Order_Its_Rows()
    {
        AssertSame((q, _) => q.OrderByDescending(x => x.Id).GroupBy(x => x.Name));
        AssertSame((q, _) => q.OrderBy(x => x.V).ThenByDescending(x => x.Id).Take(5).GroupBy(x => x.Name).Skip(1));
        AssertSame((q, r) => (from x in q join y in r on x.Name equals y.Name select new { x, y }).GroupBy(t => t.y.Id).Skip(1).SelectMany(g => g, (g, t) => g));
        AssertSame((q, r) => (from x in q join y in r on x.Name equals y.Name group x by y.Id).Skip(1));
        // Of two groupings, the last makes the groups of the result.
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select(g => new { g.Key, N = g.Count() }).GroupBy(t => t.N));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select(g => new { g.Key, N = g.Count() }).GroupBy(t => t.N).Take(2));
    }

    [Fact]
    public void Keys_And_Elements_Of_Any_Kind()
    {
        AssertSame((q, _) => q.GroupBy(x => x.Opt).OrderBy(g => g.Key));
        AssertSame((q, _) => q.GroupBy(x => x.Opt).OrderByDescending(g => g.Key).Skip(1));
        AssertSame((q, _) => q.GroupBy(x => x.Opt).Where(g => g.Key == null));
        AssertSame((q, _) => q.GroupBy(x => new { x.Name, x.Opt }).Where(g => g.Key.Name != "c").OrderByDescending(g => g.Key.Opt).ThenBy(g => g.Key.Name));
        AssertSame((q, _) => q.GroupBy(x => x.V % 3).OrderBy(g => g.Key).Take(2));
        AssertSame((q, _) => q.GroupBy(x => x.Name, x => x.V).Where(g => g.Sum() > 7).Take(2));
        AssertSame((q, _) => q.GroupBy(x => x.Name, x => new { x.V, W = x.Id * 2 }).OrderByDescending(g => g.Sum(t => t.W)));
    }

    [Fact]
    public void Groups_Combined_With_Other_Sequences()
    {
        AssertSame((q, _) => q.GroupBy(x => x.Name).Concat(q.Where(x => x.Id > 3).GroupBy(x => x.Name)));
        AssertSame((q, r) => from g in q.GroupBy(x => x.Name) join y in r on g.Key equals y.Name select g);
        AssertSame((q, _) => q.GroupBy(x => x.Name).Join(q.Where(x => x.Id > 2).GroupBy(x => x.Name), g => g.Key, h => h.Key, (g, h) => h));
        AssertSame((q, r) => q.GroupBy(x => x.Name).SelectMany(g => r, (g, y) => g));
        AssertSame((q, _) => q.GroupBy(x => x.V % 2).SelectMany(g => g.GroupBy(x => x.Name)).Take(3));
    }

    [Fact]
    public void Groups_Of_A_GroupJoin()
    {
        // One group for each outer row, of equal rows too (they were one group, with the members of both).
        AssertSame((q, r) => r.GroupJoin(q, y => y.Name, x => x.Name));
        AssertSame((q, r) => r.GroupJoin(q, y => y.Name, x => x.Name).Take(2));
        AssertSame((q, r) => r.GroupJoin(q, y => y.Name, x => x.Name).Where(g => g.Count() > 1));
        AssertSame((q, r) => r.GroupJoin(q, y => y.Name, x => x.Name).Where(g => g.Key.Id > 1).Skip(1));
        AssertSame((q, r) => r.GroupJoin(q, y => y.Name, x => x.Name).OrderBy(g => g.Key.Name));
        AssertSame((q, r) => r.GroupJoin(q, y => y.Name, x => x.Name).Count());
        AssertSame((q, r) => r.GroupJoin(q, y => y.Name, x => x.Name).SelectMany(g => g.Where(x => x.V > 3), (g, x) => new { g.Key.Id, x.V }));
        AssertSame((q, r) => r.Where(y => y.Id > 99).GroupJoin(q, y => y.Name, x => x.Name));
    }

    [Fact]
    public void One_Group_Of_Them()
    {
        AssertSame((q, _) => q.GroupBy(x => x.Name).ElementAt(1));
        AssertSame((q, _) => q.GroupBy(x => x.Name).ElementAt(^1));
        AssertSame((q, _) => q.GroupBy(x => x.Name).ElementAtOrDefault(99));
        AssertSame((q, _) => q.GroupBy(x => x.Name).MaxBy(g => g.Sum(x => x.V)));
        AssertSame((q, _) => q.GroupBy(x => x.Name).MinBy(g => g.Key));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Skip(1).First());
        AssertSame((q, _) => q.GroupBy(x => x.Name).Last());
        AssertSame((q, _) => q.GroupBy(x => x.Name).OrderBy(g => g.Key).LastOrDefault());
        AssertSame((q, _) => q.GroupBy(x => x.Name).Where(g => g.Key == "d").Single());
        AssertSame((q, _) => q.GroupBy(x => x.Name).First(g => g.Count() == 2));
        AssertSame((q, _) => q.GroupBy(x => x.Name).OrderBy(g => g.Key).Last(g => g.Count() > 1));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Single(g => g.Key == "d"));
        AssertSame((q, _) => q.GroupBy(x => x.Name).FirstOrDefault(g => g.Key == "none"));

        using var rows = DataFrame.From<GrRow>(Rows);
        var none = rows.AsQueryable<GrRow>().Where(x => x.Id > 99).GroupBy(x => x.Name);
        Assert.Throws<InvalidOperationException>(() => none.First());
        Assert.Throws<ArgumentOutOfRangeException>(() => none.ElementAt(0));
        Assert.Throws<InvalidOperationException>(() => rows.AsQueryable<GrRow>().GroupBy(x => x.Name).Single());
    }

    [Fact]
    public async Task Groups_Are_Streamed_After_Their_Steps()
    {
        using var rows = DataFrame.From<GrRow>(Rows);
        List<string> groups = [];
        await foreach (var g in (IAsyncEnumerable<IGrouping<string, GrRow>>)rows.AsQueryable<GrRow>().GroupBy(x => x.Name).Skip(1).Take(2)) groups.Add(Text(g));
        Assert.Equal(["b:[#2]", "a:[#3 #6]"], groups);
    }

    /// <summary>Text sorts ordinally in every step, as in the engine, whatever the culture.</summary>
    [Fact]
    public void Text_Sorts_Ordinally()
    {
        using var df = DataFrame.From<GoName>([new("b", 1), new("B", 2), new("a", 3), new("A", 4)]);
        var groups = df.AsQueryable<GoName>().GroupBy(r => r.Name);
        Assert.Equal(["A", "B", "a", "b"], groups.OrderBy(g => g.Count()).ThenBy(g => g.Key).Select(Key));
        Assert.Equal(["b", "a", "B", "A"], groups.OrderBy(g => g.Count()).ThenByDescending(g => g.Key).Select(Key));
        Assert.Equal(["A", "B", "a", "b"], groups.OrderBy(g => ValueTuple.Create(g.Count(), g.Key)).Select(Key));
        Assert.Equal("b", groups.MaxBy(g => g.Key).Key);
        Assert.Equal("A", groups.MinBy(g => g.Key).Key);
        // The text inside a group: "B" and "b" in one, "a" and "A" in the other.
        var halves = df.AsQueryable<GoName>().GroupBy(r => r.V > 2);
        Assert.Equal([true, false], halves.OrderBy(g => g.Max(r => r.Name)).Select(g => g.Key).ToList());
        Assert.Equal([true, false], halves.OrderBy(g => g.Max(r => r.Name)).AsEnumerable().Select(g => g.Key));
        Assert.Equal([true, false], halves.OrderBy(g => g.OrderBy(r => r.Name).First().Name).AsEnumerable().Select(g => g.Key));

        static string Key(IGrouping<string, GoName> g) => g.Key;
    }

    [Fact]
    public void The_Plan_Report_Names_The_Step_That_Runs_In_Dotnet()
    {
        using var rows = DataFrame.From<GrRow>(Rows);
        var report = ((IQueryExplainable)rows.AsQueryable<GrRow>().Where(x => x.Id > 1).GroupBy(x => x.Name).Skip(1).Take(2)).InspectPlan(true);
        Assert.False(report.IsFullFallback);
        Assert.Contains("FILTER", report.NativePlan);
        // Both steps choose groups in the engine, and nothing is left to run over them.
        Assert.DoesNotContain("LINQ-to-Objects", report.FormatReport());
        Assert.Contains("AGGREGATE", report.NativePlan);

        // Every group is fetched to be ordered, and the order is made in .NET.
        var ordered = ((IQueryExplainable)rows.AsQueryable<GrRow>().GroupBy(x => x.Name).Where(g => g.Count() > 1).Select(g => new { g, N = g.Count() })).InspectPlan(true);
        Assert.Contains("over the groups, from 'Select' on", ordered.FormatReport());
        Assert.Contains("AGGREGATE", ordered.NativePlan);
        Assert.Contains("over the groups, from 'OrderBy' on", ((IQueryExplainable)rows.AsQueryable<GrRow>().GroupBy(x => x.Name).OrderBy(g => g.Key)).InspectPlan(true).FormatReport());

        // Of two groupings, only the last is no aggregation of the engine.
        var twice = ((IQueryExplainable)rows.AsQueryable<GrRow>().GroupBy(x => x.Name).Select(g => new { g.Key, N = g.Count() }).GroupBy(t => t.N).Take(1)).InspectPlan(true);
        Assert.Contains("AGGREGATE", twice.NativePlan);
    }

    /// <summary>Another query the steps read runs once, also where a lambda captured it.</summary>
    [Fact]
    public void Another_Query_Runs_Once()
    {
        using var rows = DataFrame.From<GrRow>(Rows);
        int runs = 0;
        using var others = LazyFrame.ScanEnumerable(Counted());
        var (q, r) = (rows.AsQueryable<GrRow>(), others.AsQueryable<GrOther>());
        AssertRuns(q.GroupBy(x => x.Name).SelectMany(g => r, (g, y) => g));
        AssertRuns(q.GroupBy(x => x.Name).OrderBy(g => g.Count() > r.Count()));
        AssertRuns(q.GroupBy(x => x.Name).SelectMany(g => r.Where(y => y.Id > 1), (g, y) => g));
        AssertRuns(from g in q.GroupBy(x => x.Name) join y in r on g.Key equals y.Name select g);

        void AssertRuns(IQueryable<IGrouping<string, GrRow>> query)
        {
            // Compiling the plan may look at the source once too.
            runs = 0;
            Assert.NotEmpty(query.ToList());
            Assert.InRange(runs, 1, 2);
        }

        IEnumerable<GrOther> Counted()
        {
            runs++;
            foreach (var other in Others) yield return other;
        }
    }

    [Fact]
    public void What_The_Policy_Refuses()
    {
        AssertRefused((q, _) => q.GroupBy(x => x.Name).Where(g => g.Where((x, i) => i > g.Key.Length).Count() > 3), "is not translated");
        AssertRefused((q, _) => q.GroupBy(x => x.Name).Take(3).Where(g => g.Where((x, i) => i > g.Key.Length).Count() > 3), "is not translated");
        AssertRefused((q, _) => from x in q group x by x.Name into g let n = g.Where((x, i) => i > g.Key.Length).Count() where n > 3 select g, "is not translated");
        AssertRefused((q, r) => q.GroupBy(x => x.Name).Join(r, g => g.Key, y => y.Name, (g, y) => new { g, y }).Where(t => t.y.Id > 1).Select(t => t.g), "Filter the groups before they are joined");
        // A query for each group.
        AssertRefused((q, r) => q.GroupBy(x => x.Name).OrderBy(g => r.Count(y => y.Name == g.Key)), "once for each group");
        AssertRefused((q, r) => from g in q.GroupBy(x => x.Name) from y in r.Where(y => y.Name == g.Key).Take(1) select g, "once for each group");
        AssertRefused((q, r) => from g in q.GroupBy(x => x.Name) from y in r.Where(y => y.Name == g.Key).DefaultIfEmpty() select g, "once for each group");
        // An aggregate that reads the other side of a join too.
        AssertRefused((q, r) => q.GroupBy(x => x.Name).Take(3).Join(r, g => g.Key, y => y.Name, (g, y) => new { y.Id, N = g.Count(x => x.V > y.Id) }), "read whole");
        // What runs before the GroupBy is no step over groups.
        AssertRefused((q, _) => q.DistinctBy(x => x.Name, StringComparer.OrdinalIgnoreCase).GroupBy(x => x.Name).Take(1), "DistinctBy");
    }

    /// <summary>Groups beside other values: the engine chooses the groups, and the rows of the result are made of them in .NET.</summary>
    [Fact]
    public void Whole_Groups_In_The_Result()
    {
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select(g => new { g, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select(g => new { g.Key, N = g.Count(), g }));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select(g => ValueTuple.Create(g, g.Count())));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select(g => new { g, N = g.Count() }).Where(t => t.N > 1).OrderByDescending(t => t.N).Take(1));
        AssertSame((q, _) => from x in q group x by x.Name into g let n = g.Count() where n > 1 orderby g.Key select new { g, n });
        AssertSame((q, _) => q.GroupBy(x => new { x.Name, x.Opt }).OrderBy(g => g.Key.Name).ThenBy(g => g.Key.Opt).Take(3).Select(g => new { g, S = g.Sum(x => x.V) }));
        AssertSame((q, _) => q.GroupBy(x => x.Name, x => new { x.V, W = x.Id * 2 }).Select(g => new { g, N = g.Max(t => t.W) }));
        AssertSame((q, _) => q.GroupBy(x => x.Name, x => x.V).Where(g => g.Sum() > 7).Select(g => new { g, N = g.Sum() }));
        AssertSame((q, _) => from x in q group x by x.Name into g from x in g select new { g, x });
        AssertSame((q, r) => from g in q.GroupBy(x => x.Name) join y in r on g.Key equals y.Name select new { g, y });
        // A sequence of the group's elements, evaluated as it is read.
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select(g => new { g.Key, Late = g.Where(x => x.Id > 2) }));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select(g => new { g.Key, ByName = g.OrderBy(x => x.V) }));
        // A selection that keeps the group, then one that does not.
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select(g => new { g, N = g.Count() }).OrderByDescending(t => t.N).Take(2).Select(t => new { t.g.Key, t.N, Rows = t.g.ToList() }));

        using var rows = DataFrame.From<GrRow>(Rows);
        Assert.Equal(["c", "b", "a", "d", "e"], rows.AsQueryable<GrRow>().GroupBy(x => x.Name, (k, g) => new { k, g }).AsEnumerable().Where(t => t.g.All(x => x.Name == t.k)).Select(t => t.k));
    }

    /// <summary>Steps that choose groups, then what is selected of them: refused before.</summary>
    [Fact]
    public void Groups_Are_Chosen_Before_The_Selection()
    {
        AssertSame((q, _) => q.GroupBy(x => x.Name).OrderByDescending(g => g.Count()).Take(2).Select(g => new { g.Key, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Take(3).Where(g => g.Key != "c").Select(g => new { g.Key, Rows = g.ToList() }));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Reverse().Select(g => g.Key));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Where((g, i) => i > 0 && g.Count() > 1).Select(g => new { g.Key, S = g.Sum(x => x.V) }));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Select((g, i) => new { g.Key, i, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Take(3).DistinctBy(g => g.Count()).Select(g => g.Key));
        AssertSame((q, _) => q.GroupBy(x => new { x.Name, x.Opt }).OrderBy(g => g.Key.Name).ThenBy(g => g.Key.Opt).Skip(1).Take(3).Select(g => new { g.Key, N = g.Count() }));
        AssertSame((q, _) => q.GroupBy(x => new { x.Name, x.Opt }).Select(g => new { K = g.Key, N = g.Count() }).Where(t => t.K.Name != "c").OrderBy(t => t.K.Name).ThenBy(t => t.K.Opt));
        // More values than a tuple holds.
        AssertSame((q, _) => q.GroupBy(x => x.Name).OrderBy(g => g.Key).Take(3).Select(g => new { g.Key, A = g.Sum(x => x.V), B = g.Min(x => x.V), C = g.Max(x => x.V), D = g.Count(), E = g.Max(x => x.Id), F = g.Min(x => x.Id), G = g.First().V, H = g.Last().V }));
        AssertSame((q, r) => q.GroupBy(x => x.Name).OrderByDescending(g => g.Count()).Take(3).Join(r, g => g.Key, y => y.Name, (g, y) => new { g.Key, y.Id, N = g.Count() }));
        AssertSame((q, r) => q.GroupBy(x => x.Name).Take(3).Select(g => new { g.Key, N = r.Count(y => y.Name == g.Key) }));
        AssertSame((q, _) => q.GroupBy(x => x.Name).OrderByDescending(g => g.Sum(x => x.V)).Take(2).SelectMany(g => g.OrderBy(x => x.V).Take(2), (g, x) => new { g.Key, x.Id }));
        AssertSame((q, _) => q.GroupBy(x => x.V % 2).Where(g => g.Count() > 2).SelectMany(g => g.Where(x => x.V > 1)).Select(x => x.Id));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Take(3).Sum(g => g.Count()));
        // A condition of the user's own is called for each group, as it is for each row.
        AssertSame((q, _) => q.GroupBy(x => x.Name).Where(g => IsOdd(g.Count())));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Where(g => IsOdd(g.Count())).Select(g => g.Key));
        AssertSame((q, _) => q.GroupBy(x => x.Name).Take(3).Where(g => IsOdd(g.Count())));
        AssertSame((q, _) => from x in q group x by x.Name into g let n = g.Count() where IsOdd(n) select new { g, n });
        // A condition that reads another table is a join in the engine.
        AssertSame((q, r) => q.GroupBy(x => x.Name).Where(g => r.Any(y => y.Name == g.Key)));
        // The steps after a selection read the order of the groups.
        AssertSame((q, _) => q.OrderByDescending(x => x.Id).GroupBy(x => x.Name).Select(g => new { g.Key, N = g.Count() }).TakeWhile(t => t.N != 2).OrderBy(t => t.Key));
    }

    /// <summary>Chains of steps over groups, at random, against LINQ to Objects.</summary>
    [Fact]
    public void Random_Steps_Match_Linq_To_Objects()
    {
        var random = new Random(20261214);
        string[] names = ["a", "b", "c", "d", "e", "f", "g"];
        for (int round = 0; round < 250; round++)
        {
            GrRow[] data = [.. Enumerable.Range(0, random.Next(0, 25)).Select(i => new GrRow(i, names[random.Next(names.Length)], random.Next(-5, 6), random.Next(3) == 0 ? null : random.Next(3)))];
            using var df = DataFrame.From<GrRow>(data);
            List<string> steps = [];
            int seed = random.Next();
            string expected = Text(Chain(data.AsQueryable(), new Random(seed), steps)), applied = string.Join(", ", steps);
            string actual = Text(Chain(df.AsQueryable<GrRow>(), new Random(seed), []));
            Assert.True(expected == actual, $"round {round}: {applied}\nexpected {expected}\nactual   {actual}");
        }

        // By a key that may be null, by two, and by one value, which is also the order of the groups.
        static object Chain(IQueryable<GrRow> rows, Random random, List<string> steps) => random.Next(3) switch
        {
            0 => Result(Groups(rows, x => x.Name, g => g.Key != "c", g => g.Key, random, steps), random),
            1 => Result(Groups(rows, x => x.Opt, g => g.Key != 1, g => g.Key, random, steps), random),
            _ => Result(Groups(rows, x => new { x.Opt, x.Name }, g => g.Key.Opt != 2, g => g.Key.Name, random, steps), random),
        };

        static object Result<TKey>(IQueryable<IGrouping<TKey, GrRow>> groups, Random random) => random.Next(5) switch
        {
            0 => groups.Select(g => ValueTuple.Create(g, g.Count())),
            1 => groups.Select(g => g.Sum(x => x.V)),
            2 => groups.Select(g => g.OrderBy(x => x.V).ThenBy(x => x.Id).First()),
            3 => groups.SelectMany(g => g.Skip(1)),
            _ => groups,
        };

        static IQueryable<IGrouping<TKey, GrRow>> Groups<TKey, TOrder>(
            IQueryable<GrRow> rows, Expression<Func<GrRow, TKey>> key, Expression<Func<IGrouping<TKey, GrRow>, bool>> keyCondition,
            Expression<Func<IGrouping<TKey, GrRow>, TOrder>> keyOrder, Random random, List<string> steps)
        {
            rows = random.Next(4) switch
            {
                0 => Step(rows.OrderByDescending(x => x.V).ThenBy(x => x.Id), "rows ordered"),
                1 => Step(rows.Where(x => x.V > -3).Take(12), "rows filtered"),
                _ => rows,
            };
            var groups = rows.GroupBy(key);
            for (int count = random.Next(1, 5); count > 0; count--)
            {
                int n = random.Next(0, 5);
                groups = random.Next(16) switch
                {
                    0 => Step(groups.Take(n), $"Take({n})"),
                    1 => Step(groups.Skip(n), $"Skip({n})"),
                    2 => Step(groups.TakeLast(n), $"TakeLast({n})"),
                    3 => Step(groups.SkipLast(n), $"SkipLast({n})"),
                    4 => Step(groups.Reverse(), "Reverse"),
                    5 => Step(groups.OrderBy(keyOrder), "OrderBy(Key)"),
                    6 => Step(groups.OrderByDescending(g => g.Count()), "OrderByDescending(Count)"),
                    7 => Step(groups.OrderBy(g => g.Sum(x => x.V)).ThenByDescending(keyOrder), "OrderBy(Sum).ThenByDescending(Key)"),
                    8 => Step(groups.Where(g => g.Count() > 1), "Where(Count > 1)"),
                    9 => Step(groups.Where(keyCondition), "Where(Key)"),
                    10 => Step(groups.Where((g, i) => i != n), $"Where(i != {n})"),
                    11 => Step(groups.TakeWhile(g => g.Count() < n + 1), $"TakeWhile(Count < {n + 1})"),
                    12 => Step(groups.SkipWhile(g => g.Max(x => x.V) > n), $"SkipWhile(Max > {n})"),
                    13 => Step(groups.DistinctBy(g => g.Count()), "DistinctBy(Count)"),
                    14 => Step(groups.Where(g => g.Any(x => x.Opt == null)), "Where(Any(Opt == null))"),
                    _ => Step(groups.OrderBy(g => g.Min(x => x.Opt)), "OrderBy(Min(Opt))"),
                };
            }
            return groups;

            TSequence Step<TSequence>(TSequence sequence, string name)
            {
                steps.Add(name);
                return sequence;
            }
        }
    }
}
