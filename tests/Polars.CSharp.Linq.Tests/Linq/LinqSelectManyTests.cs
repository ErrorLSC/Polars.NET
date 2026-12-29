using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

public record SmRow(int Id, string Name, int V, int? Opt);

public record SmOuter(int Id, string Name);

public record SmList(int Id, int[] T);

/// <summary>
/// A SelectMany over the groups of a GroupJoin and over a list of the row, against LINQ to Objects: operators inside it and
/// its result selector were dropped, and the result read another column, silently.
/// </summary>
public class LinqSelectManyTests
{
    private static readonly SmRow[] Rows =
        [new(1, "b", 10, null), new(2, "d", 20, 1), new(3, "a", 5, null), new(4, "c", 7, 2), new(5, "b", 1, 1), new(6, "a", 5, 2)];

    private static readonly SmOuter[] Outers = [new(1, "b"), new(2, "a"), new(2, "a"), new(3, "zz"), new(4, null)];

    private static readonly SmList[] Lists = [new(1, [3, 1, 2]), new(2, [5]), new(3, []), new(4, [9, 1])];

    private static void Joined<T>(Func<IQueryable<SmOuter>, IQueryable<SmRow>, IQueryable<T>> query)
    {
        using var outers = DataFrame.From<SmOuter>(Outers);
        using var rows = DataFrame.From<SmRow>(Rows);
        Assert.Equal(query(Outers.AsQueryable(), Rows.AsQueryable()).ToList(), query(outers.AsQueryable<SmOuter>(), rows.AsQueryable<SmRow>()).ToList());
    }

    private static void Listed<T>(Func<IQueryable<SmList>, IQueryable<T>> query)
    {
        using var lists = DataFrame.From<SmList>(Lists);
        Assert.Equal(query(Lists.AsQueryable()).ToList(), query(lists.AsQueryable<SmList>()).ToList());
    }

    [Fact]
    public void Rows_Of_A_GroupJoins_Groups()
    {
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name).SelectMany(g => g));
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name).SelectMany(g => g.Where(x => x.V > 3)));
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name).SelectMany(g => g.Select(x => x.V * 2)));
        Joined((o, r) => o.GroupJoin(r, y => y.Id, x => x.Opt).SelectMany(g => g, (g, x) => new { g.Key.Id, B = x.Id }));
    }

    [Fact]
    public void Results_Over_A_GroupJoins_Groups()
    {
        // One value: the key's Id alone was the result.
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name).SelectMany(g => g.Where(x => x.V > 3), (g, x) => g.Key.Id + x.V));
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name).SelectMany(g => g.Where(x => x.V > 3), (g, x) => new { A = g.Key.Id, B = x.Id }));
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name).SelectMany(g => g.Where(x => x.Id > g.Key.Id), (g, x) => new { A = g.Key.Id, B = x.Id }));
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name).SelectMany(g => g, (g, x) => new { N = g.Count(), x.Id }));
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name).SelectMany(g => g.OrderBy(x => x.V).ThenByDescending(x => x.Id).Take(1), (g, x) => new { K = g.Key.Name, x.Id }));
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name).SelectMany(g => g.DefaultIfEmpty(), (g, x) => new { g.Key.Id, V = x == null ? -1 : x.V }));
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name).SelectMany(g => g.Where(x => x.V > 9).DefaultIfEmpty(), (g, x) => new { g.Key.Id, V = x == null ? -1 : x.Id }));
    }

    [Fact]
    public void Clauses_After_A_GroupJoins_Groups()
    {
        Joined((o, r) => from g in o.GroupJoin(r, y => y.Name, x => x.Name) from x in g where x.V > 1 orderby x.V, x.Id, g.Key.Id select new { g.Key.Id, B = x.Id });
        Joined((o, r) => from g in o.GroupJoin(r, y => y.Name, x => x.Name) from x in g orderby x.V, x.Id where x.Id > 1 select new { g.Key.Name, N = g.Count(), B = x.Id });
    }

    /// <summary>An array written out (an unpivot): the constants of its items, whatever the columns beside them are called, and computed values, row by row.</summary>
    [Fact]
    public void Items_Of_An_Array_Written_Out()
    {
        Joined((o, r) => r.SelectMany(x => new[] { new { x.Id, Of = "value", N = (int?)x.V }, new { x.Id, Of = "option", N = x.Opt } }));
        Joined((o, r) => r.SelectMany(x => new[] { new { Of = "V", N = x.V * 2 }, new { Of = "Id", N = x.Id } }, (x, q) => new { x.Name, q.Of, Next = q.N + 1 }));
        Joined((o, r) => r.SelectMany(x => new[] { x.V, x.Id, 7 }));
        Joined((o, r) => from x in r from q in new[] { new { Of = 1, N = x.V, S = x.Name }, new { Of = 2, N = x.Id, S = "own" } } where q.N > 4 orderby x.Id, q.Of select new { x.Name, q.Of, q.N, q.S });
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name, (y, g) => new { y.Id, N = g.Count() }).SelectMany(t => new[] { t.N, t.Id }));
        Joined((o, r) => o.GroupJoin(r, y => y.Name, x => x.Name, (y, g) => new { y, g }).SelectMany(t => new[] { t.g.Count(), t.y.Id }));
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g from q in new[] { new { Of = "n", N = g.Count() }, new { Of = "v", N = g.Sum(x => x.V) } } orderby y.Id, q.Of, q.N select new { y.Name, q.Of, q.N });
        Joined((o, r) => r.GroupBy(x => x.Name).SelectMany(g => new[] { new { g.Key, Of = "n", N = g.Count() }, new { g.Key, Of = "v", N = g.Sum(x => x.V) } }).OrderBy(x => x.Key).ThenBy(x => x.Of));
        Joined((o, r) => o.SelectMany(y => new[] { r.Count(x => x.Name == y.Name), -y.Id }));
        Listed(l => l.SelectMany(x => new[] { x.T.Length, x.Id }, (x, n) => new { x.Id, n }));
    }

    /// <summary>Each `let` wraps the row again, the group within.</summary>
    [Fact]
    public void Lets_After_The_Rows_Of_A_Group()
    {
        Joined((o, r) => from g in o.GroupJoin(r, y => y.Name, x => x.Name) from x in g let v = x.V + 1 select v);
        Joined((o, r) => from g in o.GroupJoin(r, y => y.Name, x => x.Name) from x in g.DefaultIfEmpty() let v = x == null ? 0 : x.V orderby v, g.Key.Id select new { g.Key.Id, v });
        Joined((o, r) => from g in o.GroupJoin(r, y => y.Name, x => x.Name) from x in g let v = x.V * 2 let w = v + g.Key.Id where w > 5 orderby w, x.Id, g.Key.Id select new { g.Key.Id, v, w, N = g.Count() });
        Joined((o, r) => (from g in o.GroupJoin(r, y => y.Name, x => x.Name) from x in g let v = x.V + 1 select new { g, v }).Select(t => t.v));
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g from x in g let v = x.V * 2 where v > 3 orderby v, x.Id, y.Id select new { A = y.Id, v });
        // The elements of a GroupBy's groups.
        Joined((o, r) => from g in r.GroupBy(x => x.V % 2) from x in g.OrderByDescending(x => x.V).Take(2) let v = x.V + g.Key let w = v * 2 where w > 9 orderby w, x.Id select new { g.Key, v, w });
    }

    /// <summary>Clauses between a GroupJoin and the rows of its groups, which read the groups' aggregates.</summary>
    [Fact]
    public void Lets_Of_A_Groups_Aggregates()
    {
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g let n = g.Count() from x in g orderby x.Id, y.Id select new { A = y.Id, n, x.V });
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g let n = g.Count() where n > 1 from x in g orderby x.Id, y.Id select new { A = y.Id, n, x.V });
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g let n = g.Count() let m = g.Sum(x => x.V) orderby m descending, y.Id from x in g select new { A = y.Id, n, m, x.V });
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g let m = g.Sum(x => x.V) from x in g let p = x.V * 100 / m where p > 10 orderby p descending, x.Id, y.Id select new { y.Id, x.V, p });
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g let n = g.Count() from x in g.DefaultIfEmpty() select new { A = y.Id, n, V = x == null ? -1 : x.V });
        Joined((o, r) => from g in o.GroupJoin(r, y => y.Name, x => x.Name) let n = g.Count() where n > 0 from x in g select new { g.Key.Id, n, x.V });
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g from x in g let v = g.Count() + x.V orderby v, x.Id, y.Id select new { A = y.Id, v });
        Joined((o, r) => (from y in o join x in r on y.Name equals x.Name into g select new { y, g }).Take(2).SelectMany(t => t.g, (t, x) => new { t.y.Id, x.V }));
        // Clauses in their order: the first two rows, then those of them with an even Id.
        Joined((o, r) => (from y in o join x in r on y.Name equals x.Name into g select new { y, g }).Take(2).Where(t => t.y.Id % 2 == 0).SelectMany(t => t.g, (t, x) => new { t.y.Id, x.V }));
        Listed(s => from l in s join m in s on l.Id equals m.Id into g let n = g.Count() from t in l.T select new { l.Id, n, t });
    }

    [Fact]
    public void Orders_By_What_Another_Query_Gives()
    {
        Joined((o, r) => o.OrderByDescending(y => r.Count(x => x.Name == y.Name)).ThenBy(y => y.Id));
        Joined((o, r) => o.OrderBy(y => y.Id % 2).ThenBy(y => r.Count(x => x.Name == y.Name)).ThenByDescending(y => y.Id));
        Joined((o, r) => o.OrderBy(y => r.Where(x => x.Name == y.Name).Min(x => (int?)x.V)).Select(y => y.Id));
        // The key is no column of the rows after it.
        Joined((o, r) => o.OrderBy(y => r.Count(x => x.Name == y.Name)).Distinct().Concat(o.Where(y => y.Id > 2)));
        Joined((o, r) => o.OrderByDescending(y => y.Id).OrderBy(y => r.Any(x => x.Name == y.Name)).Take(3));
    }

    [Fact]
    public void The_Joins_Of_Query_Syntax()
    {
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g from x in g select new { A = y.Id, B = x.Id });
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g from x in g.Where(x => x.V > 3) select new { A = y.Id, B = x.Id });
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g from x in g.OrderByDescending(x => x.Id).Take(1) select new { A = y.Id, B = x.Id });
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g from x in g.DefaultIfEmpty() select new { A = y.Id, B = x == null ? 0 : x.Id });
        Joined((o, r) => from y in o join x in r on y.Name equals x.Name into g from x in g select new { A = y.Id, N = g.Count() });
    }

    [Fact]
    public void A_Result_Holding_The_Group()
    {
        using var outers = DataFrame.From<SmOuter>(Outers);
        using var rows = DataFrame.From<SmRow>(Rows);
        var groups = outers.AsQueryable<SmOuter>().GroupJoin(rows.AsQueryable<SmRow>(), y => y.Name, x => x.Name);
        var expected = Outers.AsQueryable().GroupJoin(Rows.AsQueryable(), y => y.Name, x => x.Name);
        Assert.Equal(
            expected.SelectMany(g => g, (g, x) => new { g, x }).AsEnumerable().Select(t => (t.g.Key, t.g.Count(), t.x.Id)),
            groups.SelectMany(g => g, (g, x) => new { g, x }).AsEnumerable().Select(t => (t.g.Key, t.g.Count(), t.x.Id)));
        Assert.Equal(
            expected.SelectMany(g => g, (g, x) => new { g, x }).Select(t => new { t.g, t.x.Id }).AsEnumerable().Select(t => (t.g.Key, t.g.Count(), t.Id)),
            groups.SelectMany(g => g, (g, x) => new { g, x }).Select(t => new { t.g, t.x.Id }).AsEnumerable().Select(t => (t.g.Key, t.g.Count(), t.Id)));
        Assert.Equal(
            expected.SelectMany(g => g, (g, x) => new { x.Id, Of = new { g } }).AsEnumerable().Select(t => (t.Id, t.Of.g.Key, t.Of.g.Count())),
            groups.SelectMany(g => g, (g, x) => new { x.Id, Of = new { g } }).AsEnumerable().Select(t => (t.Id, t.Of.g.Key, t.Of.g.Count())));
        // The groups alone are a result.
        Assert.Equal(
            Outers.AsQueryable().GroupJoin(Rows.AsQueryable(), y => y.Name, x => x.Name).SelectMany(g => g, (g, x) => g).AsEnumerable().Select(g => (g.Key, g.Count())),
            groups.SelectMany(g => g, (g, x) => g).AsEnumerable().Select(g => (g.Key, g.Count())));
    }

    [Fact]
    public void Elements_Of_A_List()
    {
        // The elements, not the first column; no row for an empty list.
        Listed(s => s.SelectMany(x => x.T));
        Listed(s => s.SelectMany(x => x.T, (x, t) => new { x.Id, t }));
        Listed(s => s.SelectMany(x => x.T, (x, t) => x.Id * 10 + t));
        Listed(s => s.SelectMany(x => x.T).OrderByDescending(t => t).Take(2));
        Listed(s => s.SelectMany(x => x.T).GroupBy(t => t % 2).Select(g => new { g.Key, N = g.Count(), S = g.Sum() }));
        Listed(s => s.SelectMany(x => x.T, (x, t) => new { x, t }).Where(p => p.t > 2).Select(p => new { p.x.Id, p.t }));
        Listed(s => from x in s from t in x.T from u in x.T where t < u select new { x.Id, t, u });
    }

    [Fact]
    public void The_Plan_Knows_The_Type_Of_The_Elements()
    {
        using var lists = DataFrame.From<SmList>(Lists);
        var plan = ((IQueryExplainable)lists.AsQueryable<SmList>().SelectMany(x => x.T)).GetLogicalPlan();
        Assert.Equal(LogicalTypes.Int32, Assert.Single(IrOps.InferSchema(plan).Fields).DataType);
    }

    [Fact]
    public void Operators_Over_A_List()
    {
        Listed(s => s.SelectMany(x => x.T.Where(t => t > 1)));
        Listed(s => s.SelectMany(x => x.T.Where(t => t > 1), (x, t) => new { x.Id, t }));
        Listed(s => s.SelectMany(x => x.T.Where(t => t > x.Id).Select(t => t * x.Id)));
        Listed(s => s.SelectMany(x => x.T.Select(t => t * 2).Where(t => t > 2)));
        Listed(s => s.SelectMany(x => x.T.Order()));
        Listed(s => s.SelectMany(x => x.T.Take(2), (x, t) => new { x.Id, t }));
        Listed(s => s.SelectMany(x => x.T.DefaultIfEmpty(), (x, t) => new { x.Id, t }));
    }

    [Fact]
    public void The_Characters_Of_Text_Are_No_List()
    {
        using var rows = DataFrame.From<SmRow>(Rows);
        var refusal = Assert.ThrowsAny<Exception>(() => rows.AsQueryable<SmRow>().SelectMany(x => x.Name).ToList());
        Assert.Contains("Pushdown", refusal.GetType().Name);
        Assert.Contains("x.Name is text, not a list", refusal.Message);
    }
}
