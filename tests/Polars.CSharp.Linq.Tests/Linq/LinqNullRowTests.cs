using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

public record NrRow(int Id, int Key, int V, string Name, int? Opt);

public record NrOther(int Id, string Name);

public record NrPair(int? A, string B);

public class NrDto
{
    public int? A { get; set; }
    public string B { get; set; }
}

/// <summary>
/// Rows whose columns are all null. An object the query builds is there, whatever its members hold; an element a step
/// passes on may be missing, as an outer join's other side, and is null then.
/// </summary>
public class LinqNullRowTests
{
    internal static readonly NrRow[] Rows =
    [
        new(1, 3, 10, "c", null), new(2, 5, 20, "b", 1), new(3, 3, 5, "a", null), new(4, 9, 7, "d", 2),
        new(5, 5, 1, "c", 1), new(6, 3, 8, "a", 2), new(7, 1, 8, "e", null),
    ];

    private static readonly NrOther[] Others = [new(1, "c"), new(2, "a"), new(3, "zz")];

    private static bool IsNull(int? n) => n is null;

    private static string Describe(NrRow row) => row is null ? "none" : row.Name;

    internal static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        NrRow r => $"#{r.Id}",
        NrOther o => $"~{o.Id}",
        NrDto d => $"dto({Text(d.A)},{Text(d.B)})",
        ITuple t => "(" + string.Join(",", Enumerable.Range(0, t.Length).Select(i => Text(t[i]))) + ")",
        IEnumerable e => "[" + string.Join(" ", e.Cast<object>().Select(Text)) + "]",
        _ when value.GetType().Name.Contains("AnonymousType") => "{" + string.Join(",", value.GetType().GetProperties().Select(p => Text(p.GetValue(value)))) + "}",
        _ => value.ToString(),
    };

    internal static void AssertSame<T>(Func<IQueryable<NrRow>, IQueryable<NrOther>, T> query)
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        using var others = DataFrame.From<NrOther>(Others);
        Assert.Equal(Text(query(Rows.AsQueryable(), Others.AsQueryable())), Text(query(rows.AsQueryable<NrRow>(), others.AsQueryable<NrOther>())));
    }

    [Fact]
    public void Built_Rows_Are_There()
    {
        AssertSame((q, _) => q.Select(x => new { x.Opt }));
        AssertSame((q, _) => q.Select(x => new NrPair(x.Opt, null)));
        AssertSame((q, _) => q.Select(x => new NrDto { A = x.Opt }));
        AssertSame((q, _) => q.Select(x => x.Id > 2 ? new NrPair(x.Opt, null) : new NrPair(null, null)));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new { M = g.Max(x => x.Opt) }));
        AssertSame((q, _) => q.GroupBy(x => x.Key, (k, g) => new { M = g.Max(x => x.Opt) }));
        AssertSame((q, _) => q.GroupBy(x => x.Key, x => x.Opt, (k, g) => new { M = g.Max() }));
        AssertSame((q, _) => q.GroupBy(x => new { x.Opt }).Select(g => g.Key));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new { F = g.Where(x => x.V > 15).FirstOrDefault() }));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => new { x }));
    }

    [Fact]
    public void Built_Rows_Are_There_After_Other_Steps()
    {
        AssertSame((q, _) => q.Select(x => new { x.Opt }).Distinct());
        AssertSame((q, _) => q.Select(x => new { x.Opt }).Where(t => t.Opt == null).Reverse().Take(2));
        AssertSame((q, _) => q.Select(x => new { x.Opt }).Concat(q.Select(x => new { x.Opt })));
        AssertSame((q, _) => q.Select(x => new { x.Opt }).Concat(new[] { new { Opt = (int?)null } }));
        AssertSame((q, _) => q.Select(x => new { x.Opt }).Append(new { Opt = (int?)null }));
        AssertSame((q, _) => q.Select(x => new { x.Opt }).DefaultIfEmpty());
        AssertSame((q, _) => q.Select(x => new { x.Opt }).GroupBy(t => t.Opt).Select(g => g.First()));
        AssertSame((q, _) => q.Select(x => new { x.Opt }).GroupBy(t => t.Opt ?? 0));
        AssertSame((q, _) => q.GroupBy(x => x.Opt, x => new { x.Opt }).Select(g => g.Last()));
        AssertSame((q, _) => from t in q.Select(x => new { x.Opt }) let d = 1 select t);
        AssertSame((q, r) => from y in r from x in q.Where(x => x.Key == y.Id).Select(x => new { x.Opt }) select x);
        AssertSame((q, _) => q.Select(x => new { x.Opt }).Where(t => IsNull(t.Opt)));
        AssertSame((q, _) => q.Select(x => new { x.Opt }).Select(t => new { N = IsNull(t.Opt) }));
        AssertSame((q, _) => q.Select(x => new { x.Opt }).AggregateBy(t => t.Opt ?? 0, 0, (sum, t) => sum + (t.Opt ?? 1)).ToList().Select(p => p.Value));
    }

    [Fact]
    public void Built_Rows_Are_There_In_Terminals()
    {
        AssertSame((q, _) => q.Select(x => new { x.Opt }).First());
        AssertSame((q, _) => q.Select(x => new { x.Opt }).FirstOrDefault());
        AssertSame((q, _) => q.Select(x => new { x.Opt }).FirstOrDefault(t => t.Opt == 99));
        AssertSame((q, _) => q.OrderBy(x => x.Id).Select(x => new { x.Opt }).Last());
        AssertSame((q, _) => q.Select(x => new { x.Opt }).ElementAt(2));
        AssertSame((q, _) => q.Where(x => x.Id == 1).Select(x => new { x.Opt }).Single());
        AssertSame((q, _) => q.Select(x => new { x.Opt }).Aggregate(0, (sum, t) => sum + (t.Opt ?? 1)));
        AssertSame((q, _) => q.Select(x => new { x.Opt }).Chunk(3).ToList());
        AssertSame((q, _) => q.Select(x => new { x.Opt }).ToArray());
    }

    [Fact]
    public void Objects_Within_A_Row_Are_There_Or_Missing()
    {
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => new { g.Key, L = g.Select(x => new NrPair(x.Opt, null)).ToList() }));
        AssertSame((q, _) => q.GroupBy(x => new NrPair(x.Opt, null)).Select(g => new { g.Key, N = g.Count() }));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => new { y, x }).OrderBy(t => t.y.Id).Take(3).Distinct());
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => new { y, x }).Concat(r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => new { y, x })));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => new { y, x }).GroupBy(t => t.y.Id).Select(g => g.First()));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => new { y, x }).Join(r, t => t.y.Id, z => z.Id, (t, z) => new { t.x, z }));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => new { y, x }).SelectMany(t => r, (t, z) => new { t.x, z.Id }));
        AssertSame((q, r) => from y in r select new { y.Id, F = q.Where(x => x.Key == y.Id).OrderBy(x => x.Id).FirstOrDefault() });
        AssertSame((q, r) => from y in r from x in q.Where(x => x.Key == y.Id).OrderBy(x => x.V).Take(1).DefaultIfEmpty() select new { y.Id, x });
    }

    [Fact]
    public void Contains_Reads_The_Nulls_Of_An_Item()
    {
        AssertSame((q, _) => q.Select(x => new { x.Id, x.Opt }).Contains(new { Id = 2, Opt = (int?)null }));
        AssertSame((q, _) => q.Select(x => new { x.Id, x.Opt }).Contains(new { Id = 1, Opt = (int?)null }));
        AssertSame((q, _) => q.Select(x => new { x.Opt }).Contains(new { Opt = (int?)null }));
        AssertSame((q, _) => q.Select(x => new NrPair(x.Opt, x.Name)).Contains(new NrPair(null, "b")));
        AssertSame((q, _) => q.Contains(new NrRow(2, 5, 20, "b", null)));
        AssertSame((q, _) => q.Contains(new NrRow(1, 3, 10, "c", null)));
        // A missing element is no object of nulls.
        AssertSame((q, r) => r.LeftJoin(q.Where(x => x.Opt != null).Select(x => new { x.Opt, x.Key }), y => y.Id, x => x.Key, (y, x) => x).Contains(null));
        // A member that is an object is compared too.
        AssertSame((q, _) => q.Select(x => new { x.Id, I = new { x.Opt } }).Contains(new { Id = 2, I = new { Opt = (int?)5 } }));
        AssertSame((q, _) => q.Select(x => new { x.Id, I = new { x.Opt } }).Contains(new { Id = 2, I = new { Opt = (int?)1 } }));
    }

    [Fact]
    public void Rows_Of_Another_Shape_Are_Refused()
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        string[] members = ["A, B", "Id, Key, V, Name, Opt"];
        Func<object>[] reads = [() => rows.Rows<NrPair>().ToList(), () => rows.Rows<NrDto>().ToList(), () => rows.AsQueryable<NrPair>().ToList(), () => rows.AsQueryable<NrDto>().First()];
        foreach (var read in reads)
        {
            var refusal = Assert.Throws<InvalidOperationException>(read);
            Assert.All(members, member => Assert.Contains(member, refusal.Message));
        }
        // One member with a column is enough, as before.
        using var partly = DataFrame.FromColumns(new { A = new[] { 1, 2 }, C = new[] { 3, 4 } });
        Assert.Equal([new NrPair(1, null), new NrPair(2, null)], partly.Rows<NrPair>().ToList());
    }

    [Fact]
    public void Built_Rows_Are_There_In_A_Lookup()
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        var lookup = rows.AsQueryable<NrRow>().ToLookup(x => x.Key, x => new { x.Opt });
        Assert.Equal("[{null} {null} {2}]", Text(lookup[3]));
        Assert.Equal("[{null} {null} {null}]", Text(rows.AsQueryable<NrRow>().Select(x => new { x.Opt }).ToLookup(t => t.Opt ?? -1)[-1]));
    }

    [Fact]
    public async Task Built_Rows_Are_There_In_Batches()
    {
        using var rows = DataFrame.From<NrRow>(Rows);
        List<string> read = [];
        await foreach (var row in (IAsyncEnumerable<NrPair>)rows.AsQueryable<NrRow>().Select(x => new NrPair(x.Opt, null))) read.Add(Text(row?.A) + (row is null));
        Assert.Equal(["nullFalse", "1False", "nullFalse", "2False", "1False", "2False", "nullFalse"], read);
    }

    [Fact]
    public void Missing_Elements_Are_Null()
    {
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => x));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => x).Take(2));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => x).ElementAt(1));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => x).Concat(q));
        AssertSame((q, r) => q.Concat(r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => x)));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => x).Select(x => x == null ? "none" : x.Name));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => x).Where(x => x == null || IsNull(x.Opt)));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => new { y, x }));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => new { y, x }).Select(t => t.x));
        AssertSame((q, r) => r.LeftJoin(q.Select(x => new { x.Key, x.V }), y => y.Id, x => x.Key, (y, x) => x));
        AssertSame((q, r) => q.RightJoin(r, x => x.Key, y => y.Id, (x, y) => x));
        AssertSame((q, r) => q.FullJoin(r, x => x.Key, y => y.Id, (x, y) => y));
        AssertSame((q, r) => q.FullJoin(r, x => x.Key, y => y.Id, (x, y) => x));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => ValueTuple.Create(y, x)));
        // A step that runs in .NET reads the element before it.
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => x).Select(x => new { D = Describe(x) }));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => x).GroupBy(x => x == null ? 0 : 1));
        AssertSame((q, r) => r.GroupJoin(q, y => y.Id, x => x.Key, (y, g) => g.FirstOrDefault()));
        AssertSame((q, r) => from y in r join x in q on y.Id equals x.Key into g from x in g.DefaultIfEmpty() select x);
        AssertSame((q, r) => from y in r from x in q.Where(x => x.Key == y.Id).DefaultIfEmpty() select x);
        AssertSame((q, r) => from y in r from x in q.Where(x => x.Key == y.Id).OrderBy(x => x.V).Take(1).DefaultIfEmpty() select x);
        AssertSame((q, r) => r.Select(y => q.Where(x => x.Key == y.Id).FirstOrDefault()));
        AssertSame((q, _) => q.Where(x => x.Id > 99).DefaultIfEmpty());
    }

    [Fact]
    public void Missing_Elements_Of_Groups_Are_Null()
    {
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => g.Where(x => x.V > 15).FirstOrDefault()));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => g.Where(x => x.V > 15).Select(x => new { x.Opt, x.Id }).FirstOrDefault()));
        AssertSame((q, _) => q.GroupBy(x => x.Key).Select(g => g.OrderBy(x => x.Id).Skip(1).FirstOrDefault()));
        AssertSame((q, r) => r.LeftJoin(q, y => y.Id, x => x.Key, (y, x) => x).GroupBy(x => x == null ? 0 : 1).Select(g => g.First()));
    }
}
