#nullable enable annotations
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

public record OlIn(int A, int B);
public record OlItem(int V, string? S, OlIn In);
public record OlRow(int Id, OlItem?[] L, (int, string?)[] T);

/// <summary>
/// Lists of objects (a list column of structs): the members of their elements are read by the list operations and by
/// the elements taken out of them, in the engine, as LINQ to Objects gives them.
/// </summary>
public class LinqObjectListTests
{
    private static readonly OlRow[] Rows =
    [
        new(1, [new(3, "a", new(1, 2)), new(1, null, new(5, 6))], [(1, "a"), (4, "b")]),
        new(2, [], []),
        new(3, [new(5, "z", new(0, 0))], [(7, null)]),
    ];

    private static readonly OlRow[] WithNulls = [new(1, [new(3, "a", new(1, 2)), null], []), new(2, [null, new(1, null, new(5, 6))], [])];

    private static string Text<T>(IEnumerable<T> values)
    {
        static string One(object? v) => v switch
        {
            null => "null",
            string s => s,
            System.Collections.IEnumerable e => "[" + string.Join(",", e.Cast<object?>().Select(One)) + "]",
            _ => v.ToString()!,
        };
        return string.Join(";", values.Select(v => One(v)));
    }

    /// <summary>The query in the engine alone, without a callback, its result as LINQ to Objects gives it.</summary>
    private static void Native<T>(Func<IQueryable<OlRow>, IQueryable<T>> query, OlRow[]? rows = null)
    {
        rows ??= Rows;
        using var frame = DataFrame.From(rows);
        var queryable = frame.AsQueryable<OlRow>();
        Assert.Equal("[Query Plan - 100% Native Pushdown]", query(queryable).Explain().Split('\n')[0].TrimEnd());
        Assert.Equal(Text(query(rows.AsQueryable())), Text(query(queryable).ToList()));
    }

    [Fact]
    public void List_Operations_Read_The_Members_Of_Their_Elements()
    {
        Native(q => q.Select(x => x.L.Count(e => e!.V > 2)));
        Native(q => q.Where(x => x.L.Any(e => e!.S == "z")).Select(x => x.Id));
        Native(q => q.Where(x => x.L.All(e => e!.In.B > 1)).Select(x => x.Id));
        Native(q => q.Select(x => x.L.Select(e => e!.V).ToArray()));
        Native(q => q.Select(x => x.L.Select(e => e!.In.A + e.V).ToList()));
        Native(q => q.Select(x => x.L.Count(e => e!.S != null && e.S.Length > 0)));
        Native(q => q.Select(x => x.T.Count(e => e.Item2 != null)));
        Native(q => q.Select(x => x.L.Where(e => e!.V > 1).ToArray()));
        Native(q => q.Select(x => x.L.Where(e => e!.S == null).Select(e => e!.In.B).ToList()));
        Native(q => q.Select(x => x.L.Where(e => e!.V > 1).Sum(e => e!.V)));
    }

    [Fact]
    public void Aggregates_Of_A_Selector_Run_In_The_Engine()
    {
        Native(q => q.Select(x => x.L.Sum(e => e!.V)));
        Native(q => q.Where(x => x.L.Length > 0).Select(x => x.L.Max(e => e!.V)));
        Native(q => q.Select(x => x.L.Average(e => (double?)e!.V)));
        Native(q => q.Select(x => x.L.Min(e => e!.S)));
        Native(q => q.Where(x => x.L.Length > 0).Select(x => x.L.Min(e => e!.V)));
        Native(q => q.Select(x => x.T.Sum(e => e.Item1 * 2)));
    }

    [Fact]
    public void An_Element_Taken_Out_Of_A_List_Is_Read()
    {
        Native(q => q.Where(x => x.L.Length > 0).Select(x => x.L[0]!.V));
        Native(q => q.Where(x => x.L.Length > 0).Select(x => x.L[0]!.In.B));
        Native(q => q.Where(x => x.L.Length > 0 && x.L[0]!.V > 3).Select(x => x.Id));
        Native(q => q.Where(x => x.L.Length > 0).Select(x => x.L.First()!.S));
        Native(q => q.Where(x => x.L.Length > 0).Select(x => x.L.Last()!.V));
        Native(q => q.Where(x => x.L.Length > 0).Select(x => x.L.ElementAt(0)!.V));
        Native(q => q.Where(x => x.T.Length > 0).Select(x => x.T[0].Item1));
        // Whole: its members, and null where the list holds a null (an object of nulls stays one).
        Native(q => q.Where(x => x.L.Length > 0).Select(x => x.L[0]));
        Native(q => q.Where(x => x.L.Length > 0).Select(x => x.L.First()));
        Native(q => q.Where(x => x.L.Length > 0).Select(x => new { x.Id, E = x.L[0] }));
        Native(q => q.Where(x => x.T.Length > 0).Select(x => x.T[0]));
        Native(q => q.Select(x => x.L[1]), WithNulls);
        Native(q => q.Select(x => x.L.Last()), WithNulls);
    }

    [Fact]
    public void An_Object_A_Row_Holds_Is_An_Item()
    {
        Native(q => q.Where(x => x.L.Length > 0).Select(x => new[] { x.L[0]!.In, new OlIn(1, 2) }));
    }

    [Fact]
    public void A_Null_Element_Is_Not_An_Object_Of_Nulls()
    {
        LooseRow[] rows = [new(1, [new(null, null), null]), new(2, [null, new(2, "b")])];
        using var frame = DataFrame.From(rows);
        var q = frame.AsQueryable<LooseRow>();
        Assert.Equal("[Query Plan - 100% Native Pushdown]", q.Select(x => x.L[0]).Explain().Split('\n')[0].TrimEnd());
        Assert.Equal([new Loose(null, null), null], q.Select(x => x.L[0]).ToList());
        Assert.Equal([null, new Loose(2, "b")], q.Select(x => x.L.Last()).ToList());
    }

    public record Loose(int? V, string? S);
    public record LooseRow(int Id, Loose?[] L);

    [Fact]
    public void Members_Of_Single_Values_Keep_Their_Meaning()
    {
        SvRow[] rows = [new(1, ["ab", "c"], [new DateOnly(2024, 1, 2)])];
        using var frame = DataFrame.From(rows);
        var q = frame.AsQueryable<SvRow>();
        Assert.Equal([1], q.Select(x => x.L.Count(e => e.Length > 1)).ToList());
        Assert.Equal([1], q.Select(x => x.D.Count(e => e.Year == 2024)).ToList());
        Assert.Equal([3], q.Select(x => x.L.Sum(e => e.Length)).ToList());
    }

    public record SvRow(int Id, string[] L, DateOnly[] D);

    public record OlSource(int Id, int A, int B, int? N, string? S, decimal M);
    public record OlP(int V, string? S);
    public record OlLoose(int? V, string? S);
    public record OlQ(int V, int[] L);
    public record OlD(decimal M);

    private static readonly OlSource[] Sources =
    [
        new(1, 3, 2, null, "a", 1.5m), new(2, 0, 5, null, null, 2.25m), new(3, 2, 2, 2, "c", 0.1m),
    ];

    /// <summary>A query of the sources in the engine alone, without a callback, its result as LINQ to Objects gives it.</summary>
    private static void Built<T>(Func<IQueryable<OlSource>, IQueryable<T>> query)
    {
        using var frame = DataFrame.From(Sources);
        var queryable = frame.AsQueryable<OlSource>();
        Assert.Equal("[Query Plan - 100% Native Pushdown]", query(queryable).Explain().Split('\n')[0].TrimEnd());
        Assert.Equal(Text(query(Sources.AsQueryable())), Text(query(queryable).ToList()));
    }

    [Fact]
    public void Lists_Of_Objects_Written_Out_Of_A_Rows_Values_Are_Made_In_The_Engine()
    {
        Built(q => q.Select(x => new[] { new OlP(x.A, x.S), new OlP(x.B, "k") }));
        Built(q => q.Select(x => new { x.Id, L = new[] { new OlP(x.A, x.S), new OlP(x.B, "k") } }));
        Built(q => q.Select(x => new List<OlP> { new(x.A, x.S) }));
        Built(q => q.Select(x => new[] { new { V = x.A }, new { V = x.B } }));
        Built(q => q.Select(x => new[] { ValueTuple.Create(x.A, x.S), ValueTuple.Create(x.B, "k") }));
        Built(q => q.Select(x => new[] { new OlQ(x.A, new[] { x.B, x.Id }) }));
        // Rows of the source as items (a source without decimals: its frame holds them at 18 places).
        OlP[] ps = [new(1, "a"), new(2, null)];
        using (var frame = DataFrame.From(ps))
        {
            var rows = frame.AsQueryable<OlP>().Select(p => new[] { p, p });
            Assert.Equal("[Query Plan - 100% Native Pushdown]", rows.Explain().Split('\n')[0].TrimEnd());
            Assert.Equal(Text(ps.Select(p => new[] { p, p })), Text(rows.ToList()));
        }
        // A null item, a choice of one, and an object of nulls (row 2) are told apart.
        Built(q => q.Select(x => new[] { new OlLoose(x.N, x.S), null }));
        Built(q => q.Select(x => new[] { x.N == null ? null : new OlP(x.N.Value, x.S) }));
        // Decimal members of several scales hold the largest.
        // (compared as numbers: the frame holds the column at 18 places).
        using var decimals = DataFrame.From(Sources);
        var made = decimals.AsQueryable<OlSource>().Select(x => new[] { new OlD(x.M), new OlD(0.125m) });
        Assert.Equal("[Query Plan - 100% Native Pushdown]", made.Explain().Split('\n')[0].TrimEnd());
        Assert.Equal(Sources.SelectMany(x => new[] { x.M, 0.125m }), made.ToList().SelectMany(l => l.Select(d => d.M)));
        var scaled = decimals.AsQueryable<OlSource>().Select(x => new[] { new OlD(x.Id), new OlD(0.125m) });
        Assert.Equal(Sources.SelectMany(x => new[] { x.Id, 0.125m }), scaled.ToList().SelectMany(l => l.Select(d => d.M)));
    }

    [Fact]
    public void A_Later_Step_Reads_A_List_Of_Objects()
    {
        Built(q => q.Select(x => new { x.Id, L = new[] { new OlP(x.A, x.S), new OlP(x.B, "k") } }).Select(p => p.L.Sum(e => e.V)));
        Built(q => q.Select(x => new { x.Id, L = new[] { new OlP(x.A, x.S), new OlP(x.B, "k") } }).Where(p => p.L.Any(e => e.V > 4)).Select(p => p.Id));
        Built(q => q.Select(x => new { x.Id, L = new[] { new OlP(x.A, x.S), new OlP(x.B, "k") } }).Select(p => p.L[0].S));
    }

    [Fact]
    public void A_List_Function_Over_Objects_Written_In_Place_Reads_Their_Values()
    {
        Built(q => q.Select(x => new[] { new OlP(x.A, x.S), new OlP(x.B, "k") }.Max(e => e.V)));
        Built(q => q.Where(x => new[] { new OlP(x.A, x.S), new OlP(x.B, "k") }.Any(e => e.V > 4)).Select(x => x.Id));
        Built(q => q.Select(x => new[] { new { V = x.A, W = x.B }, new { V = x.B, W = 1 } }.Count(e => e.V > e.W)));
        Built(q => q.Select(x => new[] { new OlP(x.A, x.S), new OlP(x.B, "k") }.Select(e => e.S).ToArray()));
        Built(q => q.Select(x => new[] { new OlP(x.A, x.S), new OlP(x.B, "k") }.Sum(e => e.V * 2)));
        // An object of constants is one already (evaluated before), a tuple too.
        Built(q => q.Select(x => new[] { new { V = x.A }, new { V = 4 } }.Max(e => e.V)));
        Built(q => q.Select(x => string.Join(",", new[] { ValueTuple.Create(x.S, 1), ValueTuple.Create("k", 2) }.Select(e => e.Item1))));
    }

    [Fact]
    public void Lists_Of_Objects_Compared_By_Reference_Stay_Refused()
    {
        using var frame = DataFrame.From(Sources);
        var q = frame.AsQueryable<OlSource>();
        var refusal = Assert.Throws<global::Polars.NET.Core.Exceptions.PolarsPushdownException>(() => q.GroupBy(x => new[] { new OlP(x.A, x.S) }).Select(g => g.Count()).ToList());
        Assert.Contains("A key holding an array or a List", refusal.Message);
    }
}
