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
}
