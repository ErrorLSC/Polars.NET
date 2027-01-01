using Kaminari.Linq;
using static Kaminari.Tests.ListItemTests;

namespace Kaminari.Tests;

/// <summary>LINQ's operators over a list a row holds that go by keys, give lists of lists, or write it as a text: as LINQ to Objects has them, null for a row that throws.</summary>
public sealed class ListOperatorTests
{
    private static readonly Row[] s_rows =
    [
        new(1, ", ", [3, 1, 4, 1, 5], [2, 1, 1, 9], [2.5, double.NaN, -0.0, 0.0, 1, double.NaN], ["bb", null, "a", "bb", "B"], [null, 3, 1, null], [new("x", 2), new("y", 1), new("x", 7)], [[1, 2], [], [3]]),
        new(2, "", [], [1], [], [], [], [], []),
        new(3, null, [7], [], [double.NegativeInfinity, double.NaN, double.PositiveInfinity], [null], [5], [new("z", 9)], [[]]),
        new(0, "+", [2, 2, 8], [8, 2], [1.5], ["", "a"], [null], [new("x", 5), new("x", 5)], [[4], [4]]),
    ];

    private static void Same<T>(System.Linq.Expressions.Expression<Func<Row, T>> of) => ListItemTests.Same(s_rows, of);

    [Fact]
    public void InOrder_IsStable_AndByDotNetsComparers()
    {
        Same(static x => x.N.OrderBy(static v => v % 3));
        Same(static x => x.N.OrderByDescending(v => v % 3 == x.Id).ToArray());
        Same(static x => x.N.OrderBy(static v => v % 2).ThenByDescending(static v => v).ThenBy(static v => -v).ToList());
        Same(static x => x.D.Order().ToArray());
        Same(static x => x.D.OrderDescending().ToArray());
        Same(static x => x.D.OrderByDescending(static v => -v).ToArray());
        Same(static x => x.O.OrderBy(static v => v).ToArray());
        Same(static x => x.O.OrderByDescending(static v => v % 2).ToArray());
        Same(static x => x.N.OrderBy(static v => v == 1 ? Size.Small : v == 2 ? Size.None : Size.Large).ToArray());
        Same(static x => x.P.OrderBy(static p => p.K).ThenByDescending(static p => p.V).Select(static p => p.K + p.V).ToArray());
        Same(static x => x.P.OrderBy(static p => p.V).First().K);
    }

    [Fact]
    public void Joined_IsDotNetsText()
    {
        Same(static x => string.Join(x.T, x.S));
        Same(static x => string.Join(';', x.S.Select(static s => s == null ? 'n' : 'c')));
        Same(static x => string.Join(x.T, x.N));
        Same(static x => string.Join("|", x.D));
        Same(static x => string.Join("|", x.O));
        Same(static x => string.Join("|", x.N.Select(static v => v > 2 ? Size.Large : Size.None)));
        Same(static x => string.Join(x.T, x.N.Select(static v => v > 2)));
        string[] captured = ["p", null!, "q"];
        Same(x => string.Join(x.T, captured));
    }

    [Fact]
    public void Many_AreOneBehindAnother()
    {
        int[] captured = [10, 20];
        Same(static x => x.L.SelectMany(static l => l).ToArray());
        Same(static x => x.L.SelectMany(l => l.Where(v => v > x.Id)).ToArray());
        Same(static x => x.N.SelectMany(v => x.M.Select(w => v * w + x.Id)).ToArray());
        Same(static x => x.N.SelectMany(static (v, i) => new[] { v, i }).ToArray());
        Same(x => x.N.SelectMany(_ => captured, (v, w) => v * w + x.Id).ToArray());
        Same(static x => x.L.SelectMany(static (v, i) => v.Take(i + 1), (w, v) => w.Length * 100 + v * 10 + x.Id).ToArray());
        Same(static x => x.N.SelectMany(static v => v == 4 ? null! : new[] { v }).ToArray());
        Same(static x => x.P.SelectMany(static p => new[] { p.K, p.K + "!" }).ToArray());
    }

    [Fact]
    public void SetsByAKey()
    {
        int[] captured = [1, 0];
        Same(static x => x.N.UnionBy(x.M, static v => v % 4).ToArray());
        Same(static x => x.N.ExceptBy(x.M, v => v % 4 + x.Id - x.Id).ToArray());
        Same(static x => x.N.IntersectBy(x.M, static v => v % 4).ToArray());
        Same(x => x.N.ExceptBy(captured, static v => v % 3).ToArray());
        Same(x => x.N.IntersectBy(captured, static v => v % 3).ToArray());
        Same(static x => x.S.ExceptBy(x.P.Select(static p => p.K), static s => s == null ? "x" : s).ToArray());
        Same(static x => x.N.ExceptBy(x.M.Select(static v => v > 2 ? Size.Large : Size.None), static v => v > 3 ? Size.Large : Size.None).ToArray());
        Same(static x => x.O.IntersectBy(x.O.Skip(1), static v => v).ToArray());
        Same(static x => x.N.DistinctBy(static v => new { Odd = v % 2, Large = v > 3 }).ToArray());
        Same(static x => x.N.ToHashSet());
        Same(static x => x.N.ToHashSet().Count);
        Same(static x => x.N.ToHashSet().Contains(x.Id));
    }

    [Fact]
    public void JoinsOfTwoLists_AreInTheOrderOfTheFirst()
    {
        Same(static x => x.N.Join(x.M, static v => v % 2, static w => w % 2, (v, w) => v * 100 + w * 10 + x.Id).ToArray());
        Same(static x => x.O.Join(x.O, static v => v, static w => w, static (v, w) => v + w).ToArray());
        Same(static x => x.O.LeftJoin(x.O, static v => v, static w => w % 2, static (v, w) => w).ToArray());
        Same(static x => x.N.LeftJoin(x.M, static v => v, static w => w, static (v, w) => v * 10 + w).ToArray());
        Same(static x => x.N.RightJoin(x.M, static v => v, static w => w, static (v, w) => v * 10 + w).ToArray());
        Same(static x => x.P.RightJoin(x.S, static p => p.K, static s => s, static (p, s) => p == null ? s : p.K).ToArray());
        Same(static x => x.N.GroupJoin(x.M, static v => v % 2, static w => w % 2, (v, g) => v + g.Sum() * 10 + g.Count(w => w > x.Id) * 1000).ToArray());
        Same(static x => x.N.RightJoin(x.M, static v => v, static w => w).ToArray());
        Same(static x => x.N.Join(x.P, static v => v, static p => p.V, static (v, p) => new { v, p.K }).ToArray());
    }

    [Fact]
    public void ObjectsOfItems()
    {
        Same(static x => x.N.Select(static (v, i) => new { v, i }).ToArray());
        Same(static x => x.N.Select((v, i) => new Part(v.ToString(), i + x.Id)).Where(static p => p.V > 1).ToList());
        Same(static x => x.P.Select(static p => new { p, Long = p.V > 4 ? new { p.K } : null }).ToArray());
        // (A member of a member, by the name of a column of the row.)
        Same(static x => x.N.Select(static (v, i) => new { O = new { Id = i } }).Select(static o => o.O.Id).ToArray());
        Same(static x => x.N.Select(static v => new { v, Odd = v % 2 == 1 }).Where(static o => o.Odd).Sum(static o => o.v));
        Same(static x => x.N.Select(static (v, i) => new { e = v > 2 ? Size.Large : Size.Small, i }).OrderByDescending(static o => o.e).Select(static o => o.i).ToArray());
    }

    [Fact]
    public void Groups_AreInTheOrderOfTheirFirstItem()
    {
        Same(static x => x.N.GroupBy(static v => v % 2, (k, g) => k * 1000 + g.Sum() * 10 + x.Id).ToArray());
        Same(static x => x.S.GroupBy(static s => s, static s => s == null ? 0 : s.Length, static (k, g) => k + g.Sum()).ToArray());
        Same(static x => x.D.GroupBy(static v => v).Select(static g => g.Count()).ToArray());
        Same(static x => x.P.GroupBy(static p => p.K).Where(static g => g.Count() > 1).Select(g => new { g.Key, Total = g.Sum(p => p.V + x.Id) }).ToArray());
        Same(static x => x.P.GroupBy(static p => p.K, static p => p.V).OrderByDescending(static g => g.Max()).Select(static g => g.Key).ToArray());
        Same(static x => x.N.GroupBy(static v => new { Odd = v % 2 }).Select(static g => g.Key.Odd + g.First()).ToArray());
        Same(static x => x.N.GroupBy(static v => v > 2 ? Size.Large : Size.Small).Select(static g => (int)g.Key * 10 + g.Count()).ToArray());
        Same(static x => x.N.GroupBy(static v => v % 2).Select(static g => g.ToArray()).ToArray());
        Same(static x => x.N.Chunk(2).ToArray());
        Same(static x => x.S.Chunk(x.Id).Select(static c => c.Length).ToArray());
    }

    /// <summary>A null key, and one that comes twice: no dictionary, never one that lost an entry.</summary>
    [Fact]
    public void ToADictionary_KeepsEveryItem()
    {
        Same(static x => x.N.ToDictionary(static v => v));
        Same(static x => x.N.ToDictionary(static v => v, v => v + x.Id));
        Same(static x => x.S.ToDictionary(static s => s!, static s => s!.Length));
        Same(static x => x.M.Distinct().ToDictionary(static v => v, static v => "v" + v)[1]);
    }

    /// <summary>No list is no empty one.</summary>
    [Fact]
    public void OfNoList_IsNull()
    {
        var found = ((Missing[])[new(null, [1])]).AsQuery().Select(static x => new
        {
            Order = x.N!.OrderBy(static v => -v).ToArray(), Text = string.Join(",", x.N!), Many = x.N!.SelectMany(static v => new[] { v }).ToArray(),
            Union = x.N!.UnionBy(x.M, static v => v).ToArray(), Except = x.M.ExceptBy(x.N!, static v => v).ToArray(), Intersect = x.N!.IntersectBy(x.M, static v => v).ToArray(),
            Join = x.M.Join(x.N!, static v => v, static w => w, static (v, w) => v).ToArray(), Left = x.M.LeftJoin(x.N!, static v => v, static w => w, static (v, w) => v).ToArray(),
            Groups = x.N!.GroupBy(static v => v, static (k, g) => k).ToArray(), Chunks = x.N!.Chunk(2).ToArray(), Map = x.N!.ToDictionary(static v => v),
        }).ToList()[0];
        Assert.Equal([null, null, null, null, null, null, null, null, null, null, null],
            (object?[])[found.Order, found.Text, found.Many, found.Union, found.Except, found.Intersect, found.Join, found.Left, found.Groups, found.Chunks, found.Map]);
    }

    /// <summary>What the engine has no answer of .NET's for is refused: a comparer, keys and groups that are no values, a list of a key's items as a row's.</summary>
    [Fact]
    public void OtherForms_AreRefused()
    {
        Refused(static x => x.S.Join(x.S, static s => s, static s => s, static (s, t) => s + t, StringComparer.OrdinalIgnoreCase).ToArray());
        Refused(static x => x.N.OrderBy(static v => v, Comparer<int>.Create(static (a, b) => b - a)).ToArray());
        Refused(static x => x.N.DistinctBy(static v => new Mutable { V = v % 2 }).ToArray());
        Refused(static x => x.N.ToLookup(static v => v % 2)[1].Count());
        Refused(static x => x.N.GroupBy(static v => v % 2).ToArray());

        static void Refused<T>(System.Linq.Expressions.Expression<Func<Row, T>> of) => Assert.Throws<QueryRefusedException>(() => s_rows.AsQuery().Select(of).ToList());
    }

    /// <summary>In one query, over rows some of which a condition leaves out: each row has its own items.</summary>
    [Fact]
    public void EachRow_HasItsOwn()
    {
        var query = s_rows.AsQuery().Where(static x => x.Id != 2).Select(static x => new { Text = string.Join(x.T, x.S), Order = x.N.OrderBy(static v => -v).ToArray(), Groups = x.N.GroupBy(static v => v % 2, static (k, g) => g.Sum()).ToArray(), Join = x.N.LeftJoin(x.M, static v => v, static w => w, (v, w) => v * w + x.Id).ToArray() });
        var expected = s_rows.Where(static x => x.Id != 2).Select(static x => new { Text = string.Join(x.T, x.S), Order = x.N.OrderBy(static v => -v).ToArray(), Groups = x.N.GroupBy(static v => v % 2, static (k, g) => g.Sum()).ToArray(), Join = x.N.LeftJoin(x.M, static v => v, static w => w, (v, w) => v * w + x.Id).ToArray() });
        Assert.Equivalent(expected, query.ToList(), strict: true);
    }

    internal enum Size { Small = 5, None = 0, Large = 2 }

    internal sealed record Row(int Id, string? T, int[] N, int[] M, double[] D, string?[] S, int?[] O, Part[] P, int[][] L);

    internal sealed record Part(string K, int V);

    internal sealed class Mutable
    {
        public int V { get; set; }
    }

    internal sealed record Missing(int[]? N, int[] M);
}
