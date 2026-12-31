using System.Globalization;
using Kaminari.Linq;
using static Kaminari.Tests.UserMethods;

namespace Kaminari.Tests;

/// <summary>Methods of the caller's called on the rows of a query: what they give is what LINQ to Objects has of the same query, through a delegate (<see cref="UserMethods"/>).</summary>
public sealed class UserMethodTests
{
    public static TheoryData<string> Names => new([.. Queries.Concat(UserMethods.OfRows).Concat(ThroughDelegates).Select(static q => q.Name)]);

    [Theory]
    [MemberData(nameof(Names))]
    public void AreCalled_AsLinqToObjectsCallsThem(string name)
    {
        Func<IQueryable<Item>, IQueryable<object?>> query = Queries.Concat(UserMethods.OfRows).Concat(ThroughDelegates).Single(q => q.Name == name).Query;
        Assert.Equal(query(Items.AsQueryable()).ToList(), query(Items.AsQuery()).ToList());
    }

    /// <summary>A value that a parameter has no room for is none: the method is not called, and gives null.</summary>
    [Fact]
    public void ANull_ForAParameterWithoutOne_IsNull()
    {
        (int Id, double? P)[] rows = [.. Items.AsQuery().GroupJoin(Items.AsQuery().Where(static y => y.Id % 2 == 0), static x => x.Id, static y => y.Id, static (x, ys) => new { x, ys })
            .SelectMany(static p => p.ys.DefaultIfEmpty(), static (p, y) => new { p.x.Id, P = (double?)Open.Taxed(y!.Price) }).ToList().Select(static r => (r.Id, r.P))];
        Assert.Equal(Items.Length, rows.Length);
        Assert.All(rows, static r => Assert.Equal(r.Id % 2 == 0 ? Open.Taxed(r.Id * 0.75) : null, r.P));
    }

    /// <summary>Of several values one that is null, where they have no room for it: the method is not called either. A list that is null is given as null, one of no items as such.</summary>
    [Fact]
    public void ANull_AmongSeveralWithoutOne_IsNull()
    {
        (int Id, int? N)[] rows = [.. Items.AsQuery().Where(static x => x.Id < 9).LeftJoin(Items.AsQuery().Where(static y => y.Id % 2 == 0), static x => x.Id, static y => y.Id, static (x, y) => new { x.Id, y })
            .GroupBy(static p => p.Id / 2).Select(static g => new { g.Key, N = (int?)Several.Folded(g.Select(p => p.y!.Id).ToArray()) }).ToList().Select(static r => (r.Key, r.N))];
        Assert.Equal([(0, null), (1, null), (2, null), (3, null), (4, Several.Folded([8]))], rows);
        // Of rows that are such objects themselves, whole.
        Week[] weeks = [.. Items.Select(static x => new Week(x.Id, x.Price))];
        Assert.Equal(weeks.GroupBy(static w => w.Step % 3).Select(static g => Several.Weeks([.. g], 9)), weeks.AsQuery().GroupBy(static w => w.Step % 3).Select(static g => Several.Weeks(g.ToArray(), 9)).ToList());
        Tagged[] tagged = [new(1, null), new(2, []), new(3, ["a", "bc"])];
        Assert.Equal([1, 0, 0], tagged.AsQuery().Select(static x => Several.IsNone(x.Tags)).ToList());
        Assert.Equal([0, 32], tagged.AsQuery().Where(static x => x.Id > 1).Select(static x => Several.Tags(x.Tags!)).ToList());
    }

    internal sealed record Tagged(int Id, string[]? Tags);

    /// <summary>Each call has an array of its own: one that is changed or kept is no other call's.</summary>
    [Fact]
    public void AnArray_IsTheCallsOwn()
    {
        s_kept.Clear();
        Items.AsQuery().GroupBy(static x => x.Id % 7).Select(static g => Kept(g.Select(x => x.Id).ToArray())).ToList();
        Assert.Equal(7, s_kept.Distinct().Count());
        Assert.Equal(Items.GroupBy(static x => x.Id % 7).Select(static g => g.Sum(static x => x.Id)).Order(), s_kept.Select(static k => k.Sum()).Order());
    }

    private static readonly System.Collections.Concurrent.ConcurrentBag<int[]> s_kept = [];

    internal static int Kept(int[] ids)
    {
        s_kept.Add(ids);
        return ids.Length;
    }

    /// <summary>The calls on groups run side by side, however few the groups are: one call may cost much.</summary>
    [Fact]
    public void CallsOnGroups_RunSideBySide()
    {
        if (Environment.ProcessorCount < 2) return;
        s_together = 0;
        s_twoAtOnce.Reset();
        Assert.Equal([1, 1, 1], Items.AsQuery().GroupBy(static x => x.Id % 3).Select(static g => Together(g.Select(x => x.Id).ToArray())).ToList());
    }

    private static int s_together;
    private static readonly ManualResetEventSlim s_twoAtOnce = new();

    // 1 once two calls were under way at a time.
    internal static int Together(int[] ids)
    {
        if (Interlocked.Increment(ref s_together) == 2) s_twoAtOnce.Set();
        bool met = s_twoAtOnce.Wait(TimeSpan.FromSeconds(30));
        return met ? 1 : 0;
    }

    /// <summary>What a method throws is the query's failure as it is: that of the first row.</summary>
    [Fact]
    public void WhatItThrows_ComesOut_OfTheFirstRow()
    {
        Assert.Equal("no stock at all", Assert.Throws<InvalidOperationException>(() => Items.AsQuery().Select(static x => Open.PerUnit(x.Price, x.Id % 3)).ToList()).Message);
        Assert.Equal("item 17", Assert.Throws<ArgumentException>(() => Items.AsQuery().Select(static x => Fails(x.Id)).ToList()).Message);
        Assert.Equal("no values", Assert.Throws<ArgumentException>(() => Items.AsQuery().GroupBy(static x => x.Id % 7).Select(static g => Several.Least(g.Where(x => x.Id < 0).Select(x => x.Price).ToArray())).ToList()).Message);
        // A sequence is read to its end where the method is called, and fails there.
        Assert.Equal("at 3", Assert.Throws<ArgumentException>(() => Items.AsQuery().SelectMany(static x => FailingAt(x.Id)).ToList()).Message);
        Assert.Contains("gave null", Assert.Throws<InvalidOperationException>(() => Items.AsQuery().SelectMany(static x => NoItems(x.Id)!).ToList()).Message, StringComparison.Ordinal);
        Assert.Contains("gave null", Assert.Throws<InvalidOperationException>(() => Items.AsQuery().GroupBy(static x => x.Id % 7).SelectMany(static g => NoItems(g.Sum(x => x.Id))!).ToList()).Message, StringComparison.Ordinal);
        // A row behind the last one taken fails nothing.
        Assert.Equal(10, Items.AsQuery().Select(static x => Fails(x.Id)).Take(10).ToList().Count);
        Assert.Equal(0, Items.AsQuery().Select(static x => Fails(x.Id)).First());
        // An item that is not reached fails nothing.
        Assert.Equal(Items.Select(static x => x.Tags.Any(static t => t == "t0" || FailsOf(t))), Items.AsQuery().Select(static x => x.Tags.Any(t => t == "t0" || FailsOf(t))).ToList());
        Assert.Throws<ArgumentException>(() => Items.AsQuery().Select(static x => x.Tags.Any(t => FailsOf(t))).ToList());
    }

    internal static int Fails(int id) => id % 1000 >= 17 ? throw new ArgumentException($"item {id}") : id;

    internal static IEnumerable<int> FailingAt(int id)
    {
        yield return id;
        if (id >= 3) throw new ArgumentException($"at {id}");
    }

    internal static int[]? NoItems(int id) => id > 4 ? null : [id];

    internal static bool FailsOf(string tag) => tag == "t1" ? throw new ArgumentException(tag) : false;

    /// <summary>A method is called once for each row the query takes, on none left out.</summary>
    [Fact]
    public void IsCalled_ForTheRowsTakenAlone()
    {
        s_calls = 0;
        Assert.Equal(1250, Items.AsQuery().Where(static x => x.Id % 4 == 0).Select(static x => Counted(x.Id)).ToList().Count);
        Assert.Equal(1250, s_calls);
        // Once also where its items are rows.
        s_calls = 0;
        Assert.Equal(10000, Items.AsQuery().SelectMany(static x => CountedTwice(x.Id)).ToList().Count);
        Assert.Equal(5000, s_calls);
        s_calls = 0;
        Assert.Equal(14, Items.AsQuery().GroupBy(static x => x.Id % 7).SelectMany(static g => CountedTwice(g.Select(x => x.Id).ToArray().Length)).ToList().Count);
        Assert.Equal(7, s_calls);
        // Not where nothing reads what it gives.
        s_calls = 0;
        Assert.Equal(5000, Items.AsQuery().Select(static x => new { x.Id, C = Counted(x.Id) }).Select(static r => r.Id).ToList().Count);
        Assert.Equal(0, s_calls);
    }

    private static int s_calls;

    internal static int[] CountedTwice(int id) => [Counted(id), id];

    internal static int Counted(int id)
    {
        Interlocked.Increment(ref s_calls);
        return id;
    }

    internal static double OfSet(HashSet<string> tags) => tags.Count;

    internal static Dictionary<int, double> Map(int id) => new() { [id] = id };

    internal static double OfRows(IEnumerable<Item> rows) => rows.Count();

    /// <summary>What is not called is refused before a row is read, with the reason.</summary>
    [Fact]
    public void WhatIsNotCalled_IsRefusedByName()
    {
        Assert.Contains("write a static method, and pass it the columns", Message(static q => q.Select(static x => x.Total())), StringComparison.Ordinal);
        Assert.Contains("'tags' is a HashSet`1", Message(static q => q.Select(static x => OfSet(x.Tags.ToHashSet()))), StringComparison.Ordinal);
        Assert.Contains("it gives a Dictionary`2", Message(static q => q.SelectMany(static x => Map(x.Id)).Select(static p => p.Value)), StringComparison.Ordinal);
        Assert.Contains("'OfRows' is given rows of a group", Message(static q => q.GroupBy(static x => x.Id % 7).Select(static g => OfRows(g))), StringComparison.Ordinal);
        Assert.Contains("'rows' is a IEnumerable`1", Message(static q => q.GroupBy(static x => x.Id % 7).Select(static g => OfRows(g.Where(x => x.IsOpen).ToList()))), StringComparison.Ordinal);
        Func<Item, double> ofRow = static x => x.Price;
        Assert.Contains("A delegate is called on a Item of each row", Message(q => q.Select(x => ofRow(x))), StringComparison.Ordinal);
        Func<double, double> up = static p => p + 1, down = static p => p - 1;
        Assert.Contains("Invoke", Message(q => q.Select(x => (x.IsOpen ? up : down)(x.Price))), StringComparison.Ordinal);
        Assert.Contains("9 parameters", Message(Refused), StringComparison.Ordinal);

        static string Message(Func<IQueryable<Item>, IQueryable<double>> query) => Assert.Throws<QueryRefusedException>(() => query(Items.AsQuery()).ToList()).Message;
    }

    /// <summary>The culture a method runs under is the caller's, on whatever thread; and that of the thread is left as it was.</summary>
    [Fact]
    public void Culture_IsTheCallers()
    {
        CultureInfo before = CultureInfo.CurrentCulture;
        Item[] many = [.. Enumerable.Range(0, 60).SelectMany(static _ => Items)]; // (enough for several threads)
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("de-DE");
            Assert.Equal(many.Select(static x => Written(x.Price)), many.AsQuery().Select(static x => Written(x.Price)).ToList());
            Assert.Equal("de-DE", CultureInfo.CurrentCulture.Name);
        }
        finally
        {
            CultureInfo.CurrentCulture = before;
        }
        Assert.Equal(many.Select(static x => Written(x.Price)), many.AsQuery().Select(static x => Written(x.Price)).ToList());
    }

    internal static string Written(double price) => $"{price:N2} {CultureInfo.CurrentCulture.Name}";

    /// <summary>A text of a row that is null has no method to call: what it would give is null, as of the engine's own functions of texts.</summary>
    [Fact]
    public void OnATextThatIsNull_IsNull() => Assert.Equal(
        Items.Select(static x => x.Note?.LastIndexOfAny(['1', '3'])), Items.AsQuery().Select(static x => (int?)x.Note!.LastIndexOfAny(new[] { '1', '3' })).ToList());

    [Fact]
    public void OnNoObject_FailsAsAnywhere()
    {
        Tariff? none = null;
        Assert.Throws<NullReferenceException>(() => Items.AsQuery().Select(x => none!.Of(x.Price)).ToList());
        Func<double, double>? nothing = null;
        Assert.Throws<NullReferenceException>(() => Items.AsQuery().Select(x => nothing!(x.Price)).ToList());
        Label? noLabel = null;
        Assert.Throws<NullReferenceException>(() => Items.AsQuery().Select(x => noLabel!(x.Name, x.Id)).ToList());
        // Called on no row, it fails nothing.
        Assert.Empty(Items.AsQuery().Where(static x => x.Id < 0).Select(x => nothing!(x.Price)).ToList());
    }

    /// <summary>The delegate a variable holds when the query runs is the one called, of one query run twice too.</summary>
    [Fact]
    public void ADelegate_IsTheOneOfTheRun()
    {
        Func<int, int> of = static id => id + 1;
        IQueryable<int> query = Items.AsQuery().Select(x => of(x.Id));
        Assert.Equal(Items.Select(static x => x.Id + 1), query.ToList());
        of = static id => id * 2;
        Assert.Equal(Items.Select(static x => x.Id * 2), query.ToList());
        of = static id => throw new ArgumentException($"none for {id}");
        Assert.Equal("none for 0", Assert.Throws<ArgumentException>(() => query.ToList()).Message);
    }

    [Fact]
    public void ADelegateOfNineParameters_IsRefused()
    {
        Func<int, int, int, int, int, int, int, int, int> eight = static (a, b, c, d, e, f, g, h) => a + b + c + d + e + f + g + h;
        Assert.Equal(Items.Select(static x => x.Id * 8), Items.AsQuery().Select(x => eight(x.Id, x.Id, x.Id, x.Id, x.Id, x.Id, x.Id, x.Id)).ToList());
        Func<int, int, int, int, int, int, int, int, int, int> nine = static (a, b, c, d, e, f, g, h, i) => a + i;
        Assert.Contains("9 parameters", Assert.Throws<QueryRefusedException>(() => Items.AsQuery().Select(x => nine(x.Id, 1, 1, 1, 1, 1, 1, 1, 1)).ToList()).Message, StringComparison.Ordinal);
    }
}
