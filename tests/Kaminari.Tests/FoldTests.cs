using Kaminari.Linq;
using static Kaminari.Tests.UserMethods;

namespace Kaminari.Tests;

/// <summary>Folds by a function of the caller's (<see cref="Folds"/>), and what they do without rows, with failures, and where they are none of the engine's.</summary>
public sealed class FoldTests
{
    /// <summary>What the engine does with the rows, whatever the types are.</summary>
    private static readonly (string Name, Func<IQueryable<Item>, object?> Query)[] OfRows =
    [
        ("in the order of the rows, many groups", static q => q.OrderByDescending(static x => x.Id).GroupBy(static x => x.Id % 900).OrderBy(static g => g.Key).Select(static g => g.Aggregate(17, static (sum, x) => (sum * 31 + x.Id) % 1000003)).ToList()),
        ("several members, nulls among them", static q => q.GroupBy(static x => x.Letter).OrderBy(static g => g.Key).Select(static g => g.Aggregate(1L, static (sum, x) => (sum * 7 + (x.Stock ?? -1) + x.Big / (x.Tiny + 1) + (x.IsOpen ? 1 : 0)) % 99991)).ToList()),
        ("a text", static q => q.Where(static x => x.Id < 400).GroupBy(static x => x.Id % 60).OrderBy(static g => g.Key).Select(static g => g.Aggregate("ids:", static (all, x) => all.Length > 14 ? x.Name : all + x.Id + ",")).ToList()),
        ("a decimal", static q => q.GroupBy(static x => x.Id % 11).OrderBy(static g => g.Key).Select(static g => g.Aggregate(0m, static (sum, x) => sum > 5000m ? sum - 5000.5m : sum + x.Cost)).ToList()),
        ("without a first state", static q => q.GroupBy(static x => x.Id % 13).OrderBy(static g => g.Key).Select(static g => g.Select(static x => x.Price).Aggregate(static (a, b) => a * 0.5 + b)).ToList()),
        ("decimals without a first state", static q => q.GroupBy(static x => x.Id % 13).OrderBy(static g => g.Key).Select(static g => g.Select(static x => x.Cost).Aggregate(static (a, b) => a > 3000 ? b : a + b * 0.5m)).ToList()),
        ("behind steps", static q => q.GroupBy(static x => x.Id % 13).OrderBy(static g => g.Key).Select(static g => g.Where(static x => x.Stock != null).OrderByDescending(static x => x.Price).Take(9).Aggregate(3, static (sum, x) => (sum * 31 + x.Id) % 10007)).ToList()),
        ("by a method within, and of the key", static q => q.GroupBy(static x => x.Id % 13).OrderBy(static g => g.Key).Select(static g => g.Aggregate(g.Key + 0.5, (level, x) => Folds.Smoothed(level, x.Price) + g.Key)).ToList()),
        ("beside aggregates, in a filter and a sort", static q => q.GroupBy(static x => x.Id % 40).Where(static g => g.Aggregate(0, static (n, x) => n ^ x.Id) % 3 != 0).OrderByDescending(static g => g.Aggregate(0, static (n, x) => (n + x.Id) % 101)).ThenBy(static g => g.Key).Select(static g => new { g.Key, N = g.Count(), Last = g.Aggregate(0, static (_, x) => x.Id) }).ToList()),
        ("a list of the row's", static q => q.OrderBy(static x => x.Id).Select(static x => x.Tags.Aggregate("", static (all, tag) => all + tag + ";")).ToList()),
        ("a list behind steps, in a filter", static q => q.Where(static x => x.Tags.Where(static t => t != "t1").Select(static t => t.Length).Aggregate(0, static (n, l) => n * 3 + l) > 7).OrderBy(static x => x.Id).Select(static x => x.Id).ToList()),
        ("by key", static q => q.AggregateBy(static x => x.Id % 7, 0.0, static (sum, x) => sum * 0.5 + x.Price).OrderBy(static p => p.Key).ToList()),
        ("by key, in the order of the keys' first rows", static q => q.Where(static x => x.Id > 17).AggregateBy(static x => x.Id % 7, 0, static (n, x) => (n * 3 + x.Id) % 1009).ToList()),
        ("all rows", static q => q.OrderBy(static x => x.Id).Aggregate(0.0, static (sum, x) => sum * 0.5 + x.Price)),
        ("all rows, made of what is left", static q => q.OrderBy(static x => x.Id).Aggregate(new { Sum = 0.0, Count = 0 }, static (a, x) => new { Sum = a.Sum + x.Price, Count = a.Count + 1 }, static a => a.Sum / a.Count)),
        ("no rows, a first state", static q => q.Where(static x => x.Id < 0).Aggregate(5, static (n, x) => n + x.Id)),
    ];

    public static TheoryData<string> Names => new([.. Folds.Queries.Concat(OfRows).Select(static q => q.Name)]);

    [Theory]
    [MemberData(nameof(Names))]
    public void GivesWhatLinqToObjectsGives(string name)
    {
        var (_, query) = Folds.Queries.Concat(OfRows).Single(q => q.Name == name);
        Assert.Equal(ShapeText.Of(query(Items.AsQueryable()), true), ShapeText.Of(query(Items.AsQuery()), true));
    }

    /// <summary>One query run again with other values captured, as the first state, in the step and in what is made of the last state.</summary>
    [Fact]
    public void WhatIsCaptured_IsThatOfEachRun()
    {
        foreach (int by in (int[])[2, 3, 5])
        {
            IQueryable<Item>[] both = [Items.AsQueryable(), Items.AsQuery()];
            var results = both.Select(q => q.GroupBy(static x => x.Id % 3).OrderBy(static g => g.Key).Select(g => g.Aggregate(by, (n, x) => (n * by + x.Id) % 1009, n => n + by)).ToList()).ToArray();
            Assert.Equal(results[0], results[1]);
            Assert.Equal(Items.Aggregate(by, (n, x) => (n * by + x.Id) % 1009), both[1].OrderBy(static x => x.Id).Aggregate(by, (n, x) => (n * by + x.Id) % 1009));
        }
    }

    [Fact]
    public void WithoutRows_ThereIsNoFirstState()
    {
        IQueryable<Item> items = Items.AsQuery();
        Assert.Contains("no elements", Assert.Throws<InvalidOperationException>(() => items.Where(static x => x.Id < 0).Select(static x => x.Id).Aggregate(static (a, b) => a + b)).Message);
        Assert.Contains("no elements", Assert.Throws<InvalidOperationException>(() => items.Where(static x => x.Id < 9).Select(static x => x.Tags.Aggregate(static (a, b) => a + b)).ToList()).Message);
        Assert.Contains("no elements", Assert.Throws<InvalidOperationException>(() => items.GroupBy(static x => x.Id % 3).Select(static g => g.Where(static x => x.Id < 0).Select(static x => x.Id).Aggregate(static (a, b) => a + b)).ToList()).Message);
        // Not where the row is not reached.
        Assert.Equal(["none", "t0", "t0t1"], items.Where(static x => x.Id < 3).OrderBy(static x => x.Id).Select(static x => x.Tags.Length == 0 ? "none" : x.Tags.Aggregate(static (a, b) => a + b)).ToList());
        Assert.Empty(items.Where(static x => x.Id < 0).AggregateBy(static x => x.Id, 0, static (n, x) => n + 1).ToList());
    }

    /// <summary>What a step throws is the query's failure, where .NET gets to it.</summary>
    [Fact]
    public void WhatItThrows_ComesOut()
    {
        IQueryable<Item> items = Items.AsQuery().Where(static x => x.Id < 50);
        Assert.Equal("no stock at all", Assert.Throws<InvalidOperationException>(() => items.GroupBy(static x => x.Id % 3).Select(static g => g.Aggregate(0.0, static (sum, x) => sum + Open.PerUnit(x.Price, x.Id))).ToList()).Message);
        Assert.Equal(Items.Take(50).Aggregate(0, static (sum, x) => x.Id == 0 ? 7 : sum + 100 / x.Id), items.OrderBy(static x => x.Id).Aggregate(0, static (sum, x) => x.Id == 0 ? 7 : sum + 100 / x.Id));
    }

    /// <summary>LINQ takes no null key.</summary>
    [Fact]
    public void ByKey_ANullIsNoKey() => Assert.Throws<ArgumentNullException>(static () => Items.AsQuery().AggregateBy(static x => x.Note!, 0, static (n, x) => n + 1).ToList());

    /// <summary>A list as a state is a value like any other: a method is given one of its own, which it may change and give back.</summary>
    [Fact]
    public void AList_MayBeAState() =>
        Assert.Equal(Items.GroupBy(static x => x.Id % 700).Select(static g => string.Join(',', g.Select(static x => x.Id))),
            Items.AsQuery().GroupBy(static x => x.Id % 700).OrderBy(static g => g.Key).Select(static g => g.Aggregate(new List<int>(), static (all, x) => Added(all, x.Id))).ToList().Select(static ids => string.Join(',', ids)));

    /// <summary>A state of a type the engine does not hold, and keys by a comparer, are refused before a row is read.</summary>
    [Fact]
    public void WhatIsNoFoldOfTheEngines_IsRefused()
    {
        Assert.Throws<QueryRefusedException>(static () => Items.AsQuery().OrderBy(static x => x.Id).Aggregate(new Dictionary<int, int>(), static (all, x) => all));
        Assert.Contains("(AggregateBy)", Assert.Throws<QueryRefusedException>(static () => Items.AsQuery().AggregateBy(static x => x.Name, 0, static (n, x) => n + 1, StringComparer.OrdinalIgnoreCase).ToList()).Message);
    }

    private static List<int> Added(List<int> all, int id)
    {
        all.Add(id);
        return all;
    }
}
