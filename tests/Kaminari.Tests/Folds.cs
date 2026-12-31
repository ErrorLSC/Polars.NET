using static Kaminari.Tests.UserMethods;

namespace Kaminari.Tests;

/// <summary>
/// Queries that fold a group, a list or all rows by a function of the caller's (<c>Aggregate</c>, <c>AggregateBy</c>), each beside LINQ to Objects over the same rows: by Kaminari.Tests, and by Kaminari.Aot.Tests
/// under Native AOT. Here are those whose types differ (of the state, the rows read, the result), which is what may be missing there; the others are in FoldTests.
/// </summary>
internal static class Folds
{
    public record struct Stock(double Left, int Waiting);

    public sealed record Best(string Name, double Price, Grade Grade);

    /// <summary>A step that is a method, with a branch and a state of its own type.</summary>
    public static double Smoothed(double level, double price) => price > 3000 ? level : level + 0.25 * (price - level);

    public static readonly (string Name, Func<IQueryable<Item>, object?> Query)[] Queries =
    [
        ("a group's rows, one member read", static q => q.GroupBy(static x => x.Id % 7).OrderBy(static g => g.Key).Select(static g => new { g.Key, Sum = g.Aggregate(0.0, static (sum, x) => sum * 0.5 + x.Price) }).ToList()),
        ("a date and a grade", static q => q.GroupBy(static x => x.Id % 11).OrderBy(static g => g.Key).Select(static g => new
        {
            At = g.Aggregate(new DateTime(2024, 1, 2), static (last, x) => x.At > last ? x.At.AddDays(1) : last),
            Grade = g.Aggregate(Grade.Low, static (now, x) => x.Id % 5 == 0 ? x.Grade : now),
        }).ToList()),
        ("a state of several values", static q => q.GroupBy(static x => x.Id % 13).OrderBy(static g => g.Key).Select(static g => new { g.Key, S = g.Aggregate(new Stock(9000, 0), static (s, x) => s.Left < x.Price ? new Stock(s.Left, s.Waiting + 1) : new Stock(s.Left - x.Price, s.Waiting)) }).Select(static x => new { x.Key, x.S.Left, x.S.Waiting }).ToList()),
        ("an object as a state, given whole", static q => q.GroupBy(static x => x.Id % 13).OrderBy(static g => g.Key).Select(static g => g.Aggregate(new Best("none", 0, Grade.Low), static (best, x) => x.Price % 100 > best.Price ? new Best(x.Name, x.Price % 100, x.Grade) : best)).ToList()),
        ("an anonymous state and what is made of it", static q => q.GroupBy(static x => x.Id % 13).OrderBy(static g => g.Key).Select(static g => g.Aggregate(new { Sum = 0.0, Count = 0 }, static (a, x) => new { Sum = a.Sum + x.Price, Count = a.Count + 1 }, static a => a.Sum / a.Count)).ToList()),
        ("by a method", static q => q.GroupBy(static x => x.Id % 13).OrderBy(static g => g.Key).Select(static g => g.Select(static x => x.Price).Aggregate(10.0, Smoothed)).ToList()),
        ("two of one group", static q => q.GroupBy(static x => x.Id % 13).OrderBy(static g => g.Key).Select(static g => g.Aggregate(0, static (n, x) => (n * 3 + x.Id) % 1009) - g.Aggregate(0, static (n, x) => (n * 5 + x.Small) % 1009)).ToList()),
        ("that reads nothing of the rows", static q => q.GroupBy(static x => x.Id % 13).OrderBy(static g => g.Key).Select(static g => g.Aggregate(0, static (n, _) => n + 1)).ToList()),
        ("a list, with the row's values", static q => q.OrderBy(static x => x.Id).Select(x => x.Tags.Aggregate(x.Id, (n, tag) => n * 2 + tag.Length + x.Small)).ToList()),
        ("by key, a first state of the key", static q => q.AggregateBy(static x => x.Letter, static k => k + "", static (all, x) => all.Length > 20 ? all : all + x.Tiny).OrderBy(static p => p.Key).Select(static p => p.Key + p.Value).ToList()),
        ("all values without a first state", static q => q.OrderBy(static x => x.Id).Select(static x => x.Id).Aggregate(static (a, b) => (a * 31 + b) % 1000003)),
        ("no rows, a first state and what is made of it", static q => q.Where(static x => x.Id < 0).Aggregate("a", static (n, x) => n + x.Id, static n => n + "z")),
    ];
}
