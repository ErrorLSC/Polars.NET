using System.Linq.Expressions;
using Kaminari.Inazuma;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>Queries that end in one value: what they throw, and how much they read. What they give is told by the shapes.</summary>
public sealed class TerminalTests
{
    private static readonly EngineOptions OneThread = new(Threads: 1);

    private static readonly Dictionary<string, Func<IQueryable<Order>, object?>> Failing = new()
    {
        ["First of none"] = static o => o.Where(static x => x.Id < 0).First(),
        ["First predicate none"] = static o => o.First(static x => x.Id < 0),
        ["Last of none"] = static o => o.Last(static x => x.Id < 0),
        ["Single of none"] = static o => o.Single(static x => x.Id < 0),
        ["Single of many"] = static o => o.Single(static x => x.Paid),
        ["SingleOrDefault of many"] = static o => o.SingleOrDefault(static x => x.Paid),
        ["Single of a join's many"] = static o => o.Join(o, static x => x.Id, static y => y.Id, static (x, y) => new { x, y }).Single(static r => r.x.Paid),
        ["ElementAt past the end"] = static o => o.ElementAt(500),
        ["ElementAt before the first"] = static o => o.Take(3).ElementAt(^4),
        ["ElementAt below 0"] = static o => o.ElementAt(-1),
        ["ElementAt ^0"] = static o => o.ElementAt(^0),
        ["Min of none"] = static o => o.Where(static x => x.Id < 0).Min(static x => x.Id),
        ["Max of none"] = static o => o.Where(static x => x.Id < 0).Max(static x => x.Day),
        ["Average of none"] = static o => o.Where(static x => x.Id < 0).Average(static x => x.Quantity),
        ["MinBy of values none"] = static o => o.Where(static x => x.Id < 0).Select(static x => x.Id).MinBy(static x => x),
        ["Sum past an int"] = static o => o.Sum(static x => x.Quantity + 100_000_000),
        ["Sum past a long"] = static o => o.Sum(static x => x.Id + long.MaxValue / 2),
    };

    public static TheoryData<string> Failures => [.. Failing.Keys];

    [Theory]
    [MemberData(nameof(Failures))]
    public void WhatHasNoValue_FailsAsLinqToObjectsDoes(string name)
    {
        Exception expected = Record.Exception(() => Failing[name](Rows.Orders.AsQueryable()));
        Exception actual = Record.Exception(() => Failing[name](Rows.Orders.AsQuery()));
        Assert.NotNull(expected);
        Assert.IsType(expected.GetType(), actual);
    }

    [Fact]
    public void AValueKnownEarly_EndsTheEnumeration_AndLetsItGo()
    {
        Func<IQueryable<int>, bool>[] early =
        [
            static q => q.Any(),
            static q => q.Any(static x => x == 5),
            static q => !q.All(static x => x < 5),
            static q => q.Contains(5),
            static q => q.First() == 0,
            static q => q.First(static x => x > 5) == 6,
            static q => q.ElementAt(7) == 7,
            static q => !q.SequenceEqual(new[] { 0, 1, 3 }.AsQuery()),
        ];
        foreach (Func<IQueryable<int>, bool> value in early)
        {
            int read = 0, closed = 0;
            Assert.True(value(Numbers().AsQuery(OneThread, 64)));
            Assert.InRange(read, 1, 200_000);
            Assert.Equal(1, closed);

            IEnumerable<int> Numbers()
            {
                try
                {
                    for (int i = 0; i < 5_000_000; i++)
                    {
                        read++;
                        yield return i;
                    }
                }
                finally
                {
                    closed++;
                }
            }
        }
    }

    /// <summary>More rows than are held for the last ones: pieces are let go of, by batches of rows and by rows a filter leaves, on one thread and on some.</summary>
    [Fact]
    public void RowsFromTheEnd_OfManyMoreThanAreHeld()
    {
        IEnumerable<int> rows = Enumerable.Range(0, 300_000);
        foreach (var (threads, batch) in ((int, int)[])[(1, 65536), (1, 1000), (4, 5000), (4, 65536)])
        {
            IQueryable<int> query = rows.AsQuery(new(Threads: threads), batch);
            Assert.Equal(299_999, query.Last());
            Assert.Equal(299_990, query.Last(static x => x % 10 == 0));
            Assert.Equal(100_000, query.ElementAt(^200_000));
            Assert.Equal(rows.TakeLast(70_000), query.TakeLast(70_000));
            Assert.Equal(rows.Where(static x => x % 3 != 1).TakeLast(131_072), query.Where(static x => x % 3 != 1).TakeLast(131_072));
            Assert.Equal(300_000, query.TakeLast(400_000).Count());
            Assert.Throws<ArgumentOutOfRangeException>(() => query.ElementAt(^300_001));
        }
    }

    private sealed class Plain
    {
        public int Id { get; init; }
    }

    [Fact]
    public void ElementsThatAreEqualByReference_AreRefused_WhereTwoAreCompared()
    {
        Query<Plain> rows = ((Plain[])[new() { Id = 1 }]).AsQuery();
        Assert.Contains("does not override Equals", Assert.ThrowsAny<NotSupportedException>(() => rows.SequenceEqual(rows)).Message);
        Assert.Contains("does not override Equals", Assert.ThrowsAny<NotSupportedException>(() => rows.Contains(new Plain { Id = 1 })).Message);
    }

    [Fact]
    public void TheProvider_ExecutesATerminal_WithoutItsTypeGiven()
    {
        Query<Order> orders = Rows.Orders.AsQuery();
        Expression first = Expression.Call(typeof(Queryable), nameof(Queryable.First), [typeof(Order)], orders.Expression);
        Assert.Equal(Rows.Orders[0], orders.Provider.Execute(first));
        Expression none = Expression.Call(typeof(Queryable), nameof(Queryable.First), [typeof(Order)], orders.Where(static x => x.Id < 0).Expression);
        Assert.Throws<InvalidOperationException>(() => orders.Provider.Execute(none));
    }
}
