using System.Reflection;
using Apache.Arrow;
using Kaminari.Inazuma;
using Kaminari.Linq;
using Kaminari.Samidare.IR;

namespace Kaminari.Tests;

/// <summary>Queries awaited: what they give is what the same query gives that waits, and nothing under them waits.</summary>
public sealed class AsyncTests
{
    /// <summary>The rows as a table that can only be awaited: a batch comes on another turn, and a read that waits for one fails.</summary>
    private sealed class Awaited(IBatchSource rows) : IBatchSource
    {
        public int Opened, Closed, Batches;

        public string Name => rows.Name;

        public LogicalSchema Schema => rows.Schema;

        public IBatchStream Open(IReadOnlyList<int> columns)
        {
            Interlocked.Increment(ref Opened);
            return new Stream(this, rows.Open(columns));
        }

        private sealed class Stream(Awaited owner, IBatchStream rows) : IBatchStream
        {
            public Schema Schema => rows.Schema;

            public async ValueTask<RecordBatch?> ReadNextRecordBatchAsync(CancellationToken cancellationToken = default)
            {
                await Task.Yield();
                cancellationToken.ThrowIfCancellationRequested();
                Interlocked.Increment(ref owner.Batches);
                return rows.ReadNextRecordBatch(cancellationToken);
            }

            public RecordBatch? ReadNextRecordBatch(CancellationToken cancellationToken = default) => throw new InvalidOperationException("a read that waits");

            public void Dispose()
            {
                Interlocked.Increment(ref owner.Closed);
                rows.Dispose();
            }
        }
    }

    private static Query<T> Of<T>(Awaited source, EngineOptions? options = null) => new(new QueryProvider(source, options), null);

    private static Awaited Table<T>(IEnumerable<T> rows, int batchRows = 64) => new(new RowsSource<T>(rows, batchRows));

    private static readonly Dictionary<string, (Func<IQueryable<Order>, Task<object?>> Awaited, Func<IQueryable<Order>, object?> Objects)> Cases = new()
    {
        ["ToList"] = (static async o => await o.Where(static x => x.Paid).ToListAsync(), static o => o.Where(static x => x.Paid).ToList()),
        ["ToArray"] = (static async o => await o.OrderBy(static x => x.Price).ToArrayAsync(), static o => o.OrderBy(static x => x.Price).ToArray()),
        ["chunks"] = (static async o => await o.Select(static x => x.Id).Chunk(30).ToListAsync(), static o => o.Select(static x => x.Id).Chunk(30).ToList()),
        ["groups themselves"] = (static async o => (await o.GroupBy(static x => x.Region).ToListAsync()).Select(static g => new { g.Key, N = g.Count() }).ToList(), static o => o.GroupBy(static x => x.Region).Select(static g => new { g.Key, N = g.Count() }).ToList()),
        ["groups"] = (static async o => await o.GroupBy(static x => x.Region).Select(static g => new { g.Key, N = g.Count() }).ToListAsync(), static o => o.GroupBy(static x => x.Region).Select(static g => new { g.Key, N = g.Count() }).ToList()),
        ["a join"] = (static async o => await o.Join(o, static x => x.Id, static y => y.Customer, static (x, y) => new { x.Id, Other = y.Id }).ToListAsync(), static o => o.Join(o, static x => x.Id, static y => y.Customer, static (x, y) => new { x.Id, Other = y.Id }).ToList()),
        ["Any"] = (static async o => await o.AnyAsync(), static o => o.Any()),
        ["Any p"] = (static async o => await o.AnyAsync(static x => x.Id < 0), static o => o.Any(static x => x.Id < 0)),
        ["All"] = (static async o => await o.AllAsync(static x => x.Quantity > 0), static o => o.All(static x => x.Quantity > 0)),
        ["All of a join"] = (static async o => await o.Join(o, static x => x.Id, static y => y.Id, static (x, y) => new { x, y }).AllAsync(static r => r.x.Id == r.y.Id), static o => o.Join(o, static x => x.Id, static y => y.Id, static (x, y) => new { x, y }).All(static r => r.x.Id == r.y.Id)),
        ["Count"] = (static async o => await o.CountAsync(), static o => o.Count()),
        ["Count p"] = (static async o => await o.CountAsync(static x => x.Paid), static o => o.Count(static x => x.Paid)),
        ["LongCount"] = (static async o => await o.LongCountAsync(), static o => o.LongCount()),
        ["LongCount p"] = (static async o => await o.LongCountAsync(static x => x.Paid), static o => o.LongCount(static x => x.Paid)),
        ["First"] = (static async o => await o.FirstAsync(), static o => o.First()),
        ["First p"] = (static async o => await o.FirstAsync(static x => x.Region == "west"), static o => o.First(static x => x.Region == "west")),
        ["First of a join"] = (static async o => await o.Join(o, static x => x.Id, static y => y.Id, static (x, y) => new { x, y }).FirstAsync(static r => r.x.Id > 9), static o => o.Join(o, static x => x.Id, static y => y.Id, static (x, y) => new { x, y }).First(static r => r.x.Id > 9)),
        ["FirstOrDefault"] = (static async o => await o.Where(static x => x.Id < 0).FirstOrDefaultAsync(), static o => o.Where(static x => x.Id < 0).FirstOrDefault()),
        ["FirstOrDefault d"] = (static async o => await o.Where(static x => x.Id < 0).Select(static x => x.Id).FirstOrDefaultAsync(-5), static o => o.Where(static x => x.Id < 0).Select(static x => x.Id).FirstOrDefault(-5)),
        ["FirstOrDefault p d"] = (static async o => await o.Select(static x => x.Id).FirstOrDefaultAsync(static x => x < 0, -5), static o => o.Select(static x => x.Id).FirstOrDefault(static x => x < 0, -5)),
        ["Last"] = (static async o => await o.LastAsync(), static o => o.Last()),
        ["Last p"] = (static async o => await o.LastAsync(static x => x.Paid), static o => o.Last(static x => x.Paid)),
        ["LastOrDefault p"] = (static async o => await o.LastOrDefaultAsync(static x => x.Id < 0), static o => o.LastOrDefault(static x => x.Id < 0)),
        ["Single p"] = (static async o => await o.SingleAsync(static x => x.Id == 7), static o => o.Single(static x => x.Id == 7)),
        ["Single of many"] = (static async o => await o.SingleAsync(static x => x.Paid), static o => o.Single(static x => x.Paid)),
        ["SingleOrDefault"] = (static async o => await o.Take(1).SingleOrDefaultAsync(), static o => o.Take(1).SingleOrDefault()),
        ["ElementAt"] = (static async o => await o.ElementAtAsync(70), static o => o.ElementAt(70)),
        ["ElementAt ^"] = (static async o => await o.ElementAtAsync(^70), static o => o.ElementAt(^70)),
        ["ElementAt past"] = (static async o => await o.ElementAtAsync(7000), static o => o.ElementAt(7000)),
        ["ElementAtOrDefault"] = (static async o => await o.ElementAtOrDefaultAsync(7000), static o => o.ElementAtOrDefault(7000)),
        ["Contains"] = (static async o => await o.Select(static x => x.Id).ContainsAsync(70), static o => o.Select(static x => x.Id).Contains(70)),
        ["Contains null"] = (static async o => await o.Select(static x => x.Item).ContainsAsync(null), static o => o.Select(static x => x.Item).Contains(null)),
        ["Min"] = (static async o => await o.Select(static x => x.Day).MinAsync(), static o => o.Select(static x => x.Day).Min()),
        ["Max s"] = (static async o => await o.MaxAsync(static x => x.Units), static o => o.Max(static x => x.Units)),
        ["Min of none"] = (static async o => await o.Where(static x => x.Id < 0).MinAsync(static x => x.Id), static o => o.Where(static x => x.Id < 0).Min(static x => x.Id)),
        ["MinBy"] = (static async o => await o.MinByAsync(static x => x.Amount), static o => o.MinBy(static x => x.Amount)),
        ["MaxBy"] = (static async o => await o.MaxByAsync(static x => x.Amount), static o => o.MaxBy(static x => x.Amount)),
        ["Max of a tuple"] = (static async o => await o.MaxAsync(static x => new ValueTuple<string, int>(x.Region, x.Id)), static o => o.Max(static x => new ValueTuple<string, int>(x.Region, x.Id))),
        ["Sum"] = (static async o => await o.Select(static x => x.Quantity).SumAsync(), static o => o.Select(static x => x.Quantity).Sum()),
        ["Sum s"] = (static async o => await o.SumAsync(static x => x.Units), static o => o.Sum(static x => x.Units)),
        ["Sum past an int"] = (static async o => await o.SumAsync(static x => x.Id + 100_000_000), static o => o.Sum(static x => x.Id + 100_000_000)),
        ["Average s"] = (static async o => await o.AverageAsync(static x => x.Price), static o => o.Average(static x => x.Price)),
        ["Average"] = (static async o => await o.Select(static x => x.Quantity).AverageAsync(), static o => o.Select(static x => x.Quantity).Average()),
        ["SequenceEqual"] = (static async o => await o.SequenceEqualAsync(o.Where(static x => x.Id >= 0)), static o => o.SequenceEqual(o.Where(static x => x.Id >= 0))),
        ["SequenceEqual not"] = (static async o => await o.SequenceEqualAsync(o.Where(static x => x.Id != 300)), static o => o.SequenceEqual(o.Where(static x => x.Id != 300))),
    };

    public static TheoryData<string> Names => [.. Cases.Keys];

    [Theory]
    [MemberData(nameof(Names))]
    public async Task AnAwaitedQuery_GivesWhatLinqToObjectsGives_AndNothingWaits(string name)
    {
        var (awaited, objects) = Cases[name];
        object? expected = null;
        Exception? fails = Record.Exception(() => expected = objects(Rows.Orders.AsQueryable()));
        foreach (int threads in (int[])[1, 4])
        {
            Awaited source = Table(Rows.Orders);
            IQueryable<Order> orders = Of<Order>(source, new(Threads: threads));
            object? actual = null;
            Exception? failed = await Record.ExceptionAsync(async () => actual = await awaited(orders));
            Assert.Equal(fails?.GetType(), failed?.GetType());
            Assert.Equivalent(expected, actual, strict: true);
            Assert.True(source.Batches > 0);
            Assert.Equal(source.Opened, source.Closed);
        }
    }

    /// <summary>The collections are filled with the rows the engine gives, by functions and comparers of the caller's, as those that wait are.</summary>
    [Fact]
    public async Task CollectionsAwaited_HoldWhatThoseThatWaitDo()
    {
        Awaited source = Table(Rows.Orders);
        IQueryable<Order> orders = Of<Order>(source);
        StringComparer anyCase = StringComparer.OrdinalIgnoreCase;
        Assert.Equal(Rows.Orders.ToHashSet(), await orders.ToHashSetAsync());
        Assert.Contains("WEST", await orders.Select(static x => x.Region).ToHashSetAsync(anyCase));
        Assert.Equal(Rows.Orders.ToDictionary(static x => x.Id), await orders.ToDictionaryAsync(static x => x.Id));
        Assert.Equal(Rows.Orders.ToDictionary(static x => x.Id, static x => Twice(x.Quantity)), await orders.ToDictionaryAsync(static x => x.Id, static x => Twice(x.Quantity)));
        Dictionary<string, int> counts = await orders.GroupBy(static x => x.Region).Select(static g => new { g.Key, N = g.Count() }).ToDictionaryAsync(static g => g.Key, static g => g.N, anyCase);
        Assert.Equal(Rows.Orders.Count(static x => x.Region == "west"), counts["West"]);
        Assert.Equal(counts, await orders.CountBy(static x => x.Region).ToDictionaryAsync());
        Assert.Equal(counts, await orders.GroupBy(static x => x.Region).Select(static g => new ValueTuple<string, int>(g.Key, g.Count())).ToDictionaryAsync());
        Assert.Equal(Rows.Orders.ToLookup(static x => x.Item), await orders.ToLookupAsync(static x => x.Item));
        Assert.Equal(Rows.Orders.ToLookup(static x => x.Region, static x => x.Id)["west"], (await orders.ToLookupAsync(static x => x.Region, static x => x.Id, anyCase))["WEST"]);
        await Assert.ThrowsAsync<ArgumentException>(() => orders.ToDictionaryAsync(static x => x.Region));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => orders.ToLookupAsync(static x => x.Region, new CancellationToken(canceled: true)));
        Assert.Equal(source.Opened, source.Closed);
    }

    private static int Twice(int value) => value * 2;

    /// <summary>The rows as the type they are asked for as, whichever they are.</summary>
    [Fact]
    public async Task RowsAsAnotherType_AreAwaitedToo()
    {
        IQueryable<Order> orders = Of<Order>(Table(Rows.Orders));
        Assert.Equal(Rows.Orders, await orders.Cast<object>().ToListAsync());
        Assert.Equal(Rows.Orders, await ((IQueryable<object>)orders).ToArrayAsync());
        Assert.Equal(Rows.Orders[0], await orders.Cast<object>().FirstAsync());
        Assert.Equal(500, await ((IQueryable<object>)orders).CountAsync());
        List<object> all = [];
        await foreach (object row in orders.Select(static x => (object)x.Id).AsAsyncEnumerable()) all.Add(row);
        Assert.Equal(Rows.Orders.Select(static x => (object)x.Id), all);
    }

    /// <summary>Every way LINQ has to end a query in one value has its awaited form, but those the engine refuses: folds, and those by a comparer.</summary>
    [Fact]
    public void EveryTerminal_HasItsAwaitedForm()
    {
        MethodInfo[] terminals = [.. typeof(Queryable).GetMethods(BindingFlags.Public | BindingFlags.Static)
            .Where(static m => !typeof(IQueryable).IsAssignableFrom(m.ReturnType) && m.Name is not (nameof(Queryable.Aggregate) or nameof(Queryable.AsQueryable)))
            .Where(static m => !m.GetParameters().Any(static p => p.ParameterType.Name.Contains("Comparer")))];
        Assert.True(terminals.Length > 60);
        string[] missing = [.. terminals.Select(static m => Signature(m, m.Name + "Async", 0)).Except(typeof(AsyncQueryExtensions).GetMethods(BindingFlags.Public | BindingFlags.Static).Select(static m => Signature(m, m.Name, 1)))];
        Assert.Empty(missing);

        // (Of types given in the place of the type parameters, whatever they are called.)
        static string Signature(MethodInfo method, string name, int fewer)
        {
            MethodInfo closed = method.IsGenericMethodDefinition ? method.MakeGenericMethod([.. ((Type[])[typeof(Order), typeof(Guid), typeof(Version)]).Take(method.GetGenericArguments().Length)]) : method;
            return $"{name}({string.Join(", ", closed.GetParameters().SkipLast(fewer).Select(static p => p.ParameterType))})";
        }
    }

    [Fact]
    public async Task RowsAwaited_ComeAsTheyAreRead_AndARunLeftIsClosed()
    {
        Awaited source = Table(Enumerable.Range(0, 1_000_000), 65536);
        int next = 0;
        await foreach (int row in Of<int>(source, new(Threads: 1)).AsAsyncEnumerable())
        {
            Assert.Equal(next++, row);
            if (next == 10) break;
        }
        Assert.Equal((1, 1), (source.Opened, source.Closed));
        Assert.InRange(source.Batches, 1, 8);
        List<Order> all = [];
        await foreach (Order row in Rows.Orders.AsQuery().Where(static x => x.Paid).AsAsyncEnumerable()) all.Add(row);
        Assert.Equal(Rows.Orders.Where(static x => x.Paid), all);
    }

    [Fact]
    public async Task ARunCancelled_EndsAndIsClosed()
    {
        using CancellationTokenSource cancelled = new();
        Awaited source = Table(Endless());
        Task<int> count = Of<int>(source).CountAsync(cancelled.Token);
        Assert.False(count.IsCompleted);
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => count);
        Assert.Equal((1, 1), (source.Opened, source.Closed));

        // Cancelled before: nothing is opened, however the query ends.
        Query<int> query = Of<int>(source);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => query.ToListAsync(cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => query.FirstAsync(cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
        {
            await foreach (int _ in query.AsAsyncEnumerable().WithCancellation(cancelled.Token)) Assert.Fail("a row came");
        });
        Assert.Equal(1, source.Opened);

        static IEnumerable<int> Endless()
        {
            while (true) yield return 1;
        }
    }

    [Fact]
    public async Task WhatIsRefused_FailsTheTask()
    {
        Query<Order> orders = Rows.Orders.AsQuery();
        await Assert.ThrowsAnyAsync<NotSupportedException>(() => orders.CountAsync(static x => string.Format(x.Region, x.Id) != ""));
        await Assert.ThrowsAnyAsync<NotSupportedException>(() => orders.AggregateBy(static x => x.Region, 0, static (sum, x) => sum + x.Quantity, StringComparer.Ordinal).ToListAsync());
        Assert.Contains("Start it with AsQuery()", (await Assert.ThrowsAsync<InvalidOperationException>(() => Rows.Orders.AsQueryable().CountAsync())).Message);
        await Assert.ThrowsAsync<ArgumentNullException>(() => orders.CountAsync(null!));
    }
}
