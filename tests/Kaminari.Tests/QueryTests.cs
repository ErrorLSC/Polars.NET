using System.Collections;
using System.Diagnostics;
using System.Linq.Expressions;
using Kaminari.Inazuma;
using Kaminari.Linq;

namespace Kaminari.Tests;

/// <summary>What the shapes cannot tell: when the rows are enumerated and let go, what a failure is, what a refusal says.</summary>
public sealed class QueryTests
{
    /// <summary>Rows that count how they are read, and how often an enumerator of theirs is disposed.</summary>
    private sealed class Watched<T>(IEnumerable<T> rows, int failAt = -1, bool failsToClose = false) : IEnumerable<T>
    {
        public int Enumerations, Disposals, Read;

        private int FailAt => failAt;

        private bool FailsToClose => failsToClose;

        public IEnumerator<T> GetEnumerator()
        {
            Interlocked.Increment(ref Enumerations);
            return new Enumerator(this, rows.GetEnumerator());
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        private sealed class Enumerator(Watched<T> owner, IEnumerator<T> rows) : IEnumerator<T>
        {
            private int _at;

            public T Current => rows.Current;

            object? IEnumerator.Current => Current;

            public bool MoveNext()
            {
                if (_at++ == owner.FailAt) throw new InvalidTimeZoneException("the rows fail here");
                if (!rows.MoveNext()) return false;
                Interlocked.Increment(ref owner.Read);
                return true;
            }

            public void Reset() => throw new NotSupportedException();

            public void Dispose()
            {
                Interlocked.Increment(ref owner.Disposals);
                rows.Dispose();
                if (owner.FailsToClose) throw new IOException("the rows fail to close");
            }
        }
    }

    private static readonly EngineOptions OneThread = new(Threads: 1);

    /// <summary>A list's Sum of int and long items is its total where that is in range, whatever the sums on the way, and fails past it, as .NET's does; not on rows a filter leaves out.</summary>
    [Fact]
    public void AListsSum_IsCheckedByItsTotal()
    {
        Basket[] rows = [new(0, [int.MaxValue, 1, -1], [], null, [long.MaxValue, 1, -1], []), new(1, [int.MaxValue, 1], [], null, [long.MinValue, -1], [])];
        Assert.Equal([int.MaxValue], rows.AsQuery().Where(static x => x.Id == 0).Select(static x => x.Counts.Sum()).ToList());
        Assert.Equal([long.MaxValue], rows.AsQuery().Where(static x => x.Id == 0).Select(static x => x.Units.Sum()).ToList());
        Assert.Throws<OverflowException>(() => rows.AsQuery().Select(static x => x.Counts.Sum()).ToList());
        Assert.Throws<OverflowException>(() => rows.AsQuery().Select(static x => x.Units.Sum()).ToList());
        // Sums on the way of more digits than a long has by far.
        Basket[] many = [new(0, [], [], null, [.. Enumerable.Repeat(long.MaxValue, 12), .. Enumerable.Repeat(-long.MaxValue, 12), 7], []), new(1, [], [], null, [.. Enumerable.Repeat(long.MaxValue, 12)], [])];
        Assert.Equal([7L], many.AsQuery().Where(static x => x.Id == 0).Select(static x => x.Units.Sum()).ToList());
        Assert.Throws<OverflowException>(() => many.AsQuery().Select(static x => x.Units.Sum()).ToList());
    }

    /// <summary>So is the sum of some of a group's rows, by their total alone: rows that steps leave out do not count towards it.</summary>
    [Fact]
    public void ASumOfSomeOfAGroupsRows_IsCheckedByItsTotal()
    {
        (int Id, long Value)[] rows = [(1, long.MaxValue), (2, 1), (3, -1), (4, long.MaxValue)];
        Assert.Equal([long.MaxValue], rows.AsQuery().GroupBy(static x => 1).Select(static g => g.OrderBy(static x => x.Id).Take(3).Sum(static x => x.Value)).ToList());
        Assert.Throws<OverflowException>(() => rows.AsQuery().GroupBy(static x => 1).Select(static g => g.OrderBy(static x => x.Id).Take(2).Sum(static x => x.Value)).ToList());
        (int Id, int Value)[] small = [(1, int.MaxValue), (2, 1), (3, -1), (4, int.MaxValue)];
        Assert.Equal([int.MaxValue], small.AsQuery().GroupBy(static x => 1).Select(static g => g.OrderBy(static x => x.Id).Take(3).Sum(static x => x.Value)).ToList());
        Assert.Throws<OverflowException>(() => small.AsQuery().GroupBy(static x => 1).Select(static g => g.OrderBy(static x => x.Id).Take(2).Sum(static x => x.Value)).ToList());
    }

    [Fact]
    public void TheRows_AreEnumeratedWhenTheQueryRuns_OnceARun_AndLetGo()
    {
        Watched<Order> rows = new(Rows.Orders);
        IQueryable<int> query = rows.AsQuery().Where(static x => x.Paid).Select(static x => x.Id);
        Assert.Equal(0, rows.Enumerations);
        using (IEnumerator<int> run = query.GetEnumerator())
        {
            // Compiled and bound, and still nothing read.
            Assert.Equal(0, rows.Enumerations);
            Assert.True(run.MoveNext());
            Assert.Equal(1, rows.Enumerations);
        }
        Assert.Equal(1, rows.Disposals);
        Assert.Equal(Rows.Orders.Where(static x => x.Paid).Select(static x => x.Id), query.ToList());
        Assert.Equal(Rows.Orders.Where(static x => x.Paid).Select(static x => x.Id), query.ToArray());
        Assert.Equal((3, 3), (rows.Enumerations, rows.Disposals));
    }

    [Fact]
    public void ALimit_EndsTheEnumerationEarly_AndLetsItGo()
    {
        Watched<Order> rows = new(Enumerable.Range(0, 1000).SelectMany(static _ => Rows.Orders));
        Assert.Equal(Rows.Orders.Take(3), rows.AsQuery(OneThread, 64).Take(3).ToList());
        Assert.Equal((1, 1), (rows.Enumerations, rows.Disposals));
        Assert.InRange(rows.Read, 3, 10_000);
    }

    [Fact]
    public void AnEnumerationGivenUp_LetsTheRowsGo()
    {
        Watched<Order> rows = new(Enumerable.Range(0, 1000).SelectMany(static _ => Rows.Orders));
        foreach (Order row in rows.AsQuery(OneThread, 64))
        {
            Assert.Equal(0, row.Id);
            break;
        }
        Assert.Equal((1, 1), (rows.Enumerations, rows.Disposals));
        // (Batches of few rows are put together, a morsel of them: the engine reads so many before it gives the first.)
        Assert.InRange(rows.Read, 1, 4 * 65536);
    }

    [Fact]
    public void AListAFilterLooksIn_IsValuesOfThePlan_AndACollectionJoined_ATable()
    {
        int[] ids = [1, 2, 3];
        string values = ((Query<Order>)Rows.Orders.AsQuery().Where(x => ids.Contains(x.Customer))).Plan;
        Assert.Contains("IN [", values);
        Assert.DoesNotContain("Source[1]", values);
        Assert.Contains("Source[1]", ((Query<int>)Rows.Orders.AsQuery().Join(ids, static x => x.Customer, static y => y, static (x, y) => x.Id)).Plan);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(70)]
    [InlineData(499)]
    public void WhatTheRowsThrow_IsTheRunsFailure_AsItIs(int failAt)
    {
        foreach (EngineOptions? options in (EngineOptions?[])[null, OneThread, new(Threads: 4)])
        {
            Watched<Order> rows = new(Rows.Orders, failAt);
            IQueryable<Order> query = rows.AsQuery(options, 64).Where(static x => x.Id >= 0);
            Assert.Equal("the rows fail here", Assert.Throws<InvalidTimeZoneException>(() => query.ToList()).Message);
            Assert.Equal((1, 1), (rows.Enumerations, rows.Disposals));
            // A sort reads all the rows before it gives one.
            Assert.Throws<InvalidTimeZoneException>(() => rows.AsQuery(options, 64).OrderBy(static x => x.Id).ToList());
            Assert.Equal((2, 2), (rows.Enumerations, rows.Disposals));
        }
    }

    [Fact]
    public void ANullRow_FailsTheRun_NamingIt()
    {
        Order?[] rows = [Rows.Orders[0], null, Rows.Orders[2]];
        Assert.Contains("A null Order row", Assert.Throws<ArgumentException>(() => rows.AsQuery().Select(static x => x!.Id).ToList()).Message);
    }

    [Fact]
    public void AQueryThatReadsItsRowsTwice_EnumeratesThemTwice()
    {
        Watched<Order> rows = new(Rows.Orders);
        Query<Order> orders = rows.AsQuery();
        var joined = orders.Join(orders, static x => x.Id, static y => y.Id + 1, static (x, y) => new { x.Id, Before = y.Id }).ToList();
        Assert.Equal(Rows.Orders.Length - 1, joined.Count);
        Assert.All(joined, static pair => Assert.Equal(pair.Id - 1, pair.Before));
        Assert.Equal((2, 2), (rows.Enumerations, rows.Disposals));
    }

    [Fact]
    public void NoRows_GiveNoRows()
    {
        Order[] none = [];
        Assert.Empty(none.AsQuery().ToList());
        Assert.Empty(none.AsQuery().Where(static x => x.Paid).Select(static x => new { x.Id, x.Region }).ToList());
        Assert.Empty(none.AsQuery().GroupBy(static x => x.Region).Select(static g => new { g.Key, N = g.Count() }).ToList());
        Assert.Empty(none.AsQuery().OrderBy(static x => x.Id).Take(3).ToList());
        Assert.Empty(none.AsQuery().Join(Rows.Customers.AsQuery(), static x => x.Customer, static y => y.Id, static (x, y) => new { x.Id, y.Name }).ToList());
        Assert.Empty(Rows.Customers.AsQuery().Join(none.AsQuery(), static y => y.Id, static x => x.Customer, static (y, x) => new { x.Id, y.Name }).ToList());
    }

    [Fact]
    public void RowsOfMoreThanABatch_AreAllRead()
    {
        IEnumerable<Order> many = Enumerable.Range(0, 300).SelectMany(static copy => Rows.Orders.Select(x => x with { Id = copy * 1000 + x.Id }));
        Order[] expected = [.. many];
        Assert.Equal(150_000, expected.Length);
        Assert.Equal(expected.Where(static x => x.Quantity == 9).Select(static x => x.Id).Order(), many.AsQuery().Where(static x => x.Quantity == 9).Select(static x => x.Id).ToList().Order());
        var totals = many.AsQuery().GroupBy(static x => x.Region).Select(static g => new { g.Key, N = g.Count(), S = g.Sum(static x => x.Amount) }).ToList();
        Assert.Equal(
            expected.GroupBy(static x => x.Region).Select(static g => (g.Key, N: g.Count(), S: g.Sum(static x => x.Amount))).Order(),
            totals.Select(static t => (t.Key, t.N, t.S)).Order());
        // As they come: sorted by the engine, and a filter's rows in the order of the rows.
        Assert.Equal(expected.OrderBy(static x => x.Id), many.AsQuery().OrderBy(static x => x.Id).ToList());
        Assert.Equal(expected.Where(static x => x.Paid).Select(static x => x.Id), many.AsQuery().Where(static x => x.Paid).Select(static x => x.Id).ToList());
    }

    [Fact]
    public void RowsThatAreValues_AreOneColumn()
    {
        int[] numbers = [5, 3, 8, 1, 9, 2];
        Assert.Equal([8, 9], numbers.AsQuery().Where(static x => x > 5).ToList().Order());
        Assert.Equal([2, 4, 6, 10, 16, 18], numbers.AsQuery().Select(static x => x * 2).OrderBy(static x => x).ToList());
        string?[] words = ["b", null, "a"];
        Assert.Equal(["a", "b"], words.AsQuery().Where(static x => x != null).OrderBy(static x => x).ToList());
        Assert.Equal([null, "a", "b"], words.AsQuery().OrderBy(static x => x).ToList());
    }

    private readonly record struct Point(int X, double? Y);

    private sealed class Mutable
    {
        public int A { get; set; }

        public string? B { get; set; }
    }

    [Fact]
    public void RowsOfStructs_OfClassesWithSetters_OfAnonymousTypes_AreRead()
    {
        Point[] points = [new(1, 1.5), new(2, null), new(3, -2)];
        Assert.Equal([points[0], points[1]], points.AsQuery().Where(static p => p.X < 3).OrderBy(static p => p.X).ToList());
        Mutable[] mutable = [new() { A = 1, B = "x" }, new() { A = 2 }];
        List<Mutable> read = mutable.AsQuery().Where(static m => m.A > 0).OrderBy(static m => m.A).ToList();
        Assert.Equal([(1, "x"), (2, null)], read.Select(static m => (m.A, m.B)));
        var anonymous = Rows.Orders.Select(static x => new { x.Id, Total = x.Price * x.Quantity });
        Assert.Equal(anonymous.Where(static r => r.Total > 300).OrderBy(static r => r.Id), anonymous.AsQuery().Where(static r => r.Total > 300).OrderBy(static r => r.Id).ToList());
    }

    [Fact]
    public void AQuery_RunsAgain_OverTheRowsAsTheyAreThen()
    {
        List<Order> rows = [.. Rows.Orders.Take(10)];
        IQueryable<int> query = rows.AsQuery().Where(static x => x.Id % 2 == 0).Select(static x => x.Id);
        Assert.Equal([0, 2, 4, 6, 8], query.ToList().Order());
        rows.AddRange(Rows.Orders.Skip(10).Take(4));
        Assert.Equal([0, 2, 4, 6, 8, 10, 12], query.ToList().Order());
    }

    /// <summary>The plan of a query met before is kept by the compiler: a collection the query reads is the one of this query, not of the first.</summary>
    [Fact]
    public void ACollectionAQueryReads_IsThisQuerys_HoweverOftenTheShapeIsCompiled()
    {
        for (int round = 0; round < 6; round++)
        {
            Customer[] some = [.. Rows.Customers.Skip(round * 3).Take(4)];
            int[] ids = [.. some.Select(static y => y.Id)];
            var joined = Rows.Orders.AsQuery().Join(some, static x => x.Customer, static y => y.Id, static (x, y) => new { x.Id, y.Name }).ToList();
            Assert.Equal(
                Rows.Orders.Join(some, static x => x.Customer, static y => y.Id, static (x, y) => (x.Id, y.Name)).Order(),
                joined.Select(static r => (r.Id, r.Name)).Order());
            Assert.Equal(Rows.Orders.Where(x => ids.Contains(x.Customer)).Select(static x => x.Id), Rows.Orders.AsQuery().Where(x => ids.Contains(x.Customer)).Select(static x => x.Id).ToList().Order());
            Assert.Equal(some.Select(static y => y.Id).Concat(ids).Order(), some.AsQuery().Select(static y => y.Id).Concat(ids).ToList().Order());
        }
    }

    [Fact]
    public void ACollectionAQueryReads_IsEnumeratedWhenItRuns_NotBefore()
    {
        Watched<Customer> customers = new(Rows.Customers);
        var query = Rows.Orders.AsQuery().Join(customers, static x => x.Customer, static y => y.Id, static (x, y) => new { x.Id, y.Name });
        Assert.Equal(0, customers.Enumerations);
        Assert.Equal(Rows.Orders.Count(static x => x.Customer < 40), query.ToList().Count);
        Assert.Equal((1, 1), (customers.Enumerations, customers.Disposals));
    }

    [Fact]
    public void RunsOfOneQueryAtOnce_GiveTheSameRows()
    {
        IQueryable<(string Region, int N)> query = Rows.Orders.AsQuery().GroupBy(static x => x.Region).Select(static g => ValueTuple.Create(g.Key, g.Count()));
        (string, int)[] expected = [.. Rows.Orders.GroupBy(static x => x.Region).Select(static g => (g.Key, g.Count())).Order()];
        Parallel.For(0, 16, _ => Assert.Equal(expected, query.ToList().Order()));
    }

    [Fact]
    public void AsQuery_OfAQuery_IsThatQuery_AndOfNothing_IsRefused()
    {
        Query<Order> query = Rows.Orders.AsQuery();
        Assert.Same(query, query.AsQuery());
        Assert.Same(query, Query.ScanRows(query));
        Assert.Throws<ArgumentNullException>(static () => ((IEnumerable<Order>)null!).AsQuery());
        Assert.Equal(typeof(Order), query.ElementType);
    }

    [Fact]
    public void TheProvider_MakesQueriesOfExpressions_OfAnyElementType()
    {
        Query<Order> orders = Rows.Orders.AsQuery();
        Expression<Func<IQueryable<Order>, IQueryable<int>>> ids = static o => o.Where(x => x.Id < 3).Select(x => x.Id);
        Expression rooted = new Rooted(ids.Parameters[0], orders.Expression).Visit(ids.Body);
        IQueryable made = orders.Provider.CreateQuery(rooted);
        Assert.Equal(typeof(int), made.ElementType);
        Assert.Equal([0, 1, 2], made.Cast<object>().Select(static x => (int)x).Order());
        Assert.Throws<ArgumentException>(() => orders.Provider.CreateQuery(Expression.Constant(1)));
    }

    private sealed class Rooted(ParameterExpression parameter, Expression root) : ExpressionVisitor
    {
        protected override Expression VisitParameter(ParameterExpression node) => node == parameter ? root : node;
    }

    private static NotSupportedException Refused(Func<object?> run)
    {
        NotSupportedException refused = Assert.ThrowsAny<NotSupportedException>(() => run());
        Assert.IsType<QueryRefusedException>(refused);
        return refused;
    }

    /// <summary>Each of a chain of calls tries several ways to be translated, and its argument in each: what has no translation is found out once, not some times as often a call (12 of them: 85 s).</summary>
    [Fact]
    public void ARefusal_BeneathALongChainOfCalls_ComesSoon()
    {
        ParameterExpression x = Expression.Parameter(typeof(Order), "x");
        Expression of = Expression.Condition(Expression.TypeIs(Expression.Convert(x, typeof(object)), typeof(string)), Expression.Constant(1), Expression.Constant(2));
        for (int i = 0; i < 12; i++) of = Expression.Call(typeof(int), nameof(int.Parse), null, Expression.Call(of, nameof(ToString), null));
        long begun = Stopwatch.GetTimestamp();
        Refused(() => Rows.Orders.AsQuery().Select(Expression.Lambda<Func<Order, int>>(of, x)).ToList());
        Assert.True(Stopwatch.GetElapsedTime(begun) < TimeSpan.FromSeconds(10));
    }

    [Fact]
    public void ARefusal_NamesThePart_AndTheWayOut_AndNothingIsRead()
    {
        Watched<Order> rows = new(Rows.Orders);
        Query<Order> orders = rows.AsQuery();

        string engine = Refused(() => orders.Select(static x => x.Region.Equals((object)x.Id)).ToList()).Message;
        Assert.Contains("the engine does not run this part of its plan yet", engine);
        Assert.Contains("(col(\"Region\") <=> col(\"Id\"))", engine);
        Assert.Contains("AsEnumerable()", engine);

        string two = Refused(() => orders.Where(static x => x.Item!.Equals((object)x.Id)).Select(static x => x.Region.Equals((object)x.Id)).ToList()).Message;
        Assert.Contains("these 2 parts", two);
        Assert.Contains("col(\"Item\")", two);
        Assert.Contains("col(\"Region\")", two);

        Assert.Contains("it calls a method the engine has no operator for and does not call (Length)", Refused(() => orders.Count(static x => Length(x.Region, x.Id) > 0)).Message);
        Assert.Contains("Contains reads the rows by a function or a comparer", Refused(() => orders.Select(static x => x.Region).Contains("NORTH", StringComparer.OrdinalIgnoreCase)).Message);
        Assert.Contains("(Length)", Refused(() => orders.GroupBy(static x => Length(x.Region, x.Id)).First()).Message);

        string folded = Refused(() => orders.AggregateBy(static x => x.Region, 0, static (sum, x) => sum + x.Quantity, StringComparer.OrdinalIgnoreCase).ToList()).Message;
        Assert.Contains("(AggregateBy)", folded);
        Assert.Contains("its key, its aggregates", folded);

        NotSupportedException function = Refused(() => orders.Select(static x => Length(x.Region, x.Id)).ToList());
        Assert.Equal(RefusalKind.Method, ((QueryRefusedException)function).Kind);
        Assert.Contains("it calls a method the engine has no operator for and does not call (Length)", function.Message);
        Assert.Contains("methods of your own that take values of the row", function.Message);

        string cast = Refused(() => orders.Cast<object>().Cast<Customer>().ToList()).Message;
        Assert.Contains("asked for as Customer, not as the", cast);
        Assert.Contains("AsEnumerable() before the cast", cast);

        Assert.Equal((0, 0), (rows.Enumerations, rows.Read));
        // What the refusals tell to do runs.
        Assert.Equal(Rows.Orders.Count(static x => x.Paid), orders.Where(static x => x.Paid).AsEnumerable().Count());
        Assert.Equal(Rows.Orders.Select(static x => x.At.Hour), orders.AsEnumerable().Select(static x => x.At.Hour));
    }

    private sealed class Costly(int id)
    {
        public static int Names;

        public int Id => id;

        public string Name
        {
            get
            {
                Interlocked.Increment(ref Names);
                return $"n{id}";
            }
        }

        public decimal Failing => throw new InvalidTimeZoneException("this member is read");
    }

    /// <summary>Of a row the members alone that a query needs are read, held in a list or enumerated.</summary>
    [Fact]
    public void MembersAQueryDoesNotNeed_AreNotRead()
    {
        Costly[] rows = [.. Enumerable.Range(0, 1000).Select(static i => new Costly(i))];
        foreach (IEnumerable<Costly> given in (IEnumerable<Costly>[])[rows, new List<Costly>(rows), rows.Where(static _ => true)])
        {
            Costly.Names = 0;
            Query<Costly> query = given.AsQuery(null, 64);
            Assert.Equal(1000, query.Count());
            Assert.Equal(500, query.Count(static x => x.Id >= 500));
            Assert.Equal(999, query.Max(static x => x.Id));
            Assert.Equal(0, Costly.Names);
            Assert.Equal(["n7"], query.Where(static x => x.Id == 7).Select(static x => x.Name));
            Assert.InRange(Costly.Names, 1, 1000);
            Assert.Throws<InvalidTimeZoneException>(() => query.Sum(static x => x.Failing));
        }
    }

    /// <summary>The rows of a list are read by several threads: in order, no more than some batches ahead, a failure in its place.</summary>
    [Fact]
    public void AListsRows_AreReadSideBySide_InOrder()
    {
        List<Customer> rows = [.. Enumerable.Range(0, 5000).Select(static i => new Customer(i, $"n{i}", null, null))];
        EngineOptions some = new(Threads: 4);
        Assert.Equal(rows, rows.AsQuery(some, 64));
        Assert.Equal(5000, rows.AsQuery(some, 64).Count());

        // A null after what a query needs is not met; one among it fails the run, also where no member is read.
        rows[3000] = null!;
        Assert.Equal(rows.Take(100), rows.AsQuery(some, 64).Take(100));
        Assert.Contains("A null Customer row", Assert.Throws<ArgumentException>(() => rows.AsQuery(some, 64).ToList()).Message);
        Assert.Contains("(row 56 of the batch)", Assert.Throws<ArgumentException>(() => rows.AsQuery(some, 64).Count()).Message);

        // Changed as it is read, it fails as an enumeration of it does.
        List<int> numbers = [.. Enumerable.Range(0, 1_000_000)];
        using IEnumerator<int> run = numbers.AsQuery(OneThread, 65536).GetEnumerator();
        Assert.True(run.MoveNext());
        numbers.Add(5);
        Assert.Throws<InvalidOperationException>(() =>
        {
            while (run.MoveNext())
            {
            }
        });
    }

    /// <summary>A null no member can hold is told by the row it is at, counted over all batches, and where an outer join left the element missing, by what reads it.</summary>
    [Fact]
    public void ANullNoMemberHolds_IsToldByItsRow_AndByWhatReadsIt()
    {
        IQueryable<Order> orders = Rows.Orders.AsQuery(OneThread, 64);
        int missing = Rows.Orders.Index().First(static r => Rows.Customers.All(y => y.Id != r.Item.Customer)).Index;
        string read = Assert.Throws<InvalidOperationException>(() =>
            orders.LeftJoin(Rows.Customers.AsQuery(), static x => x.Customer, static y => y.Id, static (x, y) => new { x.Id, Other = y!.Id }).ToList()).Message;
        Assert.Contains($"`y.Id` has no value at row {missing}", read);
        Assert.Contains("missing where nothing on its side matches", read);
    }

    // (Of values that are given in an array, which the engine does not make.)
    internal static int Length(params object[] values) => values.Length;

    private static int Twice(int value) => value * 2;

    private sealed record Node(int Id, Node? Parent);

    [Fact]
    public void ARowTypeWithoutColumns_IsRefusedAsSuch_AlsoOfACollectionAQueryReads()
    {
        Node[] nodes = [new(1, null)];
        Assert.Contains("contains itself", Assert.Throws<NotSupportedException>(() => nodes.AsQuery()).Message);
        // Again: no failure of the first time is kept in the way of the second.
        Assert.Contains("contains itself", Assert.Throws<NotSupportedException>(() => nodes.AsQuery()).Message);
        Assert.Contains("contains itself", Assert.Throws<NotSupportedException>(() => Rows.Orders.AsQuery().Join(nodes, static x => x.Id, static n => n.Id, static (x, n) => x.Id).ToList()).Message);
    }

    [Fact]
    public void RowsThatFailToClose_FailTheRun_AndTheirBatchesAreFreed()
    {
        // (Freed: the run of the tests fails for a native buffer left.)
        Watched<Order> rows = new(Rows.Orders, failsToClose: true);
        Assert.Equal("the rows fail to close", Assert.Throws<IOException>(() => rows.AsQuery(OneThread, 64).Where(static x => x.Paid).ToList()).Message);
        Assert.Equal((1, 1), (rows.Enumerations, rows.Disposals));
    }

    [Fact]
    public void AQueryableOfObjectsAQueryReads_IsEnumeratedWhenItRuns_WithItsSteps()
    {
        Watched<Customer> customers = new(Rows.Customers);
        IQueryable<Customer> old = customers.AsQueryable().Where(static y => Twice(y.Id) > 20);
        var query = Rows.Orders.AsQuery().Join(old, static x => x.Customer, static y => y.Id, static (x, y) => new { x.Id, y.Name });
        using (var run = query.GetEnumerator()) Assert.Equal(0, customers.Enumerations);
        Assert.Equal(Rows.Orders.Count(static x => x.Customer is > 10 and < 40), query.ToList().Count);
        Assert.Equal((1, 1), (customers.Enumerations, customers.Disposals));
        // Refused, and nothing read of it.
        Refused(() => Rows.Orders.AsQuery().Join(old, static x => x.Customer, static y => y.Id, static (x, y) => string.Format(x.Region, x.Id)).ToList());
        Assert.Equal(1, customers.Enumerations);
    }
}
