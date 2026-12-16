using System.Collections;
using System.Runtime.CompilerServices;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests.Linq;

/// <summary>
/// Methods of the user's own in a query: they are called whatever their name, what they give is read by its members (a tuple, a
/// record), and a value read twice is computed once.
/// </summary>
public class LinqCallbackTests
{
    private record Row(int Id, int Kind, string Name, int Value);
    private record Pair(int Low, int High);
    private record WithTuple(int Id, (int N, string S) T, (int, string)? Maybe, (int, string)[] Many);

    private struct Point { public int X; public int Y; }
    private class WithPoint { public int Id { get; set; } public Point At { get; set; } }

    /// <summary>Names of operators the engine has.</summary>
    private static class Own
    {
        public static int Sum(int a) => a * 10 + 1;
        public static int Max(int a) => a * 10 + 2;
        public static int Count(int a) => a * 10 + 3;
        public static int First(int a) => a * 10 + 4;
        public static int Average(int a) => a * 10 + 5;
        public static int Std(int a) => a * 10 + 6;
        public static int Rank(int a) => a * 10 + 7;
        public static int CumSum(int a) => a * 10 + 8;
        public static int Interpolate(int a) => a * 10 + 9;
        public static int Shift(int a, int b) => a * 10 + b;
        public static int Over(int a, int b) => a * 10 - b;
        public static string ToTitleCase(string s) => s + "!";
        public static string ToList(string s) => s + "?";
        public static (int, int) Both(int a) => (a, a + 1);
        public static Tuple<int, int> BothBoxed(int a) => new(a, a + 1);
        public static Pair Record(int a) => new(a, a + 1);
        public static Pair RecordOrNull(int a) => a > 4 ? null : new(a, a + 1);
        public static List<int> NoList(int a) => null;
        public static (int, int) Ends(IEnumerable<int> values) => (values.Min(), values.Max());
        // Lists of one class for some groups, of another for others.
        public static IEnumerable<int> Either(IEnumerable<int> values) => values.Count() > 1 ? values.ToList() : values.Where(v => v > 0);
        public static IEnumerable<int> Reverse(IEnumerable<int> values) => values.Select(v => -v);
        public static IEnumerable<T> Where<T>(IEnumerable<T> values, Func<T, bool> predicate) => values.Where(v => !predicate(v));
        public static Pair EndsRecord(IEnumerable<int> values) => new(values.Min(), values.Max());
    }

    private static readonly Row[] Rows = [new(1, 1, "a", 5), new(2, 2, "b", 3), new(3, 1, "b", 4), new(4, 3, "c", 9), new(5, 2, "a", 1)];

    private static string Text(object value) => value switch
    {
        null => "null",
        string s => s,
        ITuple t => $"({string.Join(",", Enumerable.Range(0, t.Length).Select(i => Text(t[i])))})",
        IEnumerable e => $"[{string.Join(" ", e.Cast<object>().Select(Text))}]",
        _ when value.GetType().Name.Contains("AnonymousType") => $"{{{string.Join(",", value.GetType().GetProperties().Select(p => Text(p.GetValue(value))))}}}",
        _ => value.ToString(),
    };

    private static void Same(Func<IQueryable<Row>, object> query, [CallerArgumentExpression(nameof(query))] string shape = "")
    {
        using var rows = DataFrame.From<Row>(Rows);
        string expected = Text(query(Rows.AsQueryable())), actual = Text(query(rows.AsQueryable<Row>()));
        Assert.True(expected == actual, $"{shape}\nexpected {expected}\nactual   {actual}");
    }

    /// <summary>A method was taken for the engine's operator of its name, silently: Own.Max(x.Value) was the largest value.</summary>
    [Fact]
    public void A_method_is_called_whatever_its_name()
    {
        Same(q => q.Select(x => Own.Sum(x.Value)));
        Same(q => q.Select(x => Own.Max(x.Value)));
        Same(q => q.Select(x => Own.Count(x.Value)));
        Same(q => q.Select(x => Own.First(x.Value)));
        Same(q => q.Select(x => new { x.Id, A = Own.Average(x.Value), B = Own.Std(x.Value) }));
        Same(q => q.Select(x => Own.Rank(x.Value)));
        Same(q => q.Select(x => Own.CumSum(x.Value)));
        Same(q => q.Select(x => Own.Interpolate(x.Value)));
        Same(q => q.Select(x => Own.ToTitleCase(x.Name)));
        Same(q => q.Select(x => Own.ToList(x.Name)));
        Same(q => q.Where(x => Own.Shift(x.Value, x.Id) > 32));
        Same(q => q.Where(x => Own.Over(x.Value, x.Id) > 32));
        Same(q => q.OrderBy(x => Own.Max(x.Value)).Select(x => x.Id));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Own.Max(g.Key)));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Own.Shift(g.Sum(x => x.Value), g.Key)));
    }

    /// <summary>So are extension methods over the elements of a group.</summary>
    [Fact]
    public void A_method_over_a_group_is_called_whatever_its_name()
    {
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Select(x => x.Value).Median()));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => g.Select(x => x.Value).Distinct(1).Count()));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Own.Reverse(g.Select(x => x.Value)).First()));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Own.Where(g, x => x.Value > 4).Count()));
    }

    [Fact]
    public void What_a_method_gives_is_read_by_its_members()
    {
        Same(q => q.Select(x => Own.Both(x.Value)));
        // The second member was read as 0.
        Same(q => q.Select(x => Own.BothBoxed(x.Value)));
        Same(q => q.Select(x => Own.Record(x.Value)));
        Same(q => q.Select(x => Own.Both(x.Value)).Where(t => t.Item2 > 4).OrderBy(t => t.Item1).Select(t => t.Item2));
        Same(q => q.Select(x => Own.Record(x.Value)).Where(t => t.High > 4).Max(t => t.High));
        Same(q => q.Select(x => new { x.Id, T = Own.Both(x.Value), R = Own.Record(x.Id) }));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Own.Ends(g.Select(x => x.Value))));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Own.EndsRecord(g.Select(x => x.Value))));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, T = Own.Ends(g.Select(x => x.Value)) }));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => Own.Either(g.Select(x => x.Value))));
        // A batch of nulls is of the column's type.
        Same(q => q.Select(x => Own.RecordOrNull(x.Value)));
        Same(q => q.Select(x => Own.RecordOrNull(x.Value + 10)));
        Same(q => q.Select(x => Own.NoList(x.Value)));
    }

    /// <summary>A tuple in another object was the result of a callback, its text.</summary>
    [Fact]
    public void A_tuple_inside_an_object_runs_in_the_engine()
    {
        Same(q => q.Select(x => new { x.Id, T = ValueTuple.Create(x.Value, x.Name) }));
        Same(q => q.Select(x => new { x.Id, T = ValueTuple.Create(x.Value, ValueTuple.Create(x.Name, x.Kind)) }));
        Same(q => q.Select(x => new { x.Id, T = new { x.Value, Inner = new { x.Name, x.Kind } } }));
        Same(q => q.Select(x => new { x.Id, T = ValueTuple.Create(x.Value, x.Name) }).OrderBy(p => p.T.Item2).ThenBy(p => p.Id).Select(p => p.T.Item1));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, T = ValueTuple.Create(g.Min(x => x.Value), g.Max(x => x.Value)) }));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, T = new ValueTuple<int, int>(g.Count(), g.Key) }));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, T = Tuple.Create(g.Count(), g.Select(x => x.Value).ToList()) }));
        Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, A = new { N = g.Count() }, T = ValueTuple.Create(g.Count(), new { M = g.Max(x => x.Value) }) }));
        using var rows = DataFrame.From<Row>(Rows);
        Assert.Contains("100% Native Pushdown]", rows.AsQueryable<Row>().Select(x => new { x.Id, T = ValueTuple.Create(x.Value, x.Name) }).Explain());
    }

    /// <summary>Tuples and types of public fields were written as their text.</summary>
    [Fact]
    public void Tuples_and_structs_of_fields_are_columns()
    {
        using var pairs = DataFrame.From<(int, string)>([(1, "a"), (2, null)]);
        Assert.Equal(["Item1", "Item2"], pairs.Columns);
        Assert.Equal([(1, "a"), (2, null)], pairs.AsQueryable<(int, string)>().ToList());

        WithTuple[] rows = [new(1, (2, "x"), (3, "y"), [(4, "z")]), new(2, (5, null), null, [])];
        using var tuples = DataFrame.From<WithTuple>(rows);
        Assert.Equal(rows.Select(r => Text((r.Id, r.T, r.Maybe, r.Many))), tuples.AsQueryable<WithTuple>().ToList().Select(r => Text((r.Id, r.T, r.Maybe, r.Many))));

        using var points = DataFrame.From<WithPoint>([new() { Id = 1, At = new() { X = 3, Y = 4 } }]);
        Assert.Equal((3, 4), points.AsQueryable<WithPoint>().ToList().Select(p => (p.At.X, p.At.Y)).Single());
    }

    /// <summary>The callback was written into every place that read its value: run for each, and not the same value where it changes.</summary>
    [Fact]
    public void A_value_read_twice_is_computed_once()
    {
        using var rows = DataFrame.From<Row>(Rows);
        int Calls<T>(Func<IQueryable<Row>, Func<int, int>, IQueryable<T>> query)
        {
            int calls = 0;
            int Counted(int v)
            {
                Interlocked.Increment(ref calls);
                return v;
            }
            Func<int, int> counted = Counted;
            _ = query(rows.AsQueryable<Row>(), counted).ToList();
            return calls;
        }

        Assert.Equal(Rows.Length, Calls((q, f) => q.Select(x => new { x.Id, N = f(x.Value) }).Select(p => new { A = p.N + 1, B = p.N * 2 })));
        Assert.Equal(Rows.Length, Calls((q, f) => q.Select(x => new { x.Id, N = f(x.Value) }).Select(p => p.N * p.N)));
        Assert.Equal(Rows.Length, Calls((q, f) => q.Select(x => new { x.Id, N = f(x.Value) }).Where(p => p.N > 3)));
        Assert.Equal(Rows.Length, Calls((q, f) => from x in q let n = f(x.Value) where n > 3 orderby n select new { x.Id, n }));

        Row[] many = [.. Enumerable.Range(0, 500).Select(i => new Row(i, 0, "", i))];
        using var manyRows = DataFrame.From<Row>(many);
        Func<int, double> any = _ => Random.Shared.NextDouble();
        Assert.All(manyRows.AsQueryable<Row>().Select(x => new { x.Id, R = any(x.Value) }).Where(p => p.R > 0.5).ToList(), p => Assert.True(p.R > 0.5));
    }

    private record Sale(int Id, int Kind, int? Amount, string Name, bool Flag, decimal Price, DateTime At, int[] Tags);

    private static class OverGroups
    {
        public static int Spread(IEnumerable<int> values) => values.Max() - values.Min();
        public static int Nulls(List<int?> values) => values.Count(v => v is null) * 1000 + values.Sum(v => v ?? 0);
        public static int Distinct(HashSet<string> names) => names.Count;
        public static string Join(IEnumerable<int> ids, IEnumerable<string> names) => string.Join(",", ids.Zip(names, (i, n) => $"{n}{i}"));
        public static int Rows(IEnumerable<Sale> sales) => sales.Sum(s => s.Id * 3 + (s.Amount ?? 7));
        public static int Flags(IEnumerable<bool> flags) => flags.Select((f, i) => f ? i : 0).Sum();
        // A double: the engine's decimals carry their column's scale (the same value, more zeros).
        public static double Prices(IEnumerable<decimal> prices) => (double)prices.Select((p, i) => p * (i % 7)).Sum();
        public static long Times(IEnumerable<DateTime> times) => times.Select((t, i) => t.Ticks / TimeSpan.TicksPerSecond % 1000 * (i % 5)).Sum();
        public static int Lists(IEnumerable<int[]> lists) => lists.Select((l, i) => l.Sum() * (i % 3) + l.Length).Sum();
        public static int Fails(IEnumerable<int> values) => values.Count() < 3 ? throw new InvalidOperationException("too few") : 0;
    }

    /// <summary>
    /// A method over the elements of each group was called by the engine group by group, each a crossing into .NET
    /// (100,000 groups: 456 ms); it is called for a batch of groups at once, with every group's elements, in the order
    /// LINQ gives them, also over groups of many elements, of structs and of null values.
    /// </summary>
    [Fact]
    public void A_method_over_a_groups_elements_is_called_for_many_groups_at_once()
    {
        var random = new Random(7);
        foreach (int kinds in (int[])[3, 20, 30_000])
        {
            Sale[] sales = [.. Enumerable.Range(0, 200_000).Select(i => new Sale(i, random.Next(kinds), random.Next(5) == 0 ? null : random.Next(100), $"n{random.Next(9)}",
                random.Next(3) == 0, random.Next(100_000) / 100m, new DateTime(2020, 1, 1).AddSeconds(random.Next(10_000_000)), [.. Enumerable.Range(0, random.Next(3)).Select(_ => random.Next(50))]))];
            using var frame = DataFrame.From<Sale>(sales);
            void Same<T>(Func<IQueryable<Sale>, IQueryable<T>> query, [CallerArgumentExpression(nameof(query))] string shape = "")
            {
                var actual = query(frame.AsQueryable<Sale>());
                string expected = Text(query(sales.AsQueryable()).ToList()), got = Text(actual.ToList());
                Assert.True(expected == got, $"{kinds} kinds: {shape}\nexpected {expected[..Math.Min(300, expected.Length)]}\nactual   {got[..Math.Min(300, got.Length)]}");
                var plan = ((Kaminari.Samidare.IQueryExplainable)actual).InspectPlan(true).NativePlan;
                Assert.True(plan.Contains("implode()"), $"{shape}\n{plan}");
            }

            Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, S = OverGroups.Spread(g.Select(x => x.Id)) }));
            Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => OverGroups.Nulls(g.Select(x => x.Amount).ToList())));
            Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => OverGroups.Distinct(g.Select(x => x.Name).ToHashSet())));
            Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => OverGroups.Join(g.Where(x => x.Amount > 90).Select(x => x.Id), g.Where(x => x.Amount > 90).Select(x => x.Name))));
            Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => OverGroups.Rows(g.OrderByDescending(x => x.Id).Take(5))));
            // Elements of every kind, in groups large and small (read from slices or from the batch's part of the child).
            Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new
            {
                F = OverGroups.Flags(g.Select(x => x.Flag)), P = OverGroups.Prices(g.Select(x => x.Price)),
                T = OverGroups.Times(g.Select(x => x.At)), L = OverGroups.Lists(g.Select(x => x.Tags)),
            }));
            // Beside the engine's own aggregates, and in a condition on the groups.
            Same(q => q.GroupBy(x => x.Kind).OrderBy(g => g.Key).Select(g => new { g.Key, N = OverGroups.Spread(g.Select(x => x.Id)) + g.Count(), M = g.Max(x => x.Amount) }));
            Same(q => q.GroupBy(x => x.Kind).Where(g => OverGroups.Spread(g.Select(x => x.Id)) > 1000 && g.Count() > 2).OrderBy(g => g.Key).Select(g => g.Key));
        }
    }

    /// <summary>Without rows there is no group: the method is not called (it was, with no elements, to learn the output).</summary>
    [Fact]
    public void A_method_over_a_groups_elements_is_not_called_without_groups()
    {
        using var rows = DataFrame.From<Row>(Rows);
        Assert.Empty(rows.AsQueryable<Row>().Where(x => x.Id < 0).GroupBy(x => x.Kind).Select(g => OverGroups.Spread(g.Where(x => x.Value > 0).Select(x => x.Value))).ToList());
        var failure = Assert.ThrowsAny<Exception>(() => rows.AsQueryable<Row>().GroupBy(x => x.Kind).Select(g => OverGroups.Fails(g.Select(x => x.Value))).ToList());
        Assert.Contains("too few", failure.ToString());
    }
}

/// <summary>Extension methods named as operators, which do something else.</summary>
internal static class OwnSequenceMethods
{
    public static int Median(this IEnumerable<int> values) => values.Max() * 100;
    public static IEnumerable<int> Distinct(this IEnumerable<int> values, int skipped) => values.Skip(skipped);
}
