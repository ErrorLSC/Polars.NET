#nullable enable annotations
using Polars.CSharp.Linq;
using Polars.NET.Core.Exceptions;

namespace Polars.CSharp.Tests.Linq;

public record LlRow(int Id, int A, int B, int? N, string? S, decimal M, DateOnly Day);
public record LlListRow(int Id, int[] L);

/// <summary>
/// Lists a query writes out of each row's values (<c>new[] { x.A, x.B }</c>, <c>new List&lt;int&gt; { .. }</c>) are lists the
/// engine makes: selected, read by a later step, and taken apart by the list operations, as LINQ to Objects gives them.
/// An array or List is compared by reference in .NET, by its elements in the engine: as a key, in a Distinct, a set
/// operation or an equality it is refused.
/// </summary>
public class LinqListLiteralTests
{
    private static readonly LlRow[] Rows =
    [
        new(1, 3, 2, null, "a", 1.5m, new DateOnly(2024, 1, 3)), new(2, 0, 5, 7, null, 2.25m, new DateOnly(2024, 2, 1)),
        new(3, 2, 2, 2, "c", 0.1m, new DateOnly(2023, 12, 31)),
    ];

    private static string Text<T>(IEnumerable<T> values) =>
        string.Join(";", values.Select(v => v is System.Collections.IEnumerable e && v is not string ? "[" + string.Join(",", e.Cast<object>()) + "]" : $"{v}"));

    /// <summary>The query in the engine alone, its result as LINQ to Objects gives it.</summary>
    private static void Native<T>(Func<IQueryable<LlRow>, IQueryable<T>> query)
    {
        using var frame = DataFrame.From(Rows);
        var rows = frame.AsQueryable<LlRow>();
        Assert.Contains("100% Native Pushdown", query(rows).Explain());
        Assert.Equal(Text(query(Rows.AsQueryable())), Text(query(rows).ToList()));
    }

    [Fact]
    public void Lists_Of_Each_Rows_Values_Are_Selected()
    {
        Native(q => q.Select(x => new[] { x.A, x.B }));
        Native(q => q.Select(x => new int?[] { x.A, x.N }));
        Native(q => q.Select(x => new List<int> { x.A, x.B, 1 }));
        Native(q => q.Select(x => new[] { x.S, "z" }));
        Native(q => q.Select(x => new[] { x.A, x.B }.Where(v => v > 1).ToArray()));
        Native(q => q.Select(x => new List<string?> { x.S, null }.Where(s => s != null).Select(s => s + "!").ToList()));
        Native(q => q.Select(x => new[] { x.Day, DateOnly.MinValue }));
        Native(q => q.Select(x => new long[] { x.A, (long)x.B * 1_000_000_000_000 }));
        // An empty one is a constant, selected in .NET.
        using var frame = DataFrame.From(Rows);
        Assert.Equal(Text(Rows.Select(x => new { x.Id, E = new int[0] }.E)), Text(frame.AsQueryable<LlRow>().Select(x => new { x.Id, E = new int[0] }).ToList().Select(p => p.E)));
    }

    [Fact]
    public void List_Operations_Read_Them()
    {
        Native(q => q.Where(x => new[] { x.A, x.B }.Contains(2)).Select(x => x.Id));
        Native(q => q.Select(x => new[] { x.A, x.B }.Max()));
        Native(q => q.Select(x => new int?[] { x.N, x.A }.Min()));
        Native(q => q.Select(x => new List<int> { x.A, x.B, 1 }.Sum()));
        Native(q => q.Select(x => new[] { x.A, x.B }.Average()));
        Native(q => q.Select(x => new[] { x.A, x.B, x.Id }.Count(v => v > 1)));
        Native(q => q.Where(x => new[] { x.A, x.B }.Any(v => v > 4)).Select(x => x.Id));
        Native(q => q.Select(x => new[] { x.A, x.B }[1]));
        Native(q => q.Select(x => new[] { x.A, x.B }.Length));
        Native(q => q.Select(x => string.Join(",", new[] { x.S, "z" })));
        Native(q => q.OrderBy(x => new[] { x.A, x.B }.Max()).ThenBy(x => x.Id).Select(x => x.Id));
        Native(q => q.GroupBy(x => new[] { x.A, x.B }.Max()).Select(g => g.Key));
        // Decimals of two scales hold both (the values are equal; their text keeps the column's places).
        using var frame = DataFrame.From(Rows);
        Assert.Equal(Rows.Select(x => new[] { x.M, 0.125m }.Sum()), frame.AsQueryable<LlRow>().Select(x => new[] { x.M, 0.125m }.Sum()).ToList());
    }

    [Fact]
    public void Items_Computed_Of_Literals_Are_Of_The_Lists_Type()
    {
        // The engine keeps such a value in a literal type of its own, of which it made no list (it failed).
        Native(q => q.Select(x => new[] { 1, x.Day.CompareTo(new DateOnly(2024, 1, 3)), 7 }));
        Native(q => q.Select(x => new[] { 1, Math.Sign(x.A - 2), 7 }.Contains(1)));
        Native(q => q.Select(x => new[] { string.Compare("b", x.S), 7 }.Max()));
        Native(q => q.Select(x => new[] { x.A > 1 ? 1 : 2, x.B }.Sum()));
        Native(q => q.Select(x => new long[] { x.A > 1 ? 1 : 2, 7 }.Sum()));
        Native(q => q.Select(x => new int?[] { x.A > 1 ? 1 : null, 7 }.Max()));
        // Over no rows too.
        Native(q => q.Where(x => x.Id > 9).Select(x => new[] { 1, x.Day.CompareTo(new DateOnly(2024, 1, 3)), 7 }.Contains(1)).Distinct());
    }

    [Fact]
    public void A_Later_Step_Reads_A_List_Member()
    {
        Native(q => q.Select(x => new { x.Id, L = new[] { x.A, x.B } }).Where(p => p.L.Contains(2)).Select(p => p.L.Length));
        Native(q => q.Select(x => ValueTuple.Create(x.Id, new[] { x.A, x.B })).Where(p => p.Item2.Max() > 2).Select(p => p.Item1));
        // Also one of a list column (it was read in .NET).
        LlListRow[] lists = [new(1, [3, 2]), new(2, [0])];
        using var frame = DataFrame.From(lists);
        var query = frame.AsQueryable<LlListRow>().Select(p => new { p.Id, M = p.L }).Where(p => p.M.Length > 1).Select(p => p.Id);
        Assert.Contains("100% Native Pushdown", query.Explain());
        Assert.Equal([1], query.ToList());
    }

    [Fact]
    public void Arrays_And_Lists_Compared_By_Reference_Are_Refused()
    {
        using var frame = DataFrame.From(Rows);
        var q = frame.AsQueryable<LlRow>();
        void Refused(Action run, string what)
        {
            var refusal = Assert.Throws<PolarsPushdownException>(run);
            Assert.Contains($"{what} holding an array or a List", refusal.Message);
            Assert.Contains("by reference", refusal.Message);
        }
        Refused(() => q.GroupBy(x => new[] { x.A }).Select(g => g.Count()).ToList(), "A key");
        Refused(() => q.GroupBy(x => new List<int> { x.A }).Select(g => g.Count()).ToList(), "A key");
        Refused(() => q.GroupBy(x => new { x.Id, L = new[] { x.A } }).Select(g => g.Count()).ToList(), "A key");
        Refused(() => q.GroupBy(x => ValueTuple.Create(x.Id, new[] { x.A })).Select(g => g.Count()).ToList(), "A key");
        Refused(() => q.DistinctBy(x => new[] { x.B }).ToList(), "A key");
        Refused(() => q.Join(q, a => new[] { a.A }, b => new[] { b.B }, (a, b) => a.Id).ToList(), "A key");
        Refused(() => q.Select(x => new { L = new[] { x.B } }).Distinct().ToList(), "A Distinct of elements");
        Refused(() => q.Select(x => new[] { x.B }).Union(q.Select(x => new[] { x.A })).ToList(), "A set operation of elements");
        Assert.Throws<PolarsPushdownException>(() => q.Where(x => new[] { x.A } == new[] { x.B }).ToList());
        // A null test and a concatenation compare nothing.
        Assert.Equal(3, q.Select(x => new { L = new[] { x.A } }).Where(p => p.L != null).Count());
        Assert.Equal(6, q.Select(x => new[] { x.B }).Concat(q.Select(x => new[] { x.A })).ToList().Count);
    }

    public record LlDecimals(int Id, string Few, string Many);
    public record LlDecimalLists(int Id, decimal?[] Few, decimal?[] Many);

    /// <summary>Lists of decimals of 2 and of 10 places as items of one list hold them at 10: a value too large for that fails, never wraps.</summary>
    [Fact]
    public void Lists_Of_Decimals_Of_Several_Scales_Are_Items_Of_One_List()
    {
        using var texts = DataFrame.From<LlDecimals>([new(1, "1.25", "0.0000000001"), new(2, "79228162514264337593543950335", "2.5")]);
        using var frame = texts.Select(Polars.Col("Id"),
            Polars.ConcatList(Polars.Col("Few").Cast(DataType.Decimal(38, 2)), Polars.Lit((string?)null).Cast(DataType.Decimal(38, 2))).Alias("Few"),
            Polars.ConcatList(Polars.Col("Many").Cast(DataType.Decimal(38, 10))).Alias("Many"));
        var rows = frame.AsQueryable<LlDecimalLists>();
        Assert.Equal([1.25m, null, 0.0000000001m], rows.Where(x => x.Id == 1).Select(x => new { L = new[] { x.Few, x.Many } }).ToList().Single().L.SelectMany(l => l));
        Assert.Throws<OverflowException>(() => rows.Select(x => new { L = new[] { x.Few, x.Many } }).ToList());
        Assert.Throws<OverflowException>(() => rows.Select(x => new { L = new[] { new[] { x.Few }, new[] { x.Many } } }).ToList());
        Assert.Throws<OverflowException>(() => rows.Select(x => new[] { x.Few.Where(v => v != null).ToArray(), x.Many }).ToList());
        // A null, an empty list and constants of fewer places take the column's: nothing is widened to System.Decimal's 18.
        decimal?[] few = [decimal.MaxValue, null];
        Assert.Equal([few, [], null], rows.Where(x => x.Id == 2).Select(x => new { L = new[] { x.Few, new decimal?[0], null } }).ToList().Single().L);
        Assert.Equal([few, [1.5m, null]], rows.Where(x => x.Id == 2).Select(x => new { L = new[] { x.Few, new decimal?[] { 1.5m, null } } }).ToList().Single().L);
        Assert.Equal(few, rows.Where(x => x.Id == 2).Select(x => new { L = new[] { x.Few[0], null } }).ToList().Single().L);
    }

    /// <summary>A list among the items of a list is one item, whole: never its items in its place.</summary>
    [Fact]
    public void Lists_Of_Lists_Hold_Lists()
    {
        using var frame = DataFrame.From(Rows);
        var rows = frame.AsQueryable<LlRow>();
        Assert.Equal(Rows.Select(x => new[] { new[] { x.A }, new[] { x.A, x.B } }), rows.Select(x => new[] { new[] { x.A }, new[] { x.A, x.B } }).ToList());
        Native(q => q.Select(x => new[] { new[] { x.A }, new[] { x.A, x.B } }.Length));
        Native(q => q.Select(x => new[] { new[] { x.S }, new[] { x.S, "z" } }[1]));
        Native(q => q.Select(x => new[] { new[] { new[] { x.A } }, new[] { new[] { x.B }, new[] { x.A } } }[1].Length));
    }

    public record LlVector(int Id, int[]? V, decimal[] D);

    /// <summary>A column of lists of a fixed size (the engine's Array) is read as lists are, and a decimal item converts as a decimal does.</summary>
    [Fact]
    public void Lists_Of_A_Fixed_Size_Are_Read_As_Lists()
    {
        LlVector[] vectors = [new(1, [3, 1], [1.5m, 0.1m]), new(2, [4, 4], [2.25m, 7m]), new(3, null, [0m, 1m])];
        using var lists = DataFrame.From(vectors);
        using var frame = lists.WithColumns(Polars.Col("V").Cast(DataType.Array(DataType.Int32, 2)));
        Assert.Equal(DataTypeKind.Array, frame.Schema["V"].Kind);
        void Same<T>(Func<IQueryable<LlVector>, IQueryable<T>> query)
        {
            var q = query(frame.AsQueryable<LlVector>());
            Assert.Contains("100% Native Pushdown", q.Explain());
            Assert.Equal(Text(query(vectors.AsQueryable())), Text(q.ToList()));
        }
        Same(q => q.Where(x => x.V != null).Select(x => x.V!));
        Same(q => q.Where(x => x.V != null).Select(x => x.V!.Length));
        Same(q => q.Where(x => x.V != null).Select(x => x.V!.Sum()));
        Same(q => q.Where(x => x.V != null).Select(x => x.V!.Max()));
        Same(q => q.Where(x => x.V != null).Select(x => x.V![1]));
        Same(q => q.Where(x => x.V != null).Select(x => x.V!.Where(v => v > 1).ToArray()));
        Same(q => q.Where(x => x.V != null).Select(x => x.V!.Select(v => v * x.Id).ToArray()));
        Same(q => q.Where(x => x.V != null && x.V.Contains(4)).Select(x => x.Id));
        Same(q => q.Where(x => x.V != null && x.V.Any(v => v == 1)).Select(x => x.Id));
        Same(q => q.Where(x => x.V != null).SelectMany(x => x.V!));
        Same(q => q.Select(x => x.D.Select(v => (double)v).ToArray()));
    }
}
