using System.Linq.Expressions;
using Polars.CSharp.Linq;

namespace Polars.CSharp.Tests;

public enum LkShade { Red = 5, Green = 1 }
public record LkRow(int Id, string Name, int Age, int? Opt, LkShade Shade);
public record LkValue(int Id, Guid G, TimeOnly T, char C, decimal M);
public record LkPair(int? A, string B);
public record LkDoubled(int A)
{
    public int A { get; } = A * 2;
}

/// <summary>
/// ToLookup partitions natively on any translatable key: a column, a computed value (added as a temporary column),
/// or a composite key (one temporary column per member). Groups, their order (first appearance), null keys and
/// elements agree with LINQ to Objects.
/// </summary>
public class LinqLookupTests
{
    private static readonly LkRow[] Rows =
    [
        new(1, "a", 30, null, LkShade.Red), new(2, "b", 25, 1, LkShade.Green),
        new(3, "c", 30, 1, LkShade.Red), new(4, "d", 40, null, LkShade.Green)
    ];

    private static string Format<TKey, TElement>(IEnumerable<IGrouping<TKey, TElement>> lookup) =>
        string.Join(" | ", lookup.Select(g => $"{g.Key}:[{string.Join(",", g)}]"));

    private static void AssertMatches<TKey, TElement>(
        Expression<Func<LkRow, TKey>> key,
        Expression<Func<LkRow, TElement>> element)
    {
        using var df = DataFrame.FromRows(Rows);
        Assert.Equal(
            Format(Rows.ToLookup(key.Compile(), element.Compile())),
            Format(df.AsQueryable<LkRow>().ToLookup(key, element)));
    }

    private static string Upper(string s) => s.ToUpperInvariant() + "!";

    [Fact]
    public void A_Key_Of_A_Value_Its_Query_Computes_Without_A_Row()
    {
        // A list function of constants (with a lambda) is a value, evaluated before: the key is the engine's. It was
        // refused, ToLookup calling no callback.
        AssertMatches(r => r.Age + new[] { "0", null, "7" }.Count(w => w == null), r => r.Id);
        AssertMatches(r => new TimeOnly(new[] { false, true }.Count(v => v), r.Age % 60), r => r.Id);
    }

    [Fact]
    public void Column_Keys()
    {
        AssertMatches(r => r.Age, r => r.Id);
        AssertMatches(r => r.Shade, r => r.Id);
        using var df = DataFrame.FromRows(Rows);
        Assert.Equal(Format(Rows.ToLookup(r => r.Age)), Format(df.AsQueryable<LkRow>().ToLookup(r => r.Age)));
    }

    [Fact]
    public void Computed_Keys()
    {
        AssertMatches(r => r.Id % 2, r => r.Name);
        AssertMatches(r => r.Age > 26, r => r.Id);
        AssertMatches(r => r.Name + "x", r => r.Id);
        AssertMatches(r => (int)r.Shade, r => r.Id);
        AssertMatches(r => Upper(r.Name), r => r.Id);

        using var df = DataFrame.FromRows(Rows);
        Assert.Equal(Format(Rows.ToLookup(r => r.Id % 2)), Format(df.AsQueryable<LkRow>().ToLookup(r => r.Id % 2)));
    }

    [Fact]
    public void Composite_Keys()
    {
        AssertMatches(r => new { r.Age, r.Shade }, r => r.Id);
        AssertMatches(r => new { Even = r.Id % 2 == 0, r.Age }, r => r.Name);
        AssertMatches(r => new { Age = r.Id }, r => r.Age);
        AssertMatches(r => Tuple.Create(r.Age, r.Shade), r => r.Id);
        AssertMatches(r => new { r.Opt }, r => r.Name);
    }

    [Fact]
    public void Null_Keys_Form_Their_Own_Group()
    {
        AssertMatches(r => r.Opt, r => r.Name);

        using var df = DataFrame.FromRows(Rows);
        var lookup = df.AsQueryable<LkRow>().ToLookup(r => r.Opt);
        Assert.True(lookup.Contains(null));
        Assert.Equal([1, 4], lookup[null].Select(r => r.Id));
        Assert.Empty(lookup[7]);
        Assert.Equal(2, lookup.Count);
    }

    [Fact]
    public void Element_Selectors()
    {
        AssertMatches(r => r.Age, r => r.Id * 10);
        AssertMatches(r => r.Age, r => new { r.Id, r.Name });
        AssertMatches(r => r.Age, r => Tuple.Create(r.Id, r.Name));
        AssertMatches(r => r.Age, r => Upper(r.Name));
    }

    [Fact]
    public void Comparer_Applies_To_Lookups()
    {
        using var df = DataFrame.FromRows(Rows);
        var lookup = df.AsQueryable<LkRow>().ToLookup(r => r.Name, r => r.Id, StringComparer.OrdinalIgnoreCase);

        Assert.True(lookup.Contains("A"));
        Assert.Equal([2], lookup["B"]);
    }

    [Fact]
    public void Keys_And_Elements_Of_Every_Kind()
    {
        LkValue[] values =
        [
            new(1, Guid.Empty, new TimeOnly(1, 2), 'a', 1.5m), new(2, new Guid("00000000-0000-0000-0000-000000000001"), TimeOnly.MinValue, 'b', 0.125m),
            new(3, Guid.Empty, new TimeOnly(1, 2), 'a', -2m),
        ];
        using var df = DataFrame.From<LkValue>(values);
        void Same<TKey, TElement>(Expression<Func<LkValue, TKey>> key, Expression<Func<LkValue, TElement>> element) =>
            Assert.Equal(Format(values.ToLookup(key.Compile(), element.Compile())), Format(df.AsQueryable<LkValue>().ToLookup(key, element)));

        // A Guid key failed with an InvalidCastException: keys were converted with Convert.ChangeType.
        Same(v => v.G, v => v.Id);
        Same(v => v.C, v => v.T);
        Same(v => v.T, v => v.G);
        // An element that reads no column is one per row (it was one per group).
        Same(v => v.Id % 2, v => 7L);
        Same(v => v.Id % 2, v => new { N = 7L, v.Id });
        // A part that reads no row is .NET's value: the engine multiplied the literals 0.125m * 1.5m at the larger of their
        // scales (0.188). The compiler folds them in a lambda, so the tree is built.
        var x = Expression.Parameter(typeof(LkValue), "v");
        var product = Expression.Lambda<Func<LkValue, decimal>>(Expression.Multiply(Expression.Constant(0.125m), Expression.Constant(1.5m)), x);
        Same(product, v => v.Id);
        Same(v => v.Id % 2, product);
    }

    [Fact]
    public void Records_Built_By_Their_Constructor()
    {
        // A value built by its constructor (`new TimeOnly(h, m)`) is one value, not taken apart as a record of its arguments.
        AssertMatches(r => new TimeOnly(r.Id, r.Age), r => r.Id);
        AssertMatches(r => r.Shade, r => new DateOnly(2024, r.Id, 1));
        AssertMatches(r => r.Id % 2, r => new TimeSpan((long)r.Age * 10_000_000));
        // A record whose members keep its constructor's arguments is a key or an element of those values (it was refused).
        AssertMatches(r => new LkPair(r.Opt, r.Name), r => r.Id);
        AssertMatches(r => new LkPair(r.Age, null), r => new LkPair(r.Opt, r.Name));
        AssertMatches(r => r.Shade, r => new LkPair(null, null));
        // A list written out (its constructor reads no row, its items do).
        AssertMatches(r => new List<int> { r.Age, 1 }.Sum(), r => r.Id);
        // One whose constructor computes its member is not read as its arguments.
        using var df = DataFrame.FromRows(Rows);
        var refusal = Assert.Throws<NotSupportedException>(() => df.AsQueryable<LkRow>().ToLookup(r => new LkDoubled(r.Age), r => r.Id));
        // The refusal says where it can be computed instead.
        Assert.Contains("The key selector", refusal.Message);
        Assert.Contains("'.AsEnumerable()'", refusal.Message);
    }

    public record LkMany(int Id, int? K, double D);

    /// <summary>
    /// Many groups, in the order their keys first appear (null and NaN keys among them), each the run of its rows: its
    /// elements, its count, an element by its index and its DataFrame (2026-12-17: one frame of all the rows, not one each).
    /// </summary>
    [Fact]
    public void Many_Groups_Are_Runs_Of_One_Frame()
    {
        LkMany[] rows = [.. Enumerable.Range(0, 20_000).Select(i => new LkMany(i, i % 7 == 0 ? null : (int)((i * 2654435761L) % 3001), i % 11 == 0 ? double.NaN : i % 5))];
        using var df = DataFrame.From<LkMany>(rows);
        var lookup = df.AsQueryable<LkMany>().ToLookup(r => r.K);
        var expected = rows.ToLookup(r => r.K);
        Assert.Equal(Format(expected), Format(lookup));
        foreach (var group in lookup)
        {
            var own = expected[group.Key].ToArray();
            Assert.Equal(own.Length, group.Count);
            Assert.Equal(own[^1], group[group.Count - 1]);
            Assert.Equal(own.Select(r => r.Id), group.DataFrame["Id"].ToArray<int>());
            Assert.Throws<ArgumentOutOfRangeException>(() => group[group.Count]);
        }

        // NaN keys are one group, as in LINQ to Objects; so are the elements a selector makes.
        var byD = df.AsQueryable<LkMany>().ToLookup(r => r.D, r => r.Id);
        Assert.Equal(Format(rows.ToLookup(r => r.D, r => r.Id)), Format(byD));
        foreach (var group in byD)
        {
            Assert.Equal(["element"], group.DataFrame.ColumnNames);
            Assert.Equal(group, group.DataFrame["element"].ToArray<int>());
        }
    }
}
