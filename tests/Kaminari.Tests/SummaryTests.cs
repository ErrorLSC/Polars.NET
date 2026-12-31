using Kaminari.Linq;
using Kaminari.Sql;

namespace Kaminari.Tests;

/// <summary>What columns hold, and how often their values come, against LINQ to Objects.</summary>
public sealed class SummaryTests
{
    public sealed record Mixed(Guid Key, string? Text, decimal? Price, Half Half, bool Paid, int[] Counts, DateOnly Day);

    public sealed record Twice(int Id, int ID);

    private static readonly Mixed[] Some =
    [
        new(Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"), "", 1.25m, (Half)1.5, true, [1], new(2024, 2, 29)),
        new(Guid.Parse("10112233-4455-6677-8899-aabbccddeeff"), "null", null, (Half)2.5, false, [1], new(2023, 1, 1)),
        new(Guid.Parse("10112233-4455-6677-8899-aabbccddeeff"), null, 2m, (Half)2, true, [], new(2024, 2, 29)),
    ];

    [Fact]
    public async Task Summarize_SaysWhatEachColumnHolds()
    {
        using DataFrame<Mixed> rows = DataFrame.From(Some);
        ColumnSummary[] expected =
        [
            new("Key", "Guid", 3, 0, 2, "00112233-4455-6677-8899-aabbccddeeff", "10112233-4455-6677-8899-aabbccddeeff", null),
            new("Text", "string?", 2, 1, 2, "", "null", null),
            new("Price", "decimal(38, 18)?", 2, 1, 2, "1.25", "2", 1.625),
            new("Half", "Half", 3, 0, 3, "1.5", "2.5", null),
            new("Paid", "bool", 3, 0, 2, "false", "true", null),
            new("Counts", "int[]?", 3, 0, 2, null, null, null),
            new("Day", "DateOnly", 3, 0, 2, "2023-01-01", "2024-02-29", null),
        ];
        using DataFrame<ColumnSummary> summary = rows.Summarize();
        Assert.Equal(expected, summary.ToList());

        // A frame without a type, a LINQ query and a SQL one: the same but for the types' names.
        using DataFrame untyped = rows.AsUntyped();
        SqlCatalog catalog = new();
        catalog.Add("some", rows);
        foreach (DataFrame<ColumnSummary> other in (DataFrame<ColumnSummary>[])[untyped.Summarize(), Some.AsQuery().Summarize(), await catalog.Query("SELECT * FROM some").SummarizeAsync()])
        {
            using (other) Assert.Equal(expected.Select(static c => c with { Type = "" }), other.ToList().Select(static c => c with { Type = "" }));
        }
    }

    [Fact]
    public void Summarize_WithoutRows_OrOfOddNames_IsWhole()
    {
        using DataFrame<Customer> none = DataFrame.From<Customer>([]);
        Assert.All(none.Summarize().ToList(), static c => Assert.Equal((0, 0, 0, null, null, null), (c.Count, c.NullCount, c.Distinct, c.Min, c.Max, c.Mean)));
        using DataFrame odd = DataFrame.From([1, 2]).Sql(""""SELECT value AS "a ""b""", 'x' AS "count0" FROM self"""").ToDataFrame();
        Assert.Equal([("a \"b\"", "1"), ("count0", "x")], odd.Summarize().ToList().Select(static c => (c.Name, c.Min)));
        Assert.Equal([("Id", "1"), ("ID", "2")], DataFrame.From<Twice>([new(1, 2)]).Summarize().ToList().Select(static c => (c.Name, c.Min)));
        // Single values keep their name.
        ColumnSummary ages = Assert.Single(Rows.Customers.AsQuery().Select(static c => c.Age).Summarize().ToList());
        Assert.Equal(("Age", Rows.Customers.Count(static c => c.Age is null), Rows.Customers.Average(static c => c.Age)), (ages.Name, ages.NullCount, ages.Mean));
    }

    [Fact]
    public async Task ValueCounts_AreTheMostFrequentFirst()
    {
        using DataFrame<ValueCount<string?>> cities = Rows.Customers.AsQuery().Select(static c => c.City).ValueCounts();
        Assert.Equal(Expected(Rows.Customers.Select(static c => c.City)), cities.ToList());
        Assert.Contains(cities, static c => c.Value is null);
        using DataFrame customers = DataFrame.From(Rows.Customers).AsUntyped();
        using DataFrame<ValueCount<int?>> ages = await customers.Column<int?>("Age").ValueCountsAsync();
        Assert.Equal(Expected(Rows.Customers.Select(static c => c.Age)), ages.ToList());
        // Rows as wholes.
        Assert.Equal(Expected(Rows.Customers), Rows.Customers.AsQuery().ValueCounts().ToList());
        Assert.Equal(Expected(Rows.Orders.Select(static o => new { o.Region, o.Paid })), Rows.Orders.AsQuery().Select(static o => new { o.Region, o.Paid }).ValueCounts().ToList());
        (string, bool)[] pairs = [.. Rows.Orders.Select(static o => (o.Region, o.Paid))];
        Assert.Equal(Expected(pairs), DataFrame.From(pairs).ValueCounts().ToList());
        Assert.Throws<QueryRefusedException>(() => Rows.Baskets.AsQuery().Select(static b => b.Counts).ValueCounts());

        static IEnumerable<ValueCount<T>> Expected<T>(IEnumerable<T> values) =>
            values.GroupBy(static v => v).Select(static g => new ValueCount<T>(g.Key, g.LongCount())).OrderByDescending(static c => c.Count);
    }
}
