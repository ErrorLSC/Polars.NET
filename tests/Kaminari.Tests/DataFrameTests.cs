using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Linq;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Rows held in memory: how they are made, read, shared and let go of, and what their schema says.</summary>
public sealed class DataFrameTests
{
    public sealed record City(string? Name, int Zip);

    public sealed record Shop(int Id, Guid Key, City? City, int[] Counts, Dictionary<string, long> Stock, decimal? Price);

    public sealed record Narrow(byte Id);

    public sealed record Needed(int Id, int Age);

    private static readonly Shop[] Shops =
    [
        new(1, Guid.Parse("00112233-4455-6677-8899-aabbccddeeff"), new("oslo", 10), [1, 2], new() { ["a"] = 1 }, 1.5m),
        new(2, Guid.Parse("10112233-4455-6677-8899-aabbccddeeff"), null, [], [], null),
        new(3, Guid.Parse("20112233-4455-6677-8899-aabbccddeeff"), new(null, 30), [3], new() { ["b"] = 2 }, 2m),
    ];

    private static Query Sql(string sql)
    {
        SqlCatalog catalog = new();
        catalog.Add("orders", Rows.Orders.AsQuery());
        catalog.Add("customers", Rows.Customers.AsQuery());
        return catalog.Query(sql);
    }

    [Fact]
    public void RowsComeBack_AsTheyWere()
    {
        using DataFrame<Order> orders = DataFrame.From(Rows.Orders);
        Assert.Equal((500, 11), (orders.RowCount, orders.ColumnCount));
        Assert.Equal(Rows.Orders, orders.ToList());
        Assert.Equal(Rows.Orders, orders.ToArray());
        Assert.Equal(Rows.Orders, Enumerated(orders));
        Assert.Equal((Rows.Orders[7], Rows.Orders[^1]), (orders[7], orders[^1]));
        Assert.Contains("500 rows", Assert.Throws<ArgumentOutOfRangeException>(() => orders[500]).Message);
        Assert.Throws<ArgumentOutOfRangeException>(() => orders[^501]);

        static IEnumerable<Order> Enumerated(DataFrame<Order> rows)
        {
            foreach (Order row in rows) yield return row;
        }
    }

    /// <summary>A column in memory has 18 places for every decimal: they are read without the zeros that adds, those of a column with places of its own with them.</summary>
    [Fact]
    public void Decimals_AreReadAsTheyWereWritten()
    {
        using DataFrame<decimal> prices = DataFrame.From([77.28m, -0.5m, 100m, 0m, 184_467_440_737.25m, 1.000000000000000001m]);
        Assert.Equal(["77.28", "-0.5", "100", "0", "184467440737.25", "1.000000000000000001"], prices.ToList().Select(static p => p.ToString(System.Globalization.CultureInfo.InvariantCulture)));
        Assert.Equal("77.50", prices.Sql("SELECT CAST(77.5 AS DECIMAL(10, 2))").ToList<decimal>()[0].ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    /// <summary>More rows than a batch has, from an enumerable, which small batches of a query are put together to again.</summary>
    [Fact]
    public void RowsOfSeveralBatches_AreFoundByTheirPlace()
    {
        using DataFrame<int> numbers = DataFrame.From(Enumerable.Range(0, 150_000).Where(static i => i >= 0));
        Assert.Equal((0, 65_535, 65_536, 149_999), (numbers[0], numbers[65_535], numbers[65_536], numbers[^1]));
        using DataFrame<int> some = numbers.Where(static n => n % 3 == 0).ToDataFrame();
        Assert.Equal((50_000, 49_999 * 3), (some.RowCount, some[^1]));
        Assert.Equal(Enumerable.Range(0, 50_000).Select(static i => i * 3), some.ToList());
    }

    [Fact]
    public void AQuery_GivesAFrame_AndAFrameAQuery()
    {
        using DataFrame<Order> paid = Rows.Orders.AsQuery().Where(static o => o.Paid).ToDataFrame();
        Order[] expected = [.. Rows.Orders.Where(static o => o.Paid)];
        Assert.Equal(expected, paid.ToList());
        Assert.Equal(expected.Count(static o => o.Quantity > 2), paid.Count(static o => o.Quantity > 2));
        // A frame inside another's query, as the side of a join and of a subquery.
        using DataFrame<Customer> customers = DataFrame.From(Rows.Customers);
        Assert.Equal(expected.Join(Rows.Customers, static o => o.Customer, static c => c.Id, static (o, c) => new Line(o.Id, c.Id)).OrderBy(static l => l.Id),
            paid.Join(customers, static o => o.Customer, static c => c.Id, static (o, c) => new Line(o.Id, c.Id)).OrderBy(static l => l.Id).ToList());
        Assert.Equal(expected.Where(o => Rows.Customers.Any(c => c.Id == o.Customer)), paid.Where(o => customers.Any(c => c.Id == o.Customer)).ToList());
        Assert.Equal(["Region", "Total"], paid.GroupBy(static o => o.Region).Select(static g => new { Region = g.Key, Total = g.Sum(static o => o.Amount) }).ToDataFrame().Schema.Select(static c => c.Name));
    }

    [Fact]
    public async Task Sql_GivesAFrame_WhoseColumnsAreRead()
    {
        using DataFrame totals = await Sql("SELECT Region AS shop_region, count(*) AS n, sum(Amount) AS total FROM orders GROUP BY Region ORDER BY Region").ToDataFrameAsync();
        var expected = Rows.Orders.GroupBy(static o => o.Region).OrderBy(static g => g.Key, StringComparer.Ordinal).Select(static g => (g.Key, g.LongCount(), g.Sum(static o => o.Amount))).ToArray();
        Assert.Equal(expected, totals.As<(string, long, decimal)>().ToList());
        Assert.Equal(expected.Select(static e => e.Item3), totals.Column<decimal>("total").ToList());
        Assert.Equal(expected.Select(static e => e.Key), totals.Column<string>("ShopRegion").ToList());
        Assert.Contains("shop_region, n, total", Assert.Throws<KeyNotFoundException>(() => totals.Column<string>("shop")).Message);
        Assert.Throws<ArgumentException>(() => totals.Column<int>("shop_region"));
    }

    [Fact]
    public void Sql_OverAFrame_ReadsItAsSelf()
    {
        using DataFrame<Shop> shops = DataFrame.From(Shops);
        using DataFrame untyped = shops.AsUntyped();
        Guid key = Shops[1].Key;
        Assert.Equal([2], shops.Sql($"SELECT Id FROM self WHERE Key = {key}").ToList<int>());
        Assert.Equal([2], untyped.Sql($"SELECT Id FROM self WHERE Key = {key}").ToList<int>());
        Assert.Equal([2], untyped.SqlInterpolated($"SELECT Id FROM self WHERE Key = {key}").ToList<int>());
        Assert.Equal([1, 3], shops.Sql("SELECT a.Id FROM self a JOIN self b ON a.Id = b.Id WHERE b.Price >= @least ORDER BY a.Id", ("least", 1)).ToList<int>());
        Assert.Equal(6.5m, DataFrame.From([1.5m, 5m]).Sql("SELECT sum(value) FROM self").ToDataFrame().As<decimal>()[0]);
        // As tables of a catalog, beside each other.
        SqlCatalog catalog = new();
        catalog.Add("shops", shops);
        catalog.Add("same", untyped);
        Assert.Equal(3, catalog.Query("SELECT count(*) FROM shops JOIN same ON shops.Key = same.Key").ToList<long>()[0]);
        Assert.Throws<ArgumentException>(() => catalog.Add("SHOPS", untyped));
    }

    /// <summary>Single values keep the name of the column they come from, wherever they are read by name; those computed are named <c>value</c>.</summary>
    [Fact]
    public void AColumnAlone_KeepsItsName()
    {
        using DataFrame customers = Sql("SELECT Id, Age AS full_age FROM customers").ToDataFrame();
        using DataFrame<int?> ages = customers.Column<int?>("FullAge");
        Assert.Equal("full_age  int?", ages.Schema.ToString());
        using DataFrame untyped = ages.AsUntyped();
        using DataFrame<long?> wider = untyped.As<long?>();
        Assert.Equal(("full_age", "full_age"), (untyped.Schema[0].Name, wider.Schema[0].Name));
        using DataFrame<int?> older = ages.Where(static a => a > 30).OrderBy(static a => a).ToDataFrame();
        Assert.Equal("full_age", older.Schema[0].Name);
        Assert.Equal(Rows.Customers.Select(static c => c.Age).Where(static a => a > 30).Order(), older.ToList());

        Assert.Equal("Price", Rows.Orders.AsQuery().Where(static o => o.Paid).Select(static o => o.Price).ToDataFrame().Schema[0].Name);
        Assert.Equal("value", Rows.Orders.AsQuery().Select(static o => o.Price * 2).ToDataFrame().Schema[0].Name);
        Assert.Equal("value", DataFrame.From([1, 2]).Schema[0].Name);
        // Of groups the key is the column grouped by, or a key; what is worked out of their rows a value.
        Assert.Equal("Region", Rows.Orders.AsQuery().GroupBy(static o => o.Region).Select(static g => g.Key).ToDataFrame().Schema[0].Name);
        Assert.Equal("key", Rows.Orders.AsQuery().GroupBy(static o => o.Day.Month).Select(static g => g.Key).ToDataFrame().Schema[0].Name);
        Assert.Equal("value", Rows.Orders.AsQuery().GroupBy(static o => o.Region).Select(static g => g.Sum(static o => o.Amount)).ToDataFrame().Schema[0].Name);

        SqlCatalog catalog = new();
        catalog.Add("ages", ages);
        catalog.Add("old", ages.Where(static a => a > 30));
        Assert.Equal(older.RowCount, catalog.Query("SELECT count(full_age) FROM old").ToList<long>()[0]);
        Assert.Equal(older.RowCount, catalog.Query("SELECT count(*) FROM ages WHERE full_age > 30").ToList<long>()[0]);
        using MemoryStream file = new();
        ages.WriteCsv(file);
        Assert.StartsWith("full_age", System.Text.Encoding.UTF8.GetString(file.ToArray()));
    }

    [Fact]
    public void ValuesAMemberCannotHold_AreToldAtOnce()
    {
        using DataFrame customers = Sql("SELECT Id + 250 AS Id, Age FROM customers ORDER BY Id").ToDataFrame();
        // (250 and on: the seventh is the first that no byte holds.)
        Assert.StartsWith("'Id' holds 256 at row 6, beyond the range of byte", Assert.Throws<OverflowException>(() => customers.As<Narrow>()).Message);
        Assert.StartsWith("'Id' holds 256 at row 6", Assert.Throws<OverflowException>(() => customers.Column<byte>("Id")).Message);
        string missing = Assert.Throws<InvalidOperationException>(() => customers.As<Needed>()).Message;
        Assert.Contains("Age", missing);
        Assert.Contains("row 0", missing);
        Assert.Throws<InvalidOperationException>(() => customers.Column<int>("Age"));
        Assert.Equal(Rows.Customers.Select(static c => c.Age), customers.Column<int?>("Age").ToList());

        // Of several such columns the first row with a null is told of, as where the rows are read.
        using DataFrame gaps = Sql("SELECT * FROM (VALUES (1, 1), (2, NULL), (NULL, 3)) v(\"Id\", \"Age\")").ToDataFrame();
        Assert.Contains("row 1", Assert.Throws<InvalidOperationException>(() => gaps.As<Needed>()).Message);
    }

    [Fact]
    public void NestedColumns_AreReadAndDescribed()
    {
        using DataFrame<Shop> shops = DataFrame.From(Shops);
        Assert.Equal("""
            Id      int
            Key     Guid
            City    { Name: string, Zip: int }
            Counts  int[]
            Stock   map<string, long>
            Price   decimal(38, 18)?
            """, shops.Schema.ToString());
        Assert.Equal(TableSchema.From<Shop>(), shops.Schema);
        Assert.Equal(typeof(int), shops.Schema["city"].Fields!["zip"].Type);
        Assert.Equal((null, typeof(string), typeof(long)), (shops.Schema["Stock"].Type, shops.Schema["Stock"].Key!.Type, shops.Schema["Stock"].Item!.Type));

        using DataFrame untyped = shops.AsUntyped();
        Assert.Equal(Shops.Select(static s => s.City), untyped.Column<City?>("City").ToList());
        Assert.Equal(Shops.Select(static s => s.Counts), untyped.Column<int[]>("Counts").ToList());
        // SQL's UUIDs have their bytes in another order than .NET's Guids: both ways the values are the same.
        Assert.Equal(Shops.Select(static s => s.Key), untyped.Column<Guid>("Key").ToList());
        Assert.Equal(Shops.Select(static s => (s.Id, s.Key, s.City)), untyped.As<Shop>().ToList().Select(static s => (s.Id, s.Key, s.City)));
    }

    [Fact]
    public void Schemas_AreEqualByMeaning()
    {
        static TableSchema Of(IArrowType type, bool nullable = false) => new(new Schema([new Field("x", type, nullable)], null));
        Assert.True(Of(StringType.Default) == Of(StringViewType.Default));
        Assert.Equal(Of(StringType.Default), Of(new DictionaryType(Int32Type.Default, StringType.Default, false)));
        Assert.Equal(Of(new ListType(new Field("item", Int32Type.Default, true))), Of(new LargeListType(new Field("element", Int32Type.Default, true))));
        Assert.Equal(Of(new Decimal64Type(10, 2)).GetHashCode(), Of(new Decimal128Type(10, 2)).GetHashCode());
        // Whether a string or a list may be null is told by IsNullable alone.
        Assert.Equal(Of(StringType.Default), Of(StringType.Default, true));
        Assert.Equal(Of(StringType.Default).GetHashCode(), Of(StringType.Default, true).GetHashCode());
        Assert.True(Of(StringType.Default, true)["x"].IsNullable);
        // What tells two apart is in their text.
        TableSchema[] apart =
        [
            Of(StringType.Default), Of(Int32Type.Default), Of(Int32Type.Default, true), Of(BinaryType.Default), Of(new FixedSizeBinaryType(5)), Of(new FixedSizeBinaryType(16)), Of(new Decimal128Type(10, 2)), Of(new Decimal128Type(10, 3)),
            Of(new Time32Type(TimeUnit.Second)), Of(new Time32Type(TimeUnit.Millisecond)), Of(new TimestampType(TimeUnit.Millisecond, (string?)null)), Of(new TimestampType(TimeUnit.Millisecond, "UTC")),
            Of(new TimestampType(TimeUnit.Millisecond, "Asia/Tokyo")), Of(new ListType(new Field("item", UInt8Type.Default, false))), Of(new FixedSizeListType(new Field("item", UInt8Type.Default, false), 3)),
            Of(new StructType([new Field("a, b: int", Int32Type.Default, false)])), Of(new StructType([new Field("a", Int32Type.Default, false), new Field("b", Int32Type.Default, false)])),
        ];
        Assert.Equal(apart.Length, apart.Distinct().Count());
        Assert.Equal(apart.Length, apart.Select(static s => s.ToString()).Distinct().Count());
        Assert.Equal(typeof(TimeOnly), Of(new Time32Type(TimeUnit.Second))["X"].Type);
    }

    [Fact]
    public void ColumnsThatAreNeverNull_AreSaidSo_ButNotInFiles()
    {
        using DataFrame<Customer> customers = DataFrame.From(Rows.Customers);
        Query ages = customers.Sql("SELECT Age, count(*) AS n, max(Id) AS last, max(Id) + max(Age) AS most FROM self GROUP BY Age");
        const string Columns = """
            Age   int?
            n     long
            last  int
            most  int?
            """;
        Assert.Equal(Columns, ages.Schema.ToString());
        using DataFrame held = ages.ToDataFrame();
        Assert.Equal(ages.Schema, held.Schema);
        // A table of a query keeps what is known of it, and forgets it where a join leaves rows without a match.
        Assert.Equal("Id  int\nn   long?", customers.Sql("SELECT Id, n FROM self LEFT JOIN (SELECT Age, count(*) AS n FROM self GROUP BY Age) a ON Id = a.Age").Schema.ToString());

        // Whether a file's column may have nulls does not hang on how the query is written.
        string path = Path.GetTempFileName();
        try
        {
            ages.WriteParquet(path);
            using ParquetFile file = ParquetFile.Open(path);
            Assert.All(file.Schema.FieldsList, static f => Assert.True(f.IsNullable, f.Name));
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>The rows of a join's other side as objects: a missing one is null, in a column of ints as in the others, and a query over them knows.</summary>
    [Fact]
    public void AFrameOfMissingObjects_HasNullsInAllColumns()
    {
        using DataFrame<Customer> customers = DataFrame.From(Rows.Customers.Take(3));
        using DataFrame<Customer?> others = customers.LeftJoin(customers.Where(static c => c.Id == 1), static a => a.Id, static b => b.Id, static (a, b) => b).ToDataFrame();
        Assert.Equal([null, 1, null], others.ToList().Select(static c => c?.Id));
        Assert.Equal(1, others.Sql("SELECT count(Id) FROM self").ToList<long>()[0]);
        SqlCatalog catalog = new();
        catalog.Add("others", others.AsUntyped());
        Assert.Empty(catalog.Query("SELECT 7 AS n WHERE 5 NOT IN (SELECT Id FROM others)").ToList<int>());
    }

    [Fact]
    public void ADisposedFrame_IsReadNoMore_ButWhatSharesItsRowsIs()
    {
        DataFrame<Customer> customers = DataFrame.From(Rows.Customers);
        DataFrame untyped = customers.AsUntyped();
        IQueryable<Customer> old = customers.Where(static c => c.Id > 3);
        using IEnumerator<Customer> reading = customers.GetEnumerator(), running = old.GetEnumerator();
        Assert.True(reading.MoveNext() && running.MoveNext());
        customers.Dispose();
        customers.Dispose();
        // What was being read, or run, goes on to its end.
        Assert.True(reading.MoveNext());
        Assert.Equal(Rows.Customers[1], reading.Current);
        Assert.True(running.MoveNext());
        Assert.Equal(40, customers.RowCount);
        Assert.Throws<ObjectDisposedException>(() => customers[0]);
        Assert.Throws<ObjectDisposedException>(customers.ToList);
        Assert.Throws<ObjectDisposedException>(customers.GetEnumerator);
        Assert.Throws<ObjectDisposedException>(customers.AsUntyped);
        Assert.Throws<ObjectDisposedException>(() => old.ToList());
        Assert.Equal(Rows.Customers, untyped.As<Customer>().ToList());
        untyped.Dispose();
    }

    [Fact]
    public void AnEmptyFrame_HasItsColumns()
    {
        using DataFrame<Customer> none = DataFrame.From<Customer>([]);
        Assert.Equal((0, 4), (none.RowCount, none.ColumnCount));
        Assert.Empty(none.ToList());
        Assert.Equal(0, none.Count());
        Assert.Empty(none.AsUntyped().As<Customer>());
    }

    [Fact]
    public void GroupsAndCasts_AreRefused()
    {
        Assert.Throws<QueryRefusedException>(() => Rows.Orders.AsQuery().GroupBy(static o => o.Region).ToDataFrame());
        Assert.Throws<QueryRefusedException>(() => Rows.Orders.AsQuery().Cast<object>().ToDataFrame());
        Assert.Throws<InvalidOperationException>(() => Rows.Orders.AsQueryable().ToDataFrame());
    }

    /// <summary>A few rows that point into large buffers are copied; rows that need what they hold are kept as they are.</summary>
    [Fact]
    public void Collected_FewRowsOfLargeBuffers_HoldLittle()
    {
        string text = new('x', 1000);
        using RecordBatch large = Batch([.. Enumerable.Range(0, 40_000).Select(i => $"{i} {text}")]);
        long all = ArrowSizes.RetainedBytes(large);
        using BatchCollector some = new(), whole = new();
        some.Add(ArrowBatches.SliceShared(large.Schema, [.. large.Arrays], 100, 10));
        some.Add(ArrowBatches.SliceShared(large.Schema, [.. large.Arrays], 200, 10));
        whole.Add(ArrowBatches.SliceShared(large.Schema, [.. large.Arrays], 0, large.Length));
        RecordBatch few = Assert.Single(some.Take()), kept = Assert.Single(whole.Take());
        Assert.Equal(20, few.Length);
        Assert.Equal($"200 {text}", ((StringViewArray)few.Column(0)).GetString(10));
        Assert.InRange(ArrowSizes.RetainedBytes(few), 20_000, 100_000);
        Assert.Equal(all, ArrowSizes.RetainedBytes(kept));
        few.Dispose();
        kept.Dispose();

        static RecordBatch Batch(string[] texts)
        {
            using NativeBinaryViewBuilder builder = (NativeBinaryViewBuilder)NativeColumnBuilder.Create(StringViewType.Default);
            foreach (string one in texts) builder.AppendUtf8(one);
            return new(new Schema([new Field("text", StringViewType.Default, false)], null), [builder.ExportArray()], texts.Length);
        }
    }
}
