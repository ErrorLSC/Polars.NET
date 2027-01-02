using System.Data;
using System.Data.Common;
using Kaminari.Inazuma;
using Kaminari.Linq;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>SQL over a catalog: what may be a table, what is told when a query is made, parameters, and the ways its rows are read.</summary>
public sealed class SqlCatalogTests : IDisposable
{
    public sealed record Total(string Region, long Orders, decimal Amount);

    public sealed record Key(int Id);

    public sealed record Small(byte Id);

    public sealed record Snake(int CustomerId, string? FullName);

    public enum Size { Small, Large }

    public sealed record Sized(int Id, Size Size);

    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-sql").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private string Write<T>(string format, T[] rows)
    {
        string path = Path.Combine(_directory, $"{Guid.NewGuid():N}.{format}");
        ScannedRows.Write(format, path, rows);
        return path;
    }

    private static SqlCatalog Catalog()
    {
        SqlCatalog catalog = new();
        catalog.Add("orders", Rows.Orders.AsQuery());
        catalog.Add("customers", Rows.Customers.AsQuery());
        return catalog;
    }

    /// <summary>Each of the queries reads the one before twice: 2^40 ways lead to the table.</summary>
    [Fact]
    public void AQueryOfQueriesOfQueries_IsPlannedSoon()
    {
        SqlCatalog catalog = Catalog();
        catalog.Add("q0", catalog.Query("SELECT Id FROM customers"));
        for (int i = 0; i < 40; i++) catalog.Add($"q{i + 1}", catalog.Query("SELECT a.Id FROM q a JOIN q b ON a.Id = b.Id".Replace("q ", $"q{i} ")));
        long begun = System.Diagnostics.Stopwatch.GetTimestamp();
        Assert.Equal(Rows.Customers.Select(static c => c.Id).Order(), catalog.Query("SELECT Id FROM q40 ORDER BY Id").As<Key>().ToList().Select(static k => k.Id));
        Assert.InRange(System.Diagnostics.Stopwatch.GetElapsedTime(begun).TotalSeconds, 0, 10);
    }

    /// <summary>A table's name alone is its row, a struct of its columns, as DuckDB has it; a column of the name comes first.</summary>
    [Fact]
    public void ATablesName_IsItsRow()
    {
        SqlCatalog catalog = new();
        catalog.Add("a", catalog.Query("SELECT * FROM (VALUES (1, 'x'), (2, 'y'), (2, 'z')) t(id, \"Name\")"));
        catalog.Add("b", catalog.Query("SELECT * FROM (VALUES (1, 10), (3, 30)) t(id, v)"));
        catalog.Add("w", catalog.Query("SELECT 5 AS w, 6 AS z"));
        Assert.Equal(["[2, \"z\"]", "[2, \"y\"]", "[1, \"x\"]"], Texts("SELECT a FROM a ORDER BY a DESC"));
        Assert.Equal(["[1, 10]", "[null, null]", "[null, null]"], Texts("SELECT b FROM a LEFT JOIN b ON a.id = b.id WHERE b IS NOT NULL ORDER BY a.id, \"Name\""));
        Assert.Equal([(1, "x")], catalog.Query("SELECT q.r.k, q.r.\"Name\" FROM (SELECT X AS r FROM a x(k) LIMIT 1) q").ToList<(int, string)>());
        Assert.Equal([5], catalog.Query("SELECT w FROM w").ToList<int>());
        Assert.Equal([3], catalog.Query("SELECT count(DISTINCT a) FROM a").ToList<long>());
        Assert.Equal([1, 1, 1], catalog.Query("SELECT count(*) FROM a GROUP BY a ORDER BY a").ToList<long>());
        Assert.Equal([3, 1], catalog.Query("SELECT len(list(b)) FROM a LEFT JOIN b ON a.id = b.id UNION ALL SELECT count(*) FROM a WHERE a = {'id': 1, 'Name': 'x'} ORDER BY 1 DESC").ToList<long>());
        Assert.Equal([10, null, null], catalog.Query("SELECT (SELECT max(b.v) FROM b WHERE b.id = a.id AND a IS NOT NULL) FROM a ORDER BY a.id, \"Name\"").ToList<int?>());
        Assert.Equal("The column a.Name must appear in GROUP BY or be used in an aggregate function", Assert.Throws<SqlException>(() => catalog.Query("SELECT id, a FROM a GROUP BY id")).Reason);
        Assert.Equal("Unknown column b", Assert.Throws<SqlException>(() => catalog.Query("SELECT b FROM a SEMI JOIN b USING (id)")).Reason);

        List<string> Texts(string sql)
        {
            using DbDataReader reader = catalog.Query(sql).ToDataReader();
            List<string> texts = [];
            while (reader.Read()) texts.Add(ShapeText.Of((object?[])[reader.GetValue(0)], true)[0]);
            return texts;
        }
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("csv")]
    [InlineData("json")]
    [InlineData("ipc")]
    [InlineData("orc")]
    [InlineData("avro")]
    public async Task FilesOfEveryFormat_AreTables_WithoutARowType(string format)
    {
        string path = Write(format, Rows.Customers);
        int[] expected = [.. Rows.Customers.Where(static c => c.Age > 40).Select(static c => c.Id)];
        foreach (Query files in (Query[])[Scan(), await ScanAsync()])
        {
            SqlCatalog catalog = new();
            catalog.Add("c", files);
            Assert.Equal(expected, catalog.Query("SELECT Id FROM c WHERE Age > 40 ORDER BY Id").ToList<int>());
            Assert.Equal(Rows.Customers, files.ToList<Customer>());
        }

        Query Scan() => format switch
        {
            "parquet" => Query.ScanParquet(path),
            "csv" => Query.ScanCsv(path),
            "json" => Query.ScanJson(path),
            "ipc" => Query.ScanIpc(path),
            "orc" => Query.ScanOrc(path),
            _ => Query.ScanAvro(path),
        };

        Task<Query> ScanAsync() => format switch
        {
            "parquet" => Query.ScanParquetAsync(path),
            "csv" => Query.ScanCsvAsync(path),
            "json" => Query.ScanJsonAsync(path),
            "ipc" => Query.ScanIpcAsync(path),
            "orc" => Query.ScanOrcAsync(path),
            _ => Query.ScanAvroAsync(path),
        };
    }

    [Fact]
    public async Task AQuery_GivesItsRows_AsObjects()
    {
        Query query = Catalog().Query("SELECT region, count(*) AS orders, sum(amount) AS amount FROM orders GROUP BY region ORDER BY region");
        Total[] expected = [.. Rows.Orders.GroupBy(static o => o.Region).OrderBy(static g => g.Key, StringComparer.Ordinal).Select(static g => new Total(g.Key, g.Count(), g.Sum(static o => o.Amount)))];
        Assert.Equal(expected, query.ToList<Total>());
        Assert.Equal(expected, await query.ToListAsync<Total>());
        Assert.Equal(expected, query.ToList<Total>()); // it runs as often as it is asked
        Assert.Equal(["region", "orders", "amount"], query.Schema.Select(static f => f.Name));
    }

    /// <summary>What follows in LINQ is one plan with the text: the filter stands in the scan of the files, below the grouping.</summary>
    [Fact]
    public void LinqGoesOn_AndItsFiltersReachTheFiles()
    {
        SqlCatalog catalog = new();
        catalog.Add("orders", Query.ScanParquet(Write("parquet", Rows.Orders)));
        Query<Total> totals = catalog.Query("SELECT Region, count(*) AS Orders, sum(Amount) AS Amount FROM orders GROUP BY Region").As<Total>();
        IQueryable<Total> north = totals.Where(static t => t.Region == "north");
        Assert.Equal(Rows.Orders.Count(static o => o.Region == "north"), Assert.Single(north.ToList()).Orders);
        string plan = ((Query<Total>)north).Plan;
        Assert.True(plan.IndexOf("Filter", StringComparison.Ordinal) > plan.IndexOf("Group", StringComparison.Ordinal), plan);
        Assert.Equal(5, totals.Count());
    }

    /// <summary>Two texts whose columns are alike are two queries: a plan kept for one is not the other's. One of no table at all is such a text too.</summary>
    [Fact]
    public void QueriesOfTheSameColumns_AreNotTakenForEachOther()
    {
        SqlCatalog catalog = Catalog();
        for (int run = 0; run < 4; run++)
        {
            foreach (int n in (int[])[1, 2, 3])
            {
                Assert.Equal([n], catalog.Query($"SELECT {n} AS Id").As<Key>().Where(static k => k.Id > 0).Select(static k => k.Id).ToList());
                Assert.Equal([n], catalog.Query($"SELECT Id FROM orders WHERE Id = {n}").As<Key>().Where(static k => k.Id > 0).Select(static k => k.Id).ToList());
            }
        }
    }

    [Fact]
    public void LinqQueries_AreViews()
    {
        SqlCatalog catalog = Catalog();
        catalog.Add("paid", Rows.Orders.AsQuery().Where(static o => o.Paid).Select(static o => new { o.Id, o.Customer, Twice = o.Quantity * 2 }));
        catalog.Add("ids", ((int[])[3, 5, 8]).AsQuery());
        catalog.Add("cities", Rows.Customers.AsQuery().GroupBy(static c => c.City).Select(static g => new { City = g.Key, Many = g.Count() }));
        Assert.Equal(Rows.Orders.Where(static o => o.Paid).Sum(static o => o.Quantity * 2), catalog.Query("SELECT sum(twice) FROM paid").ToList<long>()[0]);
        Assert.Equal([3, 5, 8], catalog.Query("SELECT id FROM orders WHERE id IN (SELECT value FROM ids) ORDER BY id").ToList<int>());
        Assert.Equal(Rows.Customers.GroupBy(static c => c.City).Count(), catalog.Query("SELECT * FROM cities").ToList<(string?, int)>().Count);
    }

    /// <summary>
    /// A view read at several places, one that reads itself through another, and columns of one name in the text within and the text around: each finds its own.
    /// </summary>
    [Fact]
    public void Views_OfViews_AndTheSameOneTwice()
    {
        SqlCatalog catalog = Catalog();
        catalog.Add("spent", catalog.Query("WITH o AS (SELECT customer, amount FROM orders) SELECT a.customer, sum(a.amount) AS amount FROM o AS a WHERE a.customer IN (SELECT customer FROM o WHERE amount > 500) GROUP BY a.customer"));
        catalog.Add("named", catalog.Query("SELECT c.id AS customer, c.name, s.amount FROM customers c LEFT JOIN spent s ON s.customer = c.id"));
        List<(int, decimal)> actual = catalog.Query("""
            WITH s AS (SELECT * FROM spent)
            SELECT n.customer, n.amount + s.amount AS amount FROM named n JOIN s ON s.customer = n.customer JOIN spent t ON t.customer = s.customer AND t.amount = n.amount
            WHERE n.amount > (SELECT avg(amount) FROM spent) ORDER BY customer
            """).ToList<(int, decimal)>();
        var spent = Rows.Orders.GroupBy(static o => o.Customer).Where(static g => g.Any(static o => o.Amount > 500)).ToDictionary(static g => g.Key, static g => g.Sum(static o => o.Amount));
        decimal mean = spent.Values.Average();
        Assert.Equal(Rows.Customers.Where(c => spent.TryGetValue(c.Id, out decimal a) && a > mean).Select(c => (c.Id, spent[c.Id] * 2)), actual);
        Assert.NotEmpty(actual);
    }

    [Fact]
    public void Parameters_AreValuesWhereTheirNamesStand()
    {
        SqlCatalog catalog = Catalog();
        DateOnly day = new(2024, 3, 1);
        DateTime at = new(2024, 6, 1, 12, 0, 0);
        Assert.Equal(Rows.Orders.Where(o => o.Day >= day && o.At < at && o.Region == "it's" || o.Amount > 990.5m && o.Paid).Select(static o => o.Id),
            catalog.Query("SELECT id FROM orders WHERE day >= @day AND at <@at AND region = @region OR amount > @Amount AND paid = @paid ORDER BY id",
                ("day", day), ("at", at), ("region", "it's"), ("@amount", 990.5m), ("paid", true)).ToList<int>());
        Assert.Equal(Rows.Orders.Skip(7).Take(3).Select(static o => o.Id), catalog.Query("SELECT id FROM orders ORDER BY id LIMIT @n OFFSET @skip", ("n", 3), ("skip", 7L)).ToList<int>());
        Assert.Equal(Rows.Orders.Where(static o => o.Item!?.StartsWith('b') == true).Select(static o => o.Id), catalog.Query("SELECT id FROM orders WHERE item LIKE @like ORDER BY id", ("like", "b%")).ToList<int>());
        Assert.Equal([5, 5], catalog.Query("SELECT @n UNION ALL SELECT coalesce(@none, @n)", ("n", 5), ("none", null)).ToList<int>());
        Assert.Equal([-2.5], catalog.Query("SELECT -@x", ("x", 2.5)).ToList<double>());
        Assert.Equal([0.05m], catalog.Query("SELECT @x", ("x", 0.05m)).ToList<decimal>());
        Assert.Equal([long.MinValue], catalog.Query("SELECT @x", ("x", long.MinValue)).ToList<long>());
        // A text is a value, whatever it says.
        Assert.Empty(catalog.Query("SELECT id FROM orders WHERE region = @r", ("r", "north' OR 1 = 1 --")).ToList<int>());
        // The operator that asks whether a list holds another has a space behind it.
        Assert.Equal([true], catalog.Query("SELECT a <@ b FROM (SELECT [1] AS a, [1, 2] AS b)").ToList<bool>());
    }

    [Fact]
    public void WhatIsWrong_IsToldWhereItIsSaid()
    {
        SqlCatalog catalog = Catalog();
        Assert.Contains("@low", Assert.Throws<SqlException>(() => catalog.Query("SELECT id FROM orders WHERE id > @low")).Message);
        Assert.Contains("@high", Assert.Throws<SqlException>(() => catalog.Query("SELECT id FROM orders WHERE id > @low", ("high", 1))).Message);
        Assert.Contains("@high", Assert.Throws<ArgumentException>(() => catalog.Query("SELECT id FROM orders", ("high", 1))).Message);
        Assert.Contains("twice", Assert.Throws<ArgumentException>(() => catalog.Query("SELECT @a", ("a", 1), ("A", 1))).Message);
        Assert.Contains("customers", Assert.Throws<SqlException>(() => catalog.Query("SELECT * FROM customer")).Message);
        Assert.Throws<SqlException>(() => catalog.Query("SELECT id FROM orders LIMIT @n", ("n", -1)));
        Assert.Throws<ArgumentException>(() => catalog.Add("Orders", Rows.Orders.AsQuery()));
        Assert.Throws<ArgumentException>(() => catalog.Add("other", Rows.Orders.AsQueryable()));

        Query ids = catalog.Query("SELECT id, amount FROM orders");
        Assert.Contains("'Region'", Assert.Throws<ArgumentException>(() => ids.As<Total>()).Message);
        Assert.Contains("rows of the query have 2 columns", Assert.Throws<ArgumentException>(() => ids.ToList<int>()).Message);
        Assert.Throws<ArgumentException>(() => catalog.Query("SELECT region AS id FROM orders").As<Key>());
        Assert.Throws<OverflowException>(() => ids.ToList<Small>());
        Assert.Contains("3 items", Assert.Throws<ArgumentException>(() => ids.ToList<(int, decimal, int)>()).Message);
    }

    [Fact]
    public void AQuery_ReadsTheTablesThereAre_EachTimeItRuns()
    {
        SqlCatalog catalog = Catalog();
        Query before = catalog.Query("SELECT count(*) FROM orders");
        Assert.True(catalog.Remove("ORDERS"));
        Assert.False(catalog.Remove("orders"));
        Assert.Throws<SqlException>(() => catalog.Query("SELECT count(*) FROM orders"));
        Assert.StartsWith("Unknown table orders", Assert.Throws<SqlException>(() => before.ToList<long>()).Reason);
        catalog.Add("orders", Rows.Orders.Take(3).AsQuery());
        Assert.Equal([3L], before.ToList<long>());
        Assert.Equal([3L], catalog.Query("SELECT count(*) FROM orders").ToList<long>());
    }

    [Fact]
    public void Members_FindTheirColumns_AsThoseOfFilesDo()
    {
        SqlCatalog catalog = Catalog();
        Assert.Equal(Rows.Customers.Select(static c => new Snake(c.Id, c.Name)), catalog.Query("SELECT CAST(id AS BIGINT) AS customer_id, name AS full_name, age FROM customers ORDER BY id").ToList<Snake>());
        Sized[] sized = [new(1, Size.Large), new(2, Size.Small)];
        catalog.Add("sized", sized.AsQuery());
        Assert.Equal(sized, catalog.Query("SELECT * FROM sized").ToList<Sized>());
        // In SQL an enum is the names of its members.
        Assert.Equal(["LARGE!"], catalog.Query("SELECT upper(Size) || '!' FROM sized WHERE Size = 'Large' AND Size <> 'Small' AND Size IN ('Large', 'None') AND Size LIKE 'L%'").ToList<string>());
        Assert.Equal(["Small"], catalog.Query("SELECT max(Size) FROM sized UNION ALL SELECT CASE WHEN Id = 1 THEN Size ELSE 'none' END FROM sized WHERE Size > 'M' AND Id = 1").ToList<string>());
        Assert.Equal([1], catalog.Query("SELECT * FROM sized").As<Sized>().Where(static s => s.Size == Size.Large).Select(static s => s.Id).ToList());
    }

    public sealed record Shop(int ShopId, string ShopName);

    /// <summary>The columns of a LINQ query are its members: SQL finds them with underscores, behind every name that is written so.</summary>
    [Fact]
    public void Names_AreFoundButForUnderscores_AtLast()
    {
        SqlCatalog catalog = Catalog();
        catalog.Add("shops", ((Shop[])[new(1, "a"), new(2, "b"), new(3, "a")]).AsQuery().Where(static s => s.ShopId < 9));
        Assert.Equal([("a", 2L), ("b", 1L)], catalog.Query("SELECT shop_name, count(shop_id) FROM shops s WHERE s.shop_id > 0 GROUP BY shop_name ORDER BY shop_name").ToList<(string, long)>());
        Assert.Equal([2], catalog.Query("SELECT shop_id FROM shops JOIN (SELECT 2 AS shop_id) t USING (shop_id)").ToList<int>());
        // A SELECT item of the very name comes first, and so does a column of a query around.
        Assert.Equal([0, 1], catalog.Query("SELECT shop_id % 2 AS shop_id FROM shops GROUP BY shop_id ORDER BY shop_id").ToList<int>());
        Assert.Equal([7], catalog.Query("SELECT x FROM (SELECT 7 AS x, 7 AS shop_id) o WHERE EXISTS (SELECT 1 FROM shops WHERE shop_id = 7)").ToList<int>());
        // Quoted it is exact, and of two that are alike neither is meant.
        Assert.Throws<SqlException>(() => catalog.Query("SELECT \"shop_id\" FROM shops"));
        Assert.Contains("Unknown column", Assert.Throws<SqlException>(() => catalog.Query("SELECT shop_id FROM (SELECT 1 AS shopid, 2 AS shopid_)")).Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADataReader_ReadsTheRows(bool async)
    {
        Query query = Catalog().Query("SELECT id, item, amount, day, at FROM orders ORDER BY id");
        await using DbDataReader reader = async ? await query.ToDataReaderAsync() : query.ToDataReader();
        Assert.Equal(5, reader.FieldCount);
        Assert.True(reader.HasRows);
        List<(int, string?, decimal, DateOnly, DateTime)> read = [];
        while (async ? await reader.ReadAsync() : reader.Read())
            read.Add((reader.GetInt32(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetDecimal(2), reader.GetFieldValue<DateOnly>(3), reader.GetDateTime(4)));
        Assert.Equal(Rows.Orders.Select(static o => (o.Id, o.Item, o.Amount, o.Day, o.At)), read);
        Assert.False(reader.Read());
    }

    [Fact]
    public async Task ADataReader_OfNoRows_HasItsColumns()
    {
        Query query = Catalog().Query("SELECT id, item FROM orders WHERE id < 0");
        await using (DbDataReader reader = await query.ToDataReaderAsync())
        {
            Assert.Equal(["id", "item"], Enumerable.Range(0, reader.FieldCount).Select(reader.GetName));
            Assert.Equal(typeof(string), reader.GetFieldType(1));
            Assert.False(reader.HasRows);
            Assert.False(await reader.ReadAsync());
        }
        using DbDataReader again = query.ToDataReader();
        DataTable table = new();
        table.Load(again);
        Assert.Equal(2, table.Columns.Count);
        using DbDataReader left = Catalog().Query("SELECT id FROM orders").ToDataReader(); // given up at the first row
        Assert.True(left.Read());
    }

    [Fact]
    public async Task ACancelledQuery_IsNotRun()
    {
        Query query = Catalog().Query("SELECT id FROM orders");
        CancellationToken cancelled = new(true);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => query.ToListAsync<int>(cancelled));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => query.ToDataReaderAsync(cancelled));
    }

    /// <summary>The order said is believed: rows said to be sorted that are not come as they are, which tells that no one sorted them.</summary>
    [Fact]
    public void AnOrderSaidInSql_IsBelieved()
    {
        string path = Write("csv", (Customer[])[Rows.Customers[2], Rows.Customers[1], Rows.Customers[3]]);
        SqlCatalog catalog = new();
        catalog.Add("sorted", Query.ScanCsv(path, sortedBy: "id"));
        catalog.Add("turned", Query.ScanCsv(path, sortedBy: "Name DESC, \"Id\""));
        Assert.Equal([2, 1, 3], catalog.Query("SELECT id FROM sorted ORDER BY id").ToList<int>());
        Assert.Equal([2, 1, 3], catalog.Query("SELECT id FROM turned ORDER BY name DESC").ToList<int>());
        Assert.Equal([1, 2, 3], catalog.Query("SELECT id FROM turned ORDER BY id").ToList<int>());
        Assert.Contains("Did you mean", Assert.Throws<SqlException>(() => Query.ScanCsv(path, sortedBy: "Nam")).Message);
        Assert.Throws<SqlException>(() => Query.ScanCsv(path, sortedBy: "Id + 1"));
        Assert.Throws<SqlException>(() => Query.ScanCsv(path, sortedBy: "Id LIMIT 3"));
    }

    /// <summary>What the text alone gives and what it gives as rows of a type is made by the same passes.</summary>
    [Fact]
    public void AViewReadTwice_IsWorkedOutOnce()
    {
        SqlCatalog catalog = Catalog();
        catalog.Add("spent", catalog.Query("SELECT customer, sum(amount) AS amount FROM orders GROUP BY customer"));
        Query query = catalog.Query("SELECT a.customer FROM spent a JOIN spent b ON a.amount = b.amount AND a.customer = b.customer");
        var (plan, _) = SqlFrontend.Optimize(query.Table, EngineBackend.Instance);
        Assert.Contains("Shared", IrOps.Format(plan));
        Assert.Equal(Rows.Orders.Select(static o => o.Customer).Distinct().Count(), query.ToList<int>().Count);
    }

    /// <summary>A query's own ORDER BY says the order of its rows, in parentheses too; without one they come in any, though steps of LINQ over it keep the order they always have.</summary>
    [Theory]
    [InlineData("SELECT o.id FROM orders o JOIN orders p ON o.id = p.id", false)]
    [InlineData("SELECT id FROM (SELECT id FROM orders ORDER BY id DESC) t", false)]
    [InlineData("SELECT o.id FROM orders o JOIN orders p ON o.id = p.id ORDER BY o.id DESC", true)]
    [InlineData("(SELECT id FROM orders ORDER BY id DESC)", true)]
    [InlineData("SELECT id FROM orders UNION SELECT id FROM orders ORDER BY id DESC", true)]
    public void RowsComeInTheOrderAQuerySays(string sql, bool isOrdered)
    {
        Query query = Catalog().Query(sql);
        Assert.Equal(!isOrdered, query.Table.InAnyOrder);
        int[] ids = [.. Rows.Orders.Select(static o => o.Id).OrderDescending()];
        using DataFrame frame = query.ToDataFrame();
        List<int> read = frame.AsQuery().ToList<int>();
        Assert.Equal(ids, isOrdered ? read : read.OrderDescending());
        var (plan, _) = SqlFrontend.Optimize(query.Table, EngineBackend.Instance);
        Assert.Equal(isOrdered, IrOps.Format(plan).Contains("Sort"));
    }

    /// <summary>Rows an ORDER BY leaves tied come in any order, so the joins beneath it keep none.</summary>
    [Fact]
    public void RowsAnOrderByLeavesTied_ComeInAnyOrder()
    {
        Query query = Catalog().Query("SELECT o.id FROM orders o JOIN orders p ON o.id = p.id ORDER BY o.customer");
        var (plan, _) = SqlFrontend.Optimize(query.Table, EngineBackend.Instance);
        Assert.Contains("unordered", IrOps.Format(plan));
    }
}
