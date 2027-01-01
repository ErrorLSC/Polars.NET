using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using Kaminari.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Catalogs added to a catalog, whose tables are named behind their name: a directory of Delta tables, and another SqlCatalog.</summary>
public sealed class LakehouseTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-lake").FullName;
    private readonly SqlCatalog _catalog = new();

    public void Dispose()
    {
        _catalog.Dispose();
        Directory.Delete(_directory, recursive: true);
    }

    private sealed record Id(long id);

    private void Write(string table, int version, long id)
    {
        string path = Path.Combine(_directory, table);
        if (version == 0)
        {
            string schema = ("""{"type":"struct","fields":[""" + DeltaScanTests.Column("id", "long") + "]}").Replace("\"", "\\\"", StringComparison.Ordinal);
            DeltaScanTests.Commit(path, 0, """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""",
                $$$"""{"metaData":{"id":"{{{table}}}","format":{"provider":"parquet","options":{}},"schemaString":"{{{schema}}}","partitionColumns":[],"configuration":{} } }""");
        }
        DeltaScanTests.Commit(path, version + 1, DeltaScanTests.Add<Id>(path, $"{version}.parquet", [new(id)]));
    }

    private SqlCatalog Lake()
    {
        _catalog.Add("lake", Lakehouse.Delta(_directory));
        return _catalog;
    }

    private static (string Reason, string Hint) Refused(Func<object> read)
    {
        SqlException e = Assert.Throws<SqlException>(read);
        return (e.Reason, e.Suggestion?.Value ?? "");
    }

    // ---- names

    /// <summary>What a name means with lake.sales in FROM: null where it is refused as ambiguous. (As DuckDB 2.0.1 has it, but for <c>lake.sales.*</c>, which it does not read.)</summary>
    [Theory]
    [InlineData("SELECT sales.id FROM lake.sales", 1)]
    [InlineData("SELECT LAKE.Sales.id FROM lake.sales", 1)]
    [InlineData("SELECT lake.sales.s.x FROM lake.sales", 10)]
    [InlineData("SELECT lake.sales.* EXCLUDE (s) FROM lake.sales, sales", 1)]
    [InlineData("SELECT lake.sales.id FROM sales, lake.sales", 1)]
    [InlineData("SELECT sales.id FROM sales, lake.sales", null)]
    [InlineData("SELECT sales.* FROM sales, lake.sales", null)]
    [InlineData("SELECT id FROM sales, lake.sales", null)]
    [InlineData("SELECT lake.sales.id FROM lake.sales, (SELECT {'id': 7} AS sales) lake", 1)]
    [InlineData("SELECT lake.sales.id FROM (SELECT {'id': 7} AS sales) lake", 7)]
    [InlineData("WITH sales AS (SELECT 9 AS id) SELECT lake.sales.id FROM lake.sales", 1)]
    [InlineData("SELECT (SELECT max(x.id) FROM sales x WHERE x.id > lake.sales.id) FROM lake.sales", 2)]
    [InlineData("SELECT (sales).id FROM lake.sales", 1)]
    [InlineData("SELECT lake.sales.id FROM lake.sales GROUP BY sales.id", 1)]
    [InlineData("SELECT id FROM (TABLE lake.sales)", 1)]
    public void ANameOfSeveralParts_IsATableOfTheCatalog(string sql, int? expected)
    {
        using SqlCatalog lake = new();
        lake.Execute("CREATE TABLE sales AS SELECT 1 AS id, {'x': 10} AS s");
        _catalog.Execute("CREATE TABLE sales AS SELECT 2 AS id");
        _catalog.Add("lake", lake);
        if (expected is { } id) Assert.Equal([id], _catalog.Query(sql).ToList<int>());
        else Assert.Contains("ambiguous", Refused(() => _catalog.Query(sql)).Reason);
    }

    /// <summary>A name of three parts is known by its last two as well, where one table alone has them. (As DuckDB has it.)</summary>
    [Theory]
    [InlineData("SELECT gold.sales.id FROM lake.gold.sales", 1)]
    [InlineData("SELECT gold.sales.* FROM lake.gold.sales", 1)]
    [InlineData("SELECT gold.sales.id FROM lake.gold.sales, (SELECT {'id': 7} AS sales) gold", 1)]
    [InlineData("SELECT lake.gold.sales.id FROM lake.gold.sales, other.gold.sales", 1)]
    [InlineData("SELECT gold.sales.id FROM lake.gold.sales, other.gold.sales", null)]
    [InlineData("SELECT gold.sales.* FROM lake.gold.sales, other.gold.sales", null)]
    public void ANameOfThreeParts_IsKnownByItsLastTwo(string sql, int? expected)
    {
        using SqlCatalog lake = new(), other = new(), first = new(), second = new();
        first.Execute("CREATE TABLE sales AS SELECT 1 AS id");
        second.Execute("CREATE TABLE sales AS SELECT 2 AS id");
        lake.Add("gold", first);
        other.Add("gold", second);
        _catalog.Add("lake", lake);
        _catalog.Add("other", other);
        if (expected is { } id) Assert.Equal([id], _catalog.Query(sql).ToList<int>());
        else Assert.Contains("ambiguous: it could be lake.gold.sales", Refused(() => _catalog.Query(sql)).Reason);
    }

    /// <summary>A table made by SQL in another catalog has its defaults, and the same query tells of them after they were changed.</summary>
    [Fact]
    public void DescribeOfAnotherCatalogsTable_HasItsDefaults()
    {
        using SqlCatalog other = new(), inner = new();
        inner.Execute("CREATE TABLE t (id INTEGER NOT NULL, qty INTEGER DEFAULT 1)");
        other.Add("stock", inner);
        _catalog.Add("other", other);
        Query columns = _catalog.Query("DESCRIBE other.stock.t");
        Assert.Equal([("id", "INTEGER", "NO", null, null), ("qty", "INTEGER", "YES", "1", null)], columns.ToList<(string, string, string, string?, string?)>());
        inner.Execute("ALTER TABLE t ALTER COLUMN qty SET DEFAULT 2");
        Assert.Equal(["NO", "YES"], columns.ToList<(string, string, string, string?, string?)>().Select(static c => c.Item3));
        Assert.Equal("2", columns.ToList<(string, string, string, string?, string?)>()[1].Item4);
    }

    [Theory]
    [InlineData("SELECT lake.sales.id FROM lake.sales s", "No table or alias named lake", "")]
    [InlineData("SELECT 1 FROM lake.sales, LAKE.sales", "The name LAKE.sales is given to two tables", "")]
    [InlineData("SELECT 1 FROM lake", "lake is a catalog, no table", "lake.sales")]
    [InlineData("SELECT 1 FROM lak.sales", "Unknown catalog lak", "lake")]
    [InlineData("SELECT 1 FROM sales", "Unknown table sales", "lake.sales")]
    [InlineData("SELECT 1 FROM lake.sale", "Unknown table", "sales")]
    [InlineData("SELECT 1 FROM own.sales", "own is a table, no catalog", "")]
    [InlineData("SHOW TABLES FROM own", "Unknown catalog own", "")]
    public void WhatIsNoTableOfACatalog_IsNamed(string sql, string reason, string hint)
    {
        using SqlCatalog lake = new();
        lake.Execute("CREATE TABLE sales AS SELECT 1 AS id");
        _catalog.Execute("CREATE TABLE own AS SELECT 2 AS id");
        _catalog.Add("lake", lake);
        var refused = Refused(() => _catalog.Query(sql));
        Assert.Contains(reason, refused.Reason);
        Assert.Contains(hint, refused.Hint);
    }

    /// <summary>What is in an added catalog is not changed, nor is the name it was added under taken.</summary>
    [Theory]
    [InlineData("INSERT INTO lake.sales VALUES (1)")]
    [InlineData("DROP TABLE lake")]
    [InlineData("CREATE OR REPLACE TABLE lake (a INTEGER)")]
    [InlineData("CREATE VIEW IF NOT EXISTS lake AS SELECT 1 AS a")]
    [InlineData("ALTER TABLE own RENAME TO lake")]
    [InlineData("DELETE FROM lake")]
    public void AnAddedCatalog_IsNotChanged(string sql)
    {
        _catalog.Execute("CREATE TABLE own (a INTEGER)");
        Lake();
        var (reason, hint) = Refused(() => _catalog.Execute(sql));
        Assert.Contains("lake", reason);
        Assert.Contains("catalog", reason + hint);
        Assert.Equal([("lake", "CATALOG"), ("own", "TABLE")], _catalog.Query("SHOW TABLES").ToList<(string, string)>());
    }

    // ---- a directory of Delta tables

    /// <summary>Each run reads the newest versions; a table that is gone is told at its place in the text, and one made there again is read.</summary>
    [Fact]
    public async Task ALake_IsReadAsItIsThen()
    {
        Write("sales", 0, 1);
        Write("gold/shops", 0, 1);
        Lake();
        _catalog.Execute("CREATE VIEW v AS SELECT max(id) AS id FROM lake.SALES");
        Query joined = _catalog.Query("SELECT s.id, v.id FROM lake.sales s LEFT JOIN lake.gold.shops USING (id), v ORDER BY 1"), tables = _catalog.Query("SHOW TABLES FROM lake");
        Assert.Equal([(1L, 1L)], joined.ToList<(long, long)>());
        Assert.Equal([("gold.shops", "TABLE"), ("sales", "TABLE")], tables.ToList<(string, string)>());

        Write("sales", 1, 5);
        Write("more", 0, 7);
        Assert.Equal([(1L, 5L), (5L, 5L)], await joined.ToListAsync<(long, long)>());
        Assert.Equal(["gold.shops", "more", "sales"], (await tables.ToListAsync<(string, string)>()).Select(static t => t.Item1));
        Assert.Equal([7L], (await _catalog.QueryAsync("SELECT id FROM lake.more")).ToList<long>());
        _catalog.Execute("CREATE TABLE kept AS SELECT id FROM lake.more");
        Assert.Equal(1, _catalog.Execute("INSERT INTO kept SELECT * FROM lake.gold.shops"));
        Assert.Equal(2, _catalog.Execute($"COPY lake.sales TO {Path.Combine(_directory, "sales.csv")}"));
        Assert.Equal([("shops", "TABLE")], _catalog.Query("SHOW TABLES FROM lake.gold").ToList<(string, string)>());
        Assert.Equal([("id", "BIGINT", "YES", null, null)], _catalog.Query("DESCRIBE lake.sales").ToList<(string, string, string, string?, string?)>());
        Assert.Equal(["gold.shops", "more", "sales"], await Lakehouse.Delta(_directory).TableNamesAsync());

        Query sales = _catalog.Query("SELECT id\nFROM lake.sales");
        Directory.Move(Path.Combine(_directory, "sales"), Path.Combine(_directory, "away"));
        SqlException gone = await Assert.ThrowsAsync<SqlException>(() => sales.ToListAsync<long>());
        Assert.Equal(("Unknown table lake.sales", 2, 6), (gone.Reason, gone.Line, gone.Column));
        Directory.Move(Path.Combine(_directory, "away"), Path.Combine(_directory, "sales"));
        Assert.Equal([1L, 5L], (await sales.ToListAsync<long>()).Order());

        Assert.True(_catalog.Remove("LAKE"));
        Assert.Equal("Unknown catalog lake", Refused(() => sales.ToList<long>()).Reason);
    }

    [Fact]
    public void NamesInALake_AreFoundAsDirectories()
    {
        Write("sales", 0, 1);
        Write("gold/shops", 0, 2);
        Directory.CreateDirectory(Path.Combine(_directory, "empty"));
        Lake();
        foreach (var (name, reason, hint) in ((string, string, string)[])
        [
            ("lake.sale", "Unknown table lake.sale", "Did you mean lake.sales?"),
            ("lake.gold.shop", "Unknown table lake.gold.shop", "Did you mean lake.gold.shops?"),
            ("lake.\"SALES\"", "Unknown table lake.SALES", "lake.sales"),
            ("lake.gold", "lake.gold is a folder of tables", "lake.gold.shops"),
            ("lake.empty", "Unknown table lake.empty", "without a Delta table"),
            ("lake.\"gold/shops\"", "is a path", "lake.gold.sales"),
            ("lake.\"..\".x", "is a path", ""),
            ("lake.a.b.c", "nothing deeper", "Lakehouse.Delta"),
        ])
        {
            var refused = Refused(() => _catalog.Query("SELECT * FROM " + name));
            Assert.Contains(reason, refused.Reason);
            Assert.Contains(hint, refused.Hint);
        }
        Assert.Equal("lake.sales is a table", Refused(() => _catalog.Query("SHOW TABLES FROM lake.sales")).Reason);
        if (!OperatingSystem.IsLinux()) return;
        Write("Sales", 0, 3);
        Assert.Equal([1L], _catalog.Query("SELECT id FROM lake.sales").ToList<long>());
        Assert.Equal([3L], _catalog.Query("SELECT id FROM lake.\"Sales\"").ToList<long>());
        Assert.Contains("ambiguous", Refused(() => _catalog.Query("SELECT id FROM lake.SALES")).Reason);
    }

    // ---- another catalog

    /// <summary>A view of it keeps its functions and its time zone, and what becomes of its tables is seen; a lake in it is named through it.</summary>
    [Fact]
    public void AnotherCatalogsViews_AreReadAsThere()
    {
        Write("sales", 0, 4);
        using SqlCatalog tokyo = new() { TimeZone = "Asia/Tokyo" };
        tokyo.Add("lake", Lakehouse.Delta(_directory));
        tokyo.AddFunction("twice", static (long x) => 2 * x);
        tokyo.Execute("CREATE TABLE t AS SELECT 3 AS id");
        tokyo.Execute("CREATE VIEW v AS SELECT twice(id) AS n, hour(TIMESTAMPTZ '2027-01-01 00:00:00+00') AS h FROM t");
        _catalog.Add("tokyo", tokyo);
        Query rows = _catalog.Query("SELECT v.n, v.h, hour(TIMESTAMPTZ '2027-01-01 00:00:00+00'), s.id FROM tokyo.v, tokyo.lake.sales s");
        Assert.Equal([(6L, 9L, 0L, 4L)], rows.ToList<(long, long, long, long)>());
        tokyo.Execute("UPDATE t SET id = 5");
        Write("sales", 1, 8);
        Assert.Equal([(10L, 4L), (10L, 8L)], rows.ToList<(long, long, long, long)>().Select(static r => (r.Item1, r.Item4)).Order());
        Assert.Equal([("lake", "CATALOG"), ("t", "TABLE"), ("v", "VIEW")], _catalog.Query("SHOW TABLES FROM tokyo").ToList<(string, string)>());
        Assert.Equal([("sales", "TABLE")], _catalog.Query("SHOW TABLES FROM tokyo.lake").ToList<(string, string)>());

        tokyo.Execute("DROP VIEW v");
        SqlException gone = Assert.Throws<SqlException>(() => rows.ToList<(long, long, long, long)>());
        Assert.Contains("FROM tokyo.v", gone.Message);

        Assert.Throws<ArgumentException>(() => tokyo.Add("me", tokyo));
        Assert.Throws<ArgumentException>(() => tokyo.Add("outer", _catalog));
        Assert.Throws<ArgumentException>(() => tokyo.Add("T", new SqlCatalog()));
        Assert.Throws<DirectoryNotFoundException>(() => _catalog.Add("none", Lakehouse.Delta(Path.Combine(_directory, "none"))));
        Assert.Throws<NotSupportedException>(() => Lakehouse.Delta("s3://lake"));
    }
}
