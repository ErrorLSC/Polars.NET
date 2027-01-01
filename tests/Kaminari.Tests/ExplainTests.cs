using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Plans as text: what each says of the tables, and what is left out of it.</summary>
public sealed class ExplainTests : IDisposable
{
    private sealed record Sale(int Id, int ShopId, double Amount);

    private sealed record Shop(int Id, string City);

    private readonly SqlCatalog _catalog = new() { AllowFileReads = true };
    private readonly string _directory = Directory.CreateTempSubdirectory("explain").FullName;

    public ExplainTests()
    {
        string sales = Path.Combine(_directory, "sales.parquet");
        ((Sale[])[new(1, 1, 2), new(2, 1, 3), new(3, 2, 4)]).AsQuery().WriteParquet(sales);
        _catalog.Add("sales", Query.ScanParquet(sales));
        _catalog.ExecuteAll("CREATE TABLE made (id INTEGER, city VARCHAR); INSERT INTO made VALUES (1, 'a'), (2, 'b'); ALTER TABLE made RENAME TO shops");
    }

    public void Dispose()
    {
        _catalog.Dispose();
        Directory.Delete(_directory, true);
    }

    private string Explained(string sql) => string.Join('\n', _catalog.Query("EXPLAIN " + sql).ToList<string>());

    [Fact]
    public void AQuery_NamesWhatIsReadOfEachTable()
    {
        const string sql = "SELECT s.city AS town, sum(a.Amount) AS total FROM sales a JOIN shops s ON a.ShopId = s.id WHERE a.Id >= 2 GROUP BY s.city ORDER BY total DESC LIMIT 5";
        const string plan = """
            Limit 5
            └── Sort by total DESC
                └── Group by town = city: total = sum(Amount)
                    └── Inner join on id = ShopId
                        ├── Scan shops (memory, 2 rows): id, city
                        └── Scan sales (Parquet, 3 rows): ShopId, Amount
                              filtered as it is read: Id >= 2
            """;
        Assert.Equal(plan, Explained(sql));
        Assert.Equal(plan, _catalog.Query(sql).Explain());
    }

    [Fact]
    public void ALinqQuery_IsToldAlike()
    {
        IQueryable<Sale> sales = Query.ScanParquet<Sale>(Path.Combine(_directory, "sales.parquet"));
        Assert.Equal("""
            Group by City: Total = sum(Amount)
            └── Inner join on ShopId = Id
                ├── Scan sales (Parquet, 3 rows): ShopId, Amount
                │     filtered as it is read: Id >= 2
                └── Scan Shop (memory, ~2 rows): Id, City
            """, sales.Where(s => s.Id >= 2).Join(((Shop[])[new(1, "a"), new(2, "b")]).AsQuery(), s => s.ShopId, s => s.Id, (a, b) => new { a.Amount, b.City })
                .GroupBy(x => x.City).Select(g => new { City = g.Key, Total = g.Sum(x => x.Amount) }).Explain());
        // (Elements made of the rows: the plan is that of the rows.)
        Assert.StartsWith("Group by Key = ShopId: ", sales.GroupBy(s => s.ShopId).Explain());
        Assert.Equal("Scan sales (Parquet, 3 rows): Id, ShopId, Amount", sales.Chunk(2).Explain());
        Assert.Throws<InvalidOperationException>(() => ((int[])[1]).AsQueryable().Explain());
    }

    [Theory]
    // What is left for the engine; with the parentheses it needs.
    [InlineData("SELECT id FROM shops WHERE (id + 1) * 2 > 3 OR (id = 1 AND city IS NULL)", """
        Filter: (id + 1) * 2 > 3 OR id = 1 AND city IS NULL
        └── Scan shops (memory, 2 rows): id, city
        """)]
    // No column is read.
    [InlineData("SELECT count(*) AS n FROM sales", """
        Columns: n = count(*)
        └── Scan sales (Parquet, 3 rows): no column, its rows are counted
        """)]
    // Columns of one name, in any case, are told apart.
    [InlineData("SELECT shops.id FROM sales JOIN shops ON ShopId = shops.id WHERE shops.id + sales.Id > 2", """
        Filter: shops.id + sales.Id > 2
        └── Inner join on id = ShopId
            ├── Scan shops (memory, 2 rows): id
            └── Scan sales (Parquet, 3 rows): Id, ShopId
        """)]
    [InlineData("SELECT a.city FROM shops a JOIN shops b ON a.id = b.id WHERE a.city <> b.city", """
        Filter: city#1 <> city#2
        └── Inner join on id#1 = id#2
            ├── Names: id#1 = id, city#1 = city
            │   └── Scan shops (memory, 2 rows): id, city
            └── Names: id#2 = id, city#2 = city
                └── Scan shops (memory, 2 rows): id, city
        """)]
    // Unions within one another are one.
    [InlineData("SELECT id FROM shops UNION ALL SELECT Id FROM sales UNION ALL SELECT 1", """
        Union all
        ├── Scan shops (memory, 2 rows): id
        ├── Scan sales (Parquet, 3 rows): Id
        └── Columns: id = 1
            └── One row
        """)]
    // What is read twice is worked out once.
    [InlineData("WITH x AS (SELECT city, count(*) AS n FROM shops GROUP BY city) SELECT a.n FROM x a JOIN x b ON a.n = b.n", """
        Inner join on n#1 = n#2
        ├── Step 1, worked out once
        │   └── Names: n#1 = n
        │       └── Group by city: n = count(*)
        │           └── Scan shops (memory, 2 rows): city
        └── Names: n#2 = n#1
            └── The rows of step 1 again
        """)]
    // A table that is plans itself.
    [InlineData("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r", """
        Scan r (recursive): n
        ├── the first rows
        │   └── Columns: n = 1
        │       └── One row
        └── then, until no rows come, of the rows before
            └── Columns: n = n + 1
                └── Filter: n < 3
                    └── Scan r (the rows before, ~1000 rows): n
        """)]
    public void AStep_SaysWhatItDoes(string sql, string plan) => Assert.Equal(plan, Explained(sql));

    [Theory]
    [InlineData("INSERT INTO shops SELECT Id, 'x' FROM sales", "Insert into shops")]
    [InlineData("UPDATE shops SET city = 'x' WHERE id = 1", "Update shops")]
    [InlineData("DELETE FROM shops WHERE id = 1", "Delete from shops")]
    [InlineData("TRUNCATE shops", "Delete from shops: no rows are read")]
    [InlineData("MERGE INTO shops USING sales s ON shops.id = s.Id WHEN MATCHED THEN DELETE", "Merge into shops")]
    [InlineData("CREATE TABLE u AS SELECT 1 AS a", "Create table u")]
    [InlineData("COPY shops TO 'never.csv'", "Copy to files")]
    public void AStatement_IsExplained_NotRun(string sql, string first)
    {
        Assert.Equal(first, Explained(sql).Split('\n')[0]);
        Assert.Equal(["sales", "shops"], _catalog.Query("SHOW TABLES").ToList<Table>().Select(static t => t.Name));
        Assert.Equal(["a", "b"], _catalog.Query("SELECT city FROM shops ORDER BY id").ToList<string>());
        Assert.False(File.Exists("never.csv"));
    }

    private sealed record Table(string Name);

    [Theory]
    [InlineData("DROP TABLE shops", "This statement works out no rows, and has no plan")]
    [InlineData("CREATE VIEW v AS SELECT 1", "A view has no plan of its own: it is planned with the query that reads it")]
    [InlineData("ANALYZE SELECT 1", "EXPLAIN ANALYZE is not supported: no times are taken of a plan's steps")]
    [InlineData("SHOW TABLES", "SHOW has no plan")]
    public void WhatHasNoPlan_IsRefused(string sql, string reason) => Assert.Equal(reason, Assert.Throws<SqlException>(() => Explained(sql)).Reason);
}
