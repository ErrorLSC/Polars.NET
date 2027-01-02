using System.Globalization;
using Kaminari.Inazuma;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.IR.Passes;
using Kaminari.Samidare.Sql;
using Microsoft.FSharp.Core;
using Polars.CSharp.Linq.Tests.Sql;

namespace Inazuma.Tests;

/// <summary>
/// Samidare's <c>NumberedStrings</c>: groupings by strings of small tables made by numbers give the rows they gave, DuckDB's, wherever the numbers go and
/// whichever strings are null; and only those are made so whose numbers something behind them takes, or whose strings nothing reads.
/// </summary>
public sealed class NumberedStringTests(NumberedStringTests.Data data) : IClassFixture<NumberedStringTests.Data>
{
    /// <summary>
    /// Sales of 60 items in 9 stores, whose strings repeat and are null in every combination; some sales are of an item or a store there is none of.
    /// </summary>
    public sealed class Data : IDisposable
    {
        public string Directory { get; } = System.IO.Directory.CreateTempSubdirectory("inazuma-numbers").FullName;

        internal SqlCatalog Catalog { get; } = new();

        public Data()
        {
            using (DuckDB.NET.Data.DuckDBConnection connection = new("Data Source=:memory:"))
            {
                connection.Open();
                using var command = connection.CreateCommand();
                command.CommandText = $"""
                    COPY (SELECT i::INTEGER AS i_k, CASE WHEN i % 7 <> 0 THEN 'cat' || (i % 3) END AS cat, CASE WHEN i % 5 <> 0 THEN 'brand' || (i * 7 % 4) END AS brand,
                        CASE WHEN i % 11 <> 0 THEN 'a name of more than twelve bytes ' || (i % 20) END AS name, i % 6 AS size FROM range(60) t(i)) TO '{Directory}/items.parquet' (FORMAT parquet);
                    COPY (SELECT i::INTEGER AS s_k, CASE WHEN i % 4 <> 0 THEN 'store' || (i % 3) END AS store, CASE WHEN i <> 5 AND i <> 8 THEN 'cat' || (i % 2) END AS company FROM range(9) t(i)) TO '{Directory}/stores.parquet' (FORMAT parquet);
                    COPY (SELECT (i * 31 % 64)::INTEGER AS i_ref, (i * 17 % 97 % 10)::INTEGER AS s_ref, (i * 13 % 89 % 6)::INTEGER AS month, (i % 101)::BIGINT AS v FROM range(4000) t(i)) TO '{Directory}/sales.parquet' (FORMAT parquet);
                    """;
                command.ExecuteNonQuery();
            }
            foreach (string path in System.IO.Directory.GetFiles(Directory, "*.parquet")) Catalog.Register(Path.GetFileNameWithoutExtension(path), ParquetBatchSource.Open(path));
        }

        public void Dispose() => System.IO.Directory.Delete(Directory, recursive: true);
    }

    private const string From = "FROM sales JOIN items ON i_ref = i_k JOIN stores ON s_ref = s_k";

    private const string Ranked = "WITH g AS (SELECT cat, brand, store, company, month, sum(v) AS s, rank() OVER (PARTITION BY cat, brand, store, company ORDER BY month) AS rn, "
        + "sum(sum(v)) OVER (PARTITION BY cat, brand, store, company) AS w " + From + " GROUP BY cat, brand, store, company, month) ";

    private const string Neighbours = Ranked + "SELECT a.cat, a.brand, a.store, a.company, a.month, a.s, a.w, b.s AS before FROM g a JOIN g b ON a.cat = b.cat AND a.brand = b.brand AND a.store = b.store AND a.company = b.company AND a.rn = b.rn + 1 ";

    private const string Apart = "WITH g AS (SELECT name, size, month, count(*) AS n " + From + " GROUP BY name, size, month) ";

    /// <summary>The queries, and how many numberings their plans have: of the strings of one table used together everywhere there is one.</summary>
    public static TheoryData<string, int> Numbered => new()
    {
        // TPC-DS Q47: grouped, two windows, the groups joined with themselves, sorted by the strings in their order.
        { Neighbours + "ORDER BY 1, 2, 3, 4, 5", 2 },
        { Neighbours + "ORDER BY 1, 2, 3, 4, 5 LIMIT 20", 2 },
        { Neighbours + "ORDER BY 1 DESC, 2 DESC, 3, 4, 5", 2 },
        { Neighbours + "ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS LAST, 4 NULLS LAST, 5", 2 },
        // Nulls of one table's strings at the other end than another's; the strings in another order than the keys', and another way each.
        { Neighbours + "ORDER BY 1 NULLS LAST, 2 NULLS LAST, 3 NULLS FIRST, 4 NULLS FIRST, 5", 3 },
        { Neighbours + "ORDER BY 2, 1, 3, 4, 5", 3 },
        { Neighbours + "ORDER BY 1, 2 DESC, 3, 4, 5", 3 },
        { Neighbours + "ORDER BY 1, 3, 2, 4, 5", 4 },
        // Only the windows, the null groups given out too.
        { Ranked + "SELECT * FROM g ORDER BY 1, 2, 3, 4, 5", 2 },
        { Ranked + "SELECT cat, rn, count(*) AS n, min(brand) AS least FROM g GROUP BY cat, rn ORDER BY 1, 2", 3 },
        { Ranked + "SELECT cat, brand, max(w) AS w FROM g GROUP BY cat, brand ORDER BY 1, 2", 2 },
        // The strings' values used behind the windows.
        { Ranked + "SELECT upper(cat) AS c, brand || '!' AS b, store, company, month, rn FROM g WHERE brand <> 'brand2' OR cat IS NULL ORDER BY 1, 2, 3, 4, 5", 2 },
        // Partitioned by some of the strings a table has, and by a string beside one that goes by its value.
        { "SELECT cat, brand, name, month, sum(v) AS s, rank() OVER (PARTITION BY cat, name ORDER BY sum(v), brand, month) AS r " + From + " GROUP BY cat, brand, name, month ORDER BY 1, 2, 3, 4", 3 },
        { "SELECT cat, brand, sum(v) AS s, rank() OVER (PARTITION BY brand, lower(cat) ORDER BY sum(v), cat) AS r " + From + " GROUP BY cat, brand, month ORDER BY 1, 2, 3, 4", 2 },
        { "SELECT cat, brand, month, sum(sum(v)) OVER (PARTITION BY cat, brand, month % 2) AS s " + From + " GROUP BY cat, brand, month ORDER BY 1, 2, 3", 1 },
        // TPC-DS Q67: a roll-up ranked in the groups of its first key, a level's nulls beside the strings' own.
        { "SELECT * FROM (SELECT cat, brand, name, month, store, sum(v) AS s, rank() OVER (PARTITION BY cat ORDER BY sum(v) DESC) AS r " + From + " GROUP BY ROLLUP(cat, brand, name, month, store)) WHERE r <= 40 ORDER BY 1, 2, 3, 4, 5, 6, 7", 4 },
        { "SELECT cat, brand, store, month, sum(v) AS s, count(*) OVER (PARTITION BY cat, brand) AS n " + From + " GROUP BY GROUPING SETS ((cat, brand, store, month), (cat, brand), (store), ()) ORDER BY 1, 2, 3, 4, 5", 2 },
        // Rows of a left join without a partner have the group that rows of null strings have.
        { "SELECT cat, brand, store, company, month, sum(v) AS s, rank() OVER (PARTITION BY cat, brand, store, company ORDER BY month) AS r FROM sales LEFT JOIN items ON i_ref = i_k LEFT JOIN stores ON s_ref = s_k GROUP BY cat, brand, store, company, month ORDER BY 1, 2, 3, 4, 5", 2 },
        // Joins of every kind; a null equal to a null, and not.
        { Ranked + "SELECT a.cat, a.brand, a.store, a.company, a.month, b.s FROM g a LEFT JOIN g b ON a.cat = b.cat AND a.brand = b.brand AND a.store = b.store AND a.company = b.company AND a.rn = b.rn + 1 ORDER BY 1, 2, 3, 4, 5", 2 },
        { Ranked + "SELECT a.cat, a.brand, a.month, b.cat AS cat2, b.brand AS brand2, b.month AS month2 FROM (SELECT * FROM g WHERE rn < 3) a FULL JOIN (SELECT * FROM g WHERE rn > 1) b ON a.cat = b.cat AND a.brand = b.brand AND a.store = b.store AND a.company = b.company AND a.rn = b.rn ORDER BY 1, 2, 3, 4, 5, 6", 2 },
        { Ranked + "SELECT cat, brand, store, company, month FROM g a WHERE EXISTS (SELECT 1 FROM g b WHERE a.cat = b.cat AND a.brand = b.brand AND a.store = b.store AND a.company = b.company AND b.rn = a.rn + 2) ORDER BY 1, 2, 3, 4, 5", 2 },
        { Ranked + "SELECT cat, brand, store, company, month FROM g a WHERE NOT EXISTS (SELECT 1 FROM g b WHERE a.cat = b.cat AND a.brand = b.brand AND a.store = b.store AND a.company = b.company AND b.rn = a.rn + 2) ORDER BY 1, 2, 3, 4, 5", 2 },
        { Ranked + "SELECT a.cat, a.brand, a.store, a.company, a.month, b.s FROM g a JOIN g b ON a.cat IS NOT DISTINCT FROM b.cat AND a.brand IS NOT DISTINCT FROM b.brand AND a.store IS NOT DISTINCT FROM b.store AND a.company IS NOT DISTINCT FROM b.company AND a.rn IS NOT DISTINCT FROM b.rn ORDER BY 1, 2, 3, 4, 5", 2 },
        // Joined by some of the strings, and by strings of two numbers, which only their values compare.
        { Ranked + "SELECT a.cat, a.brand, a.month, b.brand AS other, b.s FROM g a JOIN g b ON a.cat = b.cat AND a.store = b.store AND a.company = b.company AND a.rn = b.rn WHERE a.month = 1 ORDER BY 1, 2, 3, 4, 5", 3 },
        { Ranked + "SELECT a.cat, a.store, a.month, b.brand, b.s, b.month AS m2 FROM g a JOIN g b ON a.cat = b.company AND a.rn = b.rn WHERE a.month = 1 ORDER BY 1, 2, 3, 4, 5, 6", 4 },
        // What is not looked through: the strings are fetched beneath it.
        { Ranked + "SELECT cat, brand, rn FROM g UNION ALL SELECT company, store, rn FROM g ORDER BY 1, 2, 3", 2 },
        { Ranked + "SELECT DISTINCT cat, store FROM g WHERE rn > 1 ORDER BY 1, 2", 2 },
        // TPC-DS Q23: the strings tell groups apart and are not read, behind a projection, a grouping and a semi join; one reader that reads them is enough to leave them.
        { Apart + "SELECT size, n FROM g WHERE n > 2 ORDER BY 1, 2", 1 },
        { Apart + "SELECT size, count(*) AS groups, sum(n) AS n FROM g GROUP BY size ORDER BY 1", 1 },
        { "SELECT s_k FROM stores WHERE s_k IN (SELECT size FROM sales JOIN items ON i_ref = i_k GROUP BY name, size, month) ORDER BY 1", 1 },
        { Apart + "SELECT size, n, NULL AS name FROM g UNION ALL SELECT size, n, name FROM g ORDER BY 1, 2, 3", 0 },
        // Nothing takes the numbers: groups given out in order, a key that is computed, a window by a number.
        { "SELECT cat, brand, store, sum(v) AS s " + From + " GROUP BY cat, brand, store ORDER BY 1, 2, 3 LIMIT 10", 0 },
        { "SELECT lower(cat) AS c, sum(v) AS s, rank() OVER (PARTITION BY lower(cat) ORDER BY sum(v), month) AS r " + From + " GROUP BY lower(cat), month ORDER BY 1, 2, 3", 0 },
        { "SELECT cat, month, sum(v) AS s, rank() OVER (PARTITION BY month ORDER BY sum(v), cat) AS r " + From + " GROUP BY cat, month ORDER BY 1, 2, 3", 0 },
        { "SELECT size, month, rank() OVER (PARTITION BY size ORDER BY month) AS r " + From + " GROUP BY size, month ORDER BY 1, 2", 0 },
    };

    [Theory]
    [MemberData(nameof(Numbered))]
    public void GroupingsByNumbers_GiveTheRowsOfTheStrings(string sql, int numberings)
    {
        var (plan, sources, inOrder) = SqlFrontend.Plan(data.Catalog, new MemoryBatchSourceTests.Backend(), sql);
        Assert.Equal(0, NumberingsOf(plan)); // (Too few rows for it.)
        LogicalPlan numbered = NumberedStrings.applyFrom(1, sources, plan);
        Assert.True(NumberingsOf(numbered) == numberings, IrOps.Format(numbered));
        if (numberings == 0) Assert.Same(plan, numbered);
        Assert.Equal(IrOps.InferSchema(plan), IrOps.InferSchema(numbered));
        List<object?[]> expected = SqlOracle.DuckDbRows(data.Directory, sql);
        Assert.NotEmpty(expected);
        foreach (int threads in (int[])[1, 4])
        {
            using IBatchStream stream = CompiledQuery.Create(numbered, sources, new EngineOptions(BlockRows: 128, MorselRows: 512, Threads: threads), inOrder).Execute();
            Assert.Null(SqlOracle.Difference(expected, Tables.Rows(stream)));
        }
    }

    /// <summary>How many numbers the tables of the plan are given, a table that several nodes read counted once.</summary>
    private static int NumberingsOf(LogicalPlan plan)
    {
        HashSet<int> met = [];
        return Of(plan);

        int Of(LogicalPlan node) => node is LogicalPlan.Shared shared && !met.Add(shared.id)
            ? 0
            : (node is LogicalPlan.Project project ? project.projections.Count(static p => p.Item1.StartsWith("rank\0", StringComparison.Ordinal)) : 0) + LogicalPlanOps.getInputs(node).Sum(Of);
    }

    /// <summary>A table that says it has more rows than it has.</summary>
    private sealed class Said(IBatchSource table, long rows) : IBatchSource, ISourceStatistics
    {
        public string Name => table.Name;
        public LogicalSchema Schema => table.Schema;
        public IBatchStream Open(IReadOnlyList<int> columns) => table.Open(columns);
        public FSharpOption<long>? EstimatedRows => FSharpOption<long>.Some(rows);
    }

    /// <summary>By itself the front end numbers strings only of tables that are small beside the rows grouped, where row counts are told.</summary>
    [Theory]
    [InlineData(8192, 60, true)]
    [InlineData(8000, 60, false)]
    [InlineData(1_000_000, 62_500, true)]
    [InlineData(1_000_000, 62_501, false)]
    [InlineData(null, 60, false)]
    public void TheFrontEndNumbersStringsOfManyRows(int? sales, int items, bool numbers)
    {
        SqlCatalog catalog = new();
        catalog.Register("sales", sales is { } rows ? new Said(Of("sales"), rows) : new Untold(Of("sales")));
        catalog.Register("items", new Said(Of("items"), items));
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(),
            "SELECT cat, brand, month, sum(v) AS s, rank() OVER (PARTITION BY cat, brand ORDER BY month) AS r FROM sales JOIN items ON i_ref = i_k GROUP BY cat, brand, month ORDER BY 1, 2, 3");
        Assert.True(NumberingsOf(plan) == (numbers ? 1 : 0), string.Create(CultureInfo.InvariantCulture, $"{sales} x {items}: {IrOps.Format(plan)}"));
        using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 2), inOrder).Execute();
        Assert.NotEmpty(Tables.Rows(stream));

        IBatchSource Of(string name) => ParquetBatchSource.Open(Path.Combine(data.Directory, name + ".parquet"));
    }

    /// <summary>A table that says nothing of its rows.</summary>
    private sealed class Untold(IBatchSource table) : IBatchSource
    {
        public string Name => table.Name;
        public LogicalSchema Schema => table.Schema;
        public IBatchStream Open(IReadOnlyList<int> columns) => table.Open(columns);
    }
}
