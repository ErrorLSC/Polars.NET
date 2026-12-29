#nullable enable
using Kaminari.Samidare.Sql;
using Polars.NET.Core.Linq.Backend;

namespace Polars.CSharp.Linq.Tests.Sql;

/// <summary>
/// Maps in the SQL frontend (documented extensions to ISO SQL): subscripts, MAP {k: v} and map(k, v, ...), CAST to
/// MAP(K, V), element_at, map_contains_key, cardinality, map_keys / map_values; =, ORDER BY, DISTINCT and GROUP BY on
/// maps entry-order sensitive, as Polars and DuckDB compare them. Rows compared with DuckDB where it means the same.
/// </summary>
[Trait("Category", "Sql")]
public class SqlMapTests : IClassFixture<SqlMapTests.Tables>
{
    /// The directory of the table is deleted when the class is done.
    public sealed class Tables : IDisposable
    {
        public void Dispose()
        {
            if (Data.IsValueCreated) Directory.Delete(Data.Value.Dir, recursive: true);
        }
    }

    /// The table of maps (SqlOracle.WriteTables: Parquet MAP columns written by DuckDB), read by both sides.
    static readonly Lazy<(string Dir, ISqlCatalog Catalog)> Data = new(() =>
    {
        var dir = Directory.CreateTempSubdirectory("sql-map-").FullName;
        SqlOracle.WriteTables(dir);
        var catalog = new SqlCatalog();
        catalog.Register("maps", PolarsTableSources.OfLazyFrame(LazyFrame.ScanParquet(Path.Combine(dir, "maps.parquet")).Handle));
        return (dir, catalog);
    });

    private static List<object?[]> Run(string sql) => TpcdsSqlResultTests.Run(Data.Value.Catalog, sql);

    [Theory]
    [MemberData(nameof(SqlCases.Maps), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.MapKeys), MemberType = typeof(SqlCases))]
    public void Gives_DuckDBs_rows(string sql)
    {
        var (dir, catalog) = Data.Value;
        var expected = SqlOracle.DuckDbRows(dir, sql);
        var actual = TpcdsSqlResultTests.Run(catalog, sql);
        var difference = SqlOracle.Difference(expected, actual);
        Assert.True(difference is null, $"{difference}; {expected.Count} rows expected, {actual.Count} given");
    }

    /// element_at is a map's value (as Spark and Trino; DuckDB gives a list of it), map_contains_key DuckDB's
    /// map_contains, map() Spark's constructor.
    [Fact]
    public void Element_at_map_contains_key_and_map()
    {
        var rows = Run("SELECT id, element_at(m, 'a') AS a, map_contains_key(m, 'b') AS h, map('k', id, 'j', 2 * id)['j'] AS j FROM maps ORDER BY id");
        Assert.Equal([1, 1, null, null, 1, null], rows.Select(static r => r[1] is null ? (long?)null : Convert.ToInt64(r[1])));
        Assert.Equal([true, true, null, false, true, false], rows.Select(static r => (bool?)r[2]));
        Assert.Equal([2L, 4, 6, 8, 10, 12], rows.Select(static r => Convert.ToInt64(r[3])));
    }

    /// A computed key that is NULL fails the query where the conditions around the map reach it; where they do not
    /// (the left of AND, a CASE's other branch) the map is null.
    [Fact]
    public void A_null_key_fails_only_where_the_map_is_reached()
    {
        const string Key = "CASE WHEN id = 2 THEN NULL ELSE 'k' END";
        Assert.ThrowsAny<Exception>(() => Run($"SELECT id, map({Key}, id)['k'] AS v FROM maps ORDER BY id"));
        var rows = Run($"SELECT id, CASE WHEN id <> 2 THEN map({Key}, id)['k'] END AS v, CASE WHEN id <> 2 THEN map({Key}, id) END IS NULL AS n FROM maps WHERE id = 2 OR map({Key}, id)['k'] > 2 ORDER BY id");
        Assert.Equal([null, 3L, 4, 5, 6], rows.Select(static r => r[1] is null ? (long?)null : Convert.ToInt64(r[1])));
        Assert.Equal([true, false, false, false, false], rows.Select(static r => (bool)r[2]!));
    }

    [Fact]
    public void Map_keys_and_values_are_lists()
    {
        var rows = Run("SELECT map_keys(m) AS k, map_values(n) AS v FROM maps WHERE id = 1");
        Assert.Equal(["a", "b"], ((System.Collections.IEnumerable)rows[0][0]!).Cast<object>().Select(static k => k.ToString()));
        Assert.Equal(["one", "two"], ((System.Collections.IEnumerable)rows[0][1]!).Cast<object>().Select(static v => v.ToString()));
    }

    [Theory]
    [InlineData("SELECT MAP {} AS e", "MAP {} has no key and value types")]
    [InlineData("SELECT MAP {'a': 1, 'a': 2} AS e", "repeats the key 'a'")]
    [InlineData("SELECT map(NULL, 1) AS e", "cannot be NULL")]
    [InlineData("SELECT m[1] AS e FROM maps", "keys are VARCHAR")]
    [InlineData("SELECT id[1] AS e FROM maps", "is none of them")]
    [InlineData("SELECT CAST(m AS VARCHAR) AS e FROM maps", "a map casts only to a map")]
    [InlineData("SELECT map('a') AS e", "in pairs")]
    public void Refusals_name_the_problem(string sql, string message)
    {
        var error = Assert.Throws<SqlException>(() => Run(sql));
        Assert.Contains(message, error.Message);
    }

    [Fact]
    public void A_recursive_query_is_refused_by_name()
    {
        var error = Assert.Throws<NotSupportedException>(() => Run("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r"));
        Assert.Contains("The recursive query r (WITH RECURSIVE) does not run on Polars", error.Message);
    }
}
