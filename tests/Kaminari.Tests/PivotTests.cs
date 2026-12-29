using System.Data.Common;
using Kaminari.Linq;
using Kaminari.Samidare.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>PIVOT where DuckDB, which the SQL cases compare with, has it otherwise or not at all, and a table turned round whole.</summary>
public sealed class PivotTests
{
    public sealed record Reading(string Slot, string Metric, double North, double South);

    public sealed record Slot(DateOnly Date, int Number, string Area, double? Volume, double? Price);

    public sealed record Sale(int Year, decimal Rate, string City, int Amount);

    private static SqlCatalog Catalog<T>(params T[] rows)
    {
        SqlCatalog catalog = new();
        catalog.Add("t", rows.AsQuery());
        return catalog;
    }

    [Fact]
    public void AreasInColumnsAndMetricsInRows_AreTurnedRound_AndNamed()
    {
        // (Of the files a market gives its results in: a row for each metric of a slot of time, a column for each area.)
        SqlCatalog catalog = Catalog<Reading>(
            new("20260401B01", "volume [MW]", 75, 191), new("20260401B01", "price [JPY]", 6.43, 6.38), new("20260401B02", "volume [MW]", 80, 190), new("20260401B02", "unknown", 1, 2));
        Assert.Equal(
            [
                new(new(2026, 4, 1), 1, "n", 75, 6.43), new(new(2026, 4, 1), 1, "s", 191, 6.38),
                new(new(2026, 4, 1), 2, "n", 80, null), new(new(2026, 4, 1), 2, "s", 190, null),
            ],
            catalog.Query("""
                SELECT strptime(substring(Slot, 1, 8), '%Y%m%d')::DATE AS Date, substring(Slot, 10, 3)::INTEGER AS Number, * EXCLUDE (Slot)
                FROM t
                UNPIVOT (value FOR Area IN (North AS 'n', South AS 's'))
                PIVOT (any_value(value) FOR Metric IN ('volume [MW]' AS Volume, 'price [JPY]' AS Price) GROUP BY Slot, Area)
                ORDER BY Date, Number, Area
                """).ToList<Slot>());
    }

    [Fact]
    public void AValue_IsComparedAsWhatItIs()
    {
        // (A column of decimals has the places of its type: 1.50 is 1.5. DuckDB compares the texts, and finds none.)
        SqlCatalog catalog = Catalog<Sale>(new(2024, 1.50m, "a", 3), new(2024, 2m, "a", 4), new(2025, 1.5m, "b", 5));
        Assert.Equal([(2024, 3), (2025, 5)], catalog.Query("PIVOT t ON Rate IN (1.5 AS x) USING sum(Amount) GROUP BY Year ORDER BY Year").ToList<(int, int?)>());
        Assert.Equal([(2024, 3), (2025, 5)], catalog.Query("PIVOT (SELECT * FROM t s) ON Rate IN (@rate AS x) USING sum(Amount) GROUP BY Year ORDER BY Year", ("rate", 1.5m)).ToList<(int, int?)>());
        // The table's own name, and the names of both sides of a join.
        Assert.Equal([(2024, 7), (2025, 5)],
            catalog.Query("SELECT Year, a + coalesce(b, 0) AS n FROM (t x JOIN t y ON x.Year = y.Year AND x.Rate = y.Rate) PIVOT (sum(x.Amount) FOR y.City IN ('a', 'b') GROUP BY x.Year) p(Year, a, b) WHERE a > 0 UNION ALL SELECT Year, b FROM t s PIVOT (sum(s.Amount) FOR s.City IN ('b') GROUP BY s.Year) WHERE b > 0 ORDER BY 1").ToList<(int, int)>());
    }

    [Fact]
    public void Single_IsTheOneValue_AndFailsOnSeveral_NamingTheGroup()
    {
        SqlCatalog catalog = Catalog<Reading>(new("a", "x", 1, 5), new("a", "y", 2, 5), new("b", "x", 3, 5), new("b", "z", 4, 6), new("b", "z", 4, 7));
        Assert.Equal([("a", 1.0, 2.0), ("b", 3.0, null)], catalog.Query("PIVOT t ON Metric IN ('x', 'y') USING single(North) GROUP BY Slot ORDER BY Slot").ToList<(string, double?, double?)>());
        // The same value twice is two, but for DISTINCT; a NULL is none.
        Assert.Equal([5.0], catalog.Query("SELECT single(DISTINCT South) FROM t WHERE Slot = 'a'").ToList<double>());
        Assert.Equal([1.0], catalog.Query("SELECT single(CASE WHEN Metric = 'x' THEN North END) FROM t WHERE Slot = 'a'").ToList<double>());
        Assert.Equal([null], catalog.Query("SELECT single(North) FROM t WHERE Slot = 'c'").ToList<double?>());
        Assert.Equal("single(North) finds 2 values for 'z' in the group (b), where there may be one: any_value() takes any of them", Failure("PIVOT t ON Metric IN ('x', 'z') USING single(North) GROUP BY Slot"));
        Assert.Equal("single(South) finds 5 values, where there may be one: any_value() takes any of them", Failure("SELECT single(South) FROM t"));
        Assert.StartsWith("single(North) finds 2 values in the group (NULL, 6)", Failure("SELECT single(North) FROM (SELECT North, NULL::VARCHAR AS k, 6 AS n FROM t WHERE Slot = 'a') GROUP BY k, n HAVING single(North) > 0"));
        Assert.StartsWith("single() over a window is not supported", Assert.Throws<SqlException>(() => catalog.Query("SELECT single(North) OVER (PARTITION BY Slot) FROM t")).Message);

        string Failure(string sql) => Assert.Throws<InvalidOperationException>(() => Read(catalog.Query(sql))).Message;

        static void Read(Query query)
        {
            using DbDataReader reader = query.ToDataReader();
            while (reader.Read()) { }
        }
    }
}
