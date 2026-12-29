using Kaminari.Linq;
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
}
