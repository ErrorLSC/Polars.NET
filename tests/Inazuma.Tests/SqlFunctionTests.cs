using Kaminari.Inazuma;
using Kaminari.Inazuma.Binding;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Files.Parquet;
using Polars.CSharp.Linq.Tests.Sql;

namespace Inazuma.Tests;

/// <summary>
/// The SQL front end's functions and forms on this engine: the queries the Polars backend is tested with
/// (<see cref="SqlCases"/>) give DuckDB's rows over the same Parquet tables.
/// </summary>
public sealed class SqlFunctionTests : IClassFixture<SqlFunctionTests.SqlData>
{
    private readonly SqlData _tables;

    public SqlFunctionTests(SqlData tables) => _tables = tables;

    /// <summary>The tables of the queries, written by DuckDB into a directory of the tests' own, deleted with the class.</summary>
    public sealed class SqlData : IDisposable
    {
        public string Directory { get; } = System.IO.Directory.CreateTempSubdirectory("inazuma-sql").FullName;

        internal SqlCatalog Catalog { get; } = new();

        public SqlData()
        {
            SqlOracle.WriteTables(Directory);
            using (DuckDB.NET.Data.DuckDBConnection connection = new("Data Source=:memory:"))
            {
                connection.Open();
                using var command = connection.CreateCommand();
                // Lists in structs, and lists in their items, each of them null and empty somewhere.
                command.CommandText = $$"""
                    CREATE TABLE orders(id INTEGER, o STRUCT(t VARCHAR, items STRUCT(name VARCHAR, price INTEGER, tags STRUCT(t VARCHAR, w INTEGER)[])[]));
                    INSERT INTO orders VALUES
                        (1, {'t': 'x', 'items': [{'name': 'pen', 'price': 3, 'tags': [{'t': 'a', 'w': 1}, NULL]}, NULL, {'name': NULL, 'price': 2, 'tags': NULL}]}),
                        (2, NULL),
                        (3, {'t': NULL, 'items': NULL}),
                        (4, {'t': 'y', 'items': []}),
                        (5, {'t': 'z', 'items': [{'name': 'cup', 'price': NULL, 'tags': []}]});
                    COPY orders TO '{{Directory}}/orders.parquet' (FORMAT parquet);
                    """;
                command.ExecuteNonQuery();
            }
            foreach (string path in System.IO.Directory.GetFiles(Directory, "*.parquet"))
            {
                Catalog.Register(Path.GetFileNameWithoutExtension(path), ParquetBatchSource.Open(path));
            }
        }

        public void Dispose() => System.IO.Directory.Delete(Directory, recursive: true);
    }

    [Theory]
    [MemberData(nameof(SqlCases.Functions), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Syntax), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Unpivots), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Pivots), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Kernels), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Bits), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.PairsAndEnds), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Forms), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Patterns), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.TimesAndIntervals), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.TimesOfDay), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Uuids), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.OuterJoins), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.AsOfJoins), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.SmallThings), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.ShortForms), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Exclusions), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.TextsByRow), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.BytesAndDistances), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Formats), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.UnitsPassed), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Json), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Maps), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.MapKeys), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Arrays), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.PartitionLists), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Series), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.SeriesOfRows), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Vectors), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Unsigned), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.Structs), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.NestedValues), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.NestedValuesOfTheEngine), MemberType = typeof(SqlCases))]
    [MemberData(nameof(SqlCases.ItemsWithNumbers), MemberType = typeof(SqlCases))]
    public void GivesDuckDBsRows(string sql)
    {
        List<object?[]> actual = Rows(sql);
        List<object?[]> expected = SqlOracle.DuckDbRows(_tables.Directory, sql);
        string? difference = SqlOracle.Difference(expected, actual);
        Assert.True(difference is null, $"{difference}; {expected.Count} rows expected, {actual.Count} given");
    }

    /// <summary>The same where DuckDB needs another text for it.</summary>
    [Theory]
    [MemberData(nameof(SqlCases.WrittenOtherwiseForDuckDB), MemberType = typeof(SqlCases))]
    // The parts of a text without characters.
    [InlineData("SELECT s, string_split(s, '') AS a, string_split(s, s) AS b FROM txt ORDER BY s", "SELECT s, CASE WHEN s = '' THEN [''] ELSE string_split(s, '') END AS a, CASE WHEN s = '' THEN [''] ELSE string_split(s, s) END AS b FROM txt ORDER BY s")]
    public void GivesTheRowsOfDuckDBsText(string sql, string forDuckDb) => Assert.Null(SqlOracle.Difference(SqlOracle.DuckDbRows(_tables.Directory, forDuckDb), Rows(sql)));

    /// <summary>Instants, whose days and hours, texts without an offset and timestamps beside them are those of the catalog's time zone (never the machine's): in each what DuckDB has of a session in it.</summary>
    [Theory]
    [MemberData(nameof(SqlCases.Instants), MemberType = typeof(SqlCases))]
    public void Instants_AreShownByTheClocksOfTheCatalogsZone(string sql)
    {
        foreach (string zone in (string[])["UTC", "America/New_York", "Asia/Kolkata", "Asia/Tokyo"])
        {
            SqlCatalog catalog = new() { TimeZone = zone };
            foreach (string path in Directory.GetFiles(_tables.Directory, "*.parquet")) catalog.Register(Path.GetFileNameWithoutExtension(path), ParquetBatchSource.Open(path));
            string? difference = SqlOracle.Difference(SqlOracle.DuckDbRows(_tables.Directory, sql, zone), Rows(catalog, sql));
            Assert.True(difference is null, $"{zone}: {difference}");
        }
    }

    /// <summary>What is known of the clock when a query is run is worked out before a row is read: a filter by it is one by a literal, which readers skip files by.</summary>
    [Fact]
    public void TheClock_IsALiteralAsTheQueryIsRun()
    {
        SqlCatalog catalog = new() { TimeZone = "Asia/Tokyo" };
        catalog.Register("instants", ParquetBatchSource.Open(Path.Combine(_tables.Directory, "instants.parquet")));
        var (plan, _, _) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(),
            "SELECT id FROM instants WHERE tz > now() - INTERVAL '7 days' AND ts > localtimestamp - INTERVAL '1 month' AND tz >= current_date AND ts::DATE <> current_date - 1");
        Assert.True(IrOps.ReadsClock(plan));
        string run = IrOps.Format(IrOps.AtTime(plan, new DateTimeOffset(2024, 3, 31, 18, 30, 0, TimeSpan.Zero)));
        Assert.DoesNotContain("now", run);
        Assert.DoesNotContain("dt_offset", run);
        Assert.DoesNotContain("zone", run);
        foreach (string known in (string[])["2024-03-24T18:30", "2024-03-01T03:30", "2024-03-31T15:00", "2024-03-31"]) Assert.Contains(known, run);
    }

    /// <summary>Where a day of the clocks is not 24 hours: between two instants lies the time that passed (DuckDB counts the clocks' days), an hour shown twice begins twice, and days move what the clocks show.</summary>
    [Fact]
    public void Instants_WhereTheClocksChange()
    {
        const string Between = "SELECT id, tz - TIMESTAMPTZ '2024-01-01 00:00:00Z' AS a, tz - ts AS b, ts - tz AS c, tz - ts::DATE AS d FROM instants ORDER BY id";
        Assert.Null(SqlOracle.Difference(SqlOracle.DuckDbRows(_tables.Directory, Between), Rows(Between)));
        SqlCatalog catalog = new() { TimeZone = "America/New_York" };
        catalog.Register("instants", ParquetBatchSource.Open(Path.Combine(_tables.Directory, "instants.parquet")));
        void Gives(object?[] expected, string sql) => Assert.Null(SqlOracle.Difference([expected], Rows(catalog, sql)));
        Gives([TimeSpan.FromHours(1), 1L, "2024-11-03 01:00:00-04", "2024-11-03 01:00:00-05"],
            "SELECT b.tz - a.tz, date_diff('hour', a.tz, b.tz), date_trunc('hour', a.tz)::VARCHAR, date_trunc('hour', b.tz)::VARCHAR FROM instants a, instants b WHERE a.id = 7 AND b.id = 8");
        // Taken back too, the months go first, then the days, then the hours (PostgreSQL's values); an hour skipped is read behind the gap, of one shown twice the second is taken, and by no day nothing moves.
        Gives(["2024-11-03 01:30:00-05", "2024-03-10 03:30:00-04", "2024-11-03 01:30:00-04", "2024-11-03 01:30:00-04"],
            "SELECT (TIMESTAMPTZ '2024-11-02 01:30:00' + INTERVAL '1 day')::VARCHAR, (TIMESTAMPTZ '2024-03-09 02:30:00' + INTERVAL '1 day')::VARCHAR, (a.tz + INTERVAL '0 days')::VARCHAR, (a.tz + (a.id - 7) * INTERVAL '1 day')::VARCHAR FROM instants a WHERE a.id = 7");
        Gives(["2024-03-10 00:59:59-05", "2024-03-10 00:59:59-05"],
            "SELECT (TIMESTAMPTZ '2024-03-11 04:59:59-04' - INTERVAL '1 day 3 hours')::VARCHAR, (TIMESTAMPTZ '2024-03-11 04:59:59-04' + -1 * INTERVAL '1 day 3 hours')::VARCHAR");
        // A length of time is what passes; days and months are the clocks'.
        Gives(["2024-03-10 12:00:00-04", "2024-03-10 13:00:00-04", "2024-03-10 13:00:00-04", "2024-04-09 12:00:00-04", TimeSpan.FromHours(23)],
            "SELECT (TIMESTAMPTZ '2024-03-09 12:00:00' + INTERVAL '1 day')::VARCHAR, (TIMESTAMPTZ '2024-03-09 12:00:00' + INTERVAL '24 hours')::VARCHAR, (TIMESTAMPTZ '2024-03-09 12:00:00' + (TIMESTAMP '2024-01-02' - TIMESTAMP '2024-01-01'))::VARCHAR, (TIMESTAMPTZ '2024-03-09 12:00:00' + INTERVAL '1 month')::VARCHAR, TIMESTAMPTZ '2024-03-11' - TIMESTAMPTZ '2024-03-10'");
        // Buckets as the clocks show them: a day begins at midnight there, six hours at 0, 6, 12 and 18, whatever was skipped or shown twice since; of an hour shown twice there are two, and two halves of each.
        Gives(["2024-03-10 00:00:00-05", "2024-03-11 00:00:00-04", "2024-03-10 00:00:00-05", "2024-03-10 06:00:00-04", "2024-11-03 00:00:00-04", "2024-03-09 00:00:00-05", "2024-03-01 00:00:00-05"],
            "SELECT time_bucket('1 day', TIMESTAMPTZ '2024-03-10 23:59:59')::VARCHAR, time_bucket('1 day', TIMESTAMPTZ '2024-03-11 00:00:00')::VARCHAR, time_bucket('6 hours', TIMESTAMPTZ '2024-03-10 05:59:00')::VARCHAR, time_bucket('6 hours', TIMESTAMPTZ '2024-03-10 06:00:00')::VARCHAR, time_bucket('6 hours', TIMESTAMPTZ '2024-11-03 05:59:00')::VARCHAR, time_bucket('2 days', TIMESTAMPTZ '2024-03-10 23:00:00')::VARCHAR, time_bucket('1 month', TIMESTAMPTZ '2024-03-31 23:59:00')::VARCHAR");
        Gives(["2024-11-03 01:00:00-04", "2024-11-03 01:00:00-05", "2024-11-03 01:30:00-04", "2024-11-03 01:30:00-05", "2024-11-03 01:30:00-04", "2024-11-03 01:30:00-05"],
            "SELECT time_bucket('1 hour', a.tz)::VARCHAR, time_bucket('1 hour', b.tz)::VARCHAR, time_bucket('30 minutes', a.tz)::VARCHAR, time_bucket('30 minutes', b.tz)::VARCHAR, time_bucket('90 minutes', a.tz)::VARCHAR, time_bucket('90 minutes', b.tz)::VARCHAR FROM instants a, instants b WHERE a.id = 7 AND b.id = 8");
        // In another zone, and from an origin or by an offset, all as clocks show them.
        Gives(["2024-07-03 11:00:00-04", "2024-07-03 06:00:00-04", "2024-07-03 02:00:00-04", "2024-06-30 00:00:00-04"],
            "SELECT time_bucket('1 day', t, 'Asia/Tokyo')::VARCHAR, time_bucket('1 day', t, INTERVAL '6 hours')::VARCHAR, time_bucket('1 day', t, TIMESTAMPTZ '2024-07-01 06:00:00Z')::VARCHAR, time_bucket('1 week', t, DATE '2024-01-07')::VARCHAR FROM (SELECT TIMESTAMPTZ '2024-07-04 02:00:00Z' AS t)");
    }

    /// <summary>Buckets of instants over the days the clocks change on, a row every ten minutes: each lies behind its bucket's start, which is in its own bucket, and those of days are what the clocks show cut down.</summary>
    [Theory]
    [InlineData("America/New_York")]
    [InlineData("Europe/London")]
    [InlineData("Asia/Kathmandu")]
    [InlineData("Australia/Lord_Howe")]
    [InlineData("America/Havana")]
    [InlineData("UTC")]
    public void Buckets_WhereTheClocksChange(string zone)
    {
        SqlCatalog catalog = new() { TimeZone = zone };
        catalog.Register("instants", ParquetBatchSource.Open(Path.Combine(_tables.Directory, "instants.parquet")));
        foreach (string from in (string[])["2024-03-08", "2024-03-29", "2024-04-05", "2024-10-04", "2024-10-25", "2024-11-01"])
        {
            string rows = $"(SELECT TIMESTAMPTZ '{from} 00:05:00Z' + h * INTERVAL '10 minutes' AS t FROM range(600) r(h))";
            foreach (string width in (string[])["10 minutes", "30 minutes", "1 hour", "45 minutes", "90 minutes", "2 hours", "6 hours", "36 hours", "1 day", "2 days", "1 week", "1 month"])
            {
                // (Midnight comes twice in Havana, and the second is taken, as date_trunc has it.)
                if (zone != "America/Havana" || !width.EndsWith("day"))
                    Assert.Null(SqlOracle.Difference([[0L]], Rows(catalog, $"SELECT count(*) FROM {rows} q WHERE time_bucket('{width}', t) > t")));
                // (Where a change of the clocks is no whole number of buckets, the one it falls into begins at no time the clocks show a bucket begin at.)
                if (width is not ("45 minutes" or "90 minutes") && (zone, width) is not ("Australia/Lord_Howe", "1 hour"))
                    Assert.Null(SqlOracle.Difference([[0L]], Rows(catalog, $"SELECT count(*) FROM {rows} q WHERE time_bucket('{width}', time_bucket('{width}', t)) <> time_bucket('{width}', t)")));
                if (width.Contains("day") || width.Contains("week") || width.Contains("month"))
                    Assert.Null(SqlOracle.Difference([[0L]], Rows(catalog, $"SELECT count(*) FROM {rows} q WHERE time_bucket('{width}', t) <> time_bucket('{width}', t::TIMESTAMP)::TIMESTAMPTZ")));
            }
            Assert.Null(SqlOracle.Difference([[0L]], Rows(catalog, $"SELECT count(*) FROM {rows} q WHERE time_bucket('1 hour', t) <> date_trunc('hour', t) OR time_bucket('1 week', t) <> date_trunc('week', t) OR time_bucket('3 months', t) <> date_trunc('quarter', t)")));
        }
    }

    /// <summary>
    /// Rows of values are compared item by item, a NULL leaving open what the other items do not decide (ISO SQL): as DuckDB has the same written out for
    /// each item. (Its own rows are structs, compared whole, a NULL equal to a NULL.)
    /// </summary>
    [Theory]
    [InlineData("SELECT g, o, (k, o) IN (SELECT k AS a, o AS b FROM t WHERE g < 3) AS r, (k, o) NOT IN (SELECT k AS a, o AS b FROM t WHERE g < 3) AS n FROM t ORDER BY 1, 2",
        "SELECT g, o, CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.o THEN 2 WHEN (q.a = t.k AND q.b = t.o) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, o AS b FROM t WHERE g < 3) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END AS r, NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.o THEN 2 WHEN (q.a = t.k AND q.b = t.o) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, o AS b FROM t WHERE g < 3) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) AS n FROM t ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE (k, o) IN (SELECT k AS a, o AS b FROM t WHERE g < 3) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.o THEN 2 WHEN (q.a = t.k AND q.b = t.o) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, o AS b FROM t WHERE g < 3) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE (k, o) NOT IN (SELECT k AS a, o AS b FROM t WHERE g < 3) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.o THEN 2 WHEN (q.a = t.k AND q.b = t.o) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, o AS b FROM t WHERE g < 3) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE o = 3 OR NOT ((k, o) IN (SELECT k AS a, o AS b FROM t WHERE g < 3)) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE o = 3 OR NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.o THEN 2 WHEN (q.a = t.k AND q.b = t.o) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, o AS b FROM t WHERE g < 3) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) ORDER BY 1, 2")]
    [InlineData("SELECT g, o, (k, g) IN (SELECT k AS a, k AS b FROM u) AS r, (k, g) NOT IN (SELECT k AS a, k AS b FROM u) AS n FROM t ORDER BY 1, 2",
        "SELECT g, o, CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.g THEN 2 WHEN (q.a = t.k AND q.b = t.g) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, k AS b FROM u) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END AS r, NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.g THEN 2 WHEN (q.a = t.k AND q.b = t.g) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, k AS b FROM u) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) AS n FROM t ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE (k, g) NOT IN (SELECT k AS a, k AS b FROM u) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.g THEN 2 WHEN (q.a = t.k AND q.b = t.g) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, k AS b FROM u) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE (k, x) IN (SELECT g AS a, x AS b FROM t) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.x THEN 2 WHEN (q.a = t.k AND q.b = t.x) IS NULL THEN 1 ELSE 0 END) FROM (SELECT g AS a, x AS b FROM t) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE (k, x) NOT IN (SELECT g AS a, x AS b FROM t) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.x THEN 2 WHEN (q.a = t.k AND q.b = t.x) IS NULL THEN 1 ELSE 0 END) FROM (SELECT g AS a, x AS b FROM t) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE o = 3 OR NOT ((k, x) IN (SELECT g AS a, x AS b FROM t)) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE o = 3 OR NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = t.x THEN 2 WHEN (q.a = t.k AND q.b = t.x) IS NULL THEN 1 ELSE 0 END) FROM (SELECT g AS a, x AS b FROM t) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE (g, o) NOT IN (SELECT k AS a, k AS b FROM u WHERE k IS NOT NULL) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.g AND q.b = t.o THEN 2 WHEN (q.a = t.g AND q.b = t.o) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, k AS b FROM u WHERE k IS NOT NULL) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) ORDER BY 1, 2")]
    [InlineData("SELECT g, o, (k, NULL::INTEGER) IN (SELECT o AS a, g AS b FROM t) AS r, (k, NULL::INTEGER) NOT IN (SELECT o AS a, g AS b FROM t) AS n FROM t ORDER BY 1, 2",
        "SELECT g, o, CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = NULL::INTEGER THEN 2 WHEN (q.a = t.k AND q.b = NULL::INTEGER) IS NULL THEN 1 ELSE 0 END) FROM (SELECT o AS a, g AS b FROM t) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END AS r, NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = NULL::INTEGER THEN 2 WHEN (q.a = t.k AND q.b = NULL::INTEGER) IS NULL THEN 1 ELSE 0 END) FROM (SELECT o AS a, g AS b FROM t) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) AS n FROM t ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE (k, NULL::INTEGER) IN (SELECT o AS a, g AS b FROM t) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = NULL::INTEGER THEN 2 WHEN (q.a = t.k AND q.b = NULL::INTEGER) IS NULL THEN 1 ELSE 0 END) FROM (SELECT o AS a, g AS b FROM t) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE (k, NULL::INTEGER) NOT IN (SELECT o AS a, g AS b FROM t) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = NULL::INTEGER THEN 2 WHEN (q.a = t.k AND q.b = NULL::INTEGER) IS NULL THEN 1 ELSE 0 END) FROM (SELECT o AS a, g AS b FROM t) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) ORDER BY 1, 2")]
    [InlineData("SELECT g, o, (k, 1) IN (SELECT k AS a, o AS b FROM t) AS r, (k, 1) NOT IN (SELECT k AS a, o AS b FROM t) AS n FROM t ORDER BY 1, 2",
        "SELECT g, o, CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = 1 THEN 2 WHEN (q.a = t.k AND q.b = 1) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, o AS b FROM t) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END AS r, NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = 1 THEN 2 WHEN (q.a = t.k AND q.b = 1) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, o AS b FROM t) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) AS n FROM t ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t WHERE (k, 1) NOT IN (SELECT k AS a, o AS b FROM t) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE NOT (CASE COALESCE((SELECT max(CASE WHEN q.a = t.k AND q.b = 1 THEN 2 WHEN (q.a = t.k AND q.b = 1) IS NULL THEN 1 ELSE 0 END) FROM (SELECT k AS a, o AS b FROM t) q), 0) WHEN 2 THEN true WHEN 1 THEN NULL ELSE false END) ORDER BY 1, 2")]
    [InlineData("SELECT (k, o) = (1, 1) AS a, (k, o) <> (1, 1) AS b, (k, o) < (2, 2) AS c, (o, k) >= (2, 2) AS d, (k, o) IN ((2, 2), (NULL, 3)) AS e, (k, o) NOT IN ((2, 2), (NULL, 3)) AS f, (k, x) IS DISTINCT FROM (NULL, 1.0) AS h FROM t ORDER BY g, o",
        "SELECT k = 1 AND o = 1, k <> 1 OR o <> 1, k < 2 OR (k = 2 AND o < 2), o > 2 OR (o = 2 AND k >= 2), (k = 2 AND o = 2) OR (k = NULL AND o = 3), NOT ((k = 2 AND o = 2) OR (k = NULL AND o = 3)), k IS DISTINCT FROM NULL OR x IS DISTINCT FROM 1.0 FROM t ORDER BY g, o")]
    [InlineData("SELECT (NULL, 1) = (1, 2) AS a, (NULL, 1) = (1, 1) AS b, (NULL, 1) = (NULL, 1) AS c",
        "SELECT false, NULL, NULL")]
    [InlineData("SELECT g, o FROM t a WHERE (a.g, a.o) IN (SELECT b.g, b.o FROM t b WHERE b.o >= a.g) ORDER BY 1, 2",
        "SELECT g, o FROM t WHERE o >= g ORDER BY 1, 2")]
    [InlineData("SELECT g, o FROM t a WHERE (a.g, a.k) NOT IN (SELECT b.g, b.k FROM t b WHERE b.o <> a.o) ORDER BY 1, 2",
        "SELECT g, o FROM t a WHERE NOT EXISTS (SELECT 1 FROM t b WHERE b.o <> a.o AND b.g = a.g AND coalesce(b.k = a.k, true)) ORDER BY 1, 2")]
    [InlineData("SELECT count(*) AS n FROM range(100000) r(x) WHERE (x, x % 7) NOT IN (SELECT y, 3 FROM range(60000) s(y))",
        "SELECT count(*) FROM range(100000) r(x) WHERE NOT (x < 60000 AND x % 7 = 3)")]
    public void ARowOfValues_IsComparedItemByItem(string sql, string writtenOut)
    {
        string? difference = SqlOracle.Difference(SqlOracle.DuckDbRows(_tables.Directory, writtenOut), Rows(sql));
        Assert.True(difference is null, difference);
    }

    /// <summary>What DuckDB has no function for is what it makes of others: substring_index the first or the last parts of a split joined again, PostgreSQL's operators the functions they are.</summary>
    [Theory]
    [InlineData("SELECT s, d, n, substring_index(s, d, n) AS a FROM (VALUES ('a.b.c', '.'), ('aaaa', 'aa'), ('aaa', 'aa'), ('', '.'), ('none', '.'), ('.a..b.', '.'), ('日本語。テキスト。a text of more than twelve bytes', '。'), (NULL, '.'), ('a', NULL)) v(s, d) CROSS JOIN (VALUES (1), (2), (3), (0), (-1), (-2), (-3), (NULL)) c(n) ORDER BY 1, 2, 3",
        "SELECT s, d, n, CASE WHEN s IS NOT NULL AND d IS NOT NULL THEN CASE WHEN n > 0 THEN list_reduce(string_split(s, d)[1:n], (x, y) -> x || d || y) WHEN n < 0 THEN list_reduce(string_split(s, d)[greatest(1, len(string_split(s, d)) + n + 1):], (x, y) -> x || d || y) WHEN n = 0 THEN '' END END AS a FROM (VALUES ('a.b.c', '.'), ('aaaa', 'aa'), ('aaa', 'aa'), ('', '.'), ('none', '.'), ('.a..b.', '.'), ('日本語。テキスト。a text of more than twelve bytes', '。'), (NULL, '.'), ('a', NULL)) v(s, d) CROSS JOIN (VALUES (1), (2), (3), (0), (-1), (-2), (-3), (NULL)) c(n) ORDER BY 1, 2, 3")]
    [InlineData("SELECT substring_index('abc', '', 1) AS a, substring_index('abc', '', -1) AS b", "SELECT '', ''")]
    [InlineData("SELECT s, s ~ 'an' AS a, s !~ 'an' AS b, s ~* 'AN' AS c, s !~* '^A' AS d, NOT s ~ 'a' AS e FROM t ORDER BY s",
        "SELECT s, regexp_matches(s, 'an'), NOT regexp_matches(s, 'an'), regexp_matches(s, 'AN', 'i'), NOT regexp_matches(s, '^A', 'i'), NOT regexp_matches(s, 'a') FROM t ORDER BY s")]
    [InlineData("SELECT regexp_replace('abc', 'b*', '-', 'g') AS a", "SELECT '-a--c-'")] // DuckDB leaves out an empty match right behind another; .NET, Perl and Python do not
    public void WhatDuckDBHasNot_IsWhatItMakesOfOthers(string sql, string others)
    {
        string? difference = SqlOracle.Difference(SqlOracle.DuckDbRows(_tables.Directory, others), Rows(sql));
        Assert.True(difference is null, difference);
    }

    /// <summary>The name an item gives itself is read as its value: a struct's field too, which DuckDB does not find.</summary>
    [Fact]
    public void AnAlias_IsReadByItsFields() =>
        Assert.Equal([(1, 3), (2, 3), (1, 4)], Rows("SELECT {'x': g, 'y': o} AS st, st.y AS y, st.x + 1 AS z FROM t WHERE st.x > 1 ORDER BY z, y").Select(static r => (Convert.ToInt32(r[1]), Convert.ToInt32(r[2]))));

    /// <summary>A shift that loses bits, of a negative number to the left or by a count beyond the width fails on the rows that reach it, in DuckDB too (which gives 0 to the right).</summary>
    [Theory]
    [InlineData("SELECT 1::INTEGER << 31", "A number shifted to the left is beyond INTEGER")]
    [InlineData("SELECT i::UINTEGER << 30 FROM num WHERE i > 3", "A number shifted to the left is beyond UINTEGER")]
    [InlineData("SELECT i << 1 FROM num", "A negative number is not shifted to the left")]
    [InlineData("SELECT i << 0 FROM num", "A negative number is not shifted to the left")]
    [InlineData("SELECT 1 << i * 5 FROM num WHERE i > 0", "A shift of INTEGER is by 0 to 31 bits")]
    [InlineData("SELECT 1 >> i FROM num", "A shift of INTEGER is by 0 to 31 bits")]
    public void AShift_ThatLosesBits_Fails(string sql, string message)
    {
        OverflowException error = Assert.ThrowsAny<OverflowException>(() => Rows(sql));
        Assert.Contains(message, error.Message);
    }

    /// <summary>What is no date or time fails on the rows that reach it, and says which it was; a day of a year without it too, which DuckDB takes for the next year's first.</summary>
    [Theory]
    [InlineData("strptime('2024-02-30', '%Y-%m-%d')", "The text '2024-02-30' is no date or time of the format '%Y-%m-%d' (try_strptime gives NULL instead)")]
    [InlineData("strptime('2023 366', '%Y %j')", "The text '2023 366' is no date or time of the format '%Y %j'")]
    [InlineData("strptime('x', ['%Y', '%m'])", "The text 'x' is no date or time of the format '%Y' or '%m'")]
    [InlineData("make_date(2023, i, 30)", "make_date(2023, -3, 30): there is no such date")]
    [InlineData("make_date(i + 3, 1, 1)", "make_date(0, 1, 1): there is no such date")]
    [InlineData("make_date(5000000000 + i, 1, 1)", "make_date(4999999997, 1, 1): there is no such date")]
    [InlineData("make_timestamp(2024, 2, 29, 24, 0, 3.5)", "make_timestamp(2024, 2, 29, 24, 0, 3.5): there is no such time")]
    public void ADateThatIsNone_Fails(string value, string message) =>
        Assert.StartsWith(message, Assert.Throws<InvalidOperationException>(() => Rows($"SELECT {value} FROM num WHERE i = -3")).Message);

    /// <summary>Texts that say no bytes, and bytes that are no text, fail on the rows that reach them, and say which.</summary>
    [Theory]
    [InlineData("unhex('zz')", "unhex('zz'): the text is not made of hexadecimal digits alone")]
    [InlineData("unhex('6 1')", "unhex('6 1'): the text is not made of hexadecimal digits alone")]
    [InlineData("from_base64('YWJ')", "from_base64('YWJ'): the text is no Base64")]
    [InlineData("decode(unhex('61ff'))", "decode(): the bytes 61FF are no text in UTF-8")]
    public void BytesThatAreNone_Fail(string value, string message)
    {
        Assert.StartsWith(message, Assert.Throws<InvalidOperationException>(() => Rows($"SELECT {value} FROM num")).Message);
        Assert.All(Rows($"SELECT CASE WHEN i > 1000 THEN {value} END FROM num"), static row => Assert.Null(row[0]));
    }

    /// <summary>An edit distance counts characters, where DuckDB counts bytes.</summary>
    [Fact]
    public void AnEditDistance_IsInCharacters() =>
        Assert.Equal([1L, 1L, 2L, 1L], Rows("SELECT iif(levenshtein('é', 'e') = 1, 1, 0), levenshtein('日本', '日'), levenshtein('日本語', '本'), levenshtein(s, 'a😀c') FROM (VALUES ('a😀b')) t(s)").Single().Select(Convert.ToInt64));

    /// <summary>
    /// The hash is our own, and users keep what they make with it: these numbers do not change. Equal numbers of all widths have one, a null has one, and the order counts.
    /// </summary>
    [Fact]
    public void AHash_IsTheSameEveryDay()
    {
        object?[] row = Rows("SELECT hash(1), hash(1::BIGINT), hash(1::UTINYINT), hash(1::DECIMAL(38, 0)), hash('a'), hash(NULL), hash(1.5::DOUBLE), hash(1.5::FLOAT), hash(true), hash(1, 'a'), hash('a', 1), hash('a', NULL), hash(encode('a')), hash(DATE '1970-01-02')").Single();
        Assert.All(row, static value => Assert.IsType<ulong>(value));
        Assert.All((int[])[1, 2, 3, 8, 13], i => Assert.Equal(row[0], row[i]));
        Assert.Equal(row[6], row[7]);
        Assert.Equal(row[4], row[12]);
        Assert.Equal(7, row.Distinct().Count());
        Assert.Equal([16572613472718614229UL, 16629034431890738719, 7959387129412676716UL, 8667687477201839709UL, 18220930063321483347], ((int[])[0, 4, 5, 6, 9]).Select(i => row[i]));
        // Of as many buckets as you like each has its share.
        Assert.All(Rows("SELECT hash(x) % 10 AS b, count(*) AS n FROM range(100000) r(x) GROUP BY b"), static bucket => Assert.InRange(Convert.ToInt64(bucket[1]), 9500, 10500));
        Assert.Contains("Hash what it is made of", Assert.ThrowsAny<Exception>(() => Rows("SELECT hash([1])")).Message);
    }

    /// <summary>Where the formats are our own: a DECIMAL is written by its digits (DuckDB makes a DOUBLE of it), an integer has places too, and a 0 before a width goes with groups.</summary>
    [Fact]
    public void AFormat_WritesADecimalByItsDigits()
    {
        void Gives(string expected, string value) => Assert.Equal(expected, Rows($"SELECT {value}").Single()[0]);
        Gives("1.26 -1.26 1.3 1 1.255 1.25500", "format('{:.2f} {:.2f} {:.1f} {:.0f} {} {:.5f}', 1.255, -1.255, 1.255, 1.255, 1.255, 1.255)");
        Gives("0.00 0 -1", "format('{:.2f} {:.0f} {:.0f}', -0.004, -0.4, -0.5)");
        Gives("3.00 3 3e+00 -1.2e+03 1,234.0", "format('{:.2f} {:g} {:.0e} {:.1e} {:,.1f}', 3, 3, 3, -1234, 1234)");
        Gives("1.3e+00 1.0e+01 1.23457e+06 1.2e-04 0.00012", "format('{:.1e} {:.1e} {:g} {:.1e} {:.2g}', 1.25, 9.96, 1234567.25, 0.000124, 0.000124)");
        Gives("0.000000e+00 0 0.0", "format('{:e} {:g} {:.1f}', 0.00, 0.00, 0.00)");
        Gives("99999999999999999999999999999999999999.00 1e+38", "format('{:.2f} {:g}', '99999999999999999999999999999999999999'::DECIMAL(38, 0), '99999999999999999999999999999999999999'::DECIMAL(38, 0))");
        Gives("00001234.50 1,234.5 5 a 1.5 true", "printf('%011.2f %,.1f %s %s %s %s', 1234.5, 1234.5, 5, 'a', 1.5, true)");
        Gives("NaN inf -inf|     inf|  NaN", "format('{:.2f} {:g} {:e}|{:08.2f}|{:>5}', 'nan'::DOUBLE, 'inf'::DOUBLE, '-inf'::DOUBLE, 'inf'::DOUBLE, 'nan'::DOUBLE)");
        Gives("日日日日a é..|18446744073709551615 ffffffffffffffff", "format('{:日>5} {:.<3}|{:d} {:x}', 'a', 'é', 18446744073709551615::UBIGINT, 18446744073709551615::UBIGINT)");
        Gives("0.1      0.1 1.5e-7| 1,234 2", "format('{} {:>8} {}|{:6,} {:.0g}', 0.1::FLOAT, 0.1::FLOAT, 0.00000015::DOUBLE, 1234, 1.5::DOUBLE)");
        Gives("        1,234,567|-1,234,567        |+1,234|+     1,234|1.2e+03|0001,234", "format('{:>17,}|{:<18,}|{:+,}|{:=+11,}|{:.2}|{:08,}', 1234567, -1234567, 1234, 1234, 1234.5::DOUBLE, 1234)");
        Gives("            1,234.5|-1,234.50   |", "format('{:>19,.1f}|{:<12,.2f}|', 1234.5::DOUBLE, -1234.5)");
        Gives("{a}", "format('{{{}}}', 'a')");
        Assert.Equal([null, "a1", "b2"], Rows("SELECT format('{}{}', s, i) FROM (VALUES (NULL, 3), ('a', 1), ('b', 2)) t(s, i) ORDER BY 1 NULLS FIRST").Select(static row => row[0]));
    }

    /// <summary>A format that is none, or does not go with its values, is refused as the query is compiled, by its place.</summary>
    [Theory]
    [InlineData("format('a {:q}', i)", "'{:q}' at character 3 is not understood from 'q' on")]
    [InlineData("format('{', i)", "The '{' at character 1 is not closed")]
    [InlineData("format('a}', i)", "The '}' at character 2 closes nothing")]
    [InlineData("format('{x}', i)", "'{x}' at character 1 names no argument")]
    [InlineData("format('{} {0}', i)", "Number all of them or none")]
    [InlineData("format('{0} {}', i)", "Number all of them or none")]
    [InlineData("format('{} {}', i)", "'{}' at character 4 is value 2 behind the format, and there are 1")]
    [InlineData("format('{}', i, i)", "asks for 1 value, and this one is none of them")]
    [InlineData("format('a', i)", "asks for no value")]
    [InlineData("format('{:.2d}', i)", "places behind it: {:.2f}")]
    [InlineData("format('{:.2}', i)", "With f it has them: {:.2f}")]
    [InlineData("format('{:d}', 1.5)", "{:.0f}")]
    [InlineData("format('{:.2f}', 'a')", "writes a number, not a value of type VARCHAR")]
    [InlineData("format('{:,}', 'a')", "Those are for numbers")]
    [InlineData("format('{:<05}', i)", "has both an alignment and a 0")]
    [InlineData("format('{:2000}', i)", "a width beyond 1000 characters")]
    [InlineData("format('{:.500f}', i)", "more than 100 places")]
    [InlineData("format('{:.f}', i)", "has no number behind its point")]
    [InlineData("format('{:,x}', i)", "Groups are for the other notations")]
    [InlineData("format(s, i)", "must be text written as a literal")]
    [InlineData("format()", "format('{}: {:.2f}', name, price)")]
    [InlineData("printf('%d', 1.5)", "%.0f")]
    [InlineData("printf('100%')", "has no letter at its end")]
    [InlineData("printf('%ld', i)", "'%l' at character 1 is not understood")]
    [InlineData("printf('%0$d', i)", "counts its arguments from 1")]
    [InlineData("printf('%-05d', i)", "has both a - and a 0")]
    [InlineData("printf('%+s', i)", "Those are for numbers")]
    [InlineData("date_sub(DATE '2024-01-01', 3)", "d - INTERVAL '3 days'")]
    [InlineData("date_sub('decade', DATE '2024-01-01', DATE '2024-01-01')", "is not a unit of date_sub()")]
    [InlineData("age(DATE '2024-01-01', DATE '2024-01-01')", "date_sub('month', a, b)")]
    [InlineData("random(42)", "hash(id, 42) % 100")]
    public void AFormatThatIsNone_IsRefused(string value, string message) => Assert.Contains(message, Assert.ThrowsAny<Exception>(() => Rows($"SELECT {value} FROM (VALUES (1, 'a')) t(i, s)")).Message);

    /// <summary>Where JSON is our own: a value is the part of the text as it stands, of members of one name the last counts, and JSON is what RFC 8259 says it is.</summary>
    [Fact]
    public void Json_IsAPartOfTheText()
    {
        void Gives(object? expected, string value) => Assert.Equal(expected, Rows($"SELECT {value}").Single()[0]);
        Gives("{ \"b\" : 1.50 }", """'{"a": { "b" : 1.50 } }' -> 'a'""");
        Gives("1e3", """'{"a":1e3}' ->> 'a'""");
        Gives("2", """'{"a":1,"a":2}' ->> 'a'""");
        Gives(null, """'{"a":{"b":1},"a":{"c":2}}' ->> '$.a.b'""");
        Gives(false, """json_valid('{"a":1,}')""");
        Gives(false, "json_valid('NaN')");
        Gives(1, """from_json('{"a":1}', 'STRUCT(a INTEGER, b VARCHAR[])').a""");
        Gives(true, """json_exists('{"a":[1]}', '$.a[*]') AND NOT json_exists('{"a":[]}', '$.a[*]')""");
        Gives(1L, """len('{"a":{"x":1,"y":2},"a":{"x":3}}' -> '$.a.*')""");
        // The standard's: a value alone as a text, and the JSON of whatever there is.
        Gives("x", """json_value('{"a":{"b":"x"}}', '$.a.b')""");
        Gives(null, """json_value('{"a":{"b":"x"}}', '$.a')""");
        Gives("\"x\"", """json_query('{"a":{"b":"x"}}', '$.a.b')""");
        Gives(true, """json_exists('{"a":null}', 'a') AND NOT json_exists('{"a":null}', 'b')""");
        // Behind an arrow stands the key alone, however little space there is; a parameter is one too.
        Gives("3", """'[1,2,3]'->-1""");
        Gives(4, """('{"a":3}'->>'a')::INTEGER+1""");
        Gives("x3", """'x'||'{"a":3}'->>'a'""");
        Gives(true, """'{"a":3}'->>'a'='3' AND '{"a":3}'->>'a' IN ('3')""");
        Gives("a b", """'{"a b":"a b"}'->>'a b'""");
        // In a lambda the first arrow is its own, the others JSON's.
        Assert.Equal((string[])["1", "2"], Assert.IsType<IEnumerable<object?>>(Rows("""SELECT list_transform(['{"a":1}', '{"a":2}'], x -> x ->> 'a')""").Single()[0], exactMatch: false));
        Assert.Equal(["1"], Rows("""SELECT j -> 'a' FROM (VALUES ('{"a":1}')) t(j) WHERE lower(j -> 'a') = '1'""").Select(static row => row[0]));
    }

    /// <summary>A text that is no JSON fails the query where it is read, says why and where; a key that is none is refused as the query is compiled.</summary>
    [Theory]
    [InlineData("""'{"a":1' -> 'b'""", "is no JSON: The input ends inside a value.")]
    [InlineData("""'{"a":1} x' ->> 'a'""", "There is more behind the value (at byte 8)")]
    [InlineData("json_type('')", "is no JSON")]
    [InlineData("json_keys('{')", "json_valid(x) tells which are")]
    [InlineData("'{}' -> ''", "The key is empty")]
    [InlineData("'{}' -> '/a/b'", "is a JSON pointer")]
    [InlineData("json_type('{}', '$.a[*]')", "a path with * leads to many")]
    [InlineData("from_json('{}', 'STRUCT(a NOTYPE)')", "is no type")]
    [InlineData("from_json('{}', '{\"a\": 1}')", "1 says no type")]
    [InlineData("from_json('{}', '{\"a\"')", "The type is no JSON")]
    [InlineData("from_json('{}', '{\"a\": \"INTEGER\", \"A\": \"INTEGER\"}')", "two fields named A")]
    [InlineData("from_json('{', 'STRUCT(a INTEGER)')", "is no JSON")]
    [InlineData("from_json('{}', s)", "must be text written as a literal")]
    [InlineData("'{}' -> '$a'", "A name that begins with $ is '$.\"$a\"'")]
    [InlineData("s -> s", "is written as a literal or given as a parameter")]
    [InlineData("'{}' ->> 'a'::INTEGER", "('{}' ->> 'a')::INTEGER")]
    [InlineData("'{}' ->> 'a'[1]", "('{}' ->> 'a')[1]")]
    [InlineData("{'a': 1} -> 'a'", "A struct's field is read as s.a")]
    [InlineData("[1] -> 0", "from 1 on")]
    [InlineData("lower(x -> x + 1)", "stands in list_transform and list_filter alone")]
    [InlineData("lower(q -> q + 1)", "stands as the second argument of list_transform")]
    [InlineData("s ? 'a'", "json_exists(j, 'key')")]
    [InlineData("json_extract('{}')", "takes 2 argument(s)")]
    public void WhatIsNoJson_OrNoKey_IsTold(string value, string message) => Assert.Contains(message, Assert.ThrowsAny<Exception>(() => Rows($"SELECT {value} FROM (VALUES ('a', 'b')) t(s, x)")).Message);

    /// <summary>A random number for each row and for each place it is written at, evenly from 0 to 1.</summary>
    [Fact]
    public void ARandomNumber_IsAnotherForEachRow()
    {
        object?[] row = Rows("SELECT count(DISTINCT x), min(x), max(x), avg(x), count(*) FILTER (WHERE x = y), typeof(min(x)) FROM (SELECT random() AS x, random() AS y FROM range(100000) r(i)) q").Single();
        Assert.Equal(100000L, Convert.ToInt64(row[0]));
        Assert.InRange((double)row[1]!, 0, 0.001);
        Assert.InRange((double)row[2]!, 0.999, 1);
        Assert.InRange((double)row[3]!, 0.49, 0.51);
        Assert.Equal(0L, Convert.ToInt64(row[4]));
        Assert.Equal("DOUBLE", row[5]);
        Assert.InRange(Convert.ToInt64(Rows("SELECT count(*) FROM range(100000) r(i) WHERE random() < 0.1").Single()[0]), 9000, 11000);
    }

    /// <summary>What a cast to or from bytes leaves open is said by a function; initcap has a rule of its own in each database.</summary>
    [Theory]
    [InlineData("s::BLOB", "encode(x)")]
    [InlineData("encode(s)::VARCHAR", "decode(x)")]
    [InlineData("encode(s)::INTEGER", "Cannot cast BLOB to INTEGER")]
    [InlineData("decode(s)", "decode() takes a BLOB")]
    [InlineData("md5(1)", "md5() is text or a BLOB")]
    [InlineData("initcap(s)", "upper(left(x, 1))")]
    [InlineData("iif(true, 1)", "iif(condition, value, other value)")]
    public void WhatBytesCannotDo_IsSaid(string value, string message) => Assert.Contains(message, Assert.ThrowsAny<Exception>(() => Rows($"SELECT {value} FROM txt")).Message);

    /// <summary>What no text comes of fails on the rows that reach it: a number that is no character's, a length below 0 (which DuckDB counts backwards), more than a text holds.</summary>
    [Fact]
    public void ATextThatCannotBe_Fails()
    {
        foreach (string code in (string[])["-1", "i + 1114105", "i * 0 + 55296", "57343"])
            Assert.Contains("chr() takes the number of a character of Unicode, not ", Assert.Throws<InvalidOperationException>(() => Rows($"SELECT chr({code}) FROM num")).Message);
        Assert.Contains("The length of substr() cannot be negative", Assert.Throws<InvalidOperationException>(() => Rows("SELECT substr(s, 1, length(s) - 5) FROM txt")).Message);
        Assert.Equal(9, Rows("SELECT CASE WHEN length(s) >= 5 THEN substr(s, 1, length(s) - 5) END, chr(coalesce(length(s), 65)) FROM txt").Count);
        Assert.Contains("more than a text holds", Assert.Throws<NotSupportedException>(() => Rows("SELECT repeat(s, 1000000000000) FROM txt")).Message);
    }

    /// <summary>
    /// Inside a value a null is the smallest, whatever the sort says of whole nulls: a map with a null value sorts before the map
    /// with a value under that key, and behind it downwards. (DuckDB and PostgreSQL put it last: SEMANTICS.md, "Lists, structs and maps as values".)
    /// </summary>
    [Fact]
    public void ANullInsideAMap_SortsBeforeEveryValue()
    {
        const string Three = "(SELECT 1 AS x, MAP {'a': 1} AS m UNION ALL SELECT 2, MAP {'a': CAST(NULL AS INTEGER)} UNION ALL SELECT 3, MAP {'a': -5}) t";
        Assert.Equal([2, 3, 1], Rows($"SELECT x FROM {Three} ORDER BY m").Select(static r => Convert.ToInt32(r[0])));
        Assert.Equal([2, 3, 1], Rows($"SELECT x FROM {Three} ORDER BY m NULLS LAST").Select(static r => Convert.ToInt32(r[0])));
        Assert.Equal([1, 3, 2], Rows($"SELECT x FROM {Three} ORDER BY m DESC NULLS FIRST").Select(static r => Convert.ToInt32(r[0])));
        // The whole null alone is where the sort says.
        Assert.Equal([3, 4, 1, 5, 2, 6], Rows("SELECT id FROM maps ORDER BY m NULLS FIRST, id").Select(static r => Convert.ToInt32(r[0])));
        Assert.Equal([6, 2, 1, 5, 4, 3], Rows("SELECT id FROM maps ORDER BY m DESC NULLS LAST, id").Select(static r => Convert.ToInt32(r[0])));
    }

    /// <summary>
    /// Structs where the frontend takes more than DuckDB, or something else: a quoted name matches exactly, which tells two fields apart that differ by
    /// case; the fields of a field (`s.n.*`), and of a SELECT item in ORDER BY; what a struct does not meet a cast makes meet.
    /// </summary>
    [Fact]
    public void StructsOfOurOwn()
    {
        void Gives(List<object?[]> expected, string sql) => Assert.Null(SqlOracle.Difference(expected, Rows(sql)));
        Gives([[1, 1.50m, new DateOnly(2024, 2, 29)], [2, null, null]], "SELECT id, s.n.* FROM structs WHERE id < 3 ORDER BY id");
        Gives([[1, 1], [1, 2], [2, 0]], "SELECT structs.k.* FROM structs WHERE k IS NOT NULL GROUP BY k ORDER BY 1, 2");
        Gives([[3], [2], [1]], "SELECT o FROM (SELECT {'v': o} AS r, o FROM t WHERE g = 1) q ORDER BY r.v DESC");
        Gives([[new object?[] { 3 }], [new object?[] { 2 }], [new object?[] { 1 }]], "SELECT {'v': o} AS r FROM t WHERE g = 1 ORDER BY r.v DESC");
        Gives([[true]], "SELECT CAST({'y': 1, 'x': 2} AS STRUCT(x INTEGER, y INTEGER)) = {'x': 2, 'y': 1}");
        // A null inside is the smallest, as in a map; a whole one is where the sort says.
        Gives([[2], [3], [1], [4]], "SELECT x FROM (VALUES (1, {'a': 1}), (2, {'a': NULL}), (3, {'a': -5}), (4, NULL)) v(x, r) ORDER BY r NULLS LAST");
        Gives([[1], [3], [2], [4]], "SELECT x FROM (VALUES (1, {'a': 1}), (2, {'a': NULL}), (3, {'a': -5}), (4, NULL)) v(x, r) ORDER BY r DESC");
    }

    /// <summary>
    /// Lists side by side and maps of entries where they are ours: the structs' fields go by the lists' names, a key that comes again takes the last value (DuckDB: fails), and a NULL
    /// key or entry fails the query on the rows that reach it alone.
    /// </summary>
    [Fact]
    public void ListsSideBySideAndMapsOfEntries_OfOurOwn()
    {
        void Gives(List<object?[]> expected, string sql) => Assert.Null(SqlOracle.Difference(expected, Rows(sql)));
        Gives([[1, 1, 3, "b", 2], [1, 2, 1, "a", null], [1, 3, 2, null, null]], "SELECT id, n, z.a, z.S, z.f3 FROM arrays, UNNEST(list_zip(a, arrays.s, [id + 1])) WITH ORDINALITY u(z, n) WHERE id = 1 ORDER BY n");
        Gives([[1, "x"]], "SELECT z.n, z.p FROM (SELECT list_zip(n := [1], p := ['x'])[1] AS z) q");
        Gives([[2, 3]], "SELECT cardinality(m), m['a'] FROM (SELECT map_from_entries([{'k': 'a', 'v': 1}, {'k': 'b', 'v': 2}, {'k': 'a', 'v': 3}]) AS m) q");
        Gives([[new object?[] { "a", "b" }]], "SELECT map_keys(map_from_entries([{'k': 'a', 'v': 1}, {'k': 'b', 'v': 2}, {'k': 'a', 'v': 3}]))");
        const string Entries = "SELECT id, list_transform(a, x -> {'k': x, 'v': id}) AS e FROM arrays";
        Assert.Contains("A map key is NULL", Assert.Throws<InvalidOperationException>(() => Rows($"SELECT map_from_entries(e) FROM ({Entries}) q")).Message);
        Assert.Contains("A map key is NULL", Assert.Throws<InvalidOperationException>(() => Rows("SELECT map_from_entries(list_transform(a, x -> CASE WHEN x > 2 THEN {'k': x, 'v': id} END)) FROM arrays")).Message);
        Gives([[1, 1], [2, 2], [3, null], [4, null], [5, null], [6, null]], $"SELECT id, (CASE WHEN id < 3 THEN map_from_entries(e) END)[CASE WHEN id = 1 THEN 1 ELSE 5 END] FROM ({Entries}) q ORDER BY id");
        // The map behind the test is itself a condition's: reached where its keys are none of them null.
        Gives([[1], [2]], $"SELECT id FROM ({Entries}) q WHERE id < 3 AND cardinality(map_from_entries(e)) > 0 AND map_from_entries(e)[id] IS DISTINCT FROM 7 ORDER BY id");
    }

    /// <summary>A map of entries fails under the conditions alone it is reached under, and a condition that holds one is copied into the guards behind it as one that does not fail.</summary>
    [Fact]
    public void AMapOfEntries_IsGuarded()
    {
        static ScalarExpr Call(ScalarFunction function, LogicalType type, params ScalarExpr[] arguments) => ScalarExpr.NewFunction(function, Microsoft.FSharp.Collections.ListModule.OfArray(arguments), type);
        ScalarExpr always = ScalarExpr.NewLiteral(LiteralValue.NewBool(true)), test = ScalarExpr.NewColumn("test");
        ScalarExpr map = Call(ScalarFunction.MapOfEntries, LogicalType.Unknown, ScalarExpr.NewColumn("entries"), always), holds = Call(ScalarFunction.MapContainsKey, LogicalTypes.Boolean, map, ScalarExpr.NewColumn("k"));
        var guarded = (ScalarExpr.Conditional)RaisingGuards.ofExpr(ScalarExpr.NewConditional(test, map, ScalarExpr.NewConditional(holds, map, map)));
        Assert.NotEqual(always, Guard(guarded.ifTrue));
        var inner = (ScalarExpr.Conditional)guarded.ifFalse;
        // (Of the maps in the guards none has the guard that is always true.)
        List<ScalarExpr> copies = [.. Maps(Guard(inner.ifTrue))];
        Assert.NotEmpty(copies);
        Assert.All(copies, copy => Assert.True(((ScalarExpr.Function)Guard(copy)).func.IsListAll));

        static ScalarExpr Guard(ScalarExpr map) => ((ScalarExpr.Function)map).args[1];

        static IEnumerable<ScalarExpr> Maps(ScalarExpr e) => [.. e is ScalarExpr.Function { func.IsMapOfEntries: true } ? (ScalarExpr[])[e] : [], .. ScalarExprOps.children(e).SelectMany(Maps)];
    }

    /// <summary>A NULL is an item, equal to a NULL, to all that is asked of two lists (DuckDB: to list_has_all alone); a NULL list gives NULL.</summary>
    [Fact]
    public void ItemsTwoListsShare_NullsToo()
    {
        const string Rows4 = "(VALUES (1, [1, NULL], [NULL, 2, NULL]), (2, [1], [NULL, 1]), (3, [NULL, 1], [1]), (4, NULL, [1])) v(id, a, b)";
        Assert.Null(SqlOracle.Difference(
            [[1, new object?[] { null }, true, false], [2, new object?[] { 1 }, true, false], [3, new object?[] { 1 }, true, true], [4, null, null, null]],
            Rows($"SELECT id, list_intersect(a, b), a && b, a @> b FROM {Rows4} ORDER BY id")));
        Assert.Null(SqlOracle.Difference([[null, null, null]], Rows("SELECT list_intersect([1], NULL), NULL && [1], list_has_all(NULL, NULL)")));
    }

    /// <summary>Of values that come as often mode() takes the least, wherever they stand and whatever threads there are (DuckDB: the first met); NaN is one value, above every number.</summary>
    [Fact]
    public void ModeOfValuesAsFrequent_IsTheLeast()
    {
        void Gives(List<object?[]> expected, string sql) => Assert.Null(SqlOracle.Difference(expected, Rows(sql)));
        Gives([[1, "a", null]], "SELECT mode(x), mode(s), mode(n) FROM (VALUES (2, 'b', CAST(NULL AS INTEGER)), (1, 'c', NULL), (3, 'a', NULL), (1, 'a', NULL), (2, 'b', NULL)) v(x, s, n)");
        Gives([[1.5, double.NaN, double.NaN]], "SELECT mode(x), mode(x ORDER BY x DESC), mode(y) FROM (VALUES ('NaN'::DOUBLE, 'NaN'::DOUBLE), (1.5, 1), ('NaN'::DOUBLE, 'NaN'::DOUBLE), (1.5, 2)) v(x, y)");
        Gives([[1, new object?[] { 1 }], [2, new object?[] { 2, 3 }]], "SELECT g, mode(l) FROM (VALUES (1, [2]), (1, [1]), (2, [2, 3]), (2, [2]), (2, [2, 3])) v(g, l) GROUP BY g ORDER BY g");
    }

    /// <summary>The numbers of a series are of the type that is named; they reach the ends of it, and of BIGINT.</summary>
    [Theory]
    [InlineData("TINYINT", -128, 127, 5, typeof(sbyte))]
    [InlineData("SMALLINT", 32767, -32768, -1000, typeof(short))]
    [InlineData("INTEGER", int.MinValue, int.MaxValue, 100_000_007, typeof(int))]
    [InlineData("BIGINT", long.MinValue, long.MaxValue, long.MaxValue / 9, typeof(long))]
    [InlineData("UTINYINT", 0, 255, 1, typeof(byte))]
    [InlineData("USMALLINT", 65535, 0, -77, typeof(ushort))]
    [InlineData("UINTEGER", 0, uint.MaxValue, 100_000_007, typeof(uint))]
    [InlineData("UBIGINT", 0, long.MaxValue, long.MaxValue / 20, typeof(ulong))]
    public void ASeries_IsOfTheTypeNamed(string type, long first, long stop, long step, Type clr)
    {
        List<object> expected = [];
        for (Int128 n = first; step > 0 ? n <= stop : n >= stop; n += step) expected.Add(Convert.ChangeType((long)n, clr));
        // (The first of BIGINT is no literal: its digits are read before their sign.)
        string from = first == long.MinValue ? "-9223372036854775807 - 1" : $"{first}";
        Assert.Equal(expected, Rows($"SELECT g FROM generate_series({from}, {stop}, {step}, type := {type}) g").Select(static r => r[0]));
    }

    /// <summary>A series is made as it is read, its order known: no sort, and the first rows of ten thousand million at once.</summary>
    [Fact]
    public void ASeries_IsNoLongerThanWhatIsReadOfIt()
    {
        Assert.Equal([[3L], [4L]], Rows("SELECT i FROM range(10000000000) g(i) WHERE i > 2 ORDER BY i LIMIT 2"));
        var (plan, _, _) = SqlFrontend.Plan(_tables.Catalog, new MemoryBatchSourceTests.Backend(), "SELECT i FROM range(5, 0, -1) g(i) ORDER BY i DESC");
        Assert.DoesNotContain("Sort", IrOps.Format(plan));
        Assert.Equal([[131073L, 131072L * 131073]], Rows("SELECT count(*), sum(i) * 2 FROM generate_series(131072) g(i)"));
    }

    /// <summary>What is wrong with a row's numbers fails the query as it runs, where the row is reached: a step of 0, a number the type named does not hold, lists beyond what a block holds.</summary>
    [Theory]
    [InlineData("SELECT id, j FROM arrays, range(5, 1, id - 3) g(j)", "The step of range(5, 1, 0) is 0")]
    [InlineData("SELECT generate_series(1, 5, id - 3) FROM arrays", "The step of generate_series(1, 5, 0) is 0")]
    [InlineData("SELECT count(*) FROM arrays, range(-9223372036854775807, 9223372036854775807 - id) g(j)", "More numbers than a BIGINT counts: range(-9223372036854775807, 9223372036854775806, 1)")]
    [InlineData("SELECT range(id * 100000000) FROM arrays", "have more than 134217728 numbers in one block")]
    [InlineData("SELECT j FROM arrays, range(id * 100, type := TINYINT) g(j)", "overflow")]
    [InlineData("SELECT range(id * 100, type := TINYINT) FROM arrays", "overflow")]
    public void ASeriesOfARow_FailsWhereItIsNone(string sql, string message)
    {
        Assert.Contains(message, Assert.ThrowsAny<Exception>(() => Rows(sql)).Message);
        Assert.NotEmpty(Rows(sql.Replace("FROM arrays", "FROM (SELECT * FROM arrays WHERE id = 1) arrays").Replace("id * 100000000", "id").Replace("-9223372036854775807,", "9223372036854775800,")));
        // Of a row that is not reached nothing fails.
        if (sql.StartsWith("SELECT range(id * 100000000)", StringComparison.Ordinal)) Assert.NotEmpty(Rows("SELECT CASE WHEN id < 1 THEN range(id * 100000000) END FROM arrays"));
    }

    /// <summary>A row's numbers in FROM are made a block at a time, no list of them: more than a list holds, the first of them alone where no more are read; of the type named.</summary>
    [Fact]
    public void ARowsNumbers_AreNoList()
    {
        Assert.Equal([[1, 0L], [1, 1L]], Rows("SELECT id, j FROM arrays, range(id * 10000000000) g(j) LIMIT 2"));
        Assert.Equal([[200000000L, 199999999L]], Rows("SELECT count(*), max(i) FROM (SELECT 200000000 AS n) t, range(n) g(i)"));
        Assert.Equal([[1, (sbyte)-1], [1, (sbyte)0]], Rows("SELECT id, j FROM arrays, generate_series(-id, 0, type := TINYINT) g(j) WHERE id = 1 ORDER BY j"));
        Assert.Equal([[new object?[] { (short)1, (short)2 }]], Rows("SELECT range(id, 3, type := SMALLINT) FROM arrays WHERE id = 1"));
        Assert.Equal([[long.MaxValue - 1], [long.MaxValue]], Rows("SELECT j FROM arrays, generate_series(9223372036854775807 - id, 9223372036854775807) g(j) WHERE id = 1 ORDER BY j"));
        Assert.Equal([[-long.MaxValue], [0L], [long.MaxValue]], Rows("SELECT i FROM (SELECT 9223372036854775807 AS m) t, generate_series(-m, m, m) g(i) ORDER BY i"));
    }

    /// <summary>
    /// A series of dates gives DATEs, by months each worked out from the start: the day of the month it has, or the month's last. (DuckDB goes on from the one
    /// before, and stays on the 29th.) Over constants, over the values of rows, and as a list.
    /// </summary>
    [Theory]
    [InlineData("range", "2024-01-31", "2024-05-31", "1 MONTH", "2024-01-31 2024-02-29 2024-03-31 2024-04-30")]
    [InlineData("generate_series", "2024-01-31", "2024-05-31", "1 MONTH", "2024-01-31 2024-02-29 2024-03-31 2024-04-30 2024-05-31")]
    [InlineData("generate_series", "2024-01-31", "2024-04-30", "1 MONTH", "2024-01-31 2024-02-29 2024-03-31 2024-04-30")]
    [InlineData("range", "2024-01-31", "2024-04-30", "1 MONTH", "2024-01-31 2024-02-29 2024-03-31")]
    [InlineData("generate_series", "2024-01-31", "2024-04-29", "1 MONTH", "2024-01-31 2024-02-29 2024-03-31")]
    [InlineData("generate_series", "2024-05-31", "2024-02-29", "'-1' MONTH", "2024-05-31 2024-04-30 2024-03-31 2024-02-29")]
    [InlineData("range", "2024-05-31", "2024-02-29", "'-1' MONTH", "2024-05-31 2024-04-30 2024-03-31")]
    [InlineData("range", "2024-05-31", "2024-02-28", "'-1' MONTH", "2024-05-31 2024-04-30 2024-03-31 2024-02-29")]
    [InlineData("generate_series", "2024-02-29", "2032-02-29", "1 YEAR", "2024-02-29 2025-02-28 2026-02-28 2027-02-28 2028-02-29 2029-02-28 2030-02-28 2031-02-28 2032-02-29")]
    [InlineData("generate_series", "9999-11-30", "9999-12-31", "1 MONTH", "9999-11-30 9999-12-30")]
    [InlineData("generate_series", "9999-12-30", "9999-12-31", "1 DAY", "9999-12-30 9999-12-31")]
    [InlineData("generate_series", "0001-01-02", "0001-01-01", "'-1' DAY", "0001-01-02 0001-01-01")]
    [InlineData("generate_series", "2024-01-31", "2024-02-29", "10000000 MONTH", "2024-01-31")]
    [InlineData("generate_series", "2024-01-31", "2024-01-30", "1 MONTH", "")]
    public void ASeriesOfDates_IsWorkedOutFromItsStart(string name, string first, string stop, string step, string dates)
    {
        object[] expected = [.. dates.Split(' ', StringSplitOptions.RemoveEmptyEntries).Select(static d => (object)DateOnly.ParseExact(d, "yyyy-MM-dd"))];
        Assert.Equal(expected, Rows($"SELECT d FROM {name}(DATE '{first}', DATE '{stop}', INTERVAL {step}) d ORDER BY d {(step.StartsWith('\'') ? "DESC" : "")}").Select(static r => r[0]));
        string row = $"FROM (VALUES (DATE '{first}', DATE '{stop}'), (NULL, NULL)) v(a, b)";
        Assert.Equal(expected, Rows($"SELECT d {row}, {name}(a, b, INTERVAL {step}) WITH ORDINALITY g(d, n) ORDER BY n").Select(static r => r[0]));
        Assert.Equal([expected], Rows($"SELECT {name}(a, b, INTERVAL {step}) {row} WHERE a IS NOT NULL").Select(static r => r[0]));
    }

    /// <summary>The name of a series, or of UNNEST, is that of its one column too, unless a column has it.</summary>
    [Fact]
    public void TheNameOfAnItem_IsItsColumn()
    {
        Assert.Equal([[2L, 2L, 2L]], Rows("SELECT g, g.generate_series, generate_series FROM generate_series(1, 3) g WHERE g = 2"));
        Assert.Equal([[7L, 1L]], Rows("SELECT g, ordinality FROM range(7, 8) WITH ORDINALITY g"));
        Assert.Equal([[1], [2]], Rows("SELECT x FROM UNNEST([2, 1]) x ORDER BY x"));
        Assert.Equal([[5]], Rows("SELECT x.a FROM UNNEST([{'a': 5}]) x"));
        Assert.Equal([[9]], Rows("SELECT g FROM range(1) g, (VALUES (9)) v(g)"));
        Assert.Contains("The name g is given to two tables", Assert.Throws<SqlException>(() => Rows("SELECT g FROM range(1) g(a), range(1) g(b)")).Message);
    }

    [Theory]
    [InlineData("range(1, 5, 0)", "The step of range is 0")]
    [InlineData("generate_series(1, 5, 1 - 1)", "The step of generate_series is 0")]
    [InlineData("range(DATE '2024-01-01', DATE '2024-02-01', INTERVAL 0 MONTH)", "The step of range is 0")]
    [InlineData("range(DATE '2024-01-01', DATE '2024-02-01')", "range takes of dates a start, a stop and a step")]
    [InlineData("range(DATE '2024-01-01', DATE '2024-02-01', 1)", "The step of range is an interval of days, months or years")]
    [InlineData("range(1, DATE '2024-02-01', INTERVAL 1 DAY)", "The start of range is a value of type INTEGER")]
    [InlineData("range(1, 5, INTERVAL 1 DAY)", "The start of range is a value of type INTEGER")]
    [InlineData("range(DATE '2024-01-01', '2024-02-01', INTERVAL 1 DAY)", "The stop of range is a value of type VARCHAR")]
    [InlineData("range(TIMESTAMP '2024-01-01 00:00:00', DATE '2024-02-01', INTERVAL 1 DAY)", "range gives dates or whole numbers, no timestamps")]
    [InlineData("range(DATE '2024-01-01', DATE '2024-02-01', INTERVAL 1 DAY, type := INTEGER)", "The type := ... of range is that of whole numbers")]
    [InlineData("range(DATE '2024-01-01', DATE '2024-02-01', INTERVAL 1000000000 YEAR)", "longer than the calendar")]
    [InlineData("range(1.5)", "range takes whole numbers, or dates, not a value of type DECIMAL")]
    [InlineData("range('5')", "range takes whole numbers, or dates")]
    [InlineData("range()", "Expected an expression")]
    [InlineData("range(1, 2, 3, 4)", "range takes one to three numbers, not 4")]
    [InlineData("range(type := INTEGER)", "range takes one to three numbers, not 0")]
    [InlineData("range(1, step := 3)", "range has no option step")]
    [InlineData("range(1, type := INTEGER, type := INTEGER)", "range is given its type twice")]
    [InlineData("range(1, type := DOUBLE)", "The numbers of range are of an integer type")]
    [InlineData("range(0, 200, type := TINYINT)", "range gives 199, which is outside the range of TINYINT")]
    [InlineData("generate_series(-1, 5, type := UBIGINT)", "generate_series gives -1, which is outside the range of UBIGINT")]
    [InlineData("range(CAST(300 AS TINYINT))", "300 is outside the range of TINYINT")]
    [InlineData("range(9223372036854775807 + 1)", "outside the range of BIGINT")]
    [InlineData("range(-9223372036854775807, 9223372036854775807)", "more than a table has")]
    [InlineData("range(3) g(a, b)", "range gives one column")]
    [InlineData("range(3) WITH ORDINALITY g(a, b, c)", "range WITH ORDINALITY gives two columns")]
    [InlineData("arrays, range(d)", "range takes whole numbers, or dates, not a value of type DECIMAL")]
    [InlineData("arrays, range(id, 9, 0)", "The step of range is 0")]
    [InlineData("arrays, range((SELECT max(o) FROM t WHERE t.o < arrays.id)) g(j)", "A subquery in range that reads a column of the tables to its left")]
    [InlineData("arrays RIGHT JOIN range(id) g(j) ON g.j = id", "A RIGHT JOIN cannot take range")]
    [InlineData("arrays LEFT JOIN range(id) g(j) ON g.j = 1", "A LEFT JOIN with range takes the condition ON TRUE")]
    [InlineData("arrays JOIN generate_series(id) g(id) USING (id)", "generate_series is not joined with USING")]
    [InlineData("(SELECT range(row_number() OVER (ORDER BY id), 5) FROM arrays) q", "A window function in range() is not supported")]
    public void ASeriesThatIsNone_IsRefusedByName(string from, string message) =>
        Assert.Contains(message, Assert.Throws<SqlException>(() => Rows($"SELECT * FROM {from}")).Message);

    /// <summary>UNNEST of several lists in FROM, which DuckDB takes in SELECT alone: the same rows as there, the rows without items too where the join keeps them.</summary>
    [Theory]
    [InlineData("SELECT id, x, y FROM arrays, UNNEST(a, s) u(x, y) ORDER BY id, x, y", "SELECT id, unnest(a) AS x, unnest(s) AS y FROM arrays ORDER BY id, x, y")]
    [InlineData("SELECT id, unnest1, z, unnest3 FROM arrays, UNNEST(a, [id], d) u(unnest1, z) ORDER BY 1, 2, 3, 4", "SELECT id, unnest(a), unnest([id]), unnest(d) FROM arrays ORDER BY 1, 2, 3, 4")]
    [InlineData("SELECT id, n, x, y FROM arrays, UNNEST(a, s) WITH ORDINALITY u(x, y, n) WHERE n > 1 ORDER BY id, n", "SELECT * FROM (SELECT id, unnest(range(1, greatest(len(a), len(s)) + 1)) AS n, unnest(a) AS x, unnest(s) AS y FROM arrays) WHERE n > 1 ORDER BY id, n")]
    [InlineData("SELECT id, x, y, n FROM arrays LEFT JOIN UNNEST(a, d) WITH ORDINALITY u(x, y, n) ON TRUE WHERE x IS NULL AND y IS NULL ORDER BY id, n", "SELECT * FROM (VALUES (2, NULL, NULL, NULL)) v(id, x, y, n) WHERE false UNION ALL SELECT id, NULL, NULL, CASE WHEN id = 6 THEN 2 END FROM arrays WHERE id IN (3, 4, 6) ORDER BY id")]
    public void SeveralLists_LieSideBySide(string ours, string sql)
    {
        string? difference = SqlOracle.Difference(SqlOracle.DuckDbRows(_tables.Directory, sql), Rows(ours));
        Assert.True(difference is null, difference);
    }

    /// <summary>A subquery over a list of the row around is computed for each row by its number: no list is a key. One over a number of it is for each of the numbers there are.</summary>
    [Theory]
    [InlineData("SELECT id, (SELECT sum(x) FROM UNNEST(a) u(x)) AS n FROM arrays ORDER BY id", true)]
    [InlineData("SELECT id, (SELECT count(*) FROM UNNEST(map_keys(m)) u(x)) AS n FROM maps ORDER BY id", true)]
    [InlineData("SELECT id FROM arrays WHERE EXISTS (SELECT 1 FROM UNNEST(a) u(x) WHERE x > id) ORDER BY id", true)]
    [InlineData("SELECT * FROM arrays WHERE EXISTS (SELECT 1 FROM UNNEST(a) u(x) WHERE x > 3) OR EXISTS (SELECT 1 FROM UNNEST(s) u(x) WHERE x = 'x') ORDER BY id", true)]
    [InlineData("SELECT * FROM arrays WHERE 1 NOT IN (SELECT x FROM UNNEST(a) u(x)) AND i IS NOT NULL ORDER BY id", true)]
    [InlineData("SELECT * FROM arrays WHERE i IN (SELECT x - 1 FROM UNNEST(a) u(x)) ORDER BY id", true)]
    [InlineData("SELECT * FROM arrays, LATERAL (SELECT x FROM UNNEST(a) u(x) ORDER BY x DESC LIMIT 1) q ORDER BY id", true)]
    [InlineData("SELECT id, (SELECT sum(x) FROM UNNEST([i, 1]) u(x)) AS n FROM arrays ORDER BY id", false)]
    public void ASubqueryOverAListOfTheRow_GoesByItsNumber(string sql, bool numbered)
    {
        string plan = IrOps.Format(SqlFrontend.Plan(_tables.Catalog, new MemoryBatchSourceTests.Backend(), sql).Item1);
        Assert.Equal(numbered, plan.Contains("WithRowIndex"));
        Assert.Equal(numbered, !plan.Contains("Distinct: subset=None keep=First"));
        string? difference = SqlOracle.Difference(SqlOracle.DuckDbRows(_tables.Directory, sql), Rows(sql));
        Assert.True(difference is null, difference);
    }

    /// <summary>
    /// The conditions on the rows alone filter and join them before their lists are taken apart: no join of every row with every other, and the lists of
    /// the rows left alone. One that may fail runs on the rows that have an item.
    /// </summary>
    [Fact]
    public void RowsAreFilteredAndJoined_BeforeTheirListsAreTakenApart()
    {
        foreach (string unnest in (string[])[", UNNEST(r.a) u(v)", " LEFT JOIN UNNEST(r.a) u(v) ON TRUE", ", UNNEST(r.a, r.s) WITH ORDINALITY u(v, w, n)"])
        {
            string plan = IrOps.Format(SqlFrontend.Plan(_tables.Catalog, new MemoryBatchSourceTests.Backend(), $"SELECT r.id, v, t.o FROM arrays r, t{unnest} WHERE r.id = t.o AND t.g = 1 AND r.i > 0").Item1);
            Assert.DoesNotContain("Cross", plan);
            Assert.True(plan.LastIndexOf("Explode", StringComparison.Ordinal) is var explode and >= 0 && explode < plan.IndexOf("Join", StringComparison.Ordinal) && explode < plan.IndexOf("Filter", StringComparison.Ordinal), plan);
        }
        string outside = IrOps.Format(SqlFrontend.Plan(_tables.Catalog, new MemoryBatchSourceTests.Backend(), "SELECT * FROM (SELECT id, unnest(a) AS v FROM arrays) q WHERE id = 1").Item1);
        Assert.True(outside.IndexOf("Explode", StringComparison.Ordinal) < outside.IndexOf("Filter", StringComparison.Ordinal), outside);

        const string Two = "(VALUES (1, [5], '7'), (2, CAST(NULL AS INTEGER[]), 'x')) q(id, l, s)";
        Assert.Equal([[1, 5]], Rows($"SELECT id, v FROM {Two}, UNNEST(l) u(v) WHERE CAST(s AS INTEGER) = 7"));
        Assert.ThrowsAny<Exception>(() => Rows($"SELECT id, v FROM {Two} LEFT JOIN UNNEST(l) u(v) ON TRUE WHERE CAST(s AS INTEGER) = 7"));
    }

    /// <summary>
    /// Of a struct in a file the fields a query reads are read alone; also where they are read behind other rows' work;
    /// the struct is read whole where it is needed whole.
    /// </summary>
    [Theory]
    [InlineData("SELECT id, s.a FROM structs ORDER BY id", "s.a")]
    [InlineData("SELECT id, s.b, s.a, s.b || 'x' AS c FROM structs ORDER BY id", "s.a s.B")]
    [InlineData("SELECT id, s.n.d, k.y + k.x AS z FROM structs ORDER BY id", "s.n.d k")]
    [InlineData("SELECT id, s.n, s.n.c, s.a FROM structs ORDER BY id", "s.a s.n")]
    [InlineData("SELECT id, s IS NULL AS a, s.n IS NULL AS b, s.n.c FROM structs ORDER BY id", "s.n.c")]
    [InlineData("SELECT id, s IS NULL AS a FROM structs ORDER BY id", "s.a")]
    [InlineData("SELECT id, s, s.a FROM structs ORDER BY id", "s")]
    [InlineData("SELECT id, s.b FROM structs WHERE s.a = 1 ORDER BY id", "s.B")]
    [InlineData("SELECT s.a, max(k.y) AS m FROM structs GROUP BY s.a ORDER BY 1", "s.a k.y")]
    [InlineData("SELECT id, s.b FROM structs WHERE id = 4 AND s.b <> 'one'", "s.B")]
    // Behind joins (either side, a side missing), sorts, windows, UNION, UNNEST, groups, DISTINCT ON and queries read twice, by other names.
    [InlineData("SELECT x.id, x.s.a, y.k.y FROM structs x JOIN structs y ON x.id = y.k.x ORDER BY 1, 2, 3", "s.a k.x k.y")]
    [InlineData("SELECT x.id, y.s.a, x.s.b, y.s.n.c FROM structs x LEFT JOIN structs y ON x.id = y.id + 1 ORDER BY 1", "s.a s.B s.n.c")]
    [InlineData("SELECT x.id, y.id AS i, x.k.x, y.k.x AS z FROM structs x FULL JOIN structs y ON x.id = y.id + 3 ORDER BY 1, 2", "k.x")]
    [InlineData("SELECT x.id, y.s FROM structs x JOIN structs y ON x.id = y.id ORDER BY x.s.a, x.id", "s.a s")]
    [InlineData("SELECT x.id, y.s = x.s AS e, x.s.a FROM structs x JOIN structs y ON x.id = y.id ORDER BY 1", "s")]
    [InlineData("SELECT x.id, x.s.b FROM structs x WHERE x.k.x = 1 AND EXISTS (SELECT 1 FROM structs y WHERE y.k.y > x.k.y) ORDER BY 1", "s.B k.y")]
    [InlineData("SELECT x.id, x.s.b FROM structs x JOIN structs y ON x.id = y.id WHERE x.s.a = 1 AND x.s.b || y.s.b <> 'x' ORDER BY 1", "s.B")]
    [InlineData("SELECT id, s.b FROM structs ORDER BY s.n.d, id LIMIT 3", "s.B s.n.d")]
    [InlineData("SELECT id, s.n.c, s.n FROM structs ORDER BY s.a, id", "s.a s.n")]
    [InlineData("SELECT id, s.b, row_number() OVER (PARTITION BY k.x ORDER BY id) AS r FROM structs ORDER BY id", "s.B k.x")]
    [InlineData("SELECT q.id, q.r, q.t.c FROM (SELECT id, s.n AS t, sum(id) OVER (ORDER BY id) AS r FROM structs) q ORDER BY id", "s.n.c")]
    [InlineData("SELECT q.i, q.t.a FROM (SELECT id AS i, s AS t FROM structs UNION ALL SELECT id + 10, s FROM structs WHERE id > 2) q ORDER BY i", "s.a")]
    [InlineData("SELECT q.t.a FROM (SELECT s AS t FROM structs UNION ALL SELECT s AS v FROM structs) q ORDER BY 1", "s.a")]
    [InlineData("SELECT q.t.a FROM (SELECT s AS t FROM structs UNION SELECT s FROM structs) q ORDER BY 1", "s")]
    [InlineData("SELECT id, s.a, x.qty FROM structs, UNNEST(items) u(x) ORDER BY 1, 2, 3", "s.a items.qty")]
    [InlineData("WITH q AS (SELECT id, s, k FROM structs WHERE id <> 3) SELECT a.id, a.s.a, b.k.y FROM q a JOIN q b ON a.id = b.id ORDER BY 1", "s.a k.y")]
    [InlineData("WITH q AS (SELECT id, s FROM structs ORDER BY id LIMIT 4) SELECT a.id, a.s.n.c, b.s.n.d FROM q a JOIN q b ON a.id = b.id ORDER BY 1", "s.n")]
    [InlineData("WITH q AS (SELECT id, s FROM structs ORDER BY id LIMIT 4) SELECT a.id, a.s.n.c, b.s.n FROM q a JOIN q b ON a.id = b.id ORDER BY 1", "s.n")]
    [InlineData("SELECT DISTINCT ON (k.x) k.x, s.b FROM structs ORDER BY k.x, id", "k.x s.B")]
    [InlineData("SELECT x.k.x, y.s.a, count(*) AS n, max(x.s.b) AS m FROM structs x JOIN structs y ON x.k.x = y.id GROUP BY x.k.x, y.s.a ORDER BY 1, 2", "k.x s.a s.B")]
    [InlineData("SELECT x.k.x + 1 AS z, count(*) AS n FROM structs x JOIN structs y ON x.id = y.id GROUP BY x.k.x + 1 ORDER BY 1", "k.x")]
    [InlineData("SELECT x.k.x, x.k.y, sum(x.s.a) AS n FROM structs x JOIN structs y ON x.id = y.id GROUP BY ROLLUP (x.k.x, x.k.y) ORDER BY 1, 2, 3", "k.x k.y s.a")]
    [InlineData("SELECT x.id, list_transform([1, 2], i -> i + x.s.a) AS l FROM structs x JOIN structs y ON x.id = y.id ORDER BY 1", "s.a")]
    // The items of lists: in the scan's own steps and behind others', conditions among them, lambdas in lambdas, nobody reading more than how many there are.
    [InlineData("SELECT id, x.price, x.name FROM structs, UNNEST(items) u(x) WHERE x.qty > 3 ORDER BY 1, 2", "items")]
    [InlineData("SELECT id, x.price FROM structs LEFT JOIN UNNEST(items) u(x) ON TRUE ORDER BY 1, 2", "items.price")]
    [InlineData("SELECT id, x FROM structs, UNNEST(items) u(x) ORDER BY 1, x.price", "items")]
    [InlineData("SELECT id, x.price, x IS NULL AS n FROM structs, UNNEST(items) u(x) ORDER BY 1, 2, 3", "items.price")]
    [InlineData("SELECT id, n FROM structs, UNNEST(items) WITH ORDINALITY u(x, n) ORDER BY 1, 2", "items.qty")]
    [InlineData("SELECT id, x.name, n FROM structs, UNNEST(items) WITH ORDINALITY u(x, n) WHERE n < 2 ORDER BY 1, 3", "items.name")]
    [InlineData("SELECT id, x.name, y FROM structs, UNNEST(list_filter(items, i -> i.qty < 9)) WITH ORDINALITY u(x, y) ORDER BY 1, 3", "items.name items.qty")]
    [InlineData("SELECT id, list_transform(items, (x, i) -> x.price * i) AS l FROM structs ORDER BY id", "items.price")]
    [InlineData("SELECT y.id, x.name FROM structs y JOIN structs z ON y.id = z.id, UNNEST(y.items) u(x) WHERE z.k.x = 1 ORDER BY 1, 2", "items.name")]
    [InlineData("SELECT id, unnest(items).price AS p FROM structs ORDER BY 1, 2", "items.price")]
    [InlineData("SELECT id, list_transform(items, x -> x.price) AS l FROM structs ORDER BY id", "items.price")]
    [InlineData("SELECT id, list_sum(list_transform(items, x -> x.price * x.qty)) AS l, len(items) AS n FROM structs ORDER BY id", "items.price items.qty")]
    [InlineData("SELECT id, len(items) AS n FROM structs ORDER BY id", "items.qty")]
    [InlineData("SELECT id, len(items) AS n, items IS NULL AS m FROM structs WHERE len(items) > 0 ORDER BY id", "items.qty")]
    [InlineData("SELECT id, len(items) AS n, items FROM structs ORDER BY id", "items")]
    // One item of a list, by its place.
    [InlineData("SELECT id, items[1].price AS p FROM structs ORDER BY id", "items.price")]
    [InlineData("SELECT id, items[id].price AS p, items[2].qty AS q FROM structs WHERE id > 1 ORDER BY id", "items.price items.qty")]
    [InlineData("SELECT id, items[1] AS p, items[2].qty AS q FROM structs ORDER BY id", "items")]
    [InlineData("SELECT id, items[2] IS NULL AS n, items[2].name AS q FROM structs ORDER BY id", "items.name")]
    [InlineData("SELECT id, items[1].name AS p FROM structs WHERE items[1].qty > 3 ORDER BY id", "items.name items.qty")]
    [InlineData("SELECT y.id, y.items[z.s.a].name AS p FROM structs y JOIN structs z ON y.id = z.id ORDER BY 1", "items.name s.a")]
    [InlineData("SELECT id, items[1].price AS p, len(items) AS n, row_number() OVER (ORDER BY id) AS r FROM structs ORDER BY id", "items.price")]
    [InlineData("SELECT id, list_filter(items, x -> x.qty > 3)[1].name AS p FROM structs ORDER BY id", "items.name items.qty")]
    [InlineData("SELECT id, items[1].price AS p, row_number() OVER (ORDER BY id) AS r, items[1] IS NULL AS n FROM structs ORDER BY id", "items.price")]
    [InlineData("SELECT id, list_transform(list_filter(items, x -> x.qty > 3), x -> x.name) AS l FROM structs ORDER BY id", "items.name items.qty")]
    [InlineData("SELECT id, len(list_filter(items, x -> x.qty > id)) AS l FROM structs ORDER BY id", "items.qty")]
    [InlineData("SELECT id, list_filter(items, x -> x.qty > 3) AS l FROM structs ORDER BY id", "items")]
    [InlineData("SELECT id, list_transform(items, x -> list_transform([1, 2], y -> y + x.qty)) AS l FROM structs ORDER BY id", "items.qty")]
    [InlineData("SELECT id, list_transform([id, 2], y -> len(list_filter(items, x -> x.qty > y))) AS l FROM structs ORDER BY id", "items.qty")]
    [InlineData("SELECT id, list_transform(items, x -> {'n': x.name, 'i': id + s.a}) AS l FROM structs ORDER BY id", "items.name s.a")]
    [InlineData("SELECT y.id, list_transform(y.items, x -> x.price + z.s.a) AS l FROM structs y JOIN structs z ON y.id = z.id ORDER BY 1", "items.price s.a")]
    [InlineData("SELECT id, len(items) AS n, row_number() OVER (ORDER BY id) AS r FROM structs ORDER BY id", "items.qty")]
    [InlineData("SELECT q.i, x.name FROM (SELECT id AS i, items AS l FROM structs ORDER BY id LIMIT 4) q, UNNEST(q.l) u(x) ORDER BY 1, 2", "items.name")]
    [InlineData("SELECT q.i, x.name FROM (SELECT id AS i, items AS l FROM structs UNION ALL SELECT id + 10, items FROM structs) q, UNNEST(q.l) u(x) ORDER BY 1, 2", "items.name")]
    // Lists over UNION: one side read more of than the other, only how many items there are, a side whose rows come whole.
    [InlineData("SELECT q.i, x.name FROM (SELECT id AS i, items AS l FROM structs WHERE len(list_filter(items, y -> y.qty > 3)) > 0 UNION ALL SELECT id + 10, items FROM structs) q, UNNEST(q.l) u(x) ORDER BY 1, 2", "items.name items.qty")]
    [InlineData("SELECT q.i, len(q.l) AS n FROM (SELECT id AS i, items AS l FROM structs WHERE items[1].price > 1 UNION ALL SELECT id + 10, items FROM structs) q ORDER BY 1", "items.price items.qty")]
    [InlineData("SELECT q.i, x.name, x IS NULL AS n FROM (SELECT id AS i, items AS l FROM structs UNION ALL SELECT DISTINCT id + 10, items FROM structs) q, UNNEST(q.l) u(x) ORDER BY 1, 2, 3", "items items.name")]
    [InlineData("SELECT id, list_filter(items, x -> x.qty > 3)[1].name AS a, list_filter(items, x -> x.qty > 3) IS NULL AS b FROM structs WHERE len(list_filter(items, x -> x.price > 1)) > 0 ORDER BY id", "items")]
    [InlineData("SELECT id, list_filter(items, x -> x.qty > 3)[1].name AS a FROM structs WHERE len(list_filter(items, x -> x.qty > 4)) > 0 ORDER BY id", "items.name items.qty")]
    [InlineData("SELECT q.i, q.l FROM (SELECT id AS i, items AS l FROM structs UNION ALL SELECT id + 10, items FROM structs) q ORDER BY 1", "items")]
    // Whether an item or a struct is null: of items that are, of rows without one, of an outer join's missing side.
    [InlineData("SELECT id, x.price FROM structs, UNNEST(items) u(x) WHERE x IS NOT NULL ORDER BY 1, 2", "items.price")]
    [InlineData("SELECT id, x IS NULL AS n FROM structs LEFT JOIN UNNEST(items) u(x) ON TRUE ORDER BY 1, 2", "items.qty")]
    [InlineData("SELECT x.id, y.s.a, y.s IS NULL AS n FROM structs x LEFT JOIN structs y ON x.id = y.id + 1 ORDER BY 1", "s.a")]
    [InlineData("SELECT x.id, y.s.n.c, y.s.n IS NULL AS n, y.s IS NOT NULL AS m FROM structs x LEFT JOIN structs y ON x.id = y.id + 1 ORDER BY 1", "s.n.c")]
    [InlineData("SELECT x.id, y.s.n, y.s.n IS NULL AS n FROM structs x LEFT JOIN structs y ON x.id = y.id + 1 ORDER BY 1", "s.n")]
    [InlineData("SELECT x.id, y.s.a IS NULL AS n, CASE WHEN y.s IS NULL THEN 'none' ELSE y.s.b END AS b FROM structs x LEFT JOIN structs y ON x.id = y.id + 1 ORDER BY 1", "s.B s.a")]
    [InlineData("SELECT q.i, q.t.a, q.t IS NULL AS n FROM (SELECT id AS i, s AS t FROM structs UNION ALL SELECT id + 10, s FROM structs) q ORDER BY 1", "s.a")]
    [InlineData("SELECT q.t.c, q.t IS NULL AS n FROM (SELECT id AS i, s.n AS t FROM structs ORDER BY id LIMIT 4) q ORDER BY i", "s.n.c")]
    [InlineData("SELECT id, items IS NULL AS n, row_number() OVER (ORDER BY id) AS r FROM structs ORDER BY id", "items.qty")]
    [InlineData("WITH q AS (SELECT id, items FROM structs ORDER BY id LIMIT 4) SELECT a.id, x.name, len(b.items) AS n FROM q a JOIN q b ON a.id = b.id, UNNEST(a.items) u(x) ORDER BY 1, 2", "items.name")]
    public void TheFieldsOfAStruct_AreReadAlone(string sql, string read) => ReadsOf("structs", sql, read);

    /// <summary>Lists that lie in structs, and in the items of lists.</summary>
    [Theory]
    [InlineData("SELECT id, x.price FROM orders, UNNEST(o.items) u(x) ORDER BY 1, 2", "o.items.price")]
    [InlineData("SELECT id, o.t, x.price, x IS NULL AS n FROM orders LEFT JOIN UNNEST(o.items) u(x) ON TRUE ORDER BY 1, 3, 4", "o.items.price o.t")]
    [InlineData("SELECT id, list_transform(o.items, x -> x.name) AS l FROM orders ORDER BY id", "o.items.name")]
    [InlineData("SELECT a.id, list_transform(b.o.items, x -> x.name) AS l, len(b.o.items) AS n FROM orders a LEFT JOIN orders b ON a.id = b.id + 1 ORDER BY 1", "o.items.name")]
    [InlineData("SELECT a.id, b.o.items[1].price AS p, b.o IS NULL AS n, b.o.items IS NULL AS m FROM orders a LEFT JOIN orders b ON a.id = b.id + 1 ORDER BY 1", "o.items.price")]
    [InlineData("SELECT a.id, b.o.items AS p, len(b.o.items) AS n FROM orders a JOIN orders b ON a.id = b.id ORDER BY 1", "o.items")]
    [InlineData("SELECT q.i, x.name FROM (SELECT id AS i, o AS l FROM orders UNION ALL SELECT id + 10, o FROM orders WHERE o.items[1].price > 1) q, UNNEST(q.l.items) u(x) ORDER BY 1, 2", "o.items.name o.items.price")]
    [InlineData("SELECT q.i, len(q.l.items) AS n, q.l IS NULL AS m FROM (SELECT id AS i, o AS l FROM orders UNION ALL SELECT id + 10, o FROM orders) q ORDER BY 1", "o.items.price")]
    [InlineData("SELECT id, y.w FROM orders, UNNEST(o.items) u(x), UNNEST(x.tags) v(y) ORDER BY 1, 2", "o.items.tags.w")]
    [InlineData("SELECT id, x.name, y.t, y IS NULL AS n FROM orders, UNNEST(o.items) u(x) LEFT JOIN UNNEST(x.tags) v(y) ON TRUE ORDER BY 1, 2, 3, 4", "o.items.name o.items.tags.t")]
    [InlineData("SELECT a.id, list_transform(b.o.items, x -> list_transform(x.tags, y -> y.t)) AS l FROM orders a JOIN orders b ON a.id = b.id ORDER BY 1", "o.items.tags.t")]
    [InlineData("SELECT a.id, list_transform(b.o.items, x -> len(x.tags) + a.id) AS l FROM orders a JOIN orders b ON a.id = b.id ORDER BY 1", "o.items.tags.w")]
    [InlineData("SELECT id, list_transform(o.items, x -> x.tags[1].w) AS l FROM orders ORDER BY id", "o.items.tags.w")]
    [InlineData("SELECT a.id, list_transform(list_filter(b.o.items, x -> x.price > 2), x -> x.name) AS l FROM orders a JOIN orders b ON a.id = b.id ORDER BY 1", "o.items.name o.items.price")]
    [InlineData("SELECT id, list_transform([1, 3], y -> o.items[y].price) AS l FROM orders ORDER BY id", "o.items.price")]
    [InlineData("SELECT a.id, list_transform(b.o.items, x -> x IS NULL) AS l FROM orders a JOIN orders b ON a.id = b.id ORDER BY 1", "o.items.price")]
    public void TheItemsOfListsInStructs_AreReadAlone(string sql, string read) => ReadsOf("orders", sql, read);

    /// <summary>Strings are asked for as the dictionaries they may be where no step but functions reads them, one of which costs more than to look an entry up.</summary>
    [Theory]
    [InlineData("SELECT sum(length(upper(t))) AS v FROM strings", true)]
    [InlineData("SELECT sum(length(trim(t))) + sum(length(t)) AS v FROM strings WHERE t LIKE '%a%'", true)]
    [InlineData("SELECT count(*) AS v FROM strings WHERE regexp_matches(t, '[ac]b$')", true)]
    [InlineData("SELECT sum(length(t)) AS v FROM strings", false)]
    [InlineData("SELECT count(*) AS v FROM strings WHERE t LIKE '%a%'", false)]
    [InlineData("SELECT max(upper(t)) AS v, max(t) AS w FROM strings", true)]
    [InlineData("SELECT upper(t) AS v, t FROM strings ORDER BY t", true)]
    [InlineData("SELECT max(upper(t) || t) AS v FROM strings", false)]
    [InlineData("SELECT t, count(*) AS v FROM strings GROUP BY t", false)]
    public void StringsReadByFunctionsAlone_AreAskedForAsDictionaries(string sql, bool asked)
    {
        string path = Path.Combine(_tables.Directory, "strings.parquet");
        if (!File.Exists(path))
        {
            using ParquetWriter writer = ParquetWriter.Create(path, new([new Apache.Arrow.Field("t", Apache.Arrow.Types.StringType.Default, true)], null));
            using Apache.Arrow.RecordBatch batch = new(writer.Schema, [new Apache.Arrow.StringArray.Builder().AppendRange(["ab", "ba", "cab", "ab"]).Build(Kaminari.Sazanami.Arrow.Builders.PooledArrowAllocator.Instance)], 4);
            writer.Write(batch);
        }
        Counted counted = new(ParquetBatchSource.Open(path));
        SqlCatalog catalog = new();
        catalog.Register("strings", counted);
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 1), inOrder).Execute();
        Assert.NotEmpty(Tables.Rows(stream));
        Assert.Equal(asked, Assert.Single(counted.Reads).Dictionaries?[0] ?? false);
    }

    private void ReadsOf(string table, string sql, string read)
    {
        Counted counted = new(ParquetBatchSource.Open(Path.Combine(_tables.Directory, table + ".parquet")));
        SqlCatalog catalog = new();
        catalog.Register(table, counted);
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 2), inOrder).Execute();
        string? difference = SqlOracle.Difference(SqlOracle.DuckDbRows(_tables.Directory, sql), Tables.Rows(stream));
        Assert.True(difference is null, difference);
        string[] names = [.. counted.Schema.Fields.Select(static f => f.Name)];
        IEnumerable<string> asked = counted.Reads.SelectMany(r => r.Columns.SelectMany((column, c) => r.Fields?[c] is { } paths ? paths.Select(p => $"{names[column]}.{string.Join('.', p)}") : [names[column]]));
        // (A struct of which both fields are read is read whole.)
        Assert.Equal(read.Replace("k.x k.y", "k").Split(' ').Order(StringComparer.Ordinal), string.Join(' ', asked.Where(static n => n != "id").Distinct().Order(StringComparer.Ordinal)).Replace("k.x k.y", "k").Split(' ').Order(StringComparer.Ordinal));
    }

    /// <summary>A field that some of a table's files lack, and one they have as a narrower type.</summary>
    [Fact]
    public void TheFieldsOfAStruct_OfFilesThatDiffer()
    {
        string folder = Directory.CreateTempSubdirectory("inazuma-structs").FullName;
        try
        {
            using (DuckDB.NET.Data.DuckDBConnection connection = new("Data Source=:memory:"))
            {
                connection.Open();
                using var command = connection.CreateCommand();
                command.CommandText = $$"""
                    COPY (SELECT {'c': 'x', 'a': 1::BIGINT, 'b': 2} AS s, 1 AS id) TO '{{folder}}/0.parquet' (FORMAT parquet);
                    COPY (SELECT 2 AS id, {'a': 5::INTEGER, 'c': 'y'} AS s UNION ALL SELECT 3, NULL) TO '{{folder}}/1.parquet' (FORMAT parquet);
                    """;
                command.ExecuteNonQuery();
            }
            SqlCatalog catalog = new();
            catalog.Register("files", ParquetBatchSource.Open(folder, new() { SchemaMode = Kaminari.Seseragi.Files.DatasetSchemaMode.UnionByName }));
            List<object?[]> Run(string sql)
            {
                var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
                using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 2), inOrder).Execute();
                return Tables.Rows(stream);
            }
            Assert.Equal([[1, 1L, 2], [2, 5L, null], [3, null, null]], Run("SELECT id, s.a, s.b FROM files ORDER BY id"));
            Assert.Equal([[1, 2, false], [2, null, false], [3, null, true]], Run("SELECT id, s.b, s IS NULL FROM files ORDER BY id"));
            Assert.Equal([[2, "y"]], Run("SELECT id, s.c FROM files WHERE s.b IS NULL AND s.a = 5"));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    /// <summary>A subquery that reads no item of the list is a value of the row, read for each (DuckDB takes no subquery there: it is given the value as a column).</summary>
    [Fact]
    public void ASubquery_BesideAListsItems()
    {
        List<object?[]> actual = Rows("SELECT id, list_filter(a, x -> x < (SELECT min(o) + 1 FROM t)) AS a, list_transform(a, x -> x + (SELECT count(*) FROM t WHERE t.o < arrays.id)) AS b FROM arrays ORDER BY id");
        string? difference = SqlOracle.Difference(SqlOracle.DuckDbRows(_tables.Directory, "SELECT id, list_filter(a, x -> x < m) AS a, list_transform(a, x -> x + n) AS b FROM (SELECT *, (SELECT min(o) + 1 FROM t) AS m, (SELECT count(*) FROM t WHERE t.o < arrays.id) AS n FROM arrays) ORDER BY id"), actual);
        Assert.True(difference is null, difference);
    }

    /// <summary>A function of a list's items within another one's reads the item of both. (Polars does not run it.)</summary>
    [Theory]
    [InlineData("SELECT id, list_transform(a, x -> len(list_filter(a, y -> y < x))) AS a, list_transform(a, x -> list_sum(list_transform([1, 2], y -> y * x + id))) AS b FROM arrays ORDER BY id")]
    [InlineData("SELECT id, list_transform([f, list_reverse(f)], x -> list_transform([f, d::FLOAT[]], y -> list_inner_product(x, y) + list_inner_product(y, f))) AS a FROM vectors WHERE id <> 8 ORDER BY id")]
    [InlineData("SELECT id, list_filter(a, x -> list_contains(list_transform(a, y -> y = x + 1), true)) AS a FROM arrays ORDER BY id")]
    public void AnItemOfTheListAround(string sql)
    {
        string? difference = SqlOracle.Difference(SqlOracle.DuckDbRows(_tables.Directory, sql), Rows(sql));
        Assert.True(difference is null, difference);
    }

    /// <summary>
    /// Two vectors of different lengths and a vector with a NULL item fail the query by name, where a row that is reached has them: not one a filter beneath
    /// leaves out, one of another branch, or one whose vector is NULL.
    /// </summary>
    [Fact]
    public void AVectorWithoutADistance_FailsWhereItIsReached()
    {
        const string Three = "(VALUES (1, [1.0, 2.0]::FLOAT[]), (2, [1.0, NULL]::FLOAT[]), (3, [1.0]::FLOAT[]), (4, NULL)) v(id, f)";
        string Failure(string sql) => Assert.Throws<InvalidOperationException>(() => Rows(sql)).Message;
        void Gives(List<object?[]> expected, string sql) => Assert.Null(SqlOracle.Difference(expected, Rows(sql)));
        Assert.StartsWith("A vector of 1 items and one of 2 have no distance: vector_distance(", Failure($"SELECT f <-> [1.0, 1.0]::FLOAT[] FROM {Three} WHERE id <> 2"));
        Assert.EndsWith("Leave the rows of another length out before it is computed (WHERE len(v) = ...).", Failure($"SELECT f <-> [1.0, 1.0]::FLOAT[] FROM {Three} WHERE id <> 2"));
        Assert.StartsWith("Item 2 of a vector of 2 is NULL, and without it there is no cosine similarity: ", Failure($"SELECT list_cosine_distance(f, f) FROM {Three}"));
        Assert.StartsWith("Item 2 of a vector of 2 is NULL, and without it there is no inner product: ", Failure($"SELECT list_inner_product([1.0, NULL]::FLOAT[], [1.0, 2.0]::FLOAT[]) FROM {Three}"));
        // What the messages say to write works.
        Gives([[1, 1f]], $"SELECT id, f <-> [1.0, 1.0]::FLOAT[] FROM {Three} WHERE len(f) = 2 AND len(list_filter(f, x -> x IS NULL)) = 0 ORDER BY id");
        Gives([[1, 1f], [2, 0f], [4, null]], $"SELECT id, list_transform(f, x -> coalesce(x, 1)) <-> [1.0, 1.0]::FLOAT[] FROM {Three} WHERE id <> 3 ORDER BY id");
        Gives([[1, 1f], [2, null], [3, null], [4, null]], $"SELECT id, CASE WHEN id = 1 THEN f <-> [1.0, 1.0]::FLOAT[] END FROM {Three} ORDER BY id");
        Gives([[1]], $"SELECT id FROM {Three} WHERE id = 1 AND f <-> [1.0, 1.0]::FLOAT[] < 2");
        Assert.Throws<InvalidOperationException>(() => Rows($"SELECT id FROM {Three} WHERE id < 3 AND f <-> [1.0, 1.0]::FLOAT[] < 2"));
        // The similarity of a vector with a NaN, or of zeros, is NaN, as .NET says, and so is the distance: the largest, behind every other (DuckDB: -1 and 2).
        Gives([[float.NaN, float.NaN, float.NaN]], "SELECT f <=> f, list_cosine_similarity(z, z), z <=> f FROM (SELECT [1.0, 'NaN'::FLOAT]::FLOAT[] AS f, [0.0, 0.0]::FLOAT[] AS z) x");
        // Two fixed sizes are told apart before the query runs.
        Assert.Contains("two vectors of one length, not of 2 items and of 3", Assert.Throws<SqlException>(() => Rows("SELECT [1, 2]::FLOAT[2] <-> [1, 2, 3]::FLOAT[3]")).Message);
        Assert.Contains("list_distance() takes two lists of numbers, not", Assert.Throws<SqlException>(() => Rows("SELECT list_distance(s, s) FROM arrays")).Message);
    }

    /// <summary>
    /// A join does not copy the vectors that are measured alone: it names them by their rows. Those read otherwise too are copied. (What they give: <see cref="SqlCases.Vectors"/>.)
    /// </summary>
    [Theory]
    [InlineData("SELECT list_distance(x.f, y.f) AS a FROM vectors x CROSS JOIN vectors y", true, true)]
    [InlineData("SELECT array_distance(x.f::FLOAT[3], y.f::FLOAT[3]) AS a FROM vectors x CROSS JOIN vectors y WHERE x.id = 1", true, true)] // (the cast looks at the lengths alone)
    [InlineData("SELECT list_transform([1, 2], i -> list_distance(x.f, y.f) + i) AS a FROM vectors x CROSS JOIN vectors y", true, true)]
    [InlineData("SELECT list_distance(x.f, y.f) AS a, len(y.f) AS b FROM vectors x CROSS JOIN vectors y", true, false)]
    [InlineData("SELECT list_distance(x.f, y.f) AS a, x.f AS b FROM vectors x CROSS JOIN vectors y", false, true)]
    public void AJoin_NamesTheVectorsMeasuredAlone(string sql, bool left, bool right)
    {
        var (plan, sources, _) = SqlFrontend.Plan(_tables.Catalog, new MemoryBatchSourceTests.Backend(), sql);
        var pipeline = Assert.Single(PlanBinder.Bind(plan, sources).Stages.SelectMany(static s => s.Pipelines), static p => p.Probe is not null);
        // (Which side is built is the engine's choice: here both have as many rows, and the right one is.)
        Assert.Equal([left], pipeline.Referred);
        Assert.Equal([right], pipeline.Probe!.Referred);
    }

    /// <summary>A floating value beyond an integer type, or NaN, fails a CAST by its value where the row is reached, and is NULL to TRY_CAST; the ends of the types.</summary>
    [Fact]
    public void AFloatingValueWithoutAnInteger_FailsWhereItIsReached()
    {
        const string Four = "(VALUES (1, 1.75::DOUBLE), (2, 3e9::DOUBLE), (3, 'NaN'::DOUBLE), (4, NULL)) v(id, x)";
        string Failure(string sql) => Assert.Throws<OverflowException>(() => Rows(sql)).Message;
        Assert.StartsWith("3000000000 is outside the range of Int32 (TRY_CAST gives null instead): ", Failure($"SELECT CAST(x AS INTEGER) FROM {Four} WHERE id <> 3"));
        Assert.StartsWith("NaN is outside the range of Int64 (TRY_CAST gives null instead): ", Failure($"SELECT CAST(x AS BIGINT) FROM {Four}"));
        Assert.Contains("is outside the range of Int32", Failure($"SELECT list_transform([x], y -> CAST(y AS INTEGER)) FROM {Four}"));
        Assert.Null(SqlOracle.Difference([[1, 2], [2, null], [3, null], [4, null]], Rows($"SELECT id, CASE WHEN id = 1 THEN CAST(x AS INTEGER) END FROM {Four} ORDER BY id")));
        Assert.Null(SqlOracle.Difference([[1, 2], [2, null], [3, null], [4, null]], Rows($"SELECT id, TRY_CAST(x AS INTEGER) FROM {Four} ORDER BY id")));
    }

    /// <summary>Unsigned integers never wrap: what lies below zero is a signed number (DuckDB fails, and wraps a negation), what a UBIGINT and a BIGINT make a decimal; a key the map's type does not hold is none.</summary>
    [Fact]
    public void UnsignedIntegers_DoNotWrap()
    {
        Assert.Null(SqlOracle.Difference([[-1L, -5L, -1m, 40000L, 36893488147419103230m, null, null]],
            Rows("SELECT a - b, -b, b::UBIGINT - 6::UBIGINT, 200::UTINYINT * 200::UTINYINT, d + d, MAP {4294967295::UINTEGER: 'x'}[-1], MAP {1::UTINYINT: 'x'}[257] FROM (SELECT 4::UINTEGER AS a, 5::UINTEGER AS b, 18446744073709551615::UBIGINT AS d) x")));
        Assert.Contains("is outside the range of UInt8", Assert.Throws<OverflowException>(() => Rows("SELECT CAST(id * 100.0::DOUBLE AS UTINYINT) FROM arrays")).Message);
        Assert.Throws<OverflowException>(() => Rows("SELECT CAST(-id AS UBIGINT) FROM arrays"));
    }

    /// <summary>FLOAT is of 32 bits, as DuckDB's; FLOAT(n) as many as hold n bits of precision.</summary>
    [Theory]
    [InlineData("FLOAT", 32)]
    [InlineData("REAL", 32)]
    [InlineData("FLOAT4", 32)]
    [InlineData("FLOAT(24)", 32)]
    [InlineData("FLOAT(25)", 64)]
    [InlineData("FLOAT(53)", 64)]
    [InlineData("FLOAT8", 64)]
    [InlineData("DOUBLE", 64)]
    public void AFloatingType_IsOfTheBitsItsNameSays(string name, int bits)
    {
        object? tenth = Assert.Single(Rows($"SELECT CAST(CAST(0.1 AS {name}) AS DOUBLE)"))[0];
        Assert.Equal(bits == 32 ? 0.1f : 0.1, tenth);
    }

    [Theory]
    [InlineData("FLOAT(0)")]
    [InlineData("FLOAT(54)")]
    public void AFloatOfNoSuchPrecision_IsRefused(string name) => Assert.Throws<SqlException>(() => Rows($"SELECT CAST(0.1 AS {name})"));

    /// <summary>A vector written out in a query is known when the plan is bound, of whatever numbers it is written and cast to: not made anew for every row. One of the row's values, or with a NULL, is.</summary>
    [Theory]
    [InlineData("[0.1, -2, 3]::REAL[]", new[] { 0.1f, -2, 3 })]
    [InlineData("[0.1, -2, 3]::FLOAT[3]", new[] { 0.1f, -2, 3 })]
    [InlineData("[0.1, -2.5, 3.25]::REAL[3]", new[] { 0.1f, -2.5f, 3.25f })]
    [InlineData("[1e-3, 2, 16777217]::REAL[]", new[] { 1e-3f, 2, 16777216 })]
        [InlineData("[0.1, -2, 3]", new[] { 0.1, -2, 3 })]
    [InlineData("[0.1, -2, 3]::DOUBLE[3]", new[] { 0.1, -2, 3 })]
    [InlineData("[1, 2, 3]", new double[] { 1, 2, 3 })]
    [InlineData("[1e-3, -2]", new[] { 1e-3, -2 })]
    [InlineData("[0.1::REAL, 2]::DOUBLE[]", new[] { (double)0.1f, 2 })]
    [InlineData("[id, 1.0]", null)]
    [InlineData("[NULL, 1.0]::REAL[]", null)]
    public void AVectorWrittenOut_IsKnownWhenThePlanIsBound(string written, Array? numbers)
    {
        var (plan, _, _) = SqlFrontend.Plan(_tables.Catalog, new MemoryBatchSourceTests.Backend(), $"SELECT f <-> {written} FROM vectors");
        ScalarExpr vector = ((ScalarExpr.Function)((LogicalPlan.Project)plan).projections.Head.Item2).args[1];
        Assert.Equal(numbers as float[], ConstantVector.Of<float>(vector));
        Assert.Equal(numbers as double[], ConstantVector.Of<double>(vector));
    }

    /// <summary>element_at is a map's value, map_contains_key whether it has a key, map() a map of computed keys and values; map_keys and map_values are lists.</summary>
    [Fact]
    public void MapFunctions_OfSparksNames()
    {
        List<object?[]> rows = Rows("SELECT id, element_at(m, 'a') AS a, map_contains_key(m, 'b') AS h, map('k', id, 'j', 2 * id)['j'] AS j FROM maps ORDER BY id");
        Assert.Equal([1, 1, null, null, 1, null], rows.Select(static r => r[1] is null ? (long?)null : Convert.ToInt64(r[1])));
        Assert.Equal([true, true, null, false, true, false], rows.Select(static r => (bool?)r[2]));
        Assert.Equal([2L, 4, 6, 8, 10, 12], rows.Select(static r => Convert.ToInt64(r[3])));
        rows = Rows("SELECT map_keys(m) AS k, map_values(n) AS v FROM maps WHERE id = 1");
        Assert.Equal(["a", "b"], ((System.Collections.IEnumerable)rows[0][0]!).Cast<object>().Select(static k => k.ToString()));
        Assert.Equal(["one", "two"], ((System.Collections.IEnumerable)rows[0][1]!).Cast<object>().Select(static v => v.ToString()));
    }

    /// <summary>
    /// A computed key that is NULL fails the query, naming the map (SEMANTICS.md, Maps); a row a filter beneath leaves out, or
    /// one of another branch of a CASE, fails nothing. A key that comes twice in a row keeps its first place and takes the last value.
    /// </summary>
    [Fact]
    public void AMapOfComputedKeys_FailsOnANullKey_OfARowInUse()
    {
        var failed = Assert.Throws<InvalidOperationException>(() => Rows("SELECT g, map(s, o)['apple'] AS v FROM t ORDER BY g, o"));
        Assert.Contains("A map key is NULL", failed.Message);
        Assert.Contains("map_of(", failed.Message);
        List<object?[]> rows = Rows("SELECT o, map(s, o)['apple'] AS v FROM (SELECT * FROM t WHERE s IS NOT NULL) x ORDER BY g, o");
        Assert.Equal([1L, null, null, null, null], rows.Select(static r => r[1] is null ? (long?)null : Convert.ToInt64(r[1])));
        rows = Rows("SELECT o, CASE WHEN s IS NOT NULL THEN map(s, o)[s] ELSE -1 END AS v FROM t ORDER BY g, o");
        Assert.Equal([1L, 2, -1, 1, 2, 1], rows.Select(static r => Convert.ToInt64(r[1])));
        // The left of AND and OR and an earlier argument of COALESCE keep it from the rows they decide; such a row's map is null (a CASE that gives maps is not run yet).
        rows = Rows("SELECT o FROM t WHERE s IS NOT NULL AND map(s, o)[s] = 2 ORDER BY g, o");
        Assert.Equal([2L, 2], rows.Select(static r => Convert.ToInt64(r[0])));
        rows = Rows("SELECT o, s IS NULL OR cardinality(map(s, o)) = 1 AS a, COALESCE(s, 'none') = 'none' OR map(s, 1, 'k', 2)['k'] = 2 AS b FROM t ORDER BY g, o");
        Assert.All(rows, static r => Assert.Equal([true, true], [r[1], r[2]]));
        Assert.Throws<InvalidOperationException>(() => Rows("SELECT o FROM t WHERE o > 0 AND map(s, o)[s] = 2"));
        rows = Rows("SELECT map(s, 1, 'apple', o, s, 3)['apple'] AS v, cardinality(map(s, 1, 'apple', o, s, 3)) AS c FROM t WHERE s IS NOT NULL ORDER BY g, o");
        Assert.Equal([3L, 2, 1, 2, 1], rows.Select(static r => Convert.ToInt64(r[0])));
        Assert.Equal([1L, 2, 2, 2, 2], rows.Select(static r => Convert.ToInt64(r[1])));
    }

    private List<object?[]> Rows(string sql) => Rows(_tables.Catalog, sql);

    internal static List<object?[]> Rows(SqlCatalog catalog, string sql)
    {
        var (plan, sources, inOrder) = SqlFrontend.Plan(catalog, new MemoryBatchSourceTests.Backend(), sql);
        using IBatchStream stream = CompiledQuery.Create(plan, sources, new EngineOptions(Threads: 2), inOrder).Execute();
        return Tables.Rows(stream);
    }

    /// <summary>
    /// A floating number as text is laid out our own way where DuckDB's differs: no zero before a negative exponent's one digit (DuckDB:
    /// 1.5e-07), a small number in plain digits down to five zeros (1e-05), NaN by its name in .NET (nan), a REAL beyond twelve digits
    /// with an exponent (1000000000000000.0).
    /// </summary>
    [Theory]
    [InlineData("1.5e-7", "1.5e-7", "1.5e-7")]
    [InlineData("1e-5", "0.00001", "0.00001")]
    [InlineData("1e-6", "1e-6", "0.000001")]
    [InlineData("NaN", "NaN", "NaN")]
    [InlineData("-Infinity", "-inf", "-inf")]
    [InlineData("inf", "inf", "inf")]
    [InlineData("1e15", "1000000000000000.0", "1e+15")]
    [InlineData("1e16", "1e+16", "1e+16")]
    [InlineData("-0", "-0.0", "-0.0")]
    [InlineData("0.1", "0.1", "0.1")]
    [InlineData("123456789.125", "123456789.125", "123456790.0")]
    [InlineData("1e300", "1e+300", "inf")]
    public void AFloatingNumberAsText_IsLaidOutOurWay(string number, string asDouble, string asReal)
    {
        object?[] row = Assert.Single(Rows($"SELECT CAST(CAST(s AS DOUBLE) AS VARCHAR), CAST(CAST(s AS REAL) AS VARCHAR) FROM (VALUES ('{number}'), ('{number}')) w(s) LIMIT 1"));
        Assert.Equal([asDouble, asReal], row);
    }

    /// <summary>
    /// Text converts where it is exactly a value of the type, and is never rounded: where DuckDB rounds a number with places to an
    /// integer or to a decimal's scale, reads 0x10 and 1_000, a date without its zeros and a time with an offset, there is no value.
    /// </summary>
    [Theory]
    [InlineData("INTEGER", "1.5", null)]
    [InlineData("INTEGER", ".5", null)]
    [InlineData("INTEGER", "1e-3", null)]
    [InlineData("INTEGER", "0x10", null)]
    [InlineData("INTEGER", "1_000", null)]
    [InlineData("INTEGER", "−5", null)]
    [InlineData("INTEGER", "+-5", null)]
    [InlineData("INTEGER", "1e", null)]
    [InlineData("INTEGER", "１２", null)]
    [InlineData("INTEGER", "2147483648", null)]
    [InlineData("INTEGER", "2147483647", 2147483647)]
    [InlineData("INTEGER", "-2147483648.0", -2147483648)]
    [InlineData("INTEGER", "1.50e1", 15)]
    [InlineData("SMALLINT", "1e5", null)]
    [InlineData("SMALLINT", "-32768", (short)-32768)]
    [InlineData("BIGINT", "9223372036854775808", null)]
    [InlineData("BIGINT", "9223372036854775807", 9223372036854775807)]
    [InlineData("BIGINT", "1e18", 1000000000000000000)]
    [InlineData("BIGINT", "123456789012345678901234567890123456789012", null)]
    [InlineData("DECIMAL(7,2)", "1.005", null)]
    [InlineData("DECIMAL(7,2)", "123456.7", null)]
    [InlineData("DECIMAL(7,2)", "1_000", null)]
    [InlineData("BOOLEAN", "yes", true)]
    [InlineData("BOOLEAN", "No", false)]
    [InlineData("BOOLEAN", "y", true)]
    [InlineData("BOOLEAN", "N", false)]
    [InlineData("BOOLEAN", "on", null)]
    [InlineData("BOOLEAN", "fAlSe", false)]
    [InlineData("BOOLEAN", "T", true)]
    [InlineData("DOUBLE", "0x10", null)]
    [InlineData("DOUBLE", "1,5", null)]
    [InlineData("DATE", "2024/1/1", null)]
    [InlineData("DATE", "1-1-2024", null)]
    [InlineData("DATE", "24-1-1", null)]
    [InlineData("TIMESTAMP", "2024-1-1 9", null)]
    [InlineData("DATE", "20240229", null)]
    [InlineData("DATE", "2024-02-29 13:45:56+02:00", null)]
    [InlineData("TIMESTAMP", "2024-02-29 13:45:56Z", null)]
    [InlineData("TIMESTAMP", "2024-02-29 13:45:56.123456789", null)]
    public void TextThatIsNoValueOfTheType_DoesNotConvert(string type, string text, object? expected)
    {
        Assert.Equal([expected], Assert.Single(Rows($"SELECT TRY_CAST(s AS {type}) FROM (VALUES ('{text}'), ('{text}')) w(s) LIMIT 1")));
        if (expected is null) Assert.Contains($"'{text}'", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS {type}) FROM (VALUES ('{text}'), ('{text}')) w(s)")).Message);
        else Assert.Equal([expected], Assert.Single(Rows($"SELECT CAST(s AS {type}) FROM (VALUES ('{text}'), ('{text}')) w(s) LIMIT 1")));
    }

    /// <summary>Text with space around it is read without; a time is read to the unit's digits, also before 1970; a date is that of a time's text.</summary>
    [Fact]
    public void DatesAndTimesOfText_AreReadByTheirIsoForms()
    {
        List<object?[]> rows = Rows("""
            SELECT TRY_CAST(s AS TIMESTAMP), TRY_CAST(s AS DATE), CAST(TRY_CAST(s AS TIMESTAMP) AS VARCHAR) FROM (VALUES
            (' 2024-01-01 '), ('2024-02-29 13:45:56.1234567'), ('1969-12-31 23:59:59.9999999'), ('2024-02-29t13:45'), ('2024-02-30'), (NULL)) w(s)
            """);
        Assert.Equal(
            (object?[][])[
                [new DateTime(2024, 1, 1), new DateOnly(2024, 1, 1), "2024-01-01 00:00:00"],
                [new DateTime(2024, 2, 29, 13, 45, 56).AddTicks(1234560), new DateOnly(2024, 2, 29), "2024-02-29 13:45:56.123456"],
                [new DateTime(1969, 12, 31, 23, 59, 59).AddTicks(9999990), new DateOnly(1969, 12, 31), "1969-12-31 23:59:59.999999"],
                [new DateTime(2024, 2, 29, 13, 45, 0), new DateOnly(2024, 2, 29), "2024-02-29 13:45:00"],
                [null, null, null],
                [null, null, null],
            ],
            rows);
        // The date of a time before 1970 is the day it lies in (CAST reads the date itself, TRY_CAST the date of the time read).
        Assert.Equal((object?[][])[[new DateOnly(1969, 12, 31)], [new DateOnly(1600, 2, 29)], [new DateOnly(1970, 1, 1)]],
            Rows("SELECT CAST(s AS DATE) FROM (VALUES ('1969-12-31 23:59:59.5'), ('1600-02-29 00:00:01'), ('1970-01-01 00:00')) w(s)"));
    }

    /// <summary>Months, days, hours, minutes and seconds of one digit are read as those of two, in a literal and in a column.</summary>
    [Fact]
    public void MonthsDaysAndHoursOfOneDigit_AreRead()
    {
        object?[] expected = [new DateOnly(2026, 6, 3), new DateTime(2026, 6, 3, 9, 5, 0), new TimeOnly(9, 5, 7)];
        Assert.Equal([expected], Rows("SELECT DATE '2026-6-3', TIMESTAMP '2026-6-3 9:5', TIME '9:5:7'"));
        Assert.Equal([expected, expected], Rows("SELECT CAST(d AS DATE), CAST(t AS TIMESTAMP), CAST(c AS TIME) FROM (VALUES ('2026-6-3', '2026-6-3 9:5', '9:5:7'), ('2026-06-03', '2026-06-03 09:05', '09:05:07')) w(d, t, c)"));
    }

    /// <summary>A CAST of text that is no value fails the query on the rows that reach it alone, saying the text, the type, what converts and what to write instead.</summary>
    [Fact]
    public void ACastOfTextThatDoesNotConvert_FailsByName()
    {
        const string Texts = "(VALUES ('12'), ('1.5'), ('70000'), ('x'), (NULL)) w(s)";
        InvalidCastException whole = Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS INTEGER) FROM {Texts} WHERE s <> 'x'"));
        Assert.Contains("The text '1.5' is no Int32: a whole number converts, as 12, 1e3 or 1.0 (to round a number with places, cast it to DOUBLE first; TRY_CAST gives null instead)", whole.Message);
        Assert.Contains("The text '70000' is a number outside the range of Int16", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS SMALLINT) FROM {Texts} WHERE s NOT IN ('x', '1.5')")).Message);
        Assert.Contains("The text '70000' is no Decimal128(4, 1): a number of up to 3 digits before the point and 1 after it converts", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS DECIMAL(4,1)) FROM {Texts} WHERE s <> 'x'")).Message);
        Assert.Contains("The text 'x' is no number", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS DOUBLE) FROM {Texts}")).Message);
        Assert.Contains("The text '12' is no Boolean: true / false, t / f, yes / no, y / n and 1 / 0 convert", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS BOOLEAN) FROM {Texts}")).Message);
        Assert.Contains("The text '12' is no Date32: ISO 8601 text converts", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS DATE) FROM {Texts}")).Message);
        Assert.Contains("is no Timestamp", Assert.Throws<InvalidCastException>(() => Rows($"SELECT CAST(s AS TIMESTAMP) FROM {Texts}")).Message);
        // A text that no row reaches the cast with fails nothing: a filter before it, the other branch of a CASE, a guard beside it.
        Assert.Equal((object?[][])[[12], [null]], Rows($"SELECT CAST(s AS INTEGER) FROM {Texts} WHERE s = '12' OR s IS NULL"));
        Assert.Equal((object?[][])[[12], [-1], [70000], [-1], [null]], Rows($"SELECT CASE WHEN s IN ('1.5', 'x') THEN -1 ELSE CAST(s AS INTEGER) END FROM {Texts}"));
        Assert.Throws<InvalidCastException>(() => Rows($"SELECT CASE WHEN s = 'x' THEN -1 ELSE CAST(s AS INTEGER) END FROM {Texts}"));
    }
}
