using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Sql;
using SqlCatalog = Kaminari.Sql.SqlCatalog;

namespace Kaminari.Tests;

/// <summary>Delta tables that SQL makes and writes, in a lakehouse that was added as one that may be written.</summary>
public sealed class LakehouseWriteTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("kaminari-lake-write").FullName;
    private readonly SqlCatalog _catalog = new();

    public LakehouseWriteTests() => _catalog.Add("lake", Lakehouse.Delta(_directory, canWrite: true));

    public void Dispose()
    {
        _catalog.Dispose();
        Directory.Delete(_directory, recursive: true);
    }

    private string[] Files(string table) => [.. Directory.EnumerateFiles(Path.Combine(_directory, table), "*.parquet", SearchOption.AllDirectories).Select(f => Path.GetRelativePath(Path.Combine(_directory, table), f)).Order(StringComparer.Ordinal)];

    private string Log(string table, int version) => File.ReadAllText(Path.Combine(_directory, table, "_delta_log", $"{version:D20}.json"));

    private SqlException Refused(string sql) => Assert.Throws<SqlException>(() => _catalog.Execute(sql));

    /// <summary>Every type comes back as it was, nulls too, and the log tells each file's rows.</summary>
    [Fact]
    public void RowsOfEveryType_ComeBack()
    {
        const string Rows = """
            SELECT true AS b, 1::TINYINT AS i8, 2::SMALLINT AS i16, 3 AS i32, 4::BIGINT AS i64, 1.5::FLOAT AS f32, 2.5::DOUBLE AS f64, 12.34::DECIMAL(9, 2) AS d, 'é' AS s, DATE '2024-02-29' AS day,
                   TIMESTAMP '2024-02-29 12:00:00.123456' AS ntz, TIMESTAMPTZ '2024-02-29 12:00:00+09' AS tz, [1, NULL, 3] AS l, {'x': 1, 'y': ['a']} AS r, MAP {'k': 1.5::DOUBLE} AS m, 7::UINTEGER AS u
            UNION ALL SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
            """;
        Assert.Equal(2, _catalog.Execute("CREATE TABLE lake.t AS " + Rows));
        Assert.Equal(0, Differing("lake.t", "(" + Rows + ")"));
        Assert.Equal(2, _catalog.Execute("INSERT INTO lake.t " + Rows));
        Assert.Equal([4L], _catalog.Query("SELECT count(*) FROM lake.t").ToList<long>());
        Assert.Equal(2, _catalog.Execute("OPTIMIZE lake.t ZORDER BY (b, i8, i16, i32, i64, f32, f64, d, s, day, ntz, tz)"));
        Assert.Equal(0, Differing("lake.t", "(" + Rows + " UNION ALL " + Rows + ")"));
        Assert.Equal("BIGINT", _catalog.Query("DESCRIBE lake.t").ToList<(string, string, string, string?, string?)>()[^1].Item2);
        Assert.Contains("numRecords\\\":2", Log("t", 0));
        Assert.Contains("timestampNtz", Log("t", 0));

        long Differing(string a, string b) => _catalog.Query("SELECT count(*) FROM ((SELECT * FROM " + a + " EXCEPT ALL SELECT * FROM " + b + ") UNION ALL (SELECT * FROM " + b + " EXCEPT ALL SELECT * FROM " + a + "))").ToList<long>()[0];
    }

    [Fact]
    public async Task APartitionedTable_IsWrittenByPartitions()
    {
        _catalog.Execute("CREATE TABLE lake.gold.daily (day DATE, shop VARCHAR, total DECIMAL(9, 2) DEFAULT 1.50, n INTEGER) USING DELTA PARTITIONED BY (DAY, shop) TBLPROPERTIES ('delta.appendOnly' = 'true')");
        Assert.Empty(_catalog.Query("SELECT * FROM lake.gold.daily").ToList<(DateOnly?, string?, decimal?, int?)>());
        Assert.Equal(3, await _catalog.ExecuteAsync("INSERT INTO lake.gold.daily (shop, n, day) VALUES ('a b', 1, DATE '2024-01-01'), (NULL, 2, DATE '2024-01-01'), ('', 3, NULL)"));
        // (An empty text is no value of a partition.)
        Assert.Equal([(new DateOnly(2024, 1, 1), "a b", 1.5m, 1), (new DateOnly(2024, 1, 1), null, 1.5m, 2), (null, null, 1.5m, 3)],
            _catalog.Query("SELECT * FROM lake.gold.daily ORDER BY n").ToList<(DateOnly?, string?, decimal?, int?)>());
        Assert.Equal(["day=2024-01-01/shop=__HIVE_DEFAULT_PARTITION__", "day=2024-01-01/shop=a b", "day=__HIVE_DEFAULT_PARTITION__/shop=__HIVE_DEFAULT_PARTITION__"],
            Files("gold/daily").Select(static f => Path.GetDirectoryName(f)!.Replace('\\', '/')));
        // A file the filter rules out by the log is not opened.
        File.Delete(Path.Combine(_directory, "gold/daily", Files("gold/daily")[1]));
        Assert.Equal([2], _catalog.Query("SELECT n FROM lake.gold.daily WHERE day = DATE '2024-01-01' AND shop IS NULL").ToList<int>());
    }

    [Fact]
    public void ATableIsReplaced_AsAVersionOfTheSame()
    {
        _catalog.Execute("CREATE TABLE lake.t AS SELECT 1 AS id, 'old' AS name");
        Assert.Equal("There is a table lake.T", Refused("CREATE TABLE lake.T AS SELECT 2 AS id").Reason);
        Assert.Equal(0, _catalog.Execute("CREATE TABLE IF NOT EXISTS lake.t AS SELECT 2 AS id"));
        // (It reads the table that it takes the place of.)
        Assert.Equal(2, _catalog.Execute("CREATE OR REPLACE TABLE lake.t AS SELECT id + n AS id FROM lake.t, (VALUES (10), (20)) v(n)"));
        Assert.Equal([11, 21], _catalog.Query("SELECT id FROM lake.t ORDER BY id").ToList<int>());
        Assert.Equal([(1, "old")], Query.ScanDelta(Path.Combine(_directory, "t"), new() { Version = 0 }).ToList<(int, string)>());
        Assert.Equal(2, _catalog.Execute("INSERT INTO lake.t SELECT id + 1 FROM lake.t"));
        Assert.Equal([11, 12, 21, 22], _catalog.Query("SELECT id FROM lake.t ORDER BY id").ToList<int>());
        Assert.Contains("lake.t", string.Join("\n", _catalog.Query("EXPLAIN INSERT INTO lake.t VALUES (1)").ToList<string>()));
        Assert.Equal(4, _catalog.Query("SELECT id FROM lake.t").ToList<int>().Count);
    }

    /// <summary>What a table asks of its rows, whoever writes them; a write that breaks it leaves neither a version nor a file.</summary>
    [Fact]
    public void WhatTheTableAsks_IsKept()
    {
        _catalog.Execute("""
            CREATE TABLE lake.t (id BIGINT NOT NULL, qty INTEGER DEFAULT 5, day DATE DEFAULT current_date, name VARCHAR DEFAULT 'it''s \ one') TBLPROPERTIES ('delta.minWriterVersion' = '4')
            """);
        Constrain("t");

        Assert.Equal(2, _catalog.Execute("INSERT INTO lake.t (id) VALUES (1), ('2')"));
        Assert.Equal(1, _catalog.Execute("INSERT INTO lake.t (id, qty, twice, day) VALUES (3, 7, 14, NULL)"));
        Assert.Equal([(1L, 5, 10), (2L, 5, 10), (3L, 7, 14)], _catalog.Query("SELECT id, qty, twice FROM lake.t ORDER BY id").ToList<(long, int, int)>());
        Assert.Equal([@"it's \ one"], _catalog.Query("SELECT DISTINCT name FROM lake.t WHERE day >= current_date - 1").ToList<string>());
        int files = Files("t").Length;

        Assert.Contains("The column id of lake.t is NOT NULL", Refused("INSERT INTO lake.t (id, qty) VALUES (4, 1), (NULL, 2)").Reason);
        Assert.Contains("the column qty of lake.t", Refused("INSERT INTO lake.t (id, qty) SELECT 4, v FROM (VALUES ('1'), ('x')) t(v)").Reason);
        var broken = Assert.Throws<DeltaConstraintViolationException>(() => _catalog.Execute("INSERT INTO lake.t (id, qty) VALUES (4, 1), (5, 100)"));
        Assert.Equal(("small", "100"), (broken.Constraint, broken.Values.Single().Value));
        Assert.Throws<DeltaConstraintViolationException>(() => _catalog.Execute("INSERT INTO lake.t (id, qty, twice) VALUES (4, 1, 3)"));
        Assert.Contains("has no DEFAULT", Refused("INSERT INTO lake.t (id, twice) VALUES (4, DEFAULT)").Reason);
        Assert.Equal(files, Files("t").Length);
        Assert.Equal([3L], _catalog.Query("SELECT count(*) FROM lake.t").ToList<long>());

        // An UPDATE is asked the same of the rows as they will be, and works out again what follows from them.
        Assert.Equal(1, _catalog.Execute("UPDATE lake.t SET qty = 9, name = DEFAULT WHERE id = 3"));
        Assert.Equal([(9, 18)], _catalog.Query("SELECT qty, twice FROM lake.t WHERE id = 3").ToList<(int, int)>());
        files = Files("t").Length;
        Assert.Contains("The column id of lake.t is NOT NULL", Refused("UPDATE lake.t SET id = NULL WHERE qty = 5").Reason);
        Assert.Contains("the column qty of lake.t", Refused("UPDATE lake.t SET qty = name").Reason);
        Assert.Throws<DeltaConstraintViolationException>(() => _catalog.Execute("UPDATE lake.t SET qty = qty * 20"));
        Assert.Throws<DeltaConstraintViolationException>(() => _catalog.Execute("UPDATE lake.t SET twice = 1"));
        Assert.Equal(files, Files("t").Length);
    }

    // A constraint (qty < 100) and a generated column (twice) as another engine declares them, in the first version.
    private void Constrain(string table)
    {
        string log = Path.Combine(_directory, table, "_delta_log", $"{0:D20}.json");
        string made = File.ReadAllText(log);
        string changed = made.Replace("\"configuration\":{", "\"configuration\":{\"delta.constraints.small\":\"qty < 100\"" + (made.Contains("\"configuration\":{}", StringComparison.Ordinal) ? "" : ","), StringComparison.Ordinal)
            .Replace("]}\",\"partitionColumns\"", ",{\\\"name\\\":\\\"twice\\\",\\\"type\\\":\\\"integer\\\",\\\"nullable\\\":true,\\\"metadata\\\":{\\\"delta.generationExpression\\\":\\\"qty * 2\\\"}}]}\",\"partitionColumns\"", StringComparison.Ordinal);
        Assert.NotEqual(made.Length, changed.Length);
        File.WriteAllText(log, changed);
    }

    private List<(int, int?, string?)> Rows(string table) => _catalog.Query("SELECT id, n, p FROM " + table + " ORDER BY id").ToList<(int, int?, string?)>();

    // Six rows in three files: two of partition a, by a statement each, and one of b.
    private void Six(string properties)
    {
        _catalog.Execute("CREATE TABLE lake.t (id INTEGER, n INTEGER, p VARCHAR) PARTITIONED BY (p)" + (properties.Length > 0 ? " TBLPROPERTIES (" + properties + ")" : ""));
        _catalog.Execute("INSERT INTO lake.t VALUES (1, 10, 'a'), (2, NULL, 'a'), (3, 30, 'a'), (5, 50, 'b')");
        _catalog.Execute("INSERT INTO lake.t VALUES (4, 40, 'a'), (6, 60, 'a')");
    }

    /// <summary>Rows are taken out of files that are written again, or marked in deletion vectors; either way the statement is one version, and the ones before stay.</summary>
    [Theory]
    [InlineData("", 1)]
    [InlineData("'delta.enableDeletionVectors' = 'true'", 0)]
    public void RowsAreDeletedAndUpdated(string properties, int written)
    {
        Six(properties);
        // (No row is taken where the condition is null; the second DELETE finds its row behind one that is gone.)
        Assert.Equal(1, _catalog.Execute("DELETE FROM lake.t WHERE n = 10"));
        Assert.Equal(3 + written, Files("t").Length);
        Assert.Equal(1, _catalog.Execute("DELETE FROM lake.T AS x WHERE x.id = (SELECT min(id) + 1 FROM lake.t WHERE p = 'a' AND n IS NOT NULL) - 1"));
        Assert.Equal([(2, null, "a"), (4, 40, "a"), (5, 50, "b"), (6, 60, "a")], Rows("lake.t"));
        // (Each value is of the row as it was; a row may go to another partition.)
        Assert.Equal(2, _catalog.Execute("WITH big AS (SELECT 40 AS least) UPDATE lake.t SET id = n, n = id, p = CASE p WHEN 'b' THEN 'c' ELSE p END WHERE n >= (SELECT least FROM big) AND id < 6"));
        Assert.Equal([(2, null, "a"), (6, 60, "a"), (40, 4, "a"), (50, 5, "c")], Rows("lake.t"));
        Assert.Contains("\"operation\":\"UPDATE\"", Log("t", 5));
        Assert.Equal(6, Query.ScanDelta(Path.Combine(_directory, "t"), new() { Version = 2 }).ToList<(int, int?, string?)>().Count);

        Assert.Equal(0, _catalog.Execute("DELETE FROM lake.t WHERE id = 1"));
        Assert.Equal(0, _catalog.Execute("UPDATE lake.t SET id = 1 WHERE false"));
        int files = Files("t").Length;
        Assert.Equal(4, _catalog.Execute("TRUNCATE lake.t"));
        Assert.Equal(0, _catalog.Execute("DELETE FROM lake.t"));
        Assert.Empty(Rows("lake.t"));
        Assert.Equal(files, Files("t").Length);
        Assert.DoesNotContain("\"add\"", Log("t", 6));
        Assert.False(File.Exists(Path.Combine(_directory, "t", "_delta_log", $"{7:D20}.json")));
    }

    /// <summary>A DELETE by what the table is partitioned by alone opens no file.</summary>
    [Fact]
    public void WholePartitions_GoByTheLog()
    {
        Six("");
        _catalog.Execute("INSERT INTO lake.t VALUES (7, 70, NULL)");
        foreach (string file in Files("t")) File.Delete(Path.Combine(_directory, "t", file));
        Assert.Equal(5, _catalog.Execute("DELETE FROM lake.t AS x WHERE upper(x.p) = 'A' AND x.p <> 'b'"));
        Assert.Equal(0, _catalog.Execute("DELETE FROM lake.t WHERE p = 'a'"));
        Assert.Equal(1, _catalog.Execute("DELETE FROM lake.t WHERE p IS NULL"));
        // (One that asks each row is not of the files.)
        Assert.ThrowsAny<IOException>(() => _catalog.Execute("DELETE FROM lake.t WHERE p = 'b' AND random() < 0.5"));
    }

    private const string Source = "(SELECT * FROM (VALUES ('a', 1, 100), ('b', 2, 200), ('b', 5, NULL), ('a', 8, 800), (NULL, 9, 900)) v(p, id, n)) s";

    /// <summary>MERGE leaves of a Delta table what it leaves of one in memory, and counts the same.</summary>
    [Theory]
    [InlineData("WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")]
    [InlineData("WHEN MATCHED AND s.n IS NULL THEN DELETE WHEN MATCHED AND t.n = 10 THEN DO NOTHING WHEN MATCHED THEN UPDATE SET n = s.n + t.id, p = 'c' WHEN NOT MATCHED AND s.id = 9 THEN INSERT (id) VALUES (s.id)")]
    [InlineData("WHEN NOT MATCHED BY SOURCE AND t.id = 3 THEN DELETE WHEN NOT MATCHED BY SOURCE AND t.id > 3 THEN UPDATE SET n = 0")]
    [InlineData("WHEN NOT MATCHED THEN INSERT *")]
    [InlineData("WHEN MATCHED THEN DELETE WHEN NOT MATCHED BY SOURCE THEN DELETE")]
    public void Merge_DoesAsInMemory(string clauses)
    {
        Six("");
        _catalog.Execute("CREATE TABLE held AS SELECT * FROM lake.t");
        _catalog.Execute("CREATE TABLE lake.marked TBLPROPERTIES ('delta.enableDeletionVectors' = 'true') AS SELECT * FROM lake.t");
        long changed = _catalog.Execute("MERGE INTO held t USING " + Source + " ON t.id = s.id " + clauses);
        foreach (string table in (string[])["lake.t", "lake.marked"])
        {
            Assert.Equal(changed, _catalog.Execute("MERGE INTO " + table + " AS t USING " + Source + " ON t.id = s.id " + clauses));
            Assert.Equal(Rows("held"), Rows(table));
        }
        Assert.Contains("\"operation\":\"MERGE\"", Log("t", 3));
    }

    /// <summary>The log tells the rows that met the source's from those that met none, and has no predicate for a clause without a condition.</summary>
    [Fact]
    public void Merge_IsInTheLogAsSparkHasIt()
    {
        Six("");
        // (Row 1 is met twice, and deleted once.)
        Assert.Equal(6, _catalog.Execute("MERGE INTO lake.t USING (SELECT * FROM (VALUES (1, 0), (1, 1), (9, 0)) v(id, k)) s ON t.id = s.id " +
            "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id) WHEN NOT MATCHED BY SOURCE AND t.id < 4 THEN UPDATE SET n = 0 WHEN NOT MATCHED BY SOURCE AND t.id < 6 THEN DELETE"));
        using JsonDocument line = JsonDocument.Parse(File.ReadLines(Path.Combine(_directory, "t", "_delta_log", $"{3:D20}.json")).Single(static l => l.Contains("commitInfo", StringComparison.Ordinal)));
        JsonElement info = line.RootElement.GetProperty("commitInfo"), metrics = info.GetProperty("operationMetrics"), parameters = info.GetProperty("operationParameters");
        Assert.Equal(["3", "1", "2", "3", "0", "1", "2", "2", "1"], ((string[])["SourceRows", "TargetRowsInserted", "TargetRowsUpdated", "TargetRowsDeleted", "TargetRowsMatchedUpdated", "TargetRowsMatchedDeleted",
            "TargetRowsNotMatchedBySourceUpdated", "TargetRowsNotMatchedBySourceDeleted", "TargetRowsCopied"]).Select(name => metrics.GetProperty("num" + name).GetString()!));
        Assert.Equal("""[{"actionType":"delete"}]""", parameters.GetProperty("matchedPredicates").GetString());
        Assert.Equal("""[{"actionType":"update","predicate":"t.id < 4"},{"actionType":"delete","predicate":"t.id < 6"}]""", parameters.GetProperty("notMatchedBySourcePredicates").GetString());
    }

    [Fact]
    public void Merge_TakesARowOnce()
    {
        Six("'delta.enableChangeDataFeed' = 'true'");
        const string Twice = "MERGE INTO lake.t USING (SELECT * FROM (VALUES (3, 1), (3, 2), (6, 1)) v(id, k)) s ON lake.t.id = s.id ";
        int files = Files("t").Length;
        Assert.Equal("A row of lake.t meets 2 rows of s, and can be updated by one alone: (id = 3, n = 30, p = \"a\")", Refused(Twice + "WHEN MATCHED AND s.k = 1 THEN UPDATE SET n = 0").Reason);
        Assert.Equal(files, Files("t").Length);
        Assert.Equal(0, _catalog.Execute(Twice + "WHEN MATCHED AND s.k = 3 THEN DELETE"));
        Assert.Equal(2, _catalog.Execute(Twice + "WHEN MATCHED THEN DELETE"));
        // (Its source is the table itself.)
        Assert.Equal(2, _catalog.Execute("MERGE INTO lake.t USING (SELECT id + 1 AS id, n, p FROM lake.t WHERE id IN (4, 5)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET n = s.n WHEN NOT MATCHED THEN INSERT *"));
        Assert.Equal([(1, 10, "a"), (2, null, "a"), (4, 40, "a"), (5, 40, "b"), (6, 50, "b")], Rows("lake.t"));
        Assert.Equal([(3, 30, "delete"), (5, 40, "update_postimage"), (5, 50, "update_preimage"), (6, 50, "insert"), (6, 60, "delete")],
            Query.ScanParquet(Path.Combine(_directory, "t", "_change_data")).As<Change>().ToList().Select(static c => (c.Id, c.N, c._change_type)).Order());
        Assert.StartsWith("Merge into lake.t", _catalog.Query("EXPLAIN " + Twice + "WHEN MATCHED THEN DELETE").ToList<string>()[0]);
    }

    /// <summary>A table whose columns change is read by all of its files, old and new ones, and written on; what it has to allow first is told with the statement that does.</summary>
    [Fact]
    public void Columns_AreAltered()
    {
        Six("");
        int files = Files("t").Length;
        Assert.Equal(0, _catalog.Execute("ALTER TABLE lake.T ADD COLUMN note VARCHAR"));
        Assert.Equal(0, _catalog.Execute("ALTER TABLE lake.t ADD COLUMN IF NOT EXISTS Note INTEGER"));
        _catalog.Execute("ALTER TABLE lake.t ALTER COLUMN note SET DEFAULT 'new'");
        _catalog.Execute("INSERT INTO lake.t (id, n, p) VALUES (7, 2147483647, 'a')");
        Assert.Equal([(6, null), (7, "new")], _catalog.Query("SELECT id, note FROM lake.t WHERE id > 5 ORDER BY id").ToList<(int, string?)>());

        // (Each refusal names what makes it possible.)
        Allowed("ALTER TABLE lake.t RENAME COLUMN n TO \"a number\"", "columnMapping.mode");
        Allowed("ALTER TABLE lake.t ALTER COLUMN \"a number\" TYPE BIGINT", "enableTypeWidening");
        _catalog.Execute("ALTER TABLE lake.t RENAME COLUMN p TO part");
        Assert.Equal(files + 1, Files("t").Count(static f => f.StartsWith("p=", StringComparison.Ordinal)));
        Assert.Equal(1, _catalog.Execute("UPDATE lake.t SET \"a number\" = \"a number\" + 1 WHERE id = 7 AND part = 'a'"));
        Assert.Equal([(6, 60L), (7, 2147483648L)], _catalog.Query("SELECT id, \"a number\" FROM lake.t WHERE id > 5 ORDER BY id").ToList<(int, long)>());

        _catalog.Execute("ALTER TABLE lake.t DROP COLUMN note");
        _catalog.Execute("ALTER TABLE lake.t DROP COLUMN IF EXISTS note");
        _catalog.Execute("ALTER TABLE lake.t ADD COLUMN note VARCHAR");
        // (A column of the name of one that was dropped is another.)
        Assert.Equal([7L], _catalog.Query("SELECT count(*) FROM lake.t WHERE note IS NULL").ToList<long>());
        Assert.Equal(["id INTEGER", "a number BIGINT", "part VARCHAR", "note VARCHAR"], _catalog.Query("DESCRIBE lake.t").ToList<(string, string, string, string?, string?)>().Select(static c => c.Item1 + " " + c.Item2));
        Assert.Equal(6, Query.ScanDelta(Path.Combine(_directory, "t"), new() { Version = 2 }).ToList<(int, int?, string?)>().Count);
        Assert.Contains("RENAME COLUMN", Log("t", 7));

        void Allowed(string sql, string property)
        {
            SqlException refused = Refused(sql);
            Assert.Contains(property, refused.Suggestion!.Value);
            _catalog.Execute(refused.Suggestion.Value[..(refused.Suggestion.Value.IndexOf(')') + 1)]);
            Assert.Equal(0, _catalog.Execute(sql));
        }
    }

    [Fact]
    public void RulesAndProperties_AreAltered()
    {
        _catalog.Execute("CREATE TABLE lake.t (id BIGINT NOT NULL, qty INTEGER, other INTEGER) TBLPROPERTIES ('my.owner' = 'me')");
        Constrain("t");
        _catalog.Execute("ALTER TABLE lake.t SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')");
        Assert.Contains("referenced by the following check constraint", Assert.ThrowsAny<DeltaException>(() => _catalog.Execute("ALTER TABLE lake.t DROP COLUMN qty")).Message);
        _catalog.Execute("ALTER TABLE lake.t ALTER COLUMN id DROP NOT NULL");
        Assert.Equal(1, _catalog.Execute("INSERT INTO lake.t (qty) VALUES (1)"));
        _catalog.Execute("ALTER TABLE lake.t SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', 'my.owner' = 'you')");
        Assert.Contains("\"my.owner\":\"you\"", Log("t", 4));
        Query shown = _catalog.Query("SHOW TBLPROPERTIES lake.t"), one = _catalog.Query("SHOW TBLPROPERTIES lake.t ('My.Owner')");
        Assert.Equal([("my.owner", "you")], one.ToList<(string, string)>());
        List<(string, string)> all = shown.ToList<(string, string)>();
        Assert.Contains(("delta.constraints.small", "qty < 100"), all);
        Assert.Contains(("delta.feature.deletionVectors", "supported"), all);
        Assert.Contains(("delta.minReaderVersion", "3"), all);
        _catalog.Execute("ALTER TABLE lake.t UNSET TBLPROPERTIES ('my.owner')");
        // (A query made before tells what there is now.)
        Assert.Equal(all.Count - 1, shown.ToList<(string, string)>().Count);
        Assert.Contains("has no property My.Owner", Assert.Throws<SqlException>(() => one.ToList<(string, string)>()).Reason);
        _catalog.Execute("CREATE TABLE held (a INTEGER)");
        Assert.Contains("held has no properties", Assert.Throws<SqlException>(() => _catalog.Query("SHOW TBLPROPERTIES held")).Reason);
        Assert.DoesNotContain("my.owner\":", Log("t", 5));
        Assert.Contains("has no property my.owner", Refused("ALTER TABLE lake.t UNSET TBLPROPERTIES ('my.owner')").Reason);
        Assert.Equal(0, _catalog.Execute("ALTER TABLE lake.t UNSET TBLPROPERTIES IF EXISTS ('my.owner')"));
        Assert.Equal(0, _catalog.Execute("ALTER TABLE IF EXISTS lake.none ADD COLUMN a INTEGER"));
        // (What changes nothing is no version.)
        _catalog.Execute("ALTER TABLE lake.t ALTER COLUMN qty DROP DEFAULT");
        _catalog.Execute("ALTER TABLE lake.t ALTER COLUMN qty TYPE INTEGER");
        Assert.False(File.Exists(Path.Combine(_directory, "t", "_delta_log", $"{6:D20}.json")));
    }

    /// <summary>A constraint is kept as Spark reads it, names and texts written its way, once all rows hold to it; whoever writes the table then is asked for it.</summary>
    [Fact]
    public void Constraints_AreAddedAndDropped()
    {
        _catalog.Execute("CREATE TABLE lake.t TBLPROPERTIES ('delta.columnMapping.mode' = 'name') AS SELECT * FROM (VALUES (1, 'a'), (2, 'it''s'), (NULL, 'c')) v(\"a n\", s)");
        const string Smaller = "ALTER TABLE lake.t ADD CONSTRAINT Small CHECK (\"a n\" < 2)";
        var broken = Refused(Smaller);
        // (A row for which it is null breaks it, too.)
        Assert.Equal(("2 rows of lake.t would break the constraint Small", "\"a n\" < 2"), (broken.Reason, Smaller.Substring(broken.Span.Start, broken.Span.Length)));
        _catalog.Execute("ALTER TABLE lake.t ADD CONSTRAINT Small CHECK (\"a n\" IS NULL OR (\"a n\"<5 AND s <> 'x''y\\z'))");
        Assert.Contains("\"delta.constraints.small\":\"`a n` IS NULL OR (`a n`<5 AND s <> 'x\\\\'y\\\\\\\\z')\"", Log("t", 1).Replace("\\u0027", "'").Replace("\\u003C", "<").Replace("\\u003E", ">").Replace("\\u0060", "`"));
        Assert.Throws<DeltaConstraintViolationException>(() => _catalog.Execute("INSERT INTO lake.t VALUES (5, 'd')"));
        Assert.Throws<DeltaConstraintViolationException>(() => _catalog.Execute("UPDATE lake.t SET s = 'x''y\\z' WHERE \"a n\" = 1"));
        Assert.Contains("has a constraint small", Refused("ALTER TABLE lake.t ADD CONSTRAINT small CHECK (true)").Reason);
        Assert.Contains("has no parameters", Assert.Throws<SqlException>(() => _catalog.Execute("ALTER TABLE lake.t ADD CONSTRAINT k CHECK (\"a n\" < @most)", ("most", 9))).Reason);
        Assert.Contains("has no constraint none", Refused("ALTER TABLE lake.t DROP CONSTRAINT none").Reason);
        _catalog.Execute("ALTER TABLE lake.t DROP CONSTRAINT IF EXISTS none");
        _catalog.Execute("ALTER TABLE lake.t DROP CONSTRAINT SMALL");
        Assert.Equal(1, _catalog.Execute("INSERT INTO lake.t VALUES (5, 'd')"));
    }

    /// <summary>A version by its number or a time is a table of its own, beside another of the same name.</summary>
    [Fact]
    public void EarlierVersions_AreRead()
    {
        _catalog.Execute("CREATE TABLE lake.t AS SELECT 1 AS id");
        _catalog.Execute("INSERT INTO lake.t VALUES (2)");
        _catalog.Execute("ALTER TABLE lake.t ADD COLUMN version INTEGER");
        // (The time of a version is that of its commit's file.)
        DateTimeOffset before = DateTimeOffset.UtcNow.AddHours(-1);
        File.SetLastWriteTimeUtc(Path.Combine(_directory, "t", "_delta_log", $"{0:D20}.json"), before.UtcDateTime);

        Assert.Equal([(1L, 2L, 2L)], _catalog.Query("SELECT a.n, b.n, c.n FROM (SELECT count(*) AS n FROM lake.t VERSION AS OF 0) a, (SELECT count(*) AS n FROM lake.t VERSION AS OF 1) b, (SELECT count(*) AS n FROM lake.t) c").ToList<(long, long, long)>());
        Assert.Equal([1], _catalog.Query("SELECT old.id FROM lake.t TIMESTAMP AS OF @at AS old JOIN lake.t ON old.id = t.id", ("at", before.AddMinutes(1))).ToList<int>());
        Assert.Equal(["id"], _catalog.Query("DESCRIBE lake.t VERSION AS OF 1").ToList<(string, string, string, string?, string?)>().Select(static c => c.Item1));
        Assert.Equal([2L], _catalog.Query("SELECT count(version.id) FROM lake.t version").ToList<long>());
        using SqlCatalog other = new();
        other.Add("c", _catalog);
        Assert.Equal([1], other.Query("SELECT id FROM c.lake.t VERSION AS OF 0").ToList<int>());
        Assert.Equal(1, _catalog.Execute("MERGE INTO lake.t USING (SELECT id + 2 AS id FROM lake.t VERSION AS OF 0) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)"));

        var missing = Assert.Throws<SqlException>(() => _catalog.Query("SELECT * FROM lake.t VERSION AS OF 9"));
        Assert.Contains("Version 9 does not exist", missing.Reason);
        Assert.Contains("DESCRIBE HISTORY lake.t", missing.Suggestion!.Value);
        Assert.Contains("before the earliest version", Assert.Throws<SqlException>(() => _catalog.Query("SELECT * FROM lake.t TIMESTAMP AS OF '2001-01-01'")).Reason);
        Assert.Contains("is read, not changed", Refused("DELETE FROM lake.t VERSION AS OF 0 WHERE id = 1").Reason);
        _catalog.Execute("CREATE TABLE held (a INTEGER)");
        Assert.Contains("held has no earlier versions", Assert.Throws<SqlException>(() => _catalog.Query("SELECT * FROM held VERSION AS OF 0")).Reason);

        other.Add("read", Lakehouse.Delta(_directory));
        Assert.Contains("read was added to be read alone", Assert.Throws<SqlException>(() => other.Execute("VACUUM read.t")).Reason);
        _catalog.Execute("RESTORE lake.t TO TIMESTAMP AS OF @at", ("at", before.AddMinutes(1)));
        Assert.Equal([1], _catalog.Query("SELECT * FROM lake.t").ToList<int>());
    }

    [Fact]
    public void AVersion_IsBroughtBack()
    {
        Six("'delta.deletedFileRetentionDuration' = 'interval 0 hours'");
        Query history = _catalog.Query("DESCRIBE HISTORY lake.t"), last = _catalog.Query("DESCRIBE HISTORY lake.t LIMIT 1");
        _catalog.Execute("UPDATE lake.t SET n = 0 WHERE p = 'a'");
        List<Commit> commits = history.As<Commit>().ToList();
        Assert.Equal([(3, "UPDATE", 2), (2, "WRITE", 1), (1, "WRITE", 0), (0, "CREATE TABLE", null)], commits.Select(static c => (c.version, c.operation, c.readVersion)));
        Assert.Equal(("Append", "5"), (commits[1].operationParameters!["mode"], commits[0].operationMetrics!["numUpdatedRows"]));
        Assert.InRange(commits[0].timestamp, DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddMinutes(5));

        Assert.Equal(0, _catalog.Execute("RESTORE TABLE lake.T TO VERSION AS OF 2"));
        Assert.Equal([(1, 10, "a"), (2, null, "a"), (3, 30, "a"), (4, 40, "a"), (5, 50, "b"), (6, 60, "a")], Rows("lake.t"));
        // (A query made before tells of what came since.)
        Assert.Equal("RESTORE", Assert.Single(last.As<Commit>().ToList()).operation);
        Assert.Empty(_catalog.Query("DESCRIBE HISTORY lake.t LIMIT 0").As<Commit>().ToList());
        Assert.Contains("Version 9 does not exist", Refused("RESTORE lake.t TO VERSION AS OF 9").Reason);

        // The files that version 3 alone has are deleted, and it is gone.
        string[] files = Files("t");
        Query unused = _catalog.Query("VACUUM lake.t DRY RUN");
        List<string> told = unused.ToList<string>();
        Assert.Contains(Assert.Single(told), files);
        Assert.Equal(files, Files("t"));
        Assert.Contains("Read it with Query", Refused("VACUUM lake.t DRY RUN").Suggestion!.Value);
        Assert.Equal(1, _catalog.Execute("VACUUM lake.t RETAIN 0 HOURS"));
        Assert.Equal(files.Except(told), Files("t"));
        Assert.Empty(unused.ToList<string>());
        Assert.Equal(6, Rows("lake.t").Count);
        Assert.Contains("1 file of version 3 of lake.t is no longer there", Refused("RESTORE lake.t TO VERSION AS OF 3").Reason);

        _catalog.Execute("ALTER TABLE lake.t UNSET TBLPROPERTIES ('delta.deletedFileRetentionDuration')");
        SqlException early = Refused("VACUUM lake.t RETAIN 12 HOURS");
        Assert.Equal("lake.t keeps its files for 168 hours, longer than 12", early.Reason);
        Assert.Contains("'interval 12 hours'", early.Suggestion!.Value);
        Assert.Equal(0, _catalog.Execute("VACUUM lake.t"));
    }

    /// <summary>Small files of a partition become one, those with deleted rows are written without them; the rows stay, and the log says that none is another.</summary>
    [Fact]
    public void Files_AreCompacted()
    {
        Six("'delta.enableDeletionVectors' = 'true', 'delta.enableChangeDataFeed' = 'true'");
        _catalog.Execute("INSERT INTO lake.t VALUES (7, 70, 'b'), (8, 80, 'c')");
        _catalog.Execute("DELETE FROM lake.t WHERE id IN (1, 8)");
        var rows = Rows("lake.t");
        Assert.Equal(2, _catalog.Execute("OPTIMIZE lake.t WHERE p = 'b'"));
        Assert.Contains("\"predicate\":\"[\\\"p = 'b'\\\"]\"", Log("t", 5).Replace("\\u0027", "'").Replace("\\u0022", "\\\""));
        Assert.Equal(2, _catalog.Execute("OPTIMIZE lake.t"));
        Assert.Equal(rows, Rows("lake.t"));
        Assert.Equal((1, 2, 0), (Lines("t", 5, "\"add\""), Lines("t", 5, "\"remove\""), Lines("t", 5, "\"dataChange\":true")));
        Assert.Equal((1, 2, 0), (Lines("t", 6, "\"add\""), Lines("t", 6, "\"remove\""), Lines("t", 6, "\"dataChange\":true")));
        Assert.Equal(0, _catalog.Execute("OPTIMIZE lake.t"));
        Assert.False(File.Exists(Path.Combine(_directory, "t", "_delta_log", $"{7:D20}.json")));

        SqlException ofRows = Refused("OPTIMIZE lake.t WHERE p = 'a' AND n > 3");
        Assert.Contains("partitioned by alone: p.", ofRows.Suggestion!.Value);
        Assert.Contains("OPTIMIZE is of the tables of a lakehouse", Refused("OPTIMIZE t").Reason);
        Assert.Contains("no column 'm' to Z-order by", Refused("OPTIMIZE lake.t ZORDER BY (n, m)").Reason);
        Assert.Contains("'p' is a partition column", Refused("OPTIMIZE lake.t ZORDER BY (p)").Reason);
    }

    /// <summary>A default that the column cannot hold would fail every write that uses it; a row that breaks a rule declared behind it is not written again.</summary>
    [Fact]
    public void RulesNoRowKeeps_AreFoundAsTheyAreMet()
    {
        Assert.Contains("cannot be stored in the column", Assert.ThrowsAny<DeltaException>(() => _catalog.Execute("CREATE TABLE lake.t (a TINYINT DEFAULT 1000)")).Message);
        _catalog.Execute("CREATE TABLE lake.t (a INTEGER) CLUSTER BY (a)");
        for (int i = 0; i < 2; i++) _catalog.Execute("INSERT INTO lake.t VALUES (" + (i + 4) + ")");
        // (As another writer may have: SQL looks at the rows first.)
        string log = Log("t", 0);
        string meta = log.Split('\n').First(static l => l.Contains("\"metaData\"", StringComparison.Ordinal)), ruled = meta.Replace("\"configuration\":{}", "\"configuration\":{\"delta.constraints.small\":\"a < 5\"}");
        Assert.NotEqual(meta, ruled);
        File.WriteAllText(Path.Combine(_directory, "t", "_delta_log", $"{3:D20}.json"), ruled);
        Assert.Equal("small", Assert.Throws<DeltaConstraintViolationException>(() => _catalog.Execute("OPTIMIZE lake.t")).Constraint);
        Assert.Equal(1, _catalog.Execute("DELETE FROM lake.t WHERE a = 5"));
        _catalog.Execute("INSERT INTO lake.t VALUES (3)");
        Assert.Equal(2, _catalog.Execute("OPTIMIZE lake.t"));
        // A null where the table has come to ask for values is moved as it is, as Spark does; a new one is refused.
        _catalog.Execute("CREATE TABLE lake.u (a INTEGER, s STRUCT(x INTEGER), y INTEGER)");
        for (int i = 0; i < 2; i++) _catalog.Execute("INSERT INTO lake.u VALUES (" + i + ", {'x': NULL}, NULL)");
        meta = Log("u", 0).Split('\n').First(static l => l.Contains("\"metaData\"", StringComparison.Ordinal));
        string asked = meta.Replace("""\"name\":\"x\",\"type\":\"integer\",\"nullable\":true""", """\"name\":\"x\",\"type\":\"integer\",\"nullable\":false""").Replace("""\"name\":\"y\",\"type\":\"integer\",\"nullable\":true""", """\"name\":\"y\",\"type\":\"integer\",\"nullable\":false""");
        Assert.NotEqual(meta, asked);
        File.WriteAllText(Path.Combine(_directory, "u", "_delta_log", $"{3:D20}.json"), asked);
        Assert.Equal(2, _catalog.Execute("OPTIMIZE lake.u"));
        Assert.Equal(["s.x"], Assert.Throws<DeltaNotNullViolationException>(() => _catalog.Execute("INSERT INTO lake.u VALUES (3, {'x': NULL}, 1)")).Columns);
    }

    /// <summary>Rows are laid out by several columns at once: each file has a part of the values of either, and deleted rows are gone.</summary>
    [Fact]
    public void Rows_AreLaidAlongACurve()
    {
        const int Side = 32;
        _catalog.Execute("CREATE TABLE lake.t (x INTEGER, y VARCHAR, l INTEGER[], p VARCHAR) PARTITIONED BY (p) TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')");
        // (Every file has all there is of x and y.)
        for (int i = 0; i < 2; i++)
            _catalog.Execute($"INSERT INTO lake.t SELECT x, 'a longer text ' || lpad(y::VARCHAR, 2, '0'), [x, y], 'a' FROM range({Side}) a(x), range({Side}) b(y) WHERE (x * 7 + y * 3) % 2 = {i} ORDER BY (x * 31 + y * 17) % 97");
        _catalog.Execute("INSERT INTO lake.t VALUES (1, 'b', NULL, 'b'), (NULL, 'c', [1], 'b'), (0, NULL, [2], 'b')");
        _catalog.Execute("DELETE FROM lake.t WHERE x IN (5, 25)");
        long size = Files("t").Where(static f => f.Contains("p=a", StringComparison.Ordinal)).Sum(f => new FileInfo(Path.Combine(_directory, "t", f)).Length);
        _catalog.Execute("ALTER TABLE lake.t SET TBLPROPERTIES ('delta.targetFileSize' = '" + size / 4 + "')");
        var rows = All();
        Assert.Equal(Side * (Side - 2) + 3, rows.Count);

        Assert.Equal(2, _catalog.Execute("OPTIMIZE lake.t WHERE p = 'a' ZORDER BY (X, y)"));
        Assert.Equal(rows, All());
        Assert.Contains("\"zOrderBy\":\"[\\\"x\\\",\\\"y\\\"]\"", Log("t", 6).Replace("\\u0022", "\\\""));
        Assert.Equal((4, 2, 0), (Lines("t", 6, "\"add\""), Lines("t", 6, "\"remove\""), Lines("t", 6, "\"dataChange\":true")));
        // Of a grid in four files each has a quarter: half the values of one column and half of the other (as many values of x are deleted in either half).
        (int X, int Y)[] spans = [.. Log("t", 6).Split('\n').Where(static l => l.Contains("\"add\"", StringComparison.Ordinal)).Select(static l => JsonNode.Parse((string)JsonNode.Parse(l)!["add"]!["stats"]!)!)
            .Select(static s => (Span(s, static v => (int)v), Span(s, static v => int.Parse(((string)v!)[^2..], CultureInfo.InvariantCulture), "y")))];
        Assert.All(spans, static s => Assert.True(s.X < Side / 2 && s.Y < Side / 2, $"{s}"));

        // Without a condition each partition is written again, by one column too, without parentheses.
        Assert.Equal(5, _catalog.Execute("OPTIMIZE lake.t ZORDER BY y"));
        Assert.Equal(rows, All());

        List<(int?, string?, int?, int?, string)> All() => _catalog.Query("SELECT x, y, l[1], l[2], p FROM lake.t ORDER BY p, l[1], l[2]").ToList<(int?, string?, int?, int?, string)>();

        static int Span(JsonNode stats, Func<JsonNode, int> number, string column = "x") => number(stats["maxValues"]![column]!) - number(stats["minValues"]![column]!);
    }

    /// <summary>A clustered table: what is new is laid out by its columns, fields of records too, together with what was while that is little; the rest stays, unless FULL asks for it.</summary>
    [Fact]
    public void ClusteredTables_ClusterWhatIsNew()
    {
        const int Side = 32;
        _catalog.Execute("CREATE TABLE lake.t (x INTEGER, r STRUCT(y INTEGER), n VARCHAR) CLUSTER BY (X, r.y)");
        for (int i = 0; i < 2; i++)
            _catalog.Execute($"INSERT INTO lake.t SELECT x, {{'y': y}}, 'n' || x || y FROM range({Side}) a(x), range({Side}) b(y) WHERE (x * 7 + y * 3) % 2 = {i} ORDER BY (x * 31 + y * 17) % 97");
        long size = Files("t").Sum(f => new FileInfo(Path.Combine(_directory, "t", f)).Length);
        _catalog.Execute("ALTER TABLE lake.t SET TBLPROPERTIES ('delta.targetFileSize' = '" + size / 4 + "')");
        var rows = All();

        Assert.Equal(2, _catalog.Execute("OPTIMIZE lake.t"));
        Assert.Equal(rows, All());
        JsonNode[] adds = [.. Log("t", 4).Split('\n').Where(static l => l.Contains("\"add\"", StringComparison.Ordinal)).Select(static l => JsonNode.Parse(l)!["add"]!)];
        Assert.Equal(4, adds.Length);
        Assert.All(adds, static a => Assert.Equal(("liquid", "[\"x\",\"r.y\"]", false), ((string)a["clusteringProvider"]!, (string)a["tags"]!["ZCUBE_ZORDER_BY"]!, (bool)a["dataChange"]!)));
        Assert.Single(adds.Select(static a => (string)a["tags"]!["ZCUBE_ID"]!).Distinct());
        // (A quarter of a grid: not all values of both, as each file had before.)
        Assert.All(adds, static a =>
        {
            JsonNode stats = JsonNode.Parse((string)a["stats"]!)!, most = stats["maxValues"]!, least = stats["minValues"]!;
            Assert.True((int)most["x"]! - (int)least["x"]! + (int)most["r"]!["y"]! - (int)least["r"]!["y"]! < 2 * (Side - 1) * 4 / 5, stats.ToJsonString());
        });
        Assert.Equal(0, _catalog.Execute("OPTIMIZE lake.t"));

        _catalog.Execute("INSERT INTO lake.t VALUES (NULL, NULL, 'none'), (1, {'y': NULL}, 'half')");
        rows = All();
        Assert.Equal(5, _catalog.Execute("OPTIMIZE lake.t"));
        _catalog.Execute("ALTER TABLE lake.t CLUSTER BY (n)");
        Assert.Equal(0, _catalog.Execute("OPTIMIZE lake.t"));
        Assert.True(_catalog.Execute("OPTIMIZE lake.t FULL") >= 4);
        Assert.Equal(rows, All());

        Assert.Contains("is clustered by n", Refused("OPTIMIZE lake.t ZORDER BY (x)").Reason);
        Assert.Contains("no partitions to choose from", Refused("OPTIMIZE lake.t WHERE x = 1").Reason);
        _catalog.Execute("ALTER TABLE lake.t CLUSTER BY NONE");
        Assert.Contains("is not clustered", Refused("OPTIMIZE lake.t FULL").Reason);

        List<(int?, int?, string)> All() => _catalog.Query("SELECT x, r.y, n FROM lake.t ORDER BY ALL").ToList<(int?, int?, string)>();
    }

    /// <summary>A table takes the place of a clustered one with columns of its own to cluster by, or with none.</summary>
    [Fact]
    public void AReplacedTable_IsClusteredByItsOwn()
    {
        _catalog.Execute("CREATE TABLE lake.t (a INTEGER, \"b.c\" INTEGER) CLUSTER BY (a) TBLPROPERTIES ('delta.columnMapping.mode' = 'name')");
        _catalog.Execute("CREATE OR REPLACE TABLE lake.t CLUSTER BY (\"b.c\") TBLPROPERTIES ('delta.columnMapping.mode' = 'name') AS SELECT 1 AS a, 2 AS \"b.c\"");
        Assert.Equal(1, Lines("t", 1, "\"domainMetadata\""));
        Assert.Equal(1, _catalog.Execute("OPTIMIZE lake.t"));
        _catalog.Execute("CREATE OR REPLACE TABLE lake.t AS SELECT 1 AS a");
        Assert.Contains("is not clustered", Refused("OPTIMIZE lake.t FULL").Reason);
        Assert.Contains("CLUSTER BY", Refused("CREATE TABLE t (a INTEGER) CLUSTER BY (a)").Reason);
    }

    /// <summary>A file is made for so many as go into one of the size the table aims at, and no larger one of all.</summary>
    [Fact]
    public void CompactedFiles_KeepToTheirSize()
    {
        _catalog.Execute("CREATE TABLE lake.t (id INTEGER)");
        for (int i = 0; i < 5; i++) _catalog.Execute("INSERT INTO lake.t VALUES (" + i + ")");
        long size = new FileInfo(Path.Combine(_directory, "t", Files("t")[0])).Length;
        // (Two go together and a third does not; a file is small below half of it.)
        _catalog.Execute("ALTER TABLE lake.t SET TBLPROPERTIES ('delta.targetFileSize' = '" + (size * 2 + size / 4) + "')");
        Assert.Equal(4, _catalog.Execute("OPTIMIZE lake.t"));
        Assert.Equal(2, Lines("t", 7, "\"add\""));
        Assert.Equal([0, 1, 2, 3, 4], _catalog.Query("SELECT id FROM lake.t ORDER BY id").ToList<int>());
    }

    private int Lines(string table, int version, string part) => Log(table, version).Split('\n').Count(line => line.Contains(part, StringComparison.Ordinal));

    private sealed record Commit(long version, DateTimeOffset timestamp, string? operation, Dictionary<string, string?>? operationParameters, long? readVersion, Dictionary<string, string?>? operationMetrics);

    /// <summary>Comments and places of columns, of tables held in memory too.</summary>
    [Theory]
    [InlineData("lake.t")]
    [InlineData("t")]
    public void Columns_AreMovedAndCommented(string table)
    {
        _catalog.Execute("CREATE TABLE " + table + " (a INTEGER NOT NULL COMMENT 'the first', b INTEGER DEFAULT 5)");
        _catalog.Execute("INSERT INTO " + table + " VALUES (1, 2)");
        _catalog.Execute("ALTER TABLE " + table + " ADD COLUMN c INTEGER COMMENT 'it''s new' AFTER A");
        _catalog.Execute("ALTER TABLE " + table + " ADD COLUMN d INTEGER FIRST");
        _catalog.Execute("ALTER TABLE " + table + " ALTER COLUMN b COMMENT 'five'");
        _catalog.Execute("ALTER TABLE " + table + " ALTER COLUMN a AFTER b");
        _catalog.Execute("ALTER TABLE " + table + " ALTER COLUMN c FIRST");
        Assert.Equal([("c", "YES", null, "it's new"), ("d", "YES", null, null), ("b", "YES", "5", "five"), ("a", "NO", null, "the first")],
            _catalog.Query("DESCRIBE " + table).ToList<(string, string, string, string?, string?)>().Select(static c => (c.Item1, c.Item3, c.Item4, c.Item5)));
        Assert.Equal(1, _catalog.Execute("INSERT INTO " + table + " VALUES (3, 4, 5, 6)"));
        Assert.Equal([(null, null, 2, 1), (3, 4, 5, 6)], _catalog.Query("SELECT * FROM " + table + " ORDER BY a").ToList<(int?, int?, int, int)>());
        // (Where nothing is another way nothing is written.)
        _catalog.Execute("ALTER TABLE " + table + " ALTER COLUMN b COMMENT 'five'");
        _catalog.Execute("ALTER TABLE " + table + " ALTER COLUMN d AFTER c");
        if (table != "t") Assert.False(File.Exists(Path.Combine(_directory, "t", "_delta_log", $"{8:D20}.json")));
    }

    [Theory]
    [InlineData("ADD CHECK (a > 0)", "needs a name")]
    [InlineData("ADD CONSTRAINT k CHECK (c > 0)", "cannot be added")]
    [InlineData("ADD CONSTRAINT k CHECK (a > (SELECT 1))", "cannot be added")]
    [InlineData("ALTER COLUMN a AFTER c", "has no column c")]
    [InlineData("ADD COLUMN c INTEGER NOT NULL", "cannot be NOT NULL")]
    [InlineData("ADD COLUMN c INTEGER DEFAULT 5", "would not get the DEFAULT")]
    [InlineData("ADD COLUMN \"b c\" INTEGER", "has a character")]
    [InlineData("ADD COLUMN A INTEGER", "has a column A")]
    [InlineData("DROP COLUMN c", "has no column c")]
    [InlineData("RENAME COLUMN a TO B", "has a column b")]
    [InlineData("RENAME TO lake2", "that of its directory")]
    [InlineData("ALTER COLUMN a TYPE SMALLINT", "only made wider")]
    [InlineData("ALTER COLUMN a TYPE VARCHAR USING a || 'x'", "not written again")]
    [InlineData("ALTER COLUMN a SET NOT NULL", "from its first version on")]
    [InlineData("ALTER COLUMN a SET DEFAULT random()", "is a constant")]
    [InlineData("ALTER COLUMN a SET DEFAULT 'x'", "is no value of")]
    [InlineData("ALTER COLUMN a SET DEFAULT 3000000000", "is no value of")]
    [InlineData("SET TBLPROPERTIES ('k' = '1', 'k' = '2')", "given twice")]
    [InlineData("SET TBLPROPERTIES ('delta.constraints.k' = 'a > 0')", "is a constraint")]
    public void WhatIsNotAltered_IsToldAtItsPlace(string change, string reason)
    {
        _catalog.Execute("CREATE TABLE lake.t (a INTEGER, b INTEGER)");
        Assert.Contains(reason, Refused("ALTER TABLE lake.t " + change).Reason);
        Assert.False(File.Exists(Path.Combine(_directory, "t", "_delta_log", $"{1:D20}.json")));
    }

    private sealed record Change(int Id, int N, string _change_type);

    /// <summary>A column that follows from others is worked out for the rows alone whose clause gives no value for it, and each row is asked what the table asks.</summary>
    [Fact]
    public void Merge_KeepsWhatTheTableAsks()
    {
        _catalog.Execute("CREATE TABLE lake.t (id BIGINT NOT NULL, qty INTEGER DEFAULT 5)");
        Constrain("t");
        _catalog.Execute("INSERT INTO lake.t (id, qty) VALUES (1, 10), (2, 20), (3, 30)");
        const string Into = "MERGE INTO lake.t USING (VALUES (1, 11, 22), (7, 7, 14)) s(id, qty, twice) ON t.id = s.id ";
        Assert.Equal(2, _catalog.Execute(Into + "WHEN MATCHED THEN UPDATE SET qty = s.qty + 1 WHEN NOT MATCHED THEN INSERT *"));
        Assert.Equal(1, _catalog.Execute("MERGE INTO lake.t USING (SELECT 8 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)"));
        Assert.Equal(1, _catalog.Execute("MERGE INTO lake.t USING (SELECT 2 AS id, 21 AS qty) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *"));
        Assert.Equal([(1L, 12, 24), (2L, 21, 42), (3L, 30, 60), (7L, 7, 14), (8L, 5, 10)], _catalog.Query("SELECT id, qty, twice FROM lake.t ORDER BY id").ToList<(long, int, int)>());
        Assert.Throws<DeltaConstraintViolationException>(() => _catalog.Execute(Into + "WHEN MATCHED THEN UPDATE SET twice = 1"));
        Assert.Contains("The column id of lake.t is NOT NULL", Refused(Into + "WHEN MATCHED THEN UPDATE SET id = NULL").Reason);
        Assert.Contains("the column qty of lake.t", Refused(Into + "WHEN MATCHED THEN UPDATE SET qty = 'x' || s.id").Reason);
    }

    /// <summary>A table with a change data feed has the rows an UPDATE or a DELETE changed in files of their own, and none of those that were only written again.</summary>
    [Fact]
    public void ChangedRows_AreInTheFeed()
    {
        Six("'delta.enableChangeDataFeed' = 'true'");
        _catalog.Execute("UPDATE lake.t SET n = n + 1 WHERE id IN (3, 5)");
        _catalog.Execute("DELETE FROM lake.t WHERE id = 1");
        string feed = Path.Combine(_directory, "t", "_change_data");
        Assert.Equal([(1, 10, "delete", "a"), (3, 30, "update_preimage", "a"), (3, 31, "update_postimage", "a"), (5, 50, "update_preimage", "b"), (5, 51, "update_postimage", "b")],
            Query.ScanParquet(feed).ToList<(int, int, string, string)>().Order());
        Assert.Equal([(2, null, "a"), (3, 31, "a"), (4, 40, "a"), (5, 51, "b"), (6, 60, "a")], Rows("lake.t"));
    }

    /// <summary>Columns under other names in the files, whose types a value of an UPDATE comes in otherwise (a list of texts), and rows of files without a column that was added later.</summary>
    [Fact]
    public void RowsOfMappedColumns_AreWrittenAgain()
    {
        _catalog.Execute("CREATE TABLE lake.t TBLPROPERTIES ('delta.columnMapping.mode' = 'name') AS SELECT i AS \"an id\", ['x', NULL] AS l, {'x y': i, 'z': 'z'} AS s, 1.5::DECIMAL(9, 2) AS d FROM range(3) t(i)");
        Assert.Equal(1, _catalog.Execute("UPDATE lake.t SET l = ['y'], s = {'x y': 7, 'z': NULL}, d = 2 WHERE \"an id\" = 1"));
        Assert.Equal([(0L, "x", 0L, "z", 1.5m), (1L, "y", 7L, null, 2m), (2L, "x", 2L, "z", 1.5m)], _catalog.Query("SELECT \"an id\", l[1], s.\"x y\", s.z, d FROM lake.t ORDER BY 1").ToList<(long, string, long, string?, decimal)>());
    }

    /// <summary>Files whose statistics do not tell their rows are counted.</summary>
    [Fact]
    public void WithoutStatistics_RowsAreCounted()
    {
        Six("");
        foreach (int version in (int[])[1, 2])
        {
            string log = Path.Combine(_directory, "t", "_delta_log", $"{version:D20}.json");
            File.WriteAllText(log, System.Text.RegularExpressions.Regex.Replace(File.ReadAllText(log), ",\"stats\":\"(\\\\.|[^\"])*\"", ""));
            Assert.DoesNotContain("numRecords", Log("t", version));
        }
        Assert.Equal(1, _catalog.Execute("DELETE FROM lake.t WHERE p = 'b'"));
        Assert.Equal(3, Files("t").Length);
        Assert.Equal(5, _catalog.Execute("TRUNCATE TABLE lake.t"));
    }

    /// <summary>Statements at the same time come one after another: each that counts the rows there are finds those of all before it.</summary>
    [Fact]
    public async Task WritersAtTheSameTime_LoseNothing()
    {
        _catalog.Execute("CREATE TABLE lake.t (n BIGINT, kind INTEGER)");
        await Parallel.ForAsync(0, 4, async (writer, ct) =>
        {
            using SqlCatalog own = new();
            own.Add("lake", Lakehouse.Delta(_directory, canWrite: true));
            await own.ExecuteAsync("INSERT INTO lake.t VALUES (-1, 0)", ct);
            await own.ExecuteAsync("INSERT INTO lake.t SELECT count(*), 1 FROM lake.t WHERE kind = 1", ct);
        });
        Assert.Equal([0L, 1L, 2L, 3L], _catalog.Query("SELECT n FROM lake.t WHERE kind = 1 ORDER BY n").ToList<long>());
        Assert.Equal([4L], _catalog.Query("SELECT count(*) FROM lake.t WHERE kind = 0").ToList<long>());
        await Parallel.ForAsync(0, 4, async (writer, ct) =>
        {
            using SqlCatalog own = new();
            own.Add("lake", Lakehouse.Delta(_directory, canWrite: true));
            await own.ExecuteAsync("UPDATE lake.t SET n = n + 1 WHERE kind = 0", ct);
            await own.ExecuteAsync("MERGE INTO lake.t USING (SELECT 2 AS kind) s ON t.kind = s.kind WHEN MATCHED THEN UPDATE SET n = n + 1 WHEN NOT MATCHED THEN INSERT (n, kind) VALUES (1, 2)", ct);
        });
        Assert.Equal([3L], _catalog.Query("SELECT DISTINCT n FROM lake.t WHERE kind = 0").ToList<long>());
        Assert.Equal([4L], _catalog.Query("SELECT n FROM lake.t WHERE kind = 2").ToList<long>());
    }

    /// <summary>Under column mapping the files have other names than the table, within structs too, and names may have any characters.</summary>
    [Fact]
    public void MappedColumns_AreWrittenUnderTheirPhysicalNames()
    {
        _catalog.Execute("CREATE TABLE lake.t TBLPROPERTIES ('delta.columnMapping.mode' = 'name') AS SELECT 1 AS \"an id\", {'x y': 2, 'z': [{'w': 3}]} AS s");
        _catalog.Execute("INSERT INTO lake.t VALUES (4, {'x y': 5, 'z': NULL})");
        Assert.Equal([(1, 2, 3), (4, 5, (int?)null)], _catalog.Query("SELECT \"an id\", s.\"x y\", s.z[1].w FROM lake.t ORDER BY 1").ToList<(int, int, int?)>());
        Assert.DoesNotContain("an id", string.Join(",", Query.ScanParquet(Path.Combine(_directory, "t", Files("t")[0])).Schema.Select(static c => c.Name)));
    }

    /// <summary>What a statement would do is told without doing it, and what a table asks that is not done here is refused.</summary>
    [Fact]
    public void WhatWouldBeChanged_IsExplainedOrRefused()
    {
        _catalog.Execute("CREATE TABLE lake.t AS SELECT 1 AS a, 2 AS b");
        // (A table of this catalog's own has the same name.)
        _catalog.Execute("CREATE TABLE t AS SELECT 1 AS other");
        Assert.StartsWith("Update lake.t", Explained("UPDATE lake.t SET b = 3 WHERE a = 1"));
        Assert.StartsWith("Delete from lake.t", Explained("DELETE FROM lake.t WHERE a = 1"));
        Assert.Equal([(1, 2)], _catalog.Query("SELECT * FROM lake.t").ToList<(int, int)>());
        Assert.Contains("has no column c", Refused("UPDATE lake.t SET c = 1").Reason);
        // (What a statement reads besides is told to nobody.)
        Assert.DoesNotContain('\u0002', Refused("DELETE FROM lake.t WHERE c = 1").Message);
        Assert.Equal(0, _catalog.Execute("DELETE FROM lake.t WHERE lake.t.a = 5"));

        _catalog.Execute("CREATE TABLE lake.tracked TBLPROPERTIES ('delta.enableRowTracking' = 'true') AS SELECT 1 AS a");
        Assert.Contains("tracks its rows", Assert.Throws<NotSupportedException>(() => _catalog.Execute("DELETE FROM lake.tracked WHERE a = 1")).Message);
        _catalog.Execute("CREATE TABLE lake.kept TBLPROPERTIES ('delta.appendOnly' = 'true') AS SELECT 1 AS a");
        Assert.Contains("append-only", Assert.ThrowsAny<DeltaException>(() => _catalog.Execute("DELETE FROM lake.kept")).Message);

        // (An identity column, as another engine declares it.)
        _catalog.Execute("CREATE TABLE lake.numbered AS SELECT 1::BIGINT AS id, 2 AS a");
        string log = Path.Combine(_directory, "numbered", "_delta_log", $"{0:D20}.json"), made = File.ReadAllText(log), plain = "\\\"metadata\\\":{}";
        int at = made.IndexOf(plain, StringComparison.Ordinal);
        File.WriteAllText(log, made[..at] + "\\\"metadata\\\":{\\\"delta.identity.start\\\":1,\\\"delta.identity.step\\\":1,\\\"delta.identity.allowExplicitInsert\\\":false}" + made[(at + plain.Length)..]);
        Assert.Equal(1, _catalog.Execute("UPDATE lake.numbered SET a = 3"));
        Assert.Equal([(1L, 3)], _catalog.Query("SELECT * FROM lake.numbered").ToList<(long, int)>());
        foreach (string sql in (string[])["UPDATE lake.numbered SET id = 3", "INSERT INTO lake.numbered (a) VALUES (1)", "MERGE INTO lake.numbered t USING (SELECT 9 AS a) s ON t.a = s.a WHEN NOT MATCHED THEN INSERT (a) VALUES (s.a)"])
            Assert.Contains("identity column", Assert.Throws<NotSupportedException>(() => _catalog.Execute(sql)).Message);

        string Explained(string sql) => string.Join("\n", _catalog.Query("EXPLAIN " + sql).ToList<string>());
    }

    [Theory]
    [InlineData("CREATE TABLE lake.n AS SELECT uuid() AS id", "'id' is a UUID", "CAST(id AS VARCHAR)")]
    [InlineData("CREATE TABLE lake.n (t TIME)", "'t' is a TIME", "CAST(t AS VARCHAR)")]
    [InlineData("CREATE TABLE lake.n (t UBIGINT)", "'t' is a UBIGINT", "DECIMAL(20, 0)")]
    [InlineData("CREATE TABLE lake.n AS SELECT 1 AS \"a b\"", "'a b' has a character", "columnMapping")]
    [InlineData("CREATE TABLE lake.n (a INTEGER) PARTITIONED BY (b)", "'b'", "")]
    [InlineData("CREATE TABLE lake.n (a INTEGER) TBLPROPERTIES ('delta.enableDeletionVectors' = 'yes')", "takes true or false, not 'yes'", "")]
    [InlineData("CREATE TABLE lake.n (a INTEGER) PARTITIONED BY (a)", "beside those", "")]
    public void WhatNoDeltaTableHolds_IsNamed(string sql, string reason, string instead)
    {
        DeltaException refused = Assert.ThrowsAny<DeltaException>(() => _catalog.Execute(sql));
        Assert.Contains(reason, refused.Message);
        Assert.Contains(instead, refused.Message);
        Assert.Empty(Directory.EnumerateFileSystemEntries(_directory));
    }

    [Theory]
    [InlineData("INSERT INTO lake.none VALUES (1)", "Unknown table lake.none")]
    [InlineData("INSERT INTO other.t VALUES (1)", "other is another catalog")]
    [InlineData("INSERT INTO nowhere.t VALUES (1)", "Unknown catalog nowhere")]
    [InlineData("CREATE TABLE lake._hidden (a INTEGER)", "_hidden is no name")]
    [InlineData("CREATE TABLE lake.\"../out\" (a INTEGER)", "is a path")]
    [InlineData("CREATE TABLE lake.files (a INTEGER)", "with files in it")]
    [InlineData("CREATE TABLE lake.n (a DOUBLE DEFAULT random())", "is a constant")]
    [InlineData("CREATE TABLE lake.n (a INTEGER DEFAULT 'x')", "")]
    [InlineData("CREATE TABLE n (a INTEGER) PARTITIONED BY (a)", "of tables in a lakehouse")]
    [InlineData("DROP TABLE lake.n", "would delete the files")]
    [InlineData("UPDATE lake.n SET a = 1", "Unknown table lake.n")]
    [InlineData("TRUNCATE other.t", "other is another catalog")]
    [InlineData("MERGE INTO lake.n USING (SELECT 1 AS a) s ON true WHEN MATCHED THEN DELETE", "Unknown table lake.n")]
    [InlineData("ALTER TABLE lake.n ADD COLUMN b INTEGER", "Unknown table lake.n")]
    public void WhatIsNotWritten_IsToldAtItsPlace(string sql, string reason)
    {
        Directory.CreateDirectory(Path.Combine(_directory, "files"));
        File.WriteAllText(Path.Combine(_directory, "files", "a.txt"), "");
        _catalog.Add("other", new SqlCatalog());
        Exception refused = Assert.ThrowsAny<Exception>(() => _catalog.Execute(sql));
        Assert.True(refused is SqlException or DeltaException, refused.ToString());
        Assert.Contains(reason, refused.Message);
        Assert.Equal(["files"], Directory.EnumerateFileSystemEntries(_directory).Select(static d => Path.GetFileName(d)));
    }
}
