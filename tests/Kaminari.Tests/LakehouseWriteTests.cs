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
        Assert.Equal("BIGINT", _catalog.Query("DESCRIBE lake.t").ToList<(string, string, string, string?)>()[^1].Item2);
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
        // (A constraint and a generated column as another engine declares them.)
        string log = Path.Combine(_directory, "t", "_delta_log", $"{0:D20}.json");
        string made = File.ReadAllText(log);
        string changed = made.Replace("\"configuration\":{", "\"configuration\":{\"delta.constraints.small\":\"qty < 100\"" + (made.Contains("\"configuration\":{}", StringComparison.Ordinal) ? "" : ","), StringComparison.Ordinal)
            .Replace("]}\",\"partitionColumns\"", ",{\\\"name\\\":\\\"twice\\\",\\\"type\\\":\\\"integer\\\",\\\"nullable\\\":true,\\\"metadata\\\":{\\\"delta.generationExpression\\\":\\\"qty * 2\\\"}}]}\",\"partitionColumns\"", StringComparison.Ordinal);
        Assert.NotEqual(made.Length, changed.Length);
        File.WriteAllText(log, changed);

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

    [Theory]
    [InlineData("CREATE TABLE lake.n AS SELECT uuid() AS id", "'id' is a UUID", "CAST(id AS VARCHAR)")]
    [InlineData("CREATE TABLE lake.n (t TIME)", "'t' is a TIME", "CAST(t AS VARCHAR)")]
    [InlineData("CREATE TABLE lake.n (t UBIGINT)", "'t' is a UBIGINT", "DECIMAL(20, 0)")]
    [InlineData("CREATE TABLE lake.n AS SELECT 1 AS \"a b\"", "'a b' has a character", "columnMapping")]
    [InlineData("CREATE TABLE lake.n (a INTEGER) PARTITIONED BY (b)", "'b'", "")]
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
    [InlineData("UPDATE lake.n SET a = 1", "has 2 parts")]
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
