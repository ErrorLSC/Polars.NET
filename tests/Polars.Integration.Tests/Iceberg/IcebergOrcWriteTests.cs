using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Iceberg tables whose data and delete files Polars.NET's kernel writes as ORC (write.format.default=orc), against
/// Spark 4.1 + Iceberg 1.12 over them as a Hadoop catalog: Spark reads our files (also through filters our metrics and
/// statistics answer), writes ORC into the same tables, and reads our copy-on-write and merge-on-read changes; Iceberg's
/// generic Java reader reads the types Spark cannot (time) and the ones it shows as text (uuid, fixed).
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergOrcWriteTests
{
    /// <summary>A warehouse directory for one test, removed after it.</summary>
    private sealed class Warehouse : IDisposable
    {
        public string Root { get; } = Directory.CreateTempSubdirectory("iceberg-orc-").FullName;

        public string Table(string name) => Path.Combine(Root, "db", name);

        public List<string[]> Spark(params string[] statements) => IcebergOracles.Spark("iceberg_path.py", Root, statements);

        public void Dispose() => Directory.Delete(Root, recursive: true);
    }

    private sealed record Inner(int x, string? y);

    // No time column: Spark 4.1 refuses Iceberg tables with one.
    private sealed record Typed(long id, string site, decimal? amount, DateTimeOffset? at, DateTime? naive, DateOnly? day, float? f, byte[]? bin,
        Inner? inner, List<int?>? nums, Dictionary<string, long?>? tags);

    private static readonly Typed[] Rows =
    [
        new(1, "north", 12.5m, new DateTimeOffset(2026, 3, 1, 12, 30, 0, TimeSpan.Zero), new DateTime(2026, 3, 1, 12, 30, 0).AddTicks(1_234_560),
            new DateOnly(2026, 3, 1), 1.5f, [0x00, 0xFF], new Inner(7, "a"), [1, null, 3], new() { ["k"] = 1, ["n"] = null }),
        new(2, "south", null, null, null, null, null, null, null, null, null),
        // Before the Gregorian calendar (the files say Julian-Gregorian; the values are proleptic, as Iceberg's).
        new(3, "north", -0.25m, new DateTimeOffset(1500, 1, 1, 0, 0, 0, TimeSpan.Zero).AddTicks(10), new DateTime(1582, 10, 4, 23, 59, 59).AddTicks(9_999_990),
            new DateOnly(1500, 1, 1), float.NaN, [], new Inner(8, null), [], []),
        new(4, "south", 0m, new DateTimeOffset(1969, 12, 31, 23, 59, 58, TimeSpan.Zero).AddTicks(5_000_000), new DateTime(1582, 10, 15),
            new DateOnly(1582, 10, 15), -0.0f, [0xFF], new Inner(9, "b"), [4], new() { ["z"] = -1 }),
    ];

    private const string Render =
        "Q:SELECT to_json(named_struct('id', id, 'site', site, 'amount', CAST(amount AS STRING), 'at', date_format(at, 'yyyy-MM-dd HH:mm:ss.SSSSSS'), "
        + "'naive', date_format(naive, 'yyyy-MM-dd HH:mm:ss.SSSSSS'), 'day', CAST(day AS STRING), 'f', CAST(f AS STRING), 'bin', hex(bin), "
        + "'inner', inner, 'nums', nums, 'tags', tags)) FROM local.db.{t} ORDER BY id";

    // Filters Spark answers with the files' metrics and statistics (and reads the rows of what they keep).
    private static readonly string[] Filters =
    [
        "id = 3", "day < DATE'1600-01-01'", "site = 'south'", "f > 1.0", "amount IS NULL", "at < TIMESTAMP'1970-01-01 00:00:00'",
        "naive >= TIMESTAMP_NTZ'1582-10-05 00:00:00'", "bin = X'FF'", "inner.x > 7", "id > 100",
    ];

    private static string[] Statements(string t) =>
        [Render.Replace("{t}", t), .. Filters.Select(f => $"Q:SELECT CAST(count(*) AS STRING) FROM local.db.{t} WHERE {f}"), $"Q:SELECT DISTINCT file_format FROM local.db.{t}.files"];

    [IcebergSparkFact]
    public void Orc_data_files_we_write_are_read_by_Spark_which_writes_Orc_into_the_table_too()
    {
        using var wh = new Warehouse();
        string orc = wh.Table("orc"), parquet = wh.Table("parquet");
        IcebergPartitionField[] partitioning = [IcebergPartitionField.Identity("site"), IcebergPartitionField.Bucket("id", 2)];
        using (DataFrame rows = DataFrame.From<Typed>(Rows))
        {
            rows.WriteIceberg(orc, partitionBy: partitioning, properties: new Dictionary<string, string> { ["write.format.default"] = "orc" });
            rows.WriteIceberg(parquet, partitionBy: partitioning);
        }
        List<string[]> spark = wh.Spark([.. Statements("orc"), .. Statements("parquet")]);
        int half = spark.Count / 2;
        // Spark reads the ORC files as it reads the same rows in Parquet files (which it is checked against elsewhere).
        Assert.Equal(spark[..(half - 1)].Select(r => string.Join('|', r)), spark[half..^1].Select(r => string.Join('|', r)));
        Assert.Equal(["ORC"], spark[half - 1]);
        Assert.Equal(["PARQUET"], spark[^1]);
        // The values before the Gregorian calendar and before 1970, as written.
        Assert.Contains("\"at\":\"1500-01-01 00:00:00.000001\"", spark[0][2]);
        Assert.Contains("\"naive\":\"1582-10-04 23:59:59.999999\"", spark[0][2]);
        Assert.Contains("\"day\":\"1500-01-01\"", spark[0][2]);
        Assert.Contains("\"at\":\"1969-12-31 23:59:58.500000\"", spark[0][3]);
        Assert.Contains("\"day\":\"1582-10-15\"", spark[0][3]);
        // f > 1.0: 1, not the NaN row Spark's own comparison would take: Iceberg's comparisons hold for no NaN, and a file
        // whose values are all NaN (its NaN count its value count) is skipped by its metrics, as Java's metrics say too.
        Assert.Equal([["1"], ["2"], ["2"], ["1"], ["1"], ["2"], ["2"], ["1"], ["2"], ["0"]], spark[1..(half - 1)]);

        // Spark appends ORC into our table; we read its file; our copy-on-write delete rewrites in ORC; Spark reads that.
        List<string[]> appended = wh.Spark(
            "INSERT INTO local.db.orc SELECT 5, 'north', CAST(1 AS DECIMAL(38,18)), TIMESTAMP'1500-06-01 00:00:00', TIMESTAMP_NTZ'1400-01-01 00:00:00', "
            + "DATE'1400-01-01', CAST(2.5 AS FLOAT), X'AB', named_struct('x', 10, 'y', 'c'), array(5), map('m', 5L)",
            "Q:SELECT DISTINCT file_format FROM local.db.orc.files");
        Assert.Equal(["ORC"], appended[0]);
        using (DataFrame read = DataFrame.ReadIceberg(orc))
        using (DataFrame sorted = read.Sort(Col("id")))
        {
            Assert.Equal([1L, 2, 3, 4, 5], sorted["id"].ToArray<long>());
            Assert.Equal([new DateOnly(2026, 3, 1), null, new DateOnly(1500, 1, 1), new DateOnly(1582, 10, 15), new DateOnly(1400, 1, 1)], sorted["day"].ToArray<DateOnly?>());
            Assert.Equal(new DateTime(1400, 1, 1), sorted["naive"].ToArray<DateTime?>()[4]);
        }
        Polars.CSharp.Iceberg.Delete(orc, Col("id") == 3);
        List<string[]> after = wh.Spark("Q:SELECT CAST(id AS STRING) || ':' || site || ':' || coalesce(CAST(day AS STRING), '-') FROM local.db.orc ORDER BY id",
            "Q:SELECT DISTINCT file_format FROM local.db.orc.files",
            "Q:SELECT CAST(count(*) AS STRING) FROM local.db.orc WHERE day < DATE'1600-01-01'");
        Assert.Equal(["1:north:2026-03-01", "2:south:-", "4:south:1582-10-15", "5:north:1400-01-01"], after[0]);
        Assert.Equal(["ORC"], after[1]);
        Assert.Equal(["2"], after[2]);
    }

    // Rows of every column, spread over many row groups.
    private static Typed Many(int i) => new(i, (i % 3) switch { 0 => "north", 1 => "south", _ => "east" }, i % 7 == 0 ? null : i / 4m - 1000,
        i % 5 == 0 ? null : new DateTimeOffset(2020, 1, 1, 0, 0, 0, TimeSpan.Zero).AddSeconds((i - 12_000) * 100_003L).AddTicks(i % 10 * 10),
        new DateTime(2000, 1, 1).AddMinutes(i * 13).AddTicks(i % 7 * 10), i % 9 == 0 ? null : new DateOnly(1900, 1, 1).AddDays(i),
        i % 6 == 0 ? null : i * 0.5f, i % 4 == 0 ? null : BitConverter.GetBytes(i), i % 11 == 0 ? null : new Inner(i, i % 2 == 0 ? null : "y" + i % 50),
        i % 13 == 0 ? null : [.. Enumerable.Range(0, i % 4).Select(k => k == 1 ? null : (int?)(i + k))],
        i % 17 == 0 ? null : new() { ["k" + i % 5] = i % 3 == 0 ? null : i });

    [IcebergSparkFact]
    public void Spark_reads_the_row_groups_of_our_orc_files_a_filter_keeps()
    {
        // 25000 rows in an ORC file: row groups of 10000 rows, each with its statistics, which Spark (orc-core) skips by
        // where a filter rules them out, then reads from where the row index says each stream of a kept group starts.
        // The rows it reads, as from the same rows in a Parquet table.
        using var wh = new Warehouse();
        using (DataFrame rows = DataFrame.From<Typed>([.. Enumerable.Range(0, 25_000).Select(Many)]))
        {
            rows.WriteIceberg(wh.Table("orc"), properties: new Dictionary<string, string> { ["write.format.default"] = "orc" });
            rows.WriteIceberg(wh.Table("parquet"));
        }
        string[] filters = ["id BETWEEN 12345 AND 12360", "id >= 24990", "id BETWEEN 20000 AND 20100 AND site = 'south'", "inner.x = 17777", "id = 9999 OR id = 10000"];
        List<string[]> spark = wh.Spark([.. Queries("orc"), .. Queries("parquet")]);
        int half = spark.Count / 2;
        Assert.Contains(spark[half - 1], static count => long.Parse(count) > 20_000);
        Assert.Equal([16, 10, 33, 1, 2], spark[..(half - 1)].Select(static r => r.Length));
        Assert.Equal(spark[..(half - 1)].Select(static r => string.Join('|', r)), spark[half..^1].Select(static r => string.Join('|', r)));

        string[] Queries(string t) =>
            [.. filters.Select(f => Render.Replace("{t}", t).Replace(" ORDER BY id", $" WHERE {f} ORDER BY id")), $"Q:SELECT CAST(record_count AS STRING) FROM local.db.{t}.files"];
    }

    [IcebergSparkFact]
    public void Spark_tests_equality_filters_against_the_bloom_filters_of_our_orc_files()
    {
        // Bloom filters on every column (write.orc.bloom.filter.columns = *): Spark (orc-core) tests equality and IN
        // predicates against each row group's filter and reads only the groups that may hold the value. The rows it
        // reads, present values and absent ones within the groups' bounds, as from the same rows in a Parquet table.
        using var wh = new Warehouse();
        using (DataFrame rows = DataFrame.From<Typed>([.. Enumerable.Range(0, 25_000).Select(Many)]))
        {
            rows.WriteIceberg(wh.Table("orc"), properties: new Dictionary<string, string> { ["write.format.default"] = "orc", ["write.orc.bloom.filter.columns"] = "*" });
            rows.WriteIceberg(wh.Table("parquet"));
        }
        string[] filters =
        [
            "id = 12345", "id IN (3, 17001, 24999)", "id = 12345 AND site = 'north'", "site = 'west'", "amount = 2086.25", "amount = 2086.3",
            "day = DATE'1950-06-01'", "f = 6172.5", "f = 6172.25", "bin = X'39300000'", "inner.y = 'y17'", "inner.x = 17777",
            "at = TIMESTAMP'2020-01-02 03:46:43.000001'", "at = TIMESTAMP'2020-01-02 03:46:43'", "naive = TIMESTAMP_NTZ'2000-01-01 00:00:00'",
            "naive = TIMESTAMP_NTZ'2000-01-04 00:00:00'",
        ];
        List<string[]> spark = wh.Spark([.. Queries("orc"), .. Queries("parquet")]);
        int half = spark.Count / 2;
        Assert.Equal(spark[..half].Select(static r => string.Join('|', r)), spark[half..].Select(static r => string.Join('|', r)));
        Assert.Single(spark[0]);                          // id = 12345
        Assert.Equal(3, spark[1].Length);                 // id IN (...)
        Assert.Empty(spark[3]);                           // site = 'west': in no group
        Assert.Contains(spark[..half], static r => r.Length > 1);

        string[] Queries(string t) => [.. filters.Select(f => Render.Replace("{t}", t).Replace(" ORDER BY id", $" WHERE {f} ORDER BY id"))];
    }

    [IcebergSparkFact]
    public void Orc_position_delete_files_we_write_are_applied_by_Spark_and_Sparks_by_us()
    {
        using var wh = new Warehouse();
        string table = wh.Table("m");
        using (DataFrame rows = DataFrame.From<Typed>([.. Enumerable.Range(0, 10).Select(i => Rows[i % 4] with { id = i })]))
        {
            rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("site")], properties: new Dictionary<string, string>
            {
                ["write.format.default"] = "orc", ["write.delete.mode"] = "merge-on-read", ["write.update.mode"] = "merge-on-read", ["format-version"] = "2",
            });
        }
        Polars.CSharp.Iceberg.Delete(table, Col("id") == 2 | Col("id") == 5);
        List<string[]> spark = wh.Spark(
            "Q:SELECT CAST(id AS STRING) FROM local.db.m ORDER BY id",
            "Q:SELECT DISTINCT file_format || ':' || CAST(content AS STRING) FROM local.db.m.delete_files",
            "DELETE FROM local.db.m WHERE id = 7",
            "Q:SELECT file_format || ':' || CAST(content AS STRING) FROM local.db.m.delete_files ORDER BY 1");
        Assert.Equal(["0", "1", "3", "4", "6", "7", "8", "9"], spark[0]);
        Assert.Equal(["ORC:1"], spark[1]);
        Assert.All(spark[2], f => Assert.Equal("ORC:1", f)); // Spark's own delete file is ORC too
        Assert.True(spark[2].Length > spark[1].Length || spark[2].Length >= 2);
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        Assert.Equal([0L, 1, 3, 4, 6, 8, 9], sorted["id"].ToArray<long>());
    }

    private sealed record Odd(long id, string u, byte[] fx, TimeOnly? t, byte[] b);

    /// <summary>uuid, fixed, time and binary columns of ORC files we write, read by Iceberg's generic Java reader.</summary>
    [IcebergSparkFact]
    public void Uuid_fixed_and_time_columns_of_our_orc_files_are_read_by_Java()
    {
        using var wh = new Warehouse();
        const string Fields = """
            {"id": 1, "name": "id", "required": false, "type": "long"}, {"id": 2, "name": "u", "required": false, "type": "uuid"},
            {"id": 3, "name": "fx", "required": false, "type": "fixed[4]"}, {"id": 4, "name": "t", "required": false, "type": "time"},
            {"id": 5, "name": "b", "required": false, "type": "binary"}
            """;
        wh.Spark($$$"""JCREATE:{"name": "odd", "schema": {"type": "struct", "schema-id": 0, "fields": [{{{Fields}}}]}, "spec": [], "properties": {"write.format.default": "orc"}}""");
        using (DataFrame rows = DataFrame.From<Odd>(
        [
            new(1, "f79c3e09-677c-4bbd-a479-3f349cb785e7", [1, 2, 3, 4], new TimeOnly(13, 14, 15, 123, 456), [0xAB]),
            new(2, null!, null!, null, null!),
            new(3, "00000000-0000-0000-0000-000000000001", [0xFF, 0, 0, 0xFE], TimeOnly.MinValue, []),
        ]))
        {
            rows.WriteIceberg(wh.Table("odd"));
        }
        // (Spark opens no table with a time column: the files' format is seen on disk.)
        Assert.All(Directory.GetFiles(Path.Combine(wh.Table("odd"), "data"), "*", SearchOption.AllDirectories), f => Assert.EndsWith(".orc", f));
        List<string[]> java = wh.Spark("JREAD:odd");
        Assert.Equal(
        [
            "1\tf79c3e09-677c-4bbd-a479-3f349cb785e7\t01020304\t13:14:15.123456\tab",
            "2\t\t\t\t",
            "3\t00000000-0000-0000-0000-000000000001\tff0000fe\t00:00\t",
        ], java[0]);
    }

    private sealed record Nanos(long id, DateTime ts, DateTimeOffset tz);

    /// <summary>
    /// Nanosecond timestamps (format version 3) of our ORC files, read by Iceberg's generic Java reader; their bounds
    /// (as the other columns') those Java's OrcMetrics takes from the file.
    /// </summary>
    [IcebergSparkFact]
    public void Nanosecond_timestamps_of_our_orc_files_are_read_and_bounded_as_Java_reads_them()
    {
        using var wh = new Warehouse();
        string table = wh.Table("ns");
        long low = -86_400_000_000_123, high = 1_700_000_000_123_999_999, mid = 1_234_567;
        using (DataFrame df = DataFrame.From<Nanos>([new(1, DateTime.UnixEpoch, DateTimeOffset.UnixEpoch), new(2, DateTime.UnixEpoch, DateTimeOffset.UnixEpoch),
                   new(3, DateTime.UnixEpoch, DateTimeOffset.UnixEpoch)]))
        using (DataFrame ns = df.WithColumns(
                   When(Col("id") == 1L).Then(Lit(low)).Otherwise(When(Col("id") == 2L).Then(Lit(high)).Otherwise(Lit(mid))).Cast(DataType.Datetime(TimeUnit.Nanoseconds)).Alias("ts"),
                   When(Col("id") == 1L).Then(Lit(high)).Otherwise(Lit(low)).Cast(DataType.Datetime(TimeUnit.Nanoseconds, "UTC")).Alias("tz")))
        {
            ns.WriteIceberg(table, properties: new Dictionary<string, string> { ["write.format.default"] = "orc", ["format-version"] = "3" });
        }
        List<string[]> java = wh.Spark("JREAD:ns", "JMETRICS:ns");
        Assert.Equal([$"1\t{low}\t{high}", $"2\t{high}\t{low}", $"3\t{mid}\t{low}"], java[0]);
        Assert.Equal(3, java[1].Length); // id, ts, tz
        Assert.All(java[1], line => Assert.Equal(line.Split(" | ")[0][(line.IndexOf(' ') + 1)..], line.Split(" | ")[1]));
    }

    private sealed record Part(long id, string part);

    /// <summary>Format version 3: the lineage our ORC files keep after an update is the lineage Spark reads.</summary>
    [IcebergSparkFact]
    public void The_row_lineage_of_our_rewritten_orc_files_is_read_by_Spark()
    {
        using var wh = new Warehouse();
        string table = wh.Table("v3");
        using (DataFrame rows = DataFrame.From<Part>([new(1, "a"), new(2, "b"), new(3, "a")]))
            rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("part")],
                properties: new Dictionary<string, string> { ["write.format.default"] = "orc", ["format-version"] = "3" });
        Polars.CSharp.Iceberg.Update(table, Col("id") == 3, new Dictionary<string, Expr> { ["part"] = Lit("a") });
        string[] ours;
        using (DataFrame read = DataFrame.ReadIceberg(table, includeRowLineage: true))
        using (DataFrame sorted = read.Sort(Col("id")))
        {
            long[] ids = sorted["id"].ToArray<long>();
            long?[] rowIds = sorted["_row_id"].ToArray<long?>(), sequences = sorted["_last_updated_sequence_number"].ToArray<long?>();
            ours = [.. ids.Select((id, i) => $"{id}:{rowIds[i]}:{sequences[i]}")];
        }
        List<string[]> spark = wh.Spark(
            "Q:SELECT CAST(id AS STRING) || ':' || CAST(_row_id AS STRING) || ':' || CAST(_last_updated_sequence_number AS STRING) FROM local.db.v3 ORDER BY id",
            "Q:SELECT DISTINCT file_format FROM local.db.v3.files");
        Assert.Equal(ours, spark[0]);
        Assert.Equal(["ORC"], spark[1]);
    }
}
