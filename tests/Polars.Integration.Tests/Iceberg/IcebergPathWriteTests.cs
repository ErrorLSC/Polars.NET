using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Polars.CSharp;
using Polars.Integration.Tests.Fixtures;
using static Polars.CSharp.Polars;

namespace Polars.Integration.Tests.Iceberg;

/// <summary>
/// Iceberg tables at paths written by Polars.NET's kernel, against the oracles: Spark 4.1 + Iceberg 1.12 over them as a
/// Hadoop catalog (<c>local.db.t</c> is <c>&lt;warehouse&gt;/db/t</c>) and pyiceberg 0.12 reading them by their
/// metadata file.
/// </summary>
[Trait("Iceberg", "Path")]
public class IcebergPathWriteTests
{
    private sealed record Row(long id, string? s, double? d, DateOnly? dt, DateTime? ts);
    private sealed record Timed(long id, TimeOnly? t);

    /// <summary>A warehouse directory for one test, removed after it.</summary>
    private sealed class Warehouse : IDisposable
    {
        public string Root { get; } = Directory.CreateTempSubdirectory("iceberg-wh-").FullName;

        public string Table(string name) => Path.Combine(Root, "db", name);

        public List<string[]> Spark(params string[] statements) => IcebergOracles.Spark("iceberg_path.py", Root, statements);

        public void Dispose() => Directory.Delete(Root, recursive: true);
    }

    private sealed record Inner(int x, string? y);

    // No time column: Spark 4.1 refuses Iceberg tables with one ("Spark does not support time fields").
    private sealed record Typed(long id, string site, decimal? amount, DateTimeOffset? at, DateOnly? day, Inner? inner, List<int?>? nums);

    [IcebergSparkFact]
    public void Avro_data_files_we_write_are_read_by_Spark_which_writes_Avro_into_the_table_too()
    {
        using var wh = new Warehouse();
        string table = wh.Table("t");
        var at = new DateTimeOffset(2026, 3, 1, 12, 30, 0, TimeSpan.Zero);
        using (DataFrame rows = DataFrame.From<Typed>(
        [
            new(1, "north", 12.5m, at, new DateOnly(2026, 3, 1), new Inner(7, "a"), [1, null, 3]),
            new(2, "south", null, null, null, null, null),
            new(3, "north", -0.25m, at.AddDays(1), new DateOnly(2026, 3, 2), new Inner(8, null), []),
        ]))
        {
            rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("site"), IcebergPartitionField.Bucket("id", 2)],
                properties: new Dictionary<string, string> { ["write.format.default"] = "avro" });
        }
        List<string[]> spark = wh.Spark(
            "Q:SELECT to_json(named_struct('id', id, 'site', site, 'amount', CAST(amount AS STRING), 'at', date_format(at, 'yyyy-MM-dd HH:mm:ss'), 'day', day, "
            + "'inner', inner, 'nums', nums)) FROM local.db.t ORDER BY id",
            "Q:SELECT DISTINCT file_format FROM local.db.t.files",
            "INSERT INTO local.db.t SELECT 4, 'south', CAST(1 AS DECIMAL(38,18)), TIMESTAMP'2026-03-05 00:00:00', DATE'2026-03-05', named_struct('x', 9, 'y', 'z'), array(4)",
            "Q:SELECT DISTINCT file_format FROM local.db.t.files");
        Assert.Equal(
        [
            """{"id":1,"site":"north","amount":"12.500000000000000000","at":"2026-03-01 12:30:00","day":"2026-03-01","inner":{"x":7,"y":"a"},"nums":[1,null,3]}""",
            """{"id":2,"site":"south"}""",
            """{"id":3,"site":"north","amount":"-0.250000000000000000","at":"2026-03-02 12:30:00","day":"2026-03-02","inner":{"x":8},"nums":[]}""",
        ], spark[0]);
        Assert.Equal(["AVRO"], spark[1]);
        Assert.Equal(["AVRO"], spark[2]); // Spark writes Avro into it, as the table says

        // We read Spark's file with ours, then rewrite some (copy-on-write, in Avro), and Spark reads the result.
        using (DataFrame read = DataFrame.ReadIceberg(table))
        using (DataFrame sorted = read.Sort(Col("id")))
        {
            Assert.Equal([1L, 2L, 3L, 4L], sorted["id"].ToArray<long>());
            Assert.Equal([new DateOnly(2026, 3, 1), null, new DateOnly(2026, 3, 2), new DateOnly(2026, 3, 5)], sorted["day"].ToArray<DateOnly?>());
        }
        Polars.CSharp.Iceberg.Delete(table, Col("id") == 3);
        List<string[]> after = wh.Spark("Q:SELECT CAST(id AS STRING) || ':' || site FROM local.db.t ORDER BY id",
            "Q:SELECT DISTINCT file_format FROM local.db.t.files");
        Assert.Equal(["1:north", "2:south", "4:south"], after[0]);
        Assert.Equal(["AVRO"], after[1]);
    }

    [IcebergSparkFact]
    public void A_table_we_create_is_one_Spark_writes_into_and_we_and_pyiceberg_read()
    {
        using var wh = new Warehouse();
        string table = wh.Table("t");

        Polars.CSharp.Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Bucket("id", 4), IcebergPartitionField.Day("dt")],
            properties: new Dictionary<string, string> { ["team"] = "ours" });
        List<string[]> spark = wh.Spark(
            "INSERT INTO local.db.t VALUES (1, 'a', 1.5, DATE'2026-01-01', TIMESTAMP_NTZ'2026-01-01 05:00:00'), (2, null, null, null, null), "
            + "(3, 'c', -0.5, DATE'2026-01-02', TIMESTAMP_NTZ'2026-01-02 23:59:59.123456')",
            "Q:SELECT to_json(named_struct('id', id, 's', s, 'd', d, 'dt', dt, 'ts', date_format(ts, 'yyyy-MM-dd HH:mm:ss.SSSSSS'))) FROM local.db.t ORDER BY id",
            "Q:SELECT CAST(spec_id AS STRING) || ':' || to_json(partition) FROM local.db.t.files ORDER BY partition.dt_day NULLS FIRST, partition.id_bucket",
            "T:SHOW TBLPROPERTIES local.db.t");

        Assert.Equal(
        [
            """{"id":1,"s":"a","d":1.5,"dt":"2026-01-01","ts":"2026-01-01 05:00:00.000000"}""",
            """{"id":2}""",
            """{"id":3,"s":"c","d":-0.5,"dt":"2026-01-02","ts":"2026-01-02 23:59:59.123456"}""",
        ], spark[0]);
        // Spark partitions its rows by our spec, bucket[4](id) and day(dt), in the buckets our kernel computes.
        static int Bucket(long id) => IcebergBuckets.Of(IcebergBuckets.Hash(id), 4);
        Assert.Equal(
            [$"0:{{\"id_bucket\":{Bucket(2)}}}", $"0:{{\"id_bucket\":{Bucket(1)},\"dt_day\":\"2026-01-01\"}}", $"0:{{\"id_bucket\":{Bucket(3)},\"dt_day\":\"2026-01-02\"}}"],
            spark[1]);
        Assert.Contains("team\tours", spark[2]);
        Assert.Contains("write.parquet.compression-codec\tzstd", spark[2]);

        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame ours = read.Sort(Col("id"));
        Assert.Equal(["id", "s", "d", "dt", "ts"], ours.Columns);
        Assert.Equal([1L, 2L, 3L], ours["id"].ToArray<long>());
        Assert.Equal("a,,c", string.Join(",", ours["s"].ToArray<string?>()));
        Assert.Equal([new DateOnly(2026, 1, 1), null, new DateOnly(2026, 1, 2)], ours["dt"].ToArray<DateOnly?>());
        Assert.Equal([new DateTime(2026, 1, 1, 5, 0, 0), null, new DateTime(2026, 1, 2, 23, 59, 59).AddTicks(1_234_560)], ours["ts"].ToArray<DateTime?>());

        string[] py = IcebergOracles.PyicebergRows(Polars.CSharp.Iceberg.Detail(table).MetadataLocation!);
        Assert.Equal(3, py.Length);
        Assert.Equal(
        [
            """{"d": -0.5, "dt": "2026-01-02", "id": 3, "s": "c", "ts": "2026-01-02T23:59:59.123456"}""",
            """{"d": 1.5, "dt": "2026-01-01", "id": 1, "s": "a", "ts": "2026-01-01T05:00:00"}""",
            """{"d": null, "dt": null, "id": 2, "s": null, "ts": null}""",
        ], py);
    }

    [IcebergSparkFact]
    public void Spark_sees_the_columns_and_partitioning_we_created()
    {
        using var wh = new Warehouse();
        string table = wh.Table("t");

        Polars.CSharp.Iceberg.CreateTable(table, PolarsSchema.From<Row>(), [IcebergPartitionField.Truncate("s", 2), IcebergPartitionField.Hour("ts"), IcebergPartitionField.Identity("d")]);
        List<string[]> spark = wh.Spark(
            "T:DESCRIBE TABLE local.db.t",
            "Q:SELECT CAST(count(*) AS STRING) FROM local.db.t");

        Assert.Equal(["id\tbigint", "s\tstring", "d\tdouble", "dt\tdate", "ts\ttimestamp_ntz"], spark[0].Take(5).Select(r => string.Join("\t", r.Split('\t').Take(2))));
        Assert.Equal(["Part 0\ttruncate(2, s)", "Part 1\thours(ts)", "Part 2\td"],
            spark[0].SkipWhile(r => !r.StartsWith("# Partitioning", StringComparison.Ordinal)).Skip(1).Select(r => r.TrimEnd('\t')));
        Assert.Equal(["0"], spark[1]);
    }

    private const string Columns =
        "id BIGINT, i INT, s STRING, f FLOAT, d DOUBLE, dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, dec DECIMAL(10,2), b BINARY, bo BOOLEAN, "
        + "st STRUCT<a: INT, b: STRING>, l ARRAY<INT>, fl ARRAY<DOUBLE>";

    // NaN, -0.0 (a SQL literal -0.0 is +0.0: cast from text), nulls, strings over 16 characters (one of them not ASCII),
    // a struct with a null field and a null struct, lists with nulls.
    private const string Rows = """
        SELECT /*+ COALESCE(1) */ * FROM VALUES
          (1L, 10, 'a', CAST(1.5 AS FLOAT), 2.5D, DATE'2026-01-01', TIMESTAMP'2026-01-01 05:06:07.123456', TIMESTAMP_NTZ'2026-01-01 05:06:07', 1.25BD,
           X'0102', true, named_struct('a', 1, 'b', 'x'), array(1, 2), array(1.5D, CAST('NaN' AS DOUBLE))),
          (2L, -3, 'abcdefghijklmnopqrstuvwxyz', CAST('NaN' AS FLOAT), CAST('-0.0' AS DOUBLE), DATE'2026-01-02', TIMESTAMP'2026-01-02 23:00:00',
           TIMESTAMP_NTZ'2026-01-02 00:00:00', -7.50BD, X'FFFF', false, named_struct('a', CAST(NULL AS INT), 'b', 'yyyyyyyyyyyyyyyyyyyyyyyy'), array(CAST(NULL AS INT), 5), array(CAST('-0.0' AS DOUBLE))),
          (3L, CAST(NULL AS INT), '日本語の文字列はとても長いですね。終わり', CAST(NULL AS FLOAT), CAST('NaN' AS DOUBLE), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP),
           CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS BINARY), CAST(NULL AS BOOLEAN), CAST(NULL AS STRUCT<a: INT, b: STRING>), CAST(NULL AS ARRAY<INT>), CAST(NULL AS ARRAY<DOUBLE>)),
          (4L, 7, 'z', CAST(0.0 AS FLOAT), 0.0D, DATE'1969-12-31', TIMESTAMP'1969-12-31 23:59:59.999999', TIMESTAMP_NTZ'1970-01-01 00:00:00', 0.01BD,
           X'', true, named_struct('a', 4, 'b', CAST(NULL AS STRING)), array(), array(CAST(NULL AS DOUBLE)))
        AS v(id, i, s, f, d, dt, ts, ntz, dec, b, bo, st, l, fl)
        """;

    /// <summary>The data files of a table's current snapshot, by its manifests.</summary>
    private static List<ContentFile> DataFiles(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = MetadataFiles.Load(fs).Metadata;
        TableScan scan = TableScan.Plan(fs, m, SnapshotSelector.Current);
        return [.. scan.Tasks.Select(t => t.File)];
    }

    /// <summary>A file's metrics (bounds as hex: floats' to the bit, -0.0 apart from 0.0).</summary>
    private static string Metrics(ContentFile f) => string.Join(" | ",
        "values " + string.Join(",", f.ValueCounts.OrderBy(p => p.Id).Select(p => $"{p.Id}:{p.Value}")),
        "nulls " + string.Join(",", f.NullValueCounts.OrderBy(p => p.Id).Select(p => $"{p.Id}:{p.Value}")),
        "nans " + string.Join(",", f.NanValueCounts.OrderBy(p => p.Id).Select(p => $"{p.Id}:{p.Value}")),
        "lower " + string.Join(",", f.LowerBounds.OrderBy(p => p.Id).Select(p => $"{p.Id}:{Convert.ToHexString(p.Value)}")),
        "upper " + string.Join(",", f.UpperBounds.OrderBy(p => p.Id).Select(p => $"{p.Id}:{Convert.ToHexString(p.Value)}")),
        "sizes " + string.Join(",", f.ColumnSizes.OrderBy(p => p.Id).Select(p => p.Id)),
        $"rows {f.RecordCount} sort {f.SortOrderId} splits {f.SplitOffsets?.Length}");

    [IcebergSparkFact]
    public void The_same_rows_get_the_metrics_Spark_gives_them()
    {
        using var wh = new Warehouse();
        string spark = wh.Table("spark"), ours = wh.Table("ours");
        // f's metrics are counts only (the table's property): no bounds from either.
        wh.Spark($"CREATE TABLE local.db.spark ({Columns}) USING iceberg TBLPROPERTIES ('format-version'='2', 'write.metadata.metrics.column.f'='counts')",
            $"INSERT INTO local.db.spark {Rows}");

        using (DataFrame rows = DataFrame.ReadIceberg(spark))
        {
            Polars.CSharp.Iceberg.CreateTable(ours, rows.Schema, properties: new Dictionary<string, string> { ["write.metadata.metrics.column.f"] = "counts" });
            rows.WriteIceberg(ours);
        }

        ContentFile theirs = Assert.Single(DataFiles(spark)), mine = Assert.Single(DataFiles(ours));
        // Every metric is Spark's, the bounds of the float columns holding NaN (f, d) and a -0.0 (d) too.
        Assert.Equal([4, 5], theirs.NanValueCounts.Where(p => p.Value > 0).Select(p => p.Id).Order());
        Assert.Contains(theirs.LowerBounds, p => p.Id == 5 && Convert.ToHexString(p.Value) == "0000000000000080");
        Assert.DoesNotContain(theirs.LowerBounds, p => p.Id == 4);
        Assert.Equal(Metrics(theirs), Metrics(mine));
        using DataFrame a = DataFrame.ReadIceberg(spark), b = DataFrame.ReadIceberg(ours);
        Assert.Equal(a.Sort(Col("id")).ToString(), b.Sort(Col("id")).ToString());
    }

    [IcebergSparkFact]
    public void Spark_appends_to_our_table_and_we_append_to_Sparks_and_every_reader_reads_it_all()
    {
        using var wh = new Warehouse();
        string ours = wh.Table("ours"), spark = wh.Table("spark");
        using (DataFrame first = DataFrame.From<Row>([new(1, "a", 1.5, new(2026, 1, 1), new(2026, 1, 1, 5, 0, 0)), new(2, null, null, null, null)]))
            first.WriteIceberg(ours);
        wh.Spark("INSERT INTO local.db.ours VALUES (3, 'c', -0.5, DATE'2026-01-02', TIMESTAMP_NTZ'2026-01-02 23:59:59')",
            $"CREATE TABLE local.db.spark ({Columns}) USING iceberg TBLPROPERTIES ('format-version'='2')", $"INSERT INTO local.db.spark {Rows}");
        using (DataFrame more = DataFrame.From<Row>([new(4, "d", 4.0, new(2026, 1, 4), null)]))
            more.WriteIceberg(ours);
        using (DataFrame theirs = DataFrame.ReadIceberg(spark))
        {
            theirs.WriteIceberg(spark);
            theirs.WriteIceberg(spark);
        }

        List<string[]> read = wh.Spark(
            "Q:SELECT CAST(count(*) AS STRING) || ' ' || CAST(sum(id) AS STRING) FROM local.db.ours",
            "Q:SELECT CAST(id AS STRING) FROM local.db.ours WHERE d > 0 ORDER BY id",
            "Q:SELECT CAST(count(*) AS STRING) FROM local.db.spark",
            "Q:SELECT CAST(id AS STRING) FROM local.db.spark WHERE s >= 'abcdefghijklmnopq' ORDER BY id",
            "Q:SELECT operation || ' ' || summary['added-records'] || ' ' || summary['total-records'] FROM local.db.ours.snapshots ORDER BY committed_at");

        Assert.Equal(["4 10"], read[0]);
        Assert.Equal(["1", "4"], read[1]);
        Assert.Equal(["12"], read[2]);
        Assert.Equal(["2", "2", "2", "3", "3", "3", "4", "4", "4"], read[3]); // past the cut bound of the long strings
        Assert.Equal(["append 2 2", "append 1 3", "append 1 4"], read[4]);
        using (DataFrame all = DataFrame.ReadIceberg(ours))
            Assert.Equal([1L, 2L, 3L, 4L], all.Sort(Col("id"))["id"].ToArray<long>());
        using (LazyFrame lf = LazyFrame.ScanIceberg(spark))
        using (DataFrame filtered = lf.Filter(Col("s") >= Lit("abcdefghijklmnopq")).Collect())
            Assert.Equal(9, filtered.Height);
        Assert.Equal(4, IcebergOracles.PyicebergRows(Polars.CSharp.Iceberg.Detail(ours).MetadataLocation!).Length);
        Assert.Equal(12, IcebergOracles.PyicebergRows(Polars.CSharp.Iceberg.Detail(spark).MetadataLocation!).Length);
        Assert.Equal(9, IcebergOracles.PyicebergRows(Polars.CSharp.Iceberg.Detail(spark).MetadataLocation!, "s >= 'abcdefghijklmnopq'").Length);
    }

    [IcebergSparkFact]
    public void Writers_at_once_all_commit()
    {
        using var wh = new Warehouse();
        string table = wh.Table("t");
        Polars.CSharp.Iceberg.CreateTable(table, PolarsSchema.From<Row>());

        Parallel.For(0, 8, new ParallelOptions { MaxDegreeOfParallelism = 8 }, i =>
        {
            using DataFrame rows = DataFrame.From<Row>([new(i, $"w{i}", i, null, null)]);
            rows.WriteIceberg(table);
        });

        using DataFrame all = DataFrame.ReadIceberg(table);
        Assert.Equal(Enumerable.Range(0, 8).Select(i => (long)i), all.Sort(Col("id"))["id"].ToArray<long>());
        Assert.Equal(8, Polars.CSharp.Iceberg.Detail(table).SnapshotCount);
        Assert.Equal(["8"], wh.Spark("Q:SELECT CAST(count(*) AS STRING) FROM local.db.t")[0]);
    }

    public static TheoryData<string, string> Specs => new()
    {
        { "bucket(4, id), truncate(3, s), d, bo, hours(ts)", "id_bucket:bucket:4 s_trunc:truncate:3 d:identity bo:identity ts_hour:hour" },
        { "days(ts), months(dt), years(ntz), truncate(2, dec), truncate(10, i), dt, b",
          "ts_day:day dt_month:month ntz_year:year dec_trunc:truncate:2 i_trunc:truncate:10 dt:identity b:identity" },
    };

    private static IcebergPartitionField[] Fields(string described) => [.. described.Split(' ').Select(f => f.Split(':') switch
    {
        [var name, "bucket", var n] => IcebergPartitionField.Bucket(name[..^"_bucket".Length], int.Parse(n), name),
        [var name, "truncate", var w] => IcebergPartitionField.Truncate(name[..^"_trunc".Length], int.Parse(w), name),
        [var name, "day"] => IcebergPartitionField.Day(name[..^"_day".Length], name),
        [var name, "hour"] => IcebergPartitionField.Hour(name[..^"_hour".Length], name),
        [var name, "month"] => IcebergPartitionField.Month(name[..^"_month".Length], name),
        [var name, "year"] => IcebergPartitionField.Year(name[..^"_year".Length], name),
        [var name, "identity"] => IcebergPartitionField.Identity(name),
        _ => throw new ArgumentException(f),
    })];

    /// <summary>The Avro schema a table's (first) manifest was written with.</summary>
    private static System.Text.Json.JsonDocument ManifestSchema(string table)
    {
        string manifest = Directory.GetFiles(Path.Combine(table, "metadata"), "*-m0.avro").Order(StringComparer.Ordinal).First();
        using var reader = Kaminari.Seseragi.Files.Avro.AvroReader.Open(File.ReadAllBytes(manifest));
        return System.Text.Json.JsonDocument.Parse(reader.WriterSchemaJson);
    }

    private static string Partition(ContentFile f) => string.Join(" | ", f.Partition.Select(v => v switch
    {
        null => "null",
        float x => $"f:{BitConverter.SingleToInt32Bits(x):X8}",
        double x => $"d:{BitConverter.DoubleToInt64Bits(x):X16}",
        _ => Convert.ToHexString(Kaminari.Seseragi.Lakehouse.Iceberg.Writing.PartitionSummaries.SingleValue(v)),
    }));

    [IcebergSparkTheory]
    [MemberData(nameof(Specs))]
    public void Partitioned_rows_go_to_the_partitions_and_get_the_metrics_Spark_gives_them(string sparkSpec, string ourSpec)
    {
        using var wh = new Warehouse();
        string spark = wh.Table("spark"), ours = wh.Table("ours");
        wh.Spark($"CREATE TABLE local.db.spark ({Columns}) USING iceberg PARTITIONED BY ({sparkSpec}) TBLPROPERTIES ('format-version'='2')",
            $"INSERT INTO local.db.spark {Rows}");

        using (DataFrame rows = DataFrame.ReadIceberg(spark))
            rows.WriteIceberg(ours, partitionBy: Fields(ourSpec));

        TableMetadata theirsMeta = MetadataFiles.Load(new LocalFileSystem(spark)).Metadata, oursMeta = MetadataFiles.Load(new LocalFileSystem(ours)).Metadata;
        Assert.Equal(theirsMeta.Spec(0).Fields.Select(f => (f.Name, f.Transform.Text, f.SourceIds[0], f.FieldId)),
            oursMeta.Spec(0).Fields.Select(f => (f.Name, f.Transform.Text, f.SourceIds[0], f.FieldId)));
        // Our manifests are written in Spark's Avro schema (partition tuple types, logical types, ids, names, docs).
        Assert.True(System.Text.Json.JsonElement.DeepEquals(ManifestSchema(spark).RootElement, ManifestSchema(ours).RootElement),
            $"{ManifestSchema(spark).RootElement}\n vs \n{ManifestSchema(ours).RootElement}");
        Dictionary<string, ContentFile> theirs = DataFiles(spark).ToDictionary(Partition), mine = DataFiles(ours).ToDictionary(Partition);
        Assert.Equal(theirs.Keys.Order(StringComparer.Ordinal), mine.Keys.Order(StringComparer.Ordinal));
        foreach (var (partition, file) in theirs)
        {
            Assert.Equal(Metrics(file), Metrics(mine[partition]));
            // Our files lie in the directory of their partition, as Spark names it.
            Assert.Equal(Path.GetDirectoryName(file.FilePath)![spark.Length..], Path.GetDirectoryName(mine[partition].FilePath)![ours.Length..]);
        }

        // Spark appends to our table by its spec; everyone reads it all, and a partition alone.
        List<string[]> read = wh.Spark("INSERT INTO local.db.ours SELECT * FROM local.db.spark",
            "Q:SELECT CAST(count(*) AS STRING) FROM local.db.ours", "Q:SELECT CAST(count(*) AS STRING) FROM local.db.ours WHERE dt = DATE'2026-01-02'",
            "Q:SELECT CAST(count(*) AS STRING) FROM local.db.ours WHERE s = 'z'", "Q:SELECT CAST(count(*) AS STRING) FROM local.db.ours WHERE bo",
            "Q:SELECT CAST(count(*) AS STRING) FROM local.db.ours WHERE d > 1");
        Assert.Equal(["8", "2", "2", "4", "2"], read.Select(r => r.Single()));
        using (LazyFrame lf = LazyFrame.ScanIceberg(ours))
        using (DataFrame day = lf.Filter(Col("dt") == Lit(new DateOnly(2026, 1, 2))).Collect())
            Assert.Equal(2, day.Height);
        Assert.Equal(8, IcebergOracles.PyicebergRows(Polars.CSharp.Iceberg.Detail(ours).MetadataLocation!).Length);
    }

    [Fact]
    public void Times_of_day_are_written_in_microseconds_and_pyiceberg_reads_and_prunes_them()
    {
        using var wh = new Warehouse();
        string table = wh.Table("times");
        TimeOnly[] times = [new(0, 0), new TimeOnly(1, 2, 3).Add(TimeSpan.FromTicks(1_234_560)), new TimeOnly(23, 59, 59).Add(TimeSpan.FromTicks(9_999_990)),
            new(12, 30, 15), new(12, 30, 15, 500)];
        using (DataFrame rows = DataFrame.From<Timed>([new(1, times[0]), new(2, times[1]), new(3, times[2]), new(4, null), new(5, times[3]), new(6, times[4])]))
            rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("t"), IcebergPartitionField.Bucket("t", 4)]);

        // Partition directories as Java names them (LocalTime's text), the values read back as they were.
        Assert.Equal(["t=00%3A00", "t=01%3A02%3A03.123456", "t=12%3A30%3A15", "t=12%3A30%3A15.500", "t=23%3A59%3A59.999999", "t=null"],
            Directory.GetDirectories(Path.Combine(table, "data")).Select(Path.GetFileName).Order(StringComparer.Ordinal));
        using (DataFrame read = DataFrame.ReadIceberg(table))
        using (DataFrame sorted = read.Sort(Col("id")))
            Assert.Equal([times[0], times[1], times[2], null, times[3], times[4]], sorted["t"].ToArray<TimeOnly?>());
        string metadata = Polars.CSharp.Iceberg.Detail(table).MetadataLocation!;
        Assert.Equal(["""{"id": 1, "t": "00:00:00"}""", """{"id": 2, "t": "01:02:03.123456"}""", """{"id": 3, "t": "23:59:59.999999"}""", """{"id": 4, "t": null}""",
            """{"id": 5, "t": "12:30:15"}""", """{"id": 6, "t": "12:30:15.500000"}"""],
            IcebergOracles.PyicebergRows(metadata));
        // pyiceberg prunes by our partition values (its own bucket of the literal) and metrics: the rows are still found.
        Assert.Equal(["""{"id": 2, "t": "01:02:03.123456"}"""], IcebergOracles.PyicebergRows(metadata, "t = '01:02:03.123456'"));
        Assert.Equal(4, IcebergOracles.PyicebergRows(metadata, "t >= '01:00:00'").Length);
        Assert.Single(IcebergOracles.PyicebergRows(metadata, "t < '00:00:01'"));
    }
}
