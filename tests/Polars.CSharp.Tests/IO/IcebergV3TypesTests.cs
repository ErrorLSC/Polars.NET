using Apache.Arrow;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;
using Field = Polars.CSharp.Field;

namespace Polars.CSharp.Tests;

/// <summary>
/// Format version 3's types written at a path through the public API: nanosecond timestamps (values, partition
/// transforms with the paths and values Iceberg's Java library gives, bounds, Avro), variants (from variants read, from
/// JSON texts as Spark's parse_json encodes them, nested, Avro), geometries and geographies (CRS and edges, bounds as
/// Java writes them, Avro), the unknown type (left out of data files); row-level changes and compaction keeping them;
/// and the refusals (version 2 tables, values of another CRS, keys and partitions of such types). Expected values are
/// the probed facts of Spark 4.1 + Iceberg 1.12 (Java API for what Spark cannot write). (Against Spark and Java: the
/// integration tests.)
/// </summary>
public class IcebergV3TypesTests
{
    private static readonly Dictionary<string, string> V3 = new() { ["format-version"] = "3" };

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static DataType VariantType => DataType.Extension("arrow.parquet.variant", DataType.Struct(new Field("metadata", DataType.Binary), new Field("value", DataType.Binary)));

    private static DataType GeoType(string metadata) => DataType.Extension("geoarrow.wkb", DataType.Binary, metadata);

    /// <summary>The live data files of the current snapshot, by path.</summary>
    private static List<ContentFile> DataFiles(string table)
    {
        var fs = new LocalFileSystem(table);
        TableMetadata m = Metadata(table);
        string root = m.Location.TrimEnd('/') + "/";
        return [.. ManifestReader.ReadList(fs, m.CurrentSnapshot!.ManifestList![root.Length..])
            .SelectMany(f => ManifestReader.ReadEntries(fs, f with { Path = f.Path[root.Length..] }))
            .Where(static e => e.Status != EntryStatus.Deleted && e.Content == FileContent.Data).OrderBy(static f => f.FilePath, StringComparer.Ordinal)];
    }

    /// <summary>A data file's columns as its footer names them: name, field id and annotation.</summary>
    private static string[] FileSchema(ContentFile file) =>
        [.. ParquetMetadata.FromFile(File.ReadAllBytes(file.FilePath)).Schema.Skip(1)
            .Select(static e => $"{e.Name}:{e.FieldId?.ToString() ?? "-"}:{(e.IsVariant ? "VARIANT" : e.IsList ? "List" : e.Geo is { } g ? $"{(g.IsGeography ? "GEOGRAPHY" : "GEOMETRY")}({g.Crs},{g.Edges})" : e.TimeUnit?.ToString() ?? e.Annotation ?? "")}")];

    private static string Hex(byte[] bytes) => Convert.ToHexStringLower(bytes);

    /// <summary>A table's columns, by name and engine type.</summary>
    private static (string, DataType)[] Columns(params (string, DataType)[] columns) => [.. columns];

    private sealed record Id(int id);

    private sealed record IdNumber(int id, long n);

    private sealed record IdText(int id, string n);

    private sealed record IdUnknown(int id, int u);

    private sealed record At(DateTime ts);

    private sealed record Ticks(long ts);

    private static byte[] Bytes(IArrowArray array, int row) => array switch
    {
        BinaryViewArray v => v.GetBytes(row).ToArray(),
        LargeBinaryArray l => l.GetBytes(row).ToArray(),
        BinaryArray b => b.GetBytes(row).ToArray(),
        _ => throw new InvalidOperationException(array.GetType().Name),
    };

    /// <summary>A variant column read back, by id: (metadata hex, value hex, to_json), null where the variant is null.</summary>
    private static (int Id, string Metadata, string Value, string Json)[] Variants(string table, string column = "v")
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        RecordBatch batch = sorted.ToArrow();
        int[] ids = sorted["id"].ToArray<int>();
        var v = (StructArray)batch.Column(column);
        return [.. ids.Select((id, i) => v.IsNull(i)
            ? (id, (string)null, (string)null, (string)null)
            : (id, Hex(Bytes(v.Fields[0], i)), Hex(Bytes(v.Fields[1], i)), VariantJson.ToJson(Bytes(v.Fields[0], i), Bytes(v.Fields[1], i))))];
    }

    // ------------------------------------------------------------------ nanosecond timestamps

    private sealed record Nanos(int id, long ts, long tz);

    /// <summary>Rows of nanoseconds (ts without a zone, tz with UTC), as Java's probe wrote them.</summary>
    private static DataFrame NanoRows(params Nanos[] rows)
    {
        using DataFrame raw = DataFrame.From<Nanos>(rows);
        return raw.Lazy().Select(Col("id"), Col("ts").Cast(DataType.Datetime(TimeUnit.Nanoseconds)), Col("tz").Cast(DataType.Datetime(TimeUnit.Nanoseconds, "UTC"))).Collect();
    }

    private static readonly Nanos[] JavaRows =
    [
        new(1, 1767323045123456789, 1767323045123456789), new(2, -1, -1), new(3, -999, -999), new(4, -1500, -1500),
        new(5, 1510871468000001001, 1510871468000001001), new(6, -9214560000000000000, long.MaxValue),
    ];

    [Fact]
    public void Nanosecond_timestamps_are_written_partitioned_as_Java_partitions_them()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = NanoRows(JavaRows))
            rows.WriteIceberg(table, partitionBy: [IcebergPartitionField.Identity("ts"), IcebergPartitionField.Year("ts"), IcebergPartitionField.Hour("tz"),
                IcebergPartitionField.Bucket("tz", 4)], properties: V3);
        TableMetadata m = Metadata(table);
        Assert.Equal(["int", "timestamp_ns", "timestamptz_ns"], m.CurrentSchema.Fields.Select(static f => f.Type.ToString()));
        // Java's PartitionKey.toPath of the same rows (probe3): days, hours and years floored, the bucket of the
        // microsecond floored (-1500 ns is -2 µs: bucket 1; -1 µs would be 0), the identity's fraction without its zeros.
        string[] paths = [.. DataFiles(table).Select(static f => Path.GetRelativePath(Path.Combine(Path.GetDirectoryName(f.FilePath)!, "../../../.."), Path.GetDirectoryName(f.FilePath)!))];
        string[] java =
        [
            "ts=1678-01-01T00%3A00%3A00/ts_year=1678/tz_hour=2262-04-11-23/tz_bucket=2",
            "ts=1969-12-31T23%3A59%3A59.9999985/ts_year=1969/tz_hour=1969-12-31-23/tz_bucket=1",
            "ts=1969-12-31T23%3A59%3A59.999999001/ts_year=1969/tz_hour=1969-12-31-23/tz_bucket=0",
            "ts=1969-12-31T23%3A59%3A59.999999999/ts_year=1969/tz_hour=1969-12-31-23/tz_bucket=0",
            "ts=2017-11-16T22%3A31%3A08.000001001/ts_year=2017/tz_hour=2017-11-16-22/tz_bucket=2",
            "ts=2026-01-02T03%3A04%3A05.123456789/ts_year=2026/tz_hour=2026-01-02-03/tz_bucket=2",
        ];
        Assert.Equal(java.Order(StringComparer.Ordinal), paths.Select(static p => p.Replace('\\', '/').Split("/data/")[^1]).Order(StringComparer.Ordinal));
        ContentFile first = DataFiles(table).Single(f => f.FilePath.Contains("ts=2026"));
        // Partition values as Java writes them (identity: the nanoseconds; year 56, hour 490923, bucket 2) and bounds of
        // 8-byte little-endian nanoseconds.
        Assert.Equal([1767323045123456789L, 56, 490923, 2], first.Partition);
        Assert.Equal("15fff123f2ca8618", Hex(first.LowerBounds.Single(static b => b.Id == 2).Value));
        Assert.Equal("15fff123f2ca8618", Hex(first.UpperBounds.Single(static b => b.Id == 3).Value));
        Assert.Equal(["ts:2:Nanos", "tz:3:Nanos"], FileSchema(first).Skip(1));

        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        Assert.Equal(JavaRows.Select(static r => r.ts), sorted["ts"].Cast(DataType.Int64).ToArray<long>());
        Assert.Equal(JavaRows.Select(static r => r.tz), sorted["tz"].Cast(DataType.Int64).ToArray<long>());
    }

    [Fact]
    public void Months_and_days_of_nanoseconds_floor_and_a_day_sorted_table_sorts_them_alike()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = Path.Combine(dir.Path, "t");
        Nanos[] rows = [new(1, -1, -1), new(2, 1767323045000000006, 1767323045000000006), new(3, 0, 0)];
        using (DataFrame df = NanoRows(rows))
            df.WriteIceberg(table, partitionBy: [IcebergPartitionField.Month("tz"), IcebergPartitionField.Day("ts")], properties: V3);
        // Java: tz_month=1969-12 (value -1) for -1 ns, 2026-01 for 2026-01-02T03:04:05.000000006; ts_day 1969-12-31.
        Assert.Equal(["tz_month=1969-12/ts_day=1969-12-31", "tz_month=1970-01/ts_day=1970-01-01", "tz_month=2026-01/ts_day=2026-01-02"],
            DataFiles(table).Select(static f => f.FilePath.Split("/data/")[^1][..f.FilePath.Split("/data/")[^1].LastIndexOf('/')]).Order(StringComparer.Ordinal));

        // A day sort order: -1 ns is the day before 0 (floored, not truncated to microseconds first).
        string sortedTable = Path.Combine(dir.Path, "s");
        using (DataFrame df = NanoRows(rows)) Iceberg.CreateTable(sortedTable, df, sortOrder: [IcebergSortField.Desc("ts", IcebergTransform.Day)], properties: V3);
        // (-1 ns first: the engine's microseconds of a nanosecond timestamp are floored too, so -1 ns is in day -1)
        using (DataFrame df = NanoRows([new(1, -1, -1), new(3, 0, 0)])) df.WriteIceberg(sortedTable);
        using DataFrame file = DataFrame.ReadParquet(Assert.Single(DataFiles(sortedTable)).FilePath);
        Assert.Equal([3, 1], file["id"].ToArray<int>());
    }

    [Fact]
    public void Microseconds_go_into_nanosecond_columns_and_nanoseconds_into_no_microsecond_column()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame df = NanoRows(new Nanos(1, 1, 1))) df.WriteIceberg(table, properties: V3);
        using (DataFrame micros = DataFrame.From<IdNumber>([new(2, 1_000_001L)]).Lazy()
                   .Select(Col("id"), Col("n").Cast(DataType.Datetime(TimeUnit.Microseconds)).Alias("ts"), Col("n").Cast(DataType.Datetime(TimeUnit.Microseconds, "UTC")).Alias("tz")).Collect())
            micros.WriteIceberg(table);
        using (DataFrame read = DataFrame.ReadIceberg(table))
            Assert.Equal([1L, 1_000_001_000L], read.Sort(Col("id"))["ts"].Cast(DataType.Int64).ToArray<long>());
        // Past 2262 a microsecond has no nanosecond: the write fails (nothing is committed).
        using (DataFrame late = DataFrame.From<IdNumber>([new(3, 32503680000000000L)]).Lazy()
                   .Select(Col("id"), Col("n").Cast(DataType.Datetime(TimeUnit.Microseconds)).Alias("ts"), Col("n").Cast(DataType.Datetime(TimeUnit.Microseconds, "UTC")).Alias("tz")).Collect())
            Assert.ThrowsAny<Exception>(() => late.WriteIceberg(table));
        Assert.Equal(2, Metadata(table).Snapshots.Count);

        string micro = Path.Combine(dir.Path, "u");
        using (DataFrame df = DataFrame.From<At>([new(new DateTime(2026, 1, 2))])) df.WriteIceberg(micro);
        using DataFrame nanos = DataFrame.From<Ticks>([new(1L)]).Lazy().Select(Col("ts").Cast(DataType.Datetime(TimeUnit.Nanoseconds))).Collect();
        Assert.Contains("timestamp_ns values; the table's column is timestamp", Assert.Throws<IcebergException>(() => nanos.WriteIceberg(micro)).Message);
    }

    [Fact]
    public void Version_3_types_are_refused_in_version_2_tables_with_the_way_out()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        using DataFrame ns = NanoRows(new Nanos(1, 1, 1));
        string message = Assert.Throws<IcebergException>(() => ns.WriteIceberg(Path.Combine(dir.Path, "a"))).Message;
        Assert.Contains("The column 'ts' is of type timestamp_ns, which tables of format version 3 have", message);
        Assert.Contains("format-version 3", message);
        Assert.Contains("cast the column to microseconds", message);
        Assert.False(Directory.Exists(Path.Combine(dir.Path, "a", "metadata")) && Directory.EnumerateFiles(Path.Combine(dir.Path, "a", "metadata")).Any());

        string v2 = Path.Combine(dir.Path, "b");
        using (DataFrame ids = DataFrame.From<Id>([new(1)])) ids.WriteIceberg(v2);
        Assert.Contains("The column 'g' is of type geometry(OGC:CRS84), which tables of format version 3 have",
            Assert.Throws<IcebergException>(() => Iceberg.AlterTable(v2, [IcebergChange.AddColumn("g", GeoType("{}"))])).Message);
        Assert.Contains("'s.v' is of type variant", Assert.Throws<IcebergException>(() =>
            Iceberg.AlterTable(v2, [IcebergChange.AddColumn("s", DataType.Struct(new Field("v", VariantType)))])).Message);
        // Upgraded in the same change, the column is added.
        Iceberg.AlterTable(v2, [IcebergChange.AddColumn("u", DataType.Null), IcebergChange.UpgradeFormatVersion(3)]);
        Assert.Equal((3, "unknown"), (Metadata(v2).FormatVersion, Metadata(v2).CurrentSchema.Fields[1].Type.ToString()));
    }

    [Fact]
    public void Nanosecond_timestamps_are_written_to_Avro_data_files()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame df = NanoRows(JavaRows))
            df.WriteIceberg(table, properties: new Dictionary<string, string> { ["format-version"] = "3", ["write.format.default"] = "avro" });
        Assert.EndsWith(".avro", Assert.Single(DataFiles(table)).FilePath);
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        Assert.Equal(JavaRows.Select(static r => r.tz), sorted["tz"].Cast(DataType.Int64).ToArray<long>());
    }

    // ------------------------------------------------------------------ variants

    private sealed record Text(int id, string v);

    private static string VariantTable(TempDirectory dir, string name = "t", IReadOnlyDictionary<string, string> properties = null)
    {
        string table = Path.Combine(dir.Path, name);
        Iceberg.CreateTable(table, Columns(("id", DataType.Int32), ("v", VariantType)), properties: properties ?? V3);
        return table;
    }

    [Fact]
    public void Json_texts_are_written_as_variants_as_Spark_parse_json_encodes_them()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = VariantTable(dir);
        Assert.Equal("variant", Metadata(table).CurrentSchema.Fields[1].Type.ToString());
        using (DataFrame texts = DataFrame.From<Text>([new(1, """{"b":1,"a":2}"""), new(2, "2.5"), new(3, "128"), new(4, null), new(5, "null"), new(6, """ ["x", {"c": [true]}] """)]))
            texts.WriteIceberg(table);
        // Spark 4.1's parse_json bytes (TestData/variants/parse_json.jsonl).
        (int, string, string, string)[] read = Variants(table);
        Assert.Equal((1, "01020001026261", "020201000200040c010c02", """{"a":2,"b":1}"""), read[0]);
        Assert.Equal((2, "010000", "200119000000", "2.5"), read[1]);
        Assert.Equal((3, "010000", "108000", "128"), read[2]);
        Assert.Equal((4, null, null, null), read[3]);
        Assert.Equal((5, "010000", "00", "null"), read[4]);
        Assert.Equal("""["x",{"c":[true]}]""", read[5].Item4);
        // A variant's file: VARIANT with its field id, its leaves without; manifests count it (no size, no bounds), as Spark's.
        ContentFile file = Assert.Single(DataFiles(table));
        Assert.Equal(["id:1:", "v:2:VARIANT", "metadata:-:", "value:-:"], FileSchema(file));
        Assert.Equal([(1, 6L), (2, 6L)], file.ValueCounts.OrderBy(static c => c.Id).Select(static c => (c.Id, c.Value)));
        Assert.Equal([(1, 0L), (2, 1L)], file.NullValueCounts.OrderBy(static c => c.Id).Select(static c => (c.Id, c.Value)));
        Assert.DoesNotContain(file.ColumnSizes, static c => c.Id == 2);
        Assert.DoesNotContain(file.LowerBounds, static c => c.Id == 2);

        using DataFrame bad = DataFrame.From<Text>([new(7, "1"), new(8, """{"a":1,"a":2}""")]);
        string message = Assert.Throws<IcebergException>(() => bad.WriteIceberg(table)).Message;
        Assert.Contains("Row 1", message);
        Assert.Contains("twice", message);
        Assert.Single(Metadata(table).Snapshots); // the texts' only (the table was made without one)
    }

    [Fact]
    public void Variants_read_are_written_again_as_they_are_at_any_depth_and_to_Avro()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string source = VariantTable(dir, "src");
        using (DataFrame texts = DataFrame.From<Text>([new(1, """{"k":[1,2]}"""), new(2, "\"s\""), new(3, null)])) texts.WriteIceberg(source);
        (int, string, string, string)[] expected = Variants(source);

        // A table made from the variants read: its column a variant, its bytes the same.
        string copy = Path.Combine(dir.Path, "copy");
        using (DataFrame read = DataFrame.ReadIceberg(source)) read.WriteIceberg(copy, properties: V3);
        Assert.Equal("variant", Metadata(copy).CurrentSchema.Fields[1].Type.ToString());
        Assert.Equal(expected, Variants(copy));

        string avro = Path.Combine(dir.Path, "avro");
        using (DataFrame read = DataFrame.ReadIceberg(source))
            read.WriteIceberg(avro, properties: new Dictionary<string, string> { ["format-version"] = "3", ["write.format.default"] = "avro" });
        Assert.Equal(expected, Variants(avro));

        // In a struct, a list and a map's values.
        string nested = Path.Combine(dir.Path, "nested");
        using (DataFrame read = DataFrame.ReadIceberg(source))
        using (DataFrame shaped = read.Lazy().Select(Col("id"), Struct(Col("id").Alias("k"), Col("v").Alias("w")).Alias("s"),
                   ConcatList(Col("v"), Col("v")).Alias("l")).Collect())
            shaped.WriteIceberg(nested, properties: V3);
        IcebergSchema schema = Metadata(nested).CurrentSchema;
        // Ids as Java assigns them: the columns first (s 2, l 3), then their fields (k 4, w 5) and the element (6).
        Assert.Equal("struct<4: k: optional int, 5: w: optional variant>", schema.Fields[1].Type.ToString());
        Assert.Equal(["id:1:", "s:2:", "k:4:", "w:5:VARIANT", "metadata:-:", "value:-:", "l:3:List", "list:-:", "element:6:VARIANT", "metadata:-:", "value:-:"],
            FileSchema(DataFiles(nested)[0]));
        using DataFrame back = DataFrame.ReadIceberg(nested);
        var w = (StructArray)((StructArray)back.Sort(Col("id")).ToArrow().Column("s")).Fields[1];
        Assert.Equal("""{"k":[1,2]}""", VariantJson.ToJson(Bytes(w.Fields[0], 0), Bytes(w.Fields[1], 0)));
    }

    private static Dictionary<string, string> Modes(string mode) => new()
    {
        ["format-version"] = "3", ["write.delete.mode"] = mode, ["write.update.mode"] = mode, ["write.merge.mode"] = mode,
    };

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void Row_level_changes_and_compaction_keep_variants_and_take_JSON_text(string mode)
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = VariantTable(dir, "t", Modes(mode));
        using (DataFrame texts = DataFrame.From<Text>([new(1, "1"), new(2, "[2]"), new(3, """{"three":3}"""), new(5, "5")])) texts.WriteIceberg(table);
        Iceberg.Delete(table, Col("id") == Lit(1));
        Iceberg.Update(table, Col("id") == Lit(2), new Dictionary<string, Expr> { ["id"] = Lit(20) });
        // JSON text set by an update and given by a merge's source (matched rows updated, others inserted) is encoded too.
        Iceberg.Update(table, Col("id") == Lit(5), new Dictionary<string, Expr> { ["v"] = Lit("""{"set":true}""") });
        using (DataFrame source = DataFrame.From<Text>([new(3, """{"merged":[1]}"""), new(6, "null")]))
            source.Lazy().MergeIceberg(table, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        // An insert naming the columns of a source without the variant column: the variant null.
        using (DataFrame ids = DataFrame.From<Id>([new(8)]))
            ids.Lazy().MergeIceberg(table, ["id"]).WhenNotMatchedInsert(set: static s => s.Set("id", m => m.Source("id"))).Execute();
        // A variant read, merged into another row.
        using (DataFrame source = DataFrame.ReadIceberg(table).Lazy().Filter(Col("id") == Lit(20)).WithColumns(Lit(7).Alias("id")).Collect())
            source.Lazy().MergeIceberg(table, ["id"]).WhenNotMatchedInsert().Execute();
        Iceberg.RewriteDataFiles(table);
        Assert.Equal([(3, """{"merged":[1]}"""), (5, """{"set":true}"""), (6, "null"), (7, "[2]"), (8, null), (20, "[2]")], Variants(table).Select(static r => (r.Id, r.Json)));
        Assert.All(DataFiles(table), static f => Assert.Contains("v:2:VARIANT", FileSchema(f)));
        Assert.Contains("is of type variant, whose values are not matched by equality", Assert.Throws<IcebergException>(() =>
            DataFrame.ReadIceberg(table).Lazy().MergeIceberg(table, ["v"]).WhenMatchedDelete().Execute()).Message);
        Assert.Contains("not a variant", Assert.Throws<IcebergException>(() =>
            Iceberg.Update(table, Col("id") == Lit(6), new Dictionary<string, Expr> { ["v"] = Lit("{") })).Message);
    }

    [Theory]
    [InlineData("copy-on-write")]
    [InlineData("merge-on-read")]
    public void Row_level_changes_and_compaction_keep_geometries_and_take_well_known_binaries(string mode)
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = GeoTable(dir, "t", Modes(mode));
        using (DataFrame df = DataFrame.From<Wkb>([new(1, P12, P12), new(2, Line, Line), new(3, PointZ, null)])) df.WriteIceberg(table);
        Iceberg.Delete(table, Col("id") == Lit(1));
        Iceberg.Update(table, Col("id") == Lit(2), new Dictionary<string, Expr> { ["id"] = Lit(20) });
        // A merge's source of plain binaries: matched rows updated, others inserted.
        using (DataFrame source = DataFrame.From<Wkb>([new(3, P15, P15), new(4, null, Line)]))
            source.Lazy().MergeIceberg(table, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        // A source of another CRS is refused before anything is written.
        using (DataFrame other = DataFrame.From<Wkb>([new(4, P12, P12)]).Lazy().Select(Col("id"), Col("g").Ext.To(GeoType("""{"crs":"EPSG:3857"}""")), Col("gg")).Collect())
            Assert.Contains("geometry(EPSG:3857)", Assert.Throws<IcebergException>(() => other.Lazy().MergeIceberg(table, ["id"]).WhenMatchedUpdate().Execute()).Message);
        Iceberg.RewriteDataFiles(table);
        RecordBatch batch = DataFrame.ReadIceberg(table).Sort(Col("id")).ToArrow();
        string Cell(string column, int row) => batch.Column(column).IsNull(row) ? "-" : Hex(Bytes(batch.Column(column), row));
        Assert.Equal([$"{Hex(P15)}|{Hex(P15)}", $"-|{Hex(Line)}", $"{Hex(Line)}|{Hex(Line)}"], Enumerable.Range(0, batch.Length).Select(i => $"{Cell("g", i)}|{Cell("gg", i)}"));
        // (after them the row lineage the rewrites carry)
        Assert.All(DataFiles(table), static f => Assert.Equal(["id:1:", "g:2:GEOMETRY(,)", "gg:3:GEOGRAPHY(,Spherical)"], FileSchema(f).Take(3)));
    }

    [Fact]
    public void Row_level_changes_and_compaction_of_a_table_with_an_unknown_column_leave_it_out()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, Columns(("id", DataType.Int32), ("u", DataType.Null), ("n", DataType.String)), properties: Modes("copy-on-write"));
        using (DataFrame rows = DataFrame.From<IdText>([new(1, "a"), new(2, "b"), new(3, "c")])) rows.WriteIceberg(table);
        Iceberg.Delete(table, Col("id") == Lit(1));
        Iceberg.Update(table, Col("id") == Lit(2), new Dictionary<string, Expr> { ["n"] = Lit("B") });
        using (DataFrame source = DataFrame.From<IdText>([new(3, "C"), new(4, "d")]))
            source.Lazy().MergeIceberg(table, ["id"]).WhenMatchedUpdate().WhenNotMatchedInsert().Execute();
        Iceberg.RewriteDataFiles(table);
        using DataFrame read = DataFrame.ReadIceberg(table).Sort(Col("id"));
        Assert.Equal(["B", "C", "d"], read["n"].ToArray<string>());
        Assert.Equal(3, read["u"].NullCount);
        Assert.All(DataFiles(table), static f => Assert.DoesNotContain(FileSchema(f), static c => c.StartsWith("u:", StringComparison.Ordinal)));
        Assert.Contains("is of type unknown, whose values are not matched by equality", Assert.Throws<IcebergException>(() =>
            DataFrame.From<IdText>([new(3, "x")]).Lazy().WithColumns(Lit((string)null).Cast(DataType.Null).Alias("u")).MergeIceberg(table, ["u"]).WhenMatchedDelete().Execute()).Message);
    }

    [Fact]
    public void Filters_on_nanosecond_partitions_keep_exactly_their_rows()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        Nanos[] rows = [.. JavaRows, new(7, -999, -999), new(8, 0, 0)];
        (string Name, IcebergPartitionField[] Spec)[] layouts =
        [
            ("a", [IcebergPartitionField.Identity("ts"), IcebergPartitionField.Year("ts"), IcebergPartitionField.Hour("tz"), IcebergPartitionField.Bucket("tz", 4)]),
            ("b", [IcebergPartitionField.Identity("tz"), IcebergPartitionField.Month("tz"), IcebergPartitionField.Day("ts"), IcebergPartitionField.Bucket("ts", 16)]),
        ];
        foreach (var (name, spec) in layouts)
        {
            string table = Path.Combine(dir.Path, name);
            using (DataFrame df = NanoRows(rows)) df.WriteIceberg(table, partitionBy: spec, properties: V3);
            foreach (Nanos row in rows)
            {
                foreach (string column in (string[])["ts", "tz"])
                {
                    long value = column == "ts" ? row.ts : row.tz;
                    Expr literal = Lit(value).Cast(column == "ts" ? DataType.Datetime(TimeUnit.Nanoseconds) : DataType.Datetime(TimeUnit.Nanoseconds, "UTC"));
                    using DataFrame equal = LazyFrame.ScanIceberg(table).Filter(Col(column) == literal).Collect();
                    int[] expected = [.. rows.Where(r => (column == "ts" ? r.ts : r.tz) == value).Select(static r => r.id)];
                    Assert.Equal(expected, equal["id"].ToArray<int>().Order());
                    using DataFrame below = LazyFrame.ScanIceberg(table).Filter(Col(column) < literal).Collect();
                    Assert.Equal(rows.Count(r => (column == "ts" ? r.ts : r.tz) < value), below.Height);
                }
            }
        }
    }

    [Fact]
    public void Variants_and_geometries_partition_sort_and_change_type_nothing()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string variants = VariantTable(dir, "v");
        string geos = GeoTable(dir, "g");
        Assert.Contains("does not apply to the column 'v'", Assert.Throws<IcebergException>(() =>
            Iceberg.AlterTable(variants, [IcebergChange.AddPartitionField(IcebergPartitionField.Identity("v"))])).Message);
        Assert.Contains("does not apply to the column 'g'", Assert.Throws<IcebergException>(() =>
            Iceberg.AlterTable(geos, [IcebergChange.AddPartitionField(IcebergPartitionField.Bucket("g", 4))])).Message);
        Assert.Throws<IcebergException>(() => Iceberg.AlterTable(variants, [IcebergChange.SetSortOrder([IcebergSortField.Asc("v")])]));
        Assert.Throws<IcebergException>(() => Iceberg.AlterTable(geos, [IcebergChange.SetSortOrder([IcebergSortField.Asc("gg")])]));
        // Java refuses changing a column's type to or from these types (and unknown to any): so does this writer.
        Assert.Throws<IcebergException>(() => Iceberg.AlterTable(variants, [IcebergChange.ChangeColumnType("v", DataType.String)]));
        Assert.Throws<IcebergException>(() => Iceberg.AlterTable(variants, [IcebergChange.ChangeColumnType("id", VariantType)]));
        Iceberg.AlterTable(variants, [IcebergChange.AddColumn("u", DataType.Null), IcebergChange.AddColumn("d", DataType.Date)]);
        Assert.Throws<IcebergException>(() => Iceberg.AlterTable(variants, [IcebergChange.ChangeColumnType("u", DataType.Int32)]));
        Assert.Throws<IcebergException>(() => Iceberg.AlterTable(variants, [IcebergChange.ChangeColumnType("d", DataType.Datetime(TimeUnit.Nanoseconds))]));
        Assert.Equal(["int", "variant", "unknown", "date"], Metadata(variants).CurrentSchema.Fields.Select(static f => f.Type.ToString()));
    }

    // ------------------------------------------------------------------ geometries and geographies

    private sealed record Wkb(int id, byte[] g, byte[] gg);

    private static readonly byte[] P12 = Convert.FromHexString("0101000000000000000000F03F0000000000000040"); // POINT (1 2)
    private static readonly byte[] Line = Convert.FromHexString("010200000002000000000000000000F03F00000000000000400000000000002440000000000000F0BF"); // LINESTRING (1 2, 10 -1)
    private static readonly byte[] PointZ = Convert.FromHexString("01E9030000000000000000F03F00000000000000400000000000000840"); // POINT Z (1 2 3)
    private static readonly byte[] NaNX = Convert.FromHexString("0101000000000000000000F87F0000000000000040"); // POINT (NaN 2)
    private static readonly byte[] P15 = Convert.FromHexString("0101000000000000000000F03F0000000000001440"); // POINT (1 5)

    private static string GeoTable(TempDirectory dir, string name = "t", IReadOnlyDictionary<string, string> properties = null)
    {
        string table = Path.Combine(dir.Path, name);
        Iceberg.CreateTable(table, Columns(("id", DataType.Int32), ("g", GeoType("{}")), ("gg", GeoType("""{"edges":"spherical"}"""))),
            properties: properties ?? V3);
        return table;
    }

    [Fact]
    public void Well_known_binaries_are_written_as_the_table_geometry_with_Java_bounds()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = GeoTable(dir);
        // Java writes a new column's defaults out.
        Assert.Equal(["geometry(OGC:CRS84)", "geography(OGC:CRS84, spherical)"], Metadata(table).CurrentSchema.Fields.Skip(1).Select(static f => f.Type.ToString()));
        using (DataFrame df = DataFrame.From<Wkb>([new(1, P12, P12), new(2, Line, Line), new(3, null, null), new(4, PointZ, PointZ)])) df.WriteIceberg(table);
        ContentFile file = Assert.Single(DataFiles(table));
        Assert.Equal(["id:1:", "g:2:GEOMETRY(,)", "gg:3:GEOGRAPHY(,Spherical)"], FileSchema(file));
        // A geometry's bounds: the x:y of its box (z left out), as Java's generic writer writes them; a geography's none.
        Assert.Equal("000000000000f03f000000000000f0bf", Hex(file.LowerBounds.Single(static b => b.Id == 2).Value));
        Assert.Equal("00000000000024400000000000000040", Hex(file.UpperBounds.Single(static b => b.Id == 2).Value));
        Assert.DoesNotContain(file.LowerBounds, static b => b.Id == 3);
        Assert.Equal([(2, 1L), (3, 1L)], file.NullValueCounts.Where(static c => c.Id > 1).OrderBy(static c => c.Id).Select(static c => (c.Id, c.Value)));
        Assert.Contains(file.ColumnSizes, static c => c.Id == 2);

        // Read back with the column's CRS and edges, and the same bytes.
        using DataFrame read = DataFrame.ReadIceberg(table);
        RecordBatch batch = read.Sort(Col("id")).ToArrow();
        Assert.Equal("""{"crs":"OGC:CRS84","crs_type":"authority_code"}""", batch.Schema.GetFieldByName("g").Metadata["ARROW:extension:metadata"]);
        Assert.Equal("""{"crs":"OGC:CRS84","crs_type":"authority_code","edges":"spherical"}""", batch.Schema.GetFieldByName("gg").Metadata["ARROW:extension:metadata"]);
        Assert.Equal(Hex(Line), Hex(Bytes(batch.Column("gg"), 1)));

        // A row group of nulls only widens no bound (the file's first row group: 122,880 rows of nulls; the second its points).
        string late = GeoTable(dir, "late");
        using (DataFrame df = DataFrame.From<Wkb>([.. Enumerable.Range(0, 122_880).Select(static i => new Wkb(i, null, null)), new(-1, P12, null), new(-2, P15, null)]))
            df.WriteIceberg(late);
        ContentFile lateFile = Assert.Single(DataFiles(late));
        Assert.Equal(2, ParquetMetadata.FromFile(File.ReadAllBytes(lateFile.FilePath)).RowGroups.Count);
        Assert.Equal(("000000000000f03f0000000000000040", "000000000000f03f0000000000001440"),
            (Hex(lateFile.LowerBounds.Single(static b => b.Id == 2).Value), Hex(lateFile.UpperBounds.Single(static b => b.Id == 2).Value)));

        // A NaN coordinate counts for no bound of its dimension (Java: x 1..1, y 2..5).
        string nan = GeoTable(dir, "nan");
        using (DataFrame df = DataFrame.From<Wkb>([new(1, NaNX, null), new(2, P15, null)])) df.WriteIceberg(nan);
        ContentFile nanFile = Assert.Single(DataFiles(nan));
        Assert.Equal(("000000000000f03f0000000000000040", "000000000000f03f0000000000001440"),
            (Hex(nanFile.LowerBounds.Single(static b => b.Id == 2).Value), Hex(nanFile.UpperBounds.Single(static b => b.Id == 2).Value)));
    }

    [Fact]
    public void Geometries_of_another_CRS_or_edges_are_refused_and_tables_are_made_from_their_metadata()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = GeoTable(dir);
        using DataFrame wkb = DataFrame.From<Wkb>([new(1, P12, P12)]);
        using DataFrame other = wkb.Lazy().Select(Col("id"), Col("g").Ext.To(GeoType("""{"crs":"EPSG:3857"}""")), Col("gg").Ext.To(GeoType("""{"edges":"spherical"}"""))).Collect();
        Assert.Contains("holds geometry(EPSG:3857) values; the table's column is geometry(OGC:CRS84)", Assert.Throws<IcebergException>(() => other.WriteIceberg(table)).Message);
        using DataFrame planar = wkb.Lazy().Select(Col("id"), Col("g").Ext.To(GeoType("{}")), Col("gg").Ext.To(GeoType("{}"))).Collect();
        Assert.Contains("the table's column is geography(OGC:CRS84, spherical)", Assert.Throws<IcebergException>(() => planar.WriteIceberg(table)).Message);
        // The same CRS spelled out, and edges named, are the table's.
        using DataFrame same = wkb.Lazy().Select(Col("id"), Col("g").Ext.To(GeoType("""{"crs":"OGC:CRS84"}""")), Col("gg").Ext.To(GeoType("""{"edges":"spherical"}"""))).Collect();
        same.WriteIceberg(table);

        string made = Path.Combine(dir.Path, "made");
        using (DataFrame df = wkb.Lazy().Select(Col("id"), Col("g").Ext.To(GeoType("""{"crs":"4326","crs_type":"srid"}""")),
                   Col("gg").Ext.To(GeoType("""{"crs":"EPSG:4326","edges":"vincenty"}"""))).Collect())
            df.WriteIceberg(made, properties: V3);
        Assert.Equal(["geometry(srid:4326)", "geography(EPSG:4326, vincenty)"], Metadata(made).CurrentSchema.Fields.Skip(1).Select(static f => f.Type.ToString()));
        Assert.Equal(["id:1:", "g:2:GEOMETRY(srid:4326,)", "gg:3:GEOGRAPHY(EPSG:4326,Vincenty)"],
            FileSchema(Assert.Single(DataFiles(made))));
        Assert.Contains("PROJJSON object", Assert.Throws<IcebergException>(() =>
            wkb.Lazy().Select(Col("g").Ext.To(GeoType("""{"crs":{"type":"GeographicCRS"}}"""))).Collect().WriteIceberg(Path.Combine(dir.Path, "pj"), properties: V3)).Message);
        Assert.Contains("does not apply to the column 'g'", Assert.Throws<IcebergException>(() =>
            same.WriteIceberg(Path.Combine(dir.Path, "part"), partitionBy: [IcebergPartitionField.Identity("g")], properties: V3)).Message);
    }

    [Fact]
    public void Geometries_are_written_to_Avro_data_files()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = GeoTable(dir, properties: new Dictionary<string, string> { ["format-version"] = "3", ["write.format.default"] = "avro" });
        using (DataFrame df = DataFrame.From<Wkb>([new(1, P12, Line), new(2, null, null)])) df.WriteIceberg(table);
        Assert.EndsWith(".avro", Assert.Single(DataFiles(table)).FilePath);
        RecordBatch batch = DataFrame.ReadIceberg(table).Sort(Col("id")).ToArrow();
        Assert.Equal((Hex(P12), Hex(Line)), (Hex(Bytes(batch.Column("g"), 0)), Hex(Bytes(batch.Column("gg"), 0))));
        Assert.True(batch.Column("g").IsNull(1));
    }

    // ------------------------------------------------------------------ unknown

    [Fact]
    public void Unknown_columns_are_left_out_of_data_files_and_read_null()
    {
        using var dir = new TempDirectory("iceberg-v3t-");
        string table = Path.Combine(dir.Path, "t");
        Iceberg.CreateTable(table, Columns(("id", DataType.Int32), ("u", DataType.Null), ("n", DataType.String)), properties: V3);
        Assert.Equal("unknown", Metadata(table).CurrentSchema.Fields[1].Type.ToString());
        using (DataFrame ids = DataFrame.From<IdText>([new(1, "a"), new(2, "b")])) ids.WriteIceberg(table);
        // Rows that hold the column as nulls (the engine's null type) are taken too; values are refused.
        using (DataFrame nulls = DataFrame.From<Id>([new(3)]).Lazy().WithColumns(Lit((string)null).Cast(DataType.Null).Alias("u")).Collect())
            nulls.WriteIceberg(table);
        using (DataFrame values = DataFrame.From<IdUnknown>([new(4, 4)]))
            Assert.Contains("is of the unknown type, whose values are all null", Assert.Throws<IcebergException>(() => values.WriteIceberg(table)).Message);
        Assert.All(DataFiles(table), static f =>
        {
            Assert.DoesNotContain(FileSchema(f), static c => c.StartsWith("u:", StringComparison.Ordinal));
            Assert.DoesNotContain(f.ValueCounts, static c => c.Id == 2);
        });
        using DataFrame read = DataFrame.ReadIceberg(table);
        Assert.Equal(3, read.Height);
        Assert.Equal(3, read["u"].NullCount);
    }
}
