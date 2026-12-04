using System.Text;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Seseragi.Lakehouse.Tests.Iceberg;
using static Polars.CSharp.Polars;

namespace Polars.CSharp.Tests;

/// <summary>
/// Column defaults of Iceberg tables (format version 3's <c>initial-default</c> and <c>write-default</c>) through the
/// public API: columns added with a default (the rows written before read it), write defaults set and removed, and
/// writes of rows lacking a column filling its write default in (appends, merges' inserts, struct fields), as Iceberg's
/// Java library and Spark do. (Against Spark and Java: the integration tests.)
/// </summary>
public class IcebergDefaultValueTests
{
    private sealed record Row(long id, string part);

    private sealed record IdOnly(long id);

    private sealed record WithC(long id, string part, int? c);

    private static TableMetadata Metadata(string table) => MetadataFiles.Load(new LocalFileSystem(table)).Metadata;

    private static IcebergField Field(string table, string name) => Metadata(table).CurrentSchema.Fields.Single(f => f.Name == name);

    private static string Table(TempDirectory dir, string formatVersion = "3", bool partitioned = false)
    {
        string table = Path.Combine(dir.Path, "t");
        using DataFrame df = DataFrame.From<Row>([new(1, "a"), new(2, "b")]);
        df.WriteIceberg(table, partitionBy: partitioned ? [IcebergPartitionField.Identity("part")] : null,
            properties: new Dictionary<string, string> { ["format-version"] = formatVersion });
        return table;
    }

    /// <summary>Every row as JSON (Polars' JSON lines), by id.</summary>
    private static string[] Rows(string table)
    {
        using DataFrame read = DataFrame.ReadIceberg(table);
        using DataFrame sorted = read.Sort(Col("id"));
        return Encoding.UTF8.GetString(sorted.WriteJsonMemory(JsonFormat.JsonLines)).Split('\n', StringSplitOptions.RemoveEmptyEntries);
    }

    [Fact]
    public void Rows_lacking_a_column_write_its_write_default()
    {
        // A write default set by Iceberg's Java API (Spark 4.1 sets none), on the partition column: rows lacking it land in its partition.
        using var dir = new TempDirectory("iceberg-default-");
        string table = Table(dir, partitioned: true);
        string metadata = Path.Combine(table, "metadata", "v1.metadata.json");
        string json = File.ReadAllText(metadata);
        File.WriteAllText(metadata, json.Replace("\"name\":\"part\",\"required\":false,\"type\":\"string\"", "\"name\":\"part\",\"required\":false,\"type\":\"string\",\"write-default\":\"z\""));
        Assert.Equal("\"z\"", Field(table, "part").WriteDefault);

        using (DataFrame rows = DataFrame.From<IdOnly>([new(7)])) rows.WriteIceberg(table);
        // A column given stays as given, nulls too.
        using (DataFrame nulls = DataFrame.From<Row>([new(8, null)])) nulls.WriteIceberg(table);
        using (DataFrame source = DataFrame.From<IdOnly>([new(9), new(1)]))
        {
            // An insert of whole rows from a source lacking the column: refused without evolution (as Spark), its write default with it.
            Assert.Contains("lacks the table's column 'part'", Assert.Throws<IcebergException>(() =>
                source.MergeIceberg(table, ["id"]).WhenNotMatchedInsert().Execute()).Message);
            source.MergeIceberg(table, ["id"], canEvolve: true).WhenNotMatchedInsert().Execute();
        }
        using (DataFrame source = DataFrame.From<Row>([new(10, "q")]))
            source.MergeIceberg(table, ["id"]).WhenNotMatchedInsert(set: static s => s.Set("id", m => m.Source("id"))).Execute();
        Assert.Equal(
        [
            """{"id":1,"part":"a"}""", """{"id":2,"part":"b"}""", """{"id":7,"part":"z"}""", """{"id":8,"part":null}""", """{"id":9,"part":"z"}""",
            """{"id":10,"part":"z"}""",
        ], Rows(table));
        Assert.Contains(Kaminari.Seseragi.Lakehouse.Iceberg.Scan.TableScan.Plan(new LocalFileSystem(table), Metadata(table)).Tasks,
            static t => t.File.FilePath.Contains("/part=z/", StringComparison.Ordinal));
    }

    [Fact]
    public void A_column_added_with_a_default_reads_it_in_the_rows_before_and_writes_its_write_default_in_new_ones()
    {
        using var dir = new TempDirectory("iceberg-default-");
        string table = Table(dir);
        Iceberg.AddColumns(table, [new("c", DataType.Int32, Default: 7)]);
        IcebergField c = Field(table, "c");
        Assert.Equal(("7", "7", false), (c.InitialDefault, c.WriteDefault, c.Required));
        Assert.Equal(["""{"id":1,"part":"a","c":7}""", """{"id":2,"part":"b","c":7}"""], Rows(table));

        // A new write default: the rows written before keep reading the initial one, new rows lacking the column hold the new one.
        Iceberg.SetColumnDefault(table, "c", 8);
        Assert.Equal(("7", "8"), (Field(table, "c").InitialDefault, Field(table, "c").WriteDefault));
        using (DataFrame rows = DataFrame.From<Row>([new(3, "a")])) rows.WriteIceberg(table);
        using (DataFrame rows = DataFrame.From<WithC>([new(4, "a", null), new(5, "a", 1)])) rows.WriteIceberg(table);
        // A column of nulls alone (the engine's null type) is given too: written null.
        using (DataFrame rows = DataFrame.From<Row>([new(7, "a")]).WithColumns(Lit((string)null).Cast(DataType.Null).Alias("c"))) rows.WriteIceberg(table);
        // An update of a row written before writes the value it read (copy-on-write).
        Iceberg.Update(table, Col("id") == 1, new Dictionary<string, Expr> { ["part"] = Lit("u") });
        // Removed: rows lacking the column write null.
        Iceberg.AlterTable(table, [IcebergChange.SetColumnDefault("c", null)]);
        Assert.Equal(("7", null), (Field(table, "c").InitialDefault, Field(table, "c").WriteDefault));
        using (DataFrame rows = DataFrame.From<Row>([new(6, "a")])) rows.WriteIceberg(table);
        Assert.Equal(
        [
            """{"id":1,"part":"u","c":7}""", """{"id":2,"part":"b","c":7}""", """{"id":3,"part":"a","c":8}""", """{"id":4,"part":"a","c":null}""",
            """{"id":5,"part":"a","c":1}""", """{"id":6,"part":"a","c":null}""", """{"id":7,"part":"a","c":null}""",
        ], Rows(table));
        Assert.Equal("ALTER COLUMN c SET DEFAULT 8", IcebergChange.SetColumnDefault("c", 8).ToString());
        Assert.Equal("ALTER COLUMN c DROP DEFAULT", IcebergChange.SetColumnDefault("c", null).ToString());
        Assert.Equal("ADD COLUMN q i64 NOT NULL DEFAULT 5", IcebergChange.AddColumn("q", DataType.Int64, defaultValue: 5L, required: true).ToString());
    }

    [Fact]
    public void A_required_column_takes_a_default_and_rows_lacking_it_are_written_with_it_while_it_has_one()
    {
        using var dir = new TempDirectory("iceberg-default-");
        string table = Table(dir);
        string refused = Assert.Throws<IcebergException>(() => Iceberg.AddColumns(table, [new("q", DataType.Int64, Required: true)])).Message;
        Assert.Contains("'q' is to be required, and has no default value", refused);
        Iceberg.AddColumns(table, [new("q", DataType.Int64, Default: 5L, Required: true)]);
        Assert.True(Field(table, "q").Required);
        using (DataFrame rows = DataFrame.From<Row>([new(3, "a")])) rows.WriteIceberg(table);
        Assert.Equal(["""{"id":1,"part":"a","q":5}""", """{"id":2,"part":"b","q":5}""", """{"id":3,"part":"a","q":5}"""], Rows(table));
        // Without its write default, rows lacking a required column are refused (as Spark refuses them).
        Iceberg.SetColumnDefault(table, "q", null);
        using DataFrame more = DataFrame.From<Row>([new(4, "a")]);
        Assert.Contains("lack the column 'q', which the table at", Assert.Throws<IcebergException>(() => more.WriteIceberg(table)).Message);
    }

    [Fact]
    public void Version_2_takes_write_defaults_but_no_initial_default()
    {
        // As Java's library: "Invalid initial default for c: non-null default (7) is not supported until v3"; updateColumnDefault passes.
        using var dir = new TempDirectory("iceberg-default-");
        string table = Table(dir, formatVersion: "2");
        string refused = Assert.Throws<IcebergException>(() => Iceberg.AddColumns(table, [new("c", DataType.Int32, Default: 7)])).Message;
        Assert.Contains("'c' has an initial default (7), which tables of format version 3 have", refused);
        Iceberg.AddColumns(table, [new("c", DataType.Int32)]);
        Iceberg.SetColumnDefault(table, "c", 8);
        Assert.Equal((null, "8"), (Field(table, "c").InitialDefault, Field(table, "c").WriteDefault));
        using (DataFrame rows = DataFrame.From<Row>([new(3, "a")])) rows.WriteIceberg(table);
        Assert.Equal(["""{"id":1,"part":"a","c":null}""", """{"id":2,"part":"b","c":null}""", """{"id":3,"part":"a","c":8}"""], Rows(table));
        // Upgraded in the same change, it takes one.
        Iceberg.AlterTable(table, [IcebergChange.UpgradeFormatVersion(3), IcebergChange.AddColumn("d", DataType.String, defaultValue: "dd")]);
        Assert.Equal(("\"dd\"", "\"dd\""), (Field(table, "d").InitialDefault, Field(table, "d").WriteDefault));
    }

    [Fact]
    public void Defaults_of_every_primitive_type_are_written_as_Java_writes_them_and_read_back()
    {
        using var dir = new TempDirectory("iceberg-default-");
        string table = Table(dir);
        Iceberg.AddColumns(table,
        [
            new("bo", DataType.Boolean, Default: true),
            new("i", DataType.Int32, Default: -3),
            new("l", DataType.Int64, Default: 9_000_000_000L),
            new("f", DataType.Float32, Default: 2f),
            new("d", DataType.Float64, Default: 1e20),
            new("de", DataType.Decimal(10, 2), Default: 1.5m),
            new("s", DataType.String, Default: "a\"bé\n"),
            new("dt", DataType.Date, Default: new DateOnly(2024, 1, 2)),
            new("tm", DataType.Time, Default: new TimeOnly(3, 4, 5, 500)),
            new("ts", DataType.Datetime(TimeUnit.Microseconds), Default: new DateTime(2024, 1, 2, 3, 4, 0)),
            new("tz", DataType.Datetime(TimeUnit.Microseconds, "UTC"), Default: new DateTimeOffset(2024, 1, 2, 4, 4, 5, TimeSpan.FromHours(1)).AddTicks(1230)),
            new("ns", DataType.Datetime(TimeUnit.Nanoseconds), Default: new DateTime(2024, 1, 2, 3, 4, 5).AddTicks(1)),
            new("bi", DataType.Binary, Default: (byte[])[0x01, 0xab]),
        ]);
        TableMetadata m = Metadata(table);
        Assert.Equal(
        [
            "bo true", "i -3", "l 9000000000", "f 2.0", "d 1.0E20", "de \"1.50\"", "s \"a\\\"bé\\n\"", "dt \"2024-01-02\"", "tm \"03:04:05.5\"",
            "ts \"2024-01-02T03:04:00\"", "tz \"2024-01-02T03:04:05.000123+00:00\"", "ns \"2024-01-02T03:04:05.0000001\"", "bi \"01AB\"",
        ], m.CurrentSchema.Fields.Skip(2).Select(static f => $"{f.Name} {f.WriteDefault}"));
        Assert.All(m.CurrentSchema.Fields.Skip(2), static f => Assert.Equal(f.InitialDefault, f.WriteDefault));
        // The rows written before read them; rows lacking the columns are written with them: the same values.
        using (DataFrame rows = DataFrame.From<Row>([new(3, "a")])) rows.WriteIceberg(table);
        string[] read = Rows(table);
        Assert.Equal(read[0].Replace("\"id\":1,\"part\":\"a\"", "\"id\":3,\"part\":\"a\""), read[2]);
        using DataFrame typed = DataFrame.ReadIceberg(table).Filter(Col("id") == 3);
        Assert.Equal(9_000_000_000L, typed["l"].ToArray<long>()[0]);
        Assert.Equal(1.5m, typed["de"].ToArray<decimal>()[0]);
        Assert.Equal(new TimeOnly(3, 4, 5, 500), typed["tm"].ToArray<TimeOnly>()[0]);
        Assert.Equal(new DateTime(2024, 1, 2, 3, 4, 5).AddTicks(1), typed["ns"].ToArray<DateTime>()[0]);
        Assert.Equal((byte[])[0x01, 0xab], typed["bi"].ToArray<byte[]>()[0]);
        Assert.Equal("a\"bé\n", typed["s"].ToArray<string>()[0]);
    }

    [Theory]
    [InlineData("nan")]
    [InlineData("text for int")]
    [InlineData("decimal digits")]
    [InlineData("decimal precision")]
    [InlineData("struct")]
    [InlineData("microseconds")]
    [InlineData("element")]
    [InlineData("missing")]
    public void Defaults_a_column_cannot_take_are_refused(string what)
    {
        using var dir = new TempDirectory("iceberg-default-");
        string table = Table(dir);
        Iceberg.AddColumns(table, [new("l", DataType.List(DataType.Int32))]);
        (IcebergChange change, string message) = what switch
        {
            "nan" => (IcebergChange.AddColumn("x", DataType.Float64, defaultValue: double.NaN), "not a finite number"),
            "text for int" => (IcebergChange.AddColumn("x", DataType.Int32, defaultValue: "7"), "give an integer within the range of a 32-bit integer"),
            "decimal digits" => (IcebergChange.AddColumn("x", DataType.Decimal(10, 2), defaultValue: 1.234m), "more digits after the point than its scale (2)"),
            "decimal precision" => (IcebergChange.AddColumn("x", DataType.Decimal(3, 2), defaultValue: 12.5m), "more digits than its precision (3)"),
            "struct" => (IcebergChange.AddColumn("x", DataType.Struct(new Field("a", DataType.Int32)), defaultValue: 1), "is of type struct, which takes no default value"),
            "microseconds" => (IcebergChange.AddColumn("x", DataType.Datetime(TimeUnit.Microseconds), defaultValue: new DateTime(2024, 1, 2).AddTicks(1)), "finer than microseconds"),
            "element" => (IcebergChange.SetColumnDefault("l.element", 1), "those take no default value"),
            _ => (IcebergChange.SetColumnDefault("nope", 1), "has no column 'nope'"),
        };
        string refused = Assert.Throws<IcebergException>(() => Iceberg.AlterTable(table, [change])).Message;
        Assert.StartsWith($"The table at {table} was not changed: ", refused);
        Assert.Contains(message, refused);
    }

    private sealed record Inner(int a);

    private sealed record WithStruct(long id, Inner st);

    private sealed record Full(int a, string b, int? r);

    private sealed record WithFull(long id, Full st);

    [Fact]
    public void Struct_fields_the_rows_lack_take_their_write_defaults()
    {
        // Spark refuses such rows (CANNOT_FIND_DATA); the spec has writers fill the field's write default in.
        using var dir = new TempDirectory("iceberg-default-");
        string table = Path.Combine(dir.Path, "t");
        using (DataFrame rows = DataFrame.From<WithStruct>([new(1, new(1))]))
            rows.WriteIceberg(table, properties: new Dictionary<string, string> { ["format-version"] = "3" });
        Iceberg.AddColumns(table, [new("st.b", DataType.String, Default: "bb"), new("st.r", DataType.Int32, Default: 4, Required: true)]);
        Iceberg.SetColumnDefault(table, "st.b", "cc");
        using (DataFrame rows = DataFrame.From<WithStruct>([new(2, new(2)), new(3, null)])) rows.WriteIceberg(table);
        using (DataFrame rows = DataFrame.From<WithFull>([new(4, new(4, null, 9))])) rows.WriteIceberg(table);
        Assert.Equal(
        [
            """{"id":1,"st":{"a":1,"b":"bb","r":4}}""", """{"id":2,"st":{"a":2,"b":"cc","r":4}}""", """{"id":3,"st":null}""",
            """{"id":4,"st":{"a":4,"b":null,"r":9}}""",
        ], Rows(table));
        // A required field without a write default is refused when missing.
        Iceberg.SetColumnDefault(table, "st.r", null);
        using DataFrame lacking = DataFrame.From<WithStruct>([new(5, new(5))]);
        Assert.Contains("lacks the field 'r', which the table requires and has no write default", Assert.Throws<IcebergException>(() => lacking.WriteIceberg(table)).Message);
    }

    [Fact]
    public void A_float_default_widened_to_double_keeps_its_value()
    {
        using var dir = new TempDirectory("iceberg-default-");
        string table = Table(dir);
        Iceberg.AddColumns(table, [new("f", DataType.Float32, Default: 0.1f)]);
        Assert.Equal("0.1", Field(table, "f").InitialDefault);
        Iceberg.ChangeColumnType(table, "f", DataType.Float64);
        Assert.Equal(("0.10000000149011612", "0.10000000149011612"), (Field(table, "f").InitialDefault, Field(table, "f").WriteDefault));
    }
}
