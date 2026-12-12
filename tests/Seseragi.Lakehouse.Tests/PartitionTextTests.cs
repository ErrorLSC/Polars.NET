using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Delta.Skipping;
using Kaminari.Seseragi.Lakehouse.Delta.Uniform;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using P = Kaminari.Seseragi.Lakehouse.Skipping.Predicate;
using Snapshot = Kaminari.Seseragi.Lakehouse.Delta.Snapshot;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// Partition values read from the log's text: the shared grammar (the texts of the 2026-12 probe of Spark 4.2,
/// delta-kernel-rs and Trino, and edges around them), and each reader of it.
/// </summary>
public class PartitionTextTests
{
    private const string Refused = "!";

    private static DeltaType Type(string name) => name.StartsWith("decimal(", StringComparison.Ordinal)
        ? new DecimalType(int.Parse(name[8..name.IndexOf(',')]), int.Parse(name[(name.IndexOf(',') + 1)..^1]))
        : new PrimitiveType(name);

    /// <summary>The text as read (<see cref="PartitionValue.ToText"/>: as Spark writes the value), null for null, <c>!</c> when refused.</summary>
    [Theory]
    // Booleans: true or false in any case, nothing else.
    [InlineData("boolean", "true", "true")]
    [InlineData("boolean", "TRUE", "true")]
    [InlineData("boolean", "tRuE", "true")]
    [InlineData("boolean", "False", "false")]
    [InlineData("boolean", "t", Refused)]
    [InlineData("boolean", "f", Refused)]
    [InlineData("boolean", "yes", Refused)]
    [InlineData("boolean", "y", Refused)]
    [InlineData("boolean", "1", Refused)]
    [InlineData("boolean", "0", Refused)]
    [InlineData("boolean", " true ", Refused)]
    [InlineData("boolean", "true ", Refused)]
    [InlineData("boolean", "on", Refused)]
    [InlineData("boolean", "", null)]
    [InlineData("boolean", null, null)]
    // Integers: digits after an optional sign, within the type.
    [InlineData("byte", "1", "1")]
    [InlineData("byte", "+1", "1")]
    [InlineData("byte", "-1", "-1")]
    [InlineData("byte", "01", "1")]
    [InlineData("byte", "127", "127")]
    [InlineData("byte", "-128", "-128")]
    [InlineData("byte", "128", Refused)]
    [InlineData("byte", "-129", Refused)]
    [InlineData("byte", " 1", Refused)]
    [InlineData("byte", "1 ", Refused)]
    [InlineData("byte", "\t1", Refused)]
    [InlineData("byte", "1.0", Refused)]
    [InlineData("byte", "1.9", Refused)]
    [InlineData("byte", "1e2", Refused)]
    [InlineData("byte", "0x10", Refused)]
    [InlineData("byte", "１", Refused)]
    [InlineData("byte", "1_000", Refused)]
    [InlineData("byte", "+", Refused)]
    [InlineData("byte", "-", Refused)]
    [InlineData("byte", "+-1", Refused)]
    [InlineData("byte", "abc", Refused)]
    [InlineData("byte", "1\0", Refused)]
    [InlineData("byte", "", null)]
    [InlineData("short", "32767", "32767")]
    [InlineData("short", "-32768", "-32768")]
    [InlineData("short", "32768", Refused)]
    [InlineData("integer", "2147483647", "2147483647")]
    [InlineData("integer", "-2147483648", "-2147483648")]
    [InlineData("integer", "2147483648", Refused)]
    [InlineData("integer", "000000000000000000000000001", "1")]
    [InlineData("long", "9223372036854775807", "9223372036854775807")]
    [InlineData("long", "-9223372036854775808", "-9223372036854775808")]
    [InlineData("long", "9223372036854775808", Refused)]
    [InlineData("long", "1.0", Refused)]
    // Floats and doubles: plain or with an exponent, NaN, Infinity or inf (any case); an overflow is infinite.
    [InlineData("float", "1.5", "1.5")]
    [InlineData("float", "+1.5", "1.5")]
    [InlineData("float", "1.5e0", "1.5")]
    [InlineData("float", "15e-1", "1.5")]
    [InlineData("float", ".5", "0.5")]
    [InlineData("float", "5.", "5.0")]
    [InlineData("float", "0.1", "0.1")]
    [InlineData("float", "1.0E10", "1.0E10")]
    [InlineData("float", "-0.0", "-0.0")]
    [InlineData("float", "3.4028235E38", "3.4028235E38")]
    [InlineData("float", "1e39", "Infinity")]
    [InlineData("float", "NaN", "NaN")]
    [InlineData("float", "nan", "NaN")]
    [InlineData("float", "-nan", "NaN")]
    [InlineData("float", "inf", "Infinity")]
    [InlineData("float", "-inf", "-Infinity")]
    [InlineData("float", "+Infinity", "Infinity")]
    [InlineData("float", "INFINITY", "Infinity")]
    [InlineData("float", "1.5f", Refused)]
    [InlineData("float", "1.5F", Refused)]
    [InlineData("float", "1.5d", Refused)]
    [InlineData("float", "0x1.8p0", Refused)]
    [InlineData("float", "1,5", Refused)]
    [InlineData("float", " 1.5 ", Refused)]
    [InlineData("float", ".", Refused)]
    [InlineData("float", "e5", Refused)]
    [InlineData("float", "1e", Refused)]
    [InlineData("float", "1e+", Refused)]
    [InlineData("float", "infin", Refused)]
    [InlineData("float", "abc", Refused)]
    [InlineData("float", "1.5\0", Refused)]
    [InlineData("float", "∞", Refused)]
    [InlineData("float", "", null)]
    [InlineData("double", "1.5", "1.5")]
    [InlineData("double", "0.1", "0.1")]
    [InlineData("double", "1e16", "1.0E16")]
    [InlineData("double", "1.0E-5", "1.0E-5")]
    [InlineData("double", "1.7976931348623157E308", "1.7976931348623157E308")]
    [InlineData("double", "1e309", "Infinity")]
    [InlineData("double", "-1e309", "-Infinity")]
    [InlineData("double", "4.9E-324", "4.9E-324")]
    [InlineData("double", "1e-400", "0.0")]
    [InlineData("double", "-Infinity", "-Infinity")]
    [InlineData("double", "Inf", "Infinity")]
    [InlineData("double", "1.5D", Refused)]
    [InlineData("double", "0x1.8p0", Refused)]
    // Decimals: exactly a value of the type, padded to its scale, never rounded.
    [InlineData("decimal(10,2)", "1.5", "1.50")]
    [InlineData("decimal(10,2)", "1.50", "1.50")]
    [InlineData("decimal(10,2)", "1.500", "1.50")]
    [InlineData("decimal(10,2)", "+1.5", "1.50")]
    [InlineData("decimal(10,2)", "1.5e0", "1.50")]
    [InlineData("decimal(10,2)", "15E-1", "1.50")]
    [InlineData("decimal(10,2)", ".5", "0.50")]
    [InlineData("decimal(10,2)", "5.", "5.00")]
    [InlineData("decimal(10,2)", "-0.01", "-0.01")]
    [InlineData("decimal(10,2)", "-0", "0.00")]
    [InlineData("decimal(10,2)", "12345678.5", "12345678.50")]
    [InlineData("decimal(10,2)", "1.239", Refused)]
    [InlineData("decimal(10,2)", "1.235", Refused)]
    [InlineData("decimal(10,2)", "-1.235", Refused)]
    [InlineData("decimal(10,2)", "123456789.5", Refused)]
    [InlineData("decimal(10,2)", " 1.5 ", Refused)]
    [InlineData("decimal(10,2)", "1,5", Refused)]
    [InlineData("decimal(10,2)", "NaN", Refused)]
    [InlineData("decimal(10,2)", "1.5d", Refused)]
    [InlineData("decimal(10,2)", "", null)]
    [InlineData("decimal(38,0)", "99999999999999999999999999999999999999", "99999999999999999999999999999999999999")]
    [InlineData("decimal(38,0)", "100000000000000000000000000000000000000", Refused)]
    // Strings and binary as they are; an empty one is null.
    [InlineData("string", "a", "a")]
    [InlineData("string", " a ", " a ")]
    [InlineData("string", "null", "null")]
    [InlineData("string", "__HIVE_DEFAULT_PARTITION__", "__HIVE_DEFAULT_PARTITION__")]
    [InlineData("string", "", null)]
    [InlineData("binary", "ab", "ab")]
    // Dates and timestamps as Spark's cast reads them (here in UTC).
    [InlineData("date", "2024-01-31", "2024-01-31")]
    [InlineData("date", "abc", Refused)]
    [InlineData("timestamp", "2024-01-01 08:00:00", "2024-01-01T08:00:00.000000Z")]
    [InlineData("timestamp", "2024-01-01T08:00:00+08:00", "2024-01-01T00:00:00.000000Z")]
    [InlineData("timestamp_ntz", "2024-01-01 08:00:00", "2024-01-01 08:00:00")]
    [InlineData("timestamp_ntz", "2024-01-01 08:00:00+08:00", "2024-01-01 08:00:00")]
    [InlineData("timestamp", "abc", Refused)]
    public void Text_reads_as_the_grammar_says(string type, string? text, string? expected)
    {
        bool read = PartitionText.TryParse(text, Type(type), TimeZoneInfo.Utc, historicOffsets: false, out PartitionValue value);
        Assert.Equal(expected, read ? value.ToText() : Refused);
        Assert.Equal(expected is null, read && value.IsNull);
    }

    [Fact]
    public void A_float_is_rounded_once_to_a_float()
    {
        // Just above the midpoint of the floats 16777216 and 16777218: read as a double first, it would round to the
        // midpoint (16777217.0), then to even (16777216).
        Assert.True(PartitionText.TryParse("16777217.00000000001", Type("float"), TimeZoneInfo.Utc, false, out PartitionValue value));
        Assert.Equal(16777218f, (float)value.Real);
        Assert.Equal(16777218d, value.Real); // exactly the float
    }

    [Fact]
    public void Refusals_name_the_value_column_file_and_what_the_type_takes()
    {
        DeltaException e = Assert.Throws<DeltaException>(() =>
            PartitionText.Parse("128", Type("byte"), "p", "p=128/f.parquet", TimeZoneInfo.Utc, historicOffsets: false));
        Assert.Equal("The partition value '128' of column 'p' of the file p=128/f.parquet is not a value of byte: digits with an optional sign, "
                     + "from -128 to 127, without spaces, a fraction or an exponent.", e.Message);
        Assert.Contains("is not a boolean: true or false", Assert.Throws<DeltaException>(() =>
            PartitionText.Parse("t", Type("boolean"), "b", null, TimeZoneInfo.Utc, false)).Message);
        Assert.Contains("is not a value of decimal(10,2): at most 8 digits before the point and 2 after it (such as 1.50); finer values are not rounded",
            Assert.Throws<DeltaException>(() => PartitionText.Parse("1.239", Type("decimal(10,2)"), "m", null, TimeZoneInfo.Utc, false)).Message);
        Assert.Contains("NaN, Infinity or -Infinity, without spaces or a suffix",
            Assert.Throws<DeltaException>(() => PartitionText.Parse("1.5f", Type("double"), "d", null, TimeZoneInfo.Utc, false)).Message);

        // Before 1973 a region zone's offsets are not known here to the second: refused unless historic offsets are asked for.
        TimeZoneInfo shanghai = TimeZoneInfo.FindSystemTimeZoneById("Asia/Shanghai");
        string refusal = Assert.Throws<DeltaException>(() => PartitionText.Parse("1950-01-01 08:00:00", Type("timestamp"), "ts", null, shanghai, false)).Message;
        Assert.Contains("before 1973", refusal);
        Assert.Contains("Asia/Shanghai", refusal);
        Assert.Equal(PartitionKind.Timestamp, PartitionText.Parse("1950-01-01 08:00:00", Type("timestamp"), "ts", null, shanghai, historicOffsets: true).Kind);
    }

    // ------------------------------------------------------------------ the readers

    private const string Schema =
        """
        {"type":"struct","fields":[
          {"name":"id","type":"integer","nullable":true,"metadata":{}},
          {"name":"b","type":"boolean","nullable":true,"metadata":{}},
          {"name":"y","type":"byte","nullable":true,"metadata":{}},
          {"name":"l","type":"long","nullable":true,"metadata":{}},
          {"name":"f","type":"float","nullable":true,"metadata":{}},
          {"name":"d","type":"double","nullable":true,"metadata":{}},
          {"name":"m","type":"decimal(10,2)","nullable":true,"metadata":{}},
          {"name":"s","type":"string","nullable":true,"metadata":{}}]}
        """;

    private static readonly string[] s_partitions = ["b", "y", "l", "f", "d", "m", "s"];

    private static Dictionary<string, string?> Values(params string?[] texts) =>
        s_partitions.Zip(texts).ToDictionary(p => p.First, p => p.Second);

    private static readonly Dictionary<string, string?> s_good = Values("TRUE", "-01", "+7", "1.0E10", "-Infinity", "1.5", " a ");
    private static readonly Dictionary<string, string?> s_bad = Values(" true ", "128", "1.0", "1.5f", " 1", "1.239", "");

    [Fact]
    public void Checkpoints_type_what_reads_and_hold_null_for_the_rest()
    {
        var fs = new MemoryFileSystem();
        Transaction transaction = Transaction.Create(fs, new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 },
            new MetadataAction { Id = "t", SchemaString = Schema, PartitionColumns = s_partitions });
        transaction.Add(new AddAction { Path = "good.parquet", PartitionValues = s_good });
        transaction.Add(new AddAction { Path = "bad.parquet", PartitionValues = s_bad });
        transaction.Commit();
        byte[] file = fs.ReadAll(Checkpoints.Write(fs, Snapshot.Load(fs)))!;
        List<string?> paths = CheckpointRead.Column(file, "add", "path");
        List<string?> parsed = CheckpointRead.Column(file, "add", "partitionValues_parsed");
        Assert.Equal("{b:true,y:-1,l:7,f:10000000000,d:-Infinity,m:1.50,s:\" a \"}", parsed[paths.IndexOf("\"good.parquet\"")]);
        Assert.Equal("{}", parsed[paths.IndexOf("\"bad.parquet\"")]);
    }

    [Fact]
    public void Skipping_compares_what_reads_and_keeps_a_file_whose_text_does_not()
    {
        StructType schema = StructType.Parse(Schema);
        bool Might(P predicate, Dictionary<string, string?> values) =>
            new FileFilter(schema, s_partitions, predicate).MightMatch(new AddAction { Path = "f.parquet", PartitionValues = values });

        Assert.True(Might(P.Eq("y", (sbyte)-1), s_good));
        Assert.False(Might(P.Eq("y", (sbyte)1), s_good));
        Assert.True(Might(P.Eq("l", 7L), s_good));
        Assert.False(Might(P.Gt("l", 7L), s_good));
        Assert.True(Might(P.Eq("m", 1.5m), s_good));
        Assert.False(Might(P.Eq("m", 1.24m), s_good));
        Assert.False(Might(P.Eq("b", false), s_good));
        Assert.True(Might(P.Eq("s", " a "), s_good));
        Assert.False(Might(P.Eq("s", "a"), s_good));

        // Text that is no value of its type tells nothing (the scan refuses it); empty text is null.
        Assert.True(Might(P.Eq("y", (sbyte)1), s_bad));
        Assert.True(Might(P.Eq("l", 1L), s_bad));
        Assert.True(Might(P.Eq("b", false), s_bad));
        Assert.True(Might(P.Eq("m", 1.24m), s_bad));
        Assert.True(Might(P.Eq("d", 1.0), s_bad));
        Assert.False(Might(P.IsNotNull("s"), s_bad));
        // NaN and infinities are no bound.
        Assert.True(Might(P.Gt("d", 0.0), s_good));
    }

    [Fact]
    public void UniForm_takes_the_values_as_Iceberg_values()
    {
        var metadata = new MetadataAction
        {
            Id = "t",
            SchemaString = """
                {"type":"struct","fields":[
                  {"name":"b","type":"boolean","nullable":true,"metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"col-1"}},
                  {"name":"y","type":"byte","nullable":true,"metadata":{"delta.columnMapping.id":2,"delta.columnMapping.physicalName":"col-2"}},
                  {"name":"f","type":"float","nullable":true,"metadata":{"delta.columnMapping.id":3,"delta.columnMapping.physicalName":"col-3"}},
                  {"name":"s","type":"string","nullable":true,"metadata":{"delta.columnMapping.id":4,"delta.columnMapping.physicalName":"col-4"}}]}
                """,
            PartitionColumns = ["b", "y", "f", "s"],
        };
        Transform identity = new(TransformKind.Identity, 0, "identity");
        var spec = new PartitionSpec(0, [.. Enumerable.Range(1, 4).Select(i => new PartitionField([i], 999 + i, $"p{i}", identity))]);
        var files = new UniformFiles("file:///tmp/t", metadata, spec);
        Assert.Equal([true, -1, 1.5f, "x"],
            files.Partition(new Dictionary<string, string?> { ["col-1"] = "True", ["col-2"] = "-1", ["col-3"] = "1.5", ["col-4"] = "x" }));
        // An empty value is null, a string's too (the protocol's rule); so is Hive's default partition (as Delta's converter takes it).
        Assert.Equal([null, null, null, null],
            files.Partition(new Dictionary<string, string?> { ["col-1"] = "", ["col-2"] = "", ["col-3"] = null, ["col-4"] = "" }));
        Assert.Equal([null, null, null, null],
            files.Partition(new Dictionary<string, string?> { ["col-1"] = null, ["col-2"] = null, ["col-3"] = null, ["col-4"] = "__HIVE_DEFAULT_PARTITION__" }));
        Assert.Contains("'128' of column 'y' is not a value of byte",
            Assert.Throws<DeltaException>(() => files.Partition(new Dictionary<string, string?> { ["col-2"] = "128" })).Message);
        Assert.Contains("'t' of column 'b' is not a boolean",
            Assert.Throws<DeltaException>(() => files.Partition(new Dictionary<string, string?> { ["col-1"] = "t" })).Message);
    }
}
