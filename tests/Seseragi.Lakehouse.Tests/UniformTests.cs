using System.Buffers.Binary;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Uniform;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Seseragi.Lakehouse.Tests.Iceberg;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// Pieces of the Delta-to-Iceberg conversion (UniForm) against what Delta Spark 4.4's converter writes: the name
/// mapping text and Hadoop's path forms. The expected texts are copied from Spark's own metadata (probe, 2026-12-04).
/// </summary>
public class UniformTests
{
    [Theory]
    [InlineData("'2021-01-01 10:00:00'", "\"2021-01-01T10:00:00.000000+00:00\"")] // no zone: UTC, whatever the machine's zone
    [InlineData("'2021-01-01T10:00:00'", "\"2021-01-01T10:00:00.000000+00:00\"")]
    [InlineData("'2021-01-01 10:00:00+02:00'", "\"2021-01-01T08:00:00.000000+00:00\"")]
    [InlineData("'2021-01-01 10:00:00Z'", "\"2021-01-01T10:00:00.000000+00:00\"")]
    [InlineData("'2021-01-01'", "\"2021-01-01T00:00:00.000000+00:00\"")]
    public void Timestamp_defaults_without_a_zone_are_UTC(string literal, string json) =>
        Assert.Equal(json, UniformSchema.DefaultValue(literal, new Kaminari.Seseragi.Lakehouse.Delta.Schema.PrimitiveType(Kaminari.Seseragi.Lakehouse.Delta.Schema.PrimitiveType.Timestamp), "ts"));

    [Theory]
    [InlineData("1.5", 10, 2, "\"1.50\"")]
    [InlineData("-7", 5, 0, "\"-7\"")]
    [InlineData("1.555", 10, 2, "\"1.56\"")] // rounded to the scale, as before
    [InlineData("123456789012345678901234567890123.45", 38, 2, "\"123456789012345678901234567890123.45\"")] // past .NET's decimal
    public void Decimal_defaults_keep_the_column_scale(string literal, int precision, int scale, string json) =>
        Assert.Equal(json, UniformSchema.DefaultValue(literal, new Kaminari.Seseragi.Lakehouse.Delta.Schema.DecimalType(precision, scale), "d"));

    [Theory]
    // Delta's CURRENT_DEFAULT text, then the write-default Delta Spark 4.4.1's converter wrote (probe, 2026-12-12).
    [InlineData("float", "0.1", "0.1")]
    [InlineData("float", "1e10", "1.0E10")]
    [InlineData("float", "2", "2.0")]
    [InlineData("float", "1.5F", "1.5")]
    [InlineData("float", "3.4028235E38", "3.4028235E38")]
    [InlineData("double", "1e20", "1.0E20")]
    [InlineData("double", "1e-7", "1.0E-7")]
    [InlineData("double", "-0.0", "-0.0")]
    [InlineData("double", "12345678.0", "1.2345678E7")]
    [InlineData("double", "2.5D", "2.5")]
    [InlineData("double", "7", "7.0")]
    [InlineData("double", "1.0E300", "1.0E300")]
    [InlineData("double", "0.001", "0.001")]
    [InlineData("double", "1E7", "1.0E7")]
    public void Float_defaults_are_the_text_Deltas_converter_writes(string type, string literal, string json) =>
        Assert.Equal(json, UniformSchema.DefaultValue(literal, new Kaminari.Seseragi.Lakehouse.Delta.Schema.PrimitiveType(type), "f"));

    [Fact]
    public void A_default_Iceberg_cannot_read_back_is_refused() =>
        Assert.Contains("is not one UniForm Iceberg can hold", Assert.Throws<DeltaException>(
            () => UniformSchema.DefaultValue("1e39", new Kaminari.Seseragi.Lakehouse.Delta.Schema.PrimitiveType("float"), "f")).Message);

    [Fact]
    public void TheNameMapping_IsTheTextDeltaSparksConverterStores()
    {
        // Spark's table: id INT, s STRING, d DATE, arr ARRAY<INT>, m MAP<STRING, INT>, p STRING, n (added) BIGINT.
        var schema = new IcebergSchema(0, new IcebergStruct(
        [
            new IcebergField(1, "id", false, IcebergPrimitive.Int),
            new IcebergField(2, "s", false, IcebergPrimitive.String),
            new IcebergField(3, "d", false, IcebergPrimitive.Date),
            new IcebergField(4, "arr", false, new IcebergList(7, false, IcebergPrimitive.Int)),
            new IcebergField(5, "m", false, new IcebergMap(8, IcebergPrimitive.String, 9, false, IcebergPrimitive.Int)),
            new IcebergField(6, "p", false, IcebergPrimitive.String),
            new IcebergField(10, "n", false, IcebergPrimitive.Long),
        ]), []);
        const string Spark =
            "[ {\n  \"field-id\" : 1,\n  \"names\" : [ \"id\" ]\n}, {\n  \"field-id\" : 2,\n  \"names\" : [ \"s\" ]\n}, {\n  \"field-id\" : 3,\n" +
            "  \"names\" : [ \"d\" ]\n}, {\n  \"field-id\" : 4,\n  \"names\" : [ \"arr\" ],\n  \"fields\" : [ {\n    \"field-id\" : 7,\n" +
            "    \"names\" : [ \"element\" ]\n  } ]\n}, {\n  \"field-id\" : 5,\n  \"names\" : [ \"m\" ],\n  \"fields\" : [ {\n    \"field-id\" : 8,\n" +
            "    \"names\" : [ \"key\" ]\n  }, {\n    \"field-id\" : 9,\n    \"names\" : [ \"value\" ]\n  } ]\n}, {\n  \"field-id\" : 6,\n" +
            "  \"names\" : [ \"p\" ]\n}, {\n  \"field-id\" : 10,\n  \"names\" : [ \"n\" ]\n} ]";
        Assert.Equal(Spark, UniformSchema.NameMapping(schema));
    }

    private static string Column(int id, string name, string type) =>
        $$$"""{"name":"{{{name}}}","type":"{{{type}}}","nullable":true,"metadata":{"delta.columnMapping.id":{{{id}}},"delta.columnMapping.physicalName":"col-{{{id}}}"}}""";

    [Fact]
    public void Metrics_AreIcebergSingleValues_FromDeltaStatistics()
    {
        var metadata = new MetadataAction
        {
            Id = "t",
            SchemaString = $$"""{"type":"struct","fields":[{{Column(1, "i", "integer")}},{{Column(2, "l", "long")}},{{Column(3, "d", "double")}},{{
                Column(4, "ts", "timestamp")}},{{Column(5, "day", "date")}},{{Column(6, "s", "string")}},{{Column(7, "price", "decimal(10,2)")}},{{
                Column(8, "f", "float")}},{{Column(9, "b", "boolean")}}]}""",
        };
        var files = new UniformFiles("file:///tmp/t", metadata, new PartitionSpec(0, []));
        var (nulls, lower, upper) = files.Metrics("""
            {"numRecords":3,
             "minValues":{"col-1":-2,"col-2":-5000000000,"col-3":"NaN","col-4":"2024-01-02T03:04:05.123Z","col-5":"2024-01-02","col-6":"ab","col-7":-1.5,"col-8":-0.5,"col-9":false},
             "maxValues":{"col-1":7,"col-2":6000000000,"col-3":2.5,"col-4":"2024-01-02T03:04:05.124Z","col-5":"2024-01-03","col-6":"b","col-7":12.25,"col-8":1.5,"col-9":true},
             "nullCount":{"col-1":0,"col-2":1,"col-3":0,"col-4":0,"col-5":0,"col-6":2,"col-7":0,"col-8":0,"col-9":1}}
            """);
        Assert.Equal([(1, 0L), (2, 1L), (3, 0L), (4, 0L), (5, 0L), (6, 2L), (7, 0L), (8, 0L), (9, 1L)], nulls);
        long micros = new DateTimeOffset(2024, 1, 2, 3, 4, 5, 123, TimeSpan.Zero).ToUnixTimeMilliseconds() * 1000;
        int days = new DateOnly(2024, 1, 2).DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
        // The spec's single-value binaries: little-endian numbers, days, microseconds; UTF-8; big-endian two's complement unscaled decimals.
        // No NaN bound, nor a boolean one (as Delta's converter); a timestamp's upper bound the last microsecond of its millisecond.
        Assert.Equal(
            [(1, Le4(-2)), (2, Le8(-5_000_000_000L)), (4, Le8(micros)), (5, Le4(days)), (6, "6162"), (7, "FF6A"), (8, Le4(BitConverter.SingleToInt32Bits(-0.5f)))],
            lower.Select(static b => (b.Id, Convert.ToHexString(b.Value))));
        Assert.Equal(
            [(1, Le4(7)), (2, Le8(6_000_000_000L)), (3, Le8(BitConverter.DoubleToInt64Bits(2.5))), (4, Le8(micros + 1000 + 999)), (5, Le4(days + 1)),
             (6, "62"), (7, "04C9"), (8, Le4(BitConverter.SingleToInt32Bits(1.5f)))],
            upper.Select(static b => (b.Id, Convert.ToHexString(b.Value))));

        static string Le4(int v)
        {
            Span<byte> b = stackalloc byte[4];
            BinaryPrimitives.WriteInt32LittleEndian(b, v);
            return Convert.ToHexString(b);
        }

        static string Le8(long v)
        {
            Span<byte> b = stackalloc byte[8];
            BinaryPrimitives.WriteInt64LittleEndian(b, v);
            return Convert.ToHexString(b);
        }
    }

    [Fact]
    public async Task A_wrong_number_of_metadata_files_to_keep_is_refused_until_a_commit_mends_it()
    {
        const string Key = "write.metadata.previous-versions-max";
        using var dir = new TempDirectory("uniform-keep-");
        var fs = new LocalFileSystem(dir.Path);

        Assert.Contains($"{Key} is 'x', which is not a whole number", (await Assert.ThrowsAsync<IcebergException>(() => Convert(null, "x"))).Message);
        UniformIcebergMetadata first = (await Convert(null, "7")).Metadata;
        string file = Assert.Single(Directory.GetFiles(Path.Combine(dir.Path, "metadata")));
        // Metadata that holds such a value already (another writer's): the commit that sets a right one is converted.
        File.WriteAllText(file, File.ReadAllText(file).Replace($"\"{Key}\":\"7\"", $"\"{Key}\":\"x\""));
        string second = (await Convert(first, "1")).Files[^1];

        TableMetadata m = MetadataParser.Parse(File.ReadAllBytes(Path.Combine(dir.Path, second)));
        Assert.Equal("1", m.Properties[Key]);
        Assert.Single(m.MetadataLog);

        Task<UniformConversion.Result> Convert(UniformIcebergMetadata? last, string keep)
        {
            var metadata = new MetadataAction
            {
                Id = "t", SchemaString = $$"""{"type":"struct","fields":[{{Column(1, "i", "integer")}}]}""",
                Configuration = new Dictionary<string, string> { [$"delta.universalFormat.config.iceberg.{Key}"] = keep },
            };
            return UniformConversion.ConvertAsync(fs, dir.Path, last, new(last is null ? 0 : 1, [metadata]), metadata, null, 1,
                static (_, _, _) => ValueTask.FromResult<List<DeltaAction>?>(null), null, async: true, default).AsTask();
        }
    }

    [Theory]
    [InlineData("file:///tmp/t", "file:/tmp/t")]
    [InlineData("file:/tmp/t/", "file:/tmp/t")]
    [InlineData("/tmp/a b", "file:/tmp/a b")]
    [InlineData("s3://bucket/k%20x//y", "s3://bucket/k x/y")]
    [InlineData("abfss://c@acct.dfs.core.windows.net/t", "abfss://c@acct.dfs.core.windows.net/t")]
    public void Locations_AreWrittenAsHadoopWritesThem(string location, string hadoop) => Assert.Equal(hadoop, HadoopPaths.Of(location));

    [Theory]
    [InlineData("file:///tmp/t", "p=y%20z%25/part-0.parquet", "file:/tmp/t/p=y z%/part-0.parquet")]
    [InlineData("s3://b/t/", "p=a%3Ab/x.parquet", "s3://b/t/p=a:b/x.parquet")]
    [InlineData("file:///tmp/t", "s3://other/x.parquet", "s3://other/x.parquet")]
    public void DataFiles_ResolveUnderTheTable_Decoded(string table, string logPath, string hadoop) =>
        Assert.Equal(hadoop, HadoopPaths.Resolve(table, logPath));

    [Fact]
    public void Metrics_read_dates_and_timestamps_as_Spark_reads_them()
    {
        // Delta's converter reads statistics with Spark's JSON reader: unpadded fields and offsets read, a wall time
        // with a zone none (no bound).
        var metadata = new MetadataAction
        {
            Id = "t",
            SchemaString = $$"""{"type":"struct","fields":[{{Column(1, "day", "date")}},{{Column(2, "ts", "timestamp")}},{{Column(3, "w", "timestamp_ntz")}},{{Column(4, "z", "timestamp_ntz")}}]}""",
        };
        var (_, lower, _) = new UniformFiles("file:///tmp/t", metadata, new PartitionSpec(0, [])).Metrics("""
            {"numRecords":1,
             "minValues":{"col-1":"2024-1-2","col-2":"2024-01-02T11:04:05.123+08:00","col-3":"2024-01-02 03:04:05.123","col-4":"2024-01-02T03:04:05.123Z"}}
            """);
        long micros = new DateTimeOffset(2024, 1, 2, 3, 4, 5, 123, TimeSpan.Zero).ToUnixTimeMilliseconds() * 1000;
        int days = new DateOnly(2024, 1, 2).DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
        Assert.Equal([(1, (long)days), (2, micros), (3, micros)],
            lower.Select(static b => (b.Id, b.Value.Length == 4 ? (long)BinaryPrimitives.ReadInt32LittleEndian(b.Value) : BinaryPrimitives.ReadInt64LittleEndian(b.Value))));
    }

    [Fact]
    public void Decimals_are_read_exactly()
    {
        // Partition text and statistics at the column's scale, within its precision; finer text is no value (a
        // partition value refused, a statistic no bound), never cut.
        var metadata = new MetadataAction
        {
            Id = "t",
            SchemaString = $$"""{"type":"struct","fields":[{{Column(1, "price", "decimal(10,2)")}}]}""",
            PartitionColumns = ["price"],
        };
        var spec = new PartitionSpec(0, [new PartitionField([1], 1000, "price", new Transform(TransformKind.Identity, 0, "identity"))]);
        var files = new UniformFiles("file:///tmp/t", metadata, spec);
        Assert.Equal([new IcebergDecimal(1250, 2)], files.Partition(new Dictionary<string, string?> { ["col-1"] = "12.5" }));
        Assert.Equal([new IcebergDecimal(-1250, 2)], files.Partition(new Dictionary<string, string?> { ["col-1"] = "-12.500" }));
        Assert.Equal([null], files.Partition(new Dictionary<string, string?> { ["col-1"] = "__HIVE_DEFAULT_PARTITION__" }));
        Assert.Throws<DeltaException>(() => files.Partition(new Dictionary<string, string?> { ["col-1"] = " -12.500 " })); // no spaces
        Assert.Contains("'12.345' of column 'price' is not a value of decimal(10,2)",
            Assert.Throws<DeltaException>(() => files.Partition(new Dictionary<string, string?> { ["col-1"] = "12.345" })).Message);
        Assert.Throws<DeltaException>(() => files.Partition(new Dictionary<string, string?> { ["col-1"] = "123456789.5" }));

        var (_, lower, upper) = files.Metrics("""{"numRecords":2,"minValues":{"col-1":1.239},"maxValues":{"col-1":1.5E+1}}""");
        Assert.Empty(lower);
        Assert.Equal("05DC", Convert.ToHexString(Assert.Single(upper).Value)); // 1500
    }

    [Fact]
    public void Timestamps_without_a_zone_are_read_in_the_session_time_zone()
    {
        // Partition values and statistics as a writer in Shanghai wrote them (no zone): 08:00 there is 00:00 UTC, as every
        // other reader of the log reads them. A value before 1973 there is refused, not guessed to the minute.
        var metadata = new MetadataAction
        {
            Id = "t",
            SchemaString = $$"""{"type":"struct","fields":[{{Column(1, "ts", "timestamp")}},{{Column(2, "w", "timestamp_ntz")}},{{Column(3, "m", "timestamp")}}]}""",
            PartitionColumns = ["ts", "w"],
        };
        Transform identity = new(TransformKind.Identity, 0, "identity");
        var spec = new PartitionSpec(0, [new PartitionField([1], 1000, "ts", identity), new PartitionField([2], 1001, "w", identity)]);
        var files = new UniformFiles("file:///tmp/t", metadata, spec, TimeZoneInfo.FindSystemTimeZoneById("Asia/Shanghai"));
        long midnight = new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero).ToUnixTimeMilliseconds() * 1000;
        Assert.Equal([midnight, midnight + 8 * 3_600_000_000L],
            files.Partition(new Dictionary<string, string?> { ["col-1"] = "2024-01-01 08:00:00", ["col-2"] = "2024-01-01 08:00:00" }));
        Assert.Equal([midnight, midnight + 8 * 3_600_000_000L],
            files.Partition(new Dictionary<string, string?> { ["col-1"] = "2024-01-01T00:00:00.000000Z", ["col-2"] = "2024-01-01 08:00:00" }));
        var (_, lower, _) = files.Metrics("""{"numRecords":1,"minValues":{"col-3":"2024-01-01T08:00:00.000"}}""");
        Assert.Equal(midnight, BinaryPrimitives.ReadInt64LittleEndian(Assert.Single(lower).Value));
        DeltaException refused = Assert.Throws<DeltaException>(() => files.Partition(new Dictionary<string, string?> { ["col-1"] = "1950-01-01 08:00:00", ["col-2"] = null }));
        Assert.Contains("before 1973", refused.Message);
    }
}
