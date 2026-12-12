using System.Text.Json;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Delta.Uniform;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using DeltaPrimitive = Kaminari.Seseragi.Lakehouse.Delta.Schema.PrimitiveType;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// The log's JSON texts (statistics, schemas, field metadata, domains) read with Sazanami's JSON readers: what a JSON
/// document reader made of them before, and what moved on purpose (values copied as written, friendlier refusals).
/// </summary>
public class DeltaJsonReadTests
{
    // ------------------------------------------------------------------
    // FileStats
    // ------------------------------------------------------------------

    [Theory]
    [InlineData("""{"numRecords":5}""", 5L, true)]
    [InlineData("""{"numRecords":5,"tightBounds":false}""", 5L, false)]
    [InlineData("""{"numRecords":5,"tightBounds":true,"tightBounds":false}""", 5L, false)] // the last of a name given twice
    [InlineData("""{"numRecords":5,"tightBounds":null}""", 5L, true)]                       // anything but false is tight
    [InlineData("""{"numRecords":1.5}""", null, true)]
    [InlineData("""{"numRecords":"5"}""", null, true)]
    [InlineData("""{"numRecords":9223372036854775808}""", null, true)]
    [InlineData("""{"minValues":{"numRecords":3}}""", null, true)]                           // a nested name is not the root's
    [InlineData(""" { "num\u0052ecords" : 7 } """, 7L, true)]
    public void FileStats_reads_the_row_count_and_tight_bounds(string json, long? records, bool tight)
    {
        FileStats stats = FileStats.Parse(json)!;
        Assert.Equal((records, tight), (stats.NumRecords, stats.TightBounds));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("[1]")]
    [InlineData("12")]
    [InlineData("""{"numRecords":5""")]   // cut short
    [InlineData("""{"numRecords":5}x""")] // text after it
    [InlineData("""{"numRecords":5}{}""")]
    [InlineData("""{numRecords:5}""")]
    public void FileStats_of_text_that_is_not_a_JSON_object_are_none(string? json) => Assert.Null(FileStats.Parse(json));

    [Fact]
    public void Statistics_nested_deeper_than_a_JSON_document_reader_reads_are_none()
    {
        string Nested(int depth) => $$"""{"numRecords":1,"z":{{new string('[', depth - 1)}}{{new string(']', depth - 1)}}}""";
        Assert.Equal(1L, FileStats.Parse(Nested(64))!.NumRecords);
        Assert.NotNull(FileStats.WithLooseBounds(Nested(64)));
        Assert.Null(FileStats.Parse(Nested(65)));
        Assert.Null(FileStats.WithLooseBounds(Nested(65)));
        Assert.ThrowsAny<JsonException>(() => JsonDocument.Parse(Nested(65))); // as a JSON document reader refuses it
        using (JsonDocument.Parse(Nested(64))) { }
    }

    [Fact]
    public void FileStats_give_a_columns_values_as_their_JSON_text()
    {
        FileStats stats = FileStats.Parse("""
            {"numRecords":3,"minValues":{"s":"a\"\u00e9","n":{"x":-1.50E2,"y":null},"x":1},"maxValues":{"x":2,"x":3},
             "nullCount":{"s":0,"n":{"x":1,"y":"2"}}}
            """)!;
        Assert.True(stats.TryGetMin(["s"], out string s));
        Assert.Equal("\"a\\\"\\u00e9\"", s); // as written: escapes kept
        Assert.True(stats.TryGetMin(["n", "x"], out string x));
        Assert.Equal("-1.50E2", x);
        Assert.False(stats.TryGetMin(["n", "y"], out _)); // null is not recorded
        Assert.True(stats.TryGetMin(["n"], out string nested));
        Assert.Equal("""{"x":-1.50E2,"y":null}""", nested); // a struct: its object
        Assert.False(stats.TryGetMin(["s", "t"], out _)); // inside a value that is no object
        Assert.False(stats.TryGetMin(["missing"], out _));
        Assert.True(stats.TryGetMax(["x"], out string max));
        Assert.Equal("3", max); // the last of a name given twice
        Assert.Equal(1L, stats.NullCount(["n", "x"]));
        Assert.Null(stats.NullCount(["n", "y"])); // a count that is no integer
        Assert.Equal(0L, stats.NullCount(["s"]));
        Assert.Null(stats.NullCount(["z"]));
        Assert.False(FileStats.Parse("""{"numRecords":1}""")!.TryGetMin(["x"], out _)); // no section
    }

    [Fact]
    public void FileStats_with_long_names_and_text_are_read_whole()
    {
        string name = new('c', 400);
        string value = new('v', 5000);
        FileStats stats = FileStats.Parse($$$"""{"numRecords":2,"minValues":{"{{{name}}}":"{{{value}}}"}}""")!;
        Assert.Equal(2L, stats.NumRecords);
        Assert.True(stats.TryGetMin([name], out string json));
        Assert.Equal($"\"{value}\"", json);
    }

    [Theory]
    [InlineData("""{"numRecords":2,"tightBounds":true,"minValues":{"a":1.50,"s":"\u00e9"}}""", """{"numRecords":2,"minValues":{"a":1.50,"s":"\u00e9"},"tightBounds":false}""")]
    [InlineData("""{"numRecords":2}""", """{"numRecords":2,"tightBounds":false}""")]
    [InlineData("""{ "numRecords" : 2 , "nullCount" : { "a" : 0 } }""", """{"numRecords":2,"nullCount":{ "a" : 0 },"tightBounds":false}""")]
    [InlineData("""{"a":1,"a":2}""", """{"a":1,"a":2,"tightBounds":false}""")] // every member kept, as before
    public void WithLooseBounds_copies_the_values_as_written(string json, string expected) =>
        Assert.Equal(expected, FileStats.WithLooseBounds(json));

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("[]")]
    [InlineData("""{"a":1""")]
    [InlineData("""{"a":1} {}""")]
    public void WithLooseBounds_drops_text_that_is_not_a_JSON_object(string? json) => Assert.Null(FileStats.WithLooseBounds(json));

    // ------------------------------------------------------------------
    // JsonText.Append
    // ------------------------------------------------------------------

    [Theory]
    [InlineData(null, """[{"k":"v"}]""")]
    [InlineData("", """[{"k":"v"}]""")]
    [InlineData("[]", """[{"k":"v"}]""")]
    [InlineData("""[{"a":"\u00e9"}, 1.50 ,"x"]""", """[{"a":"\u00e9"},1.50,"x",{"k":"v"}]""")] // elements as written
    [InlineData("""{"a":1}""", """[{"k":"v"}]""")] // not an array: none
    [InlineData("""[1""", """[{"k":"v"}]""")]      // not JSON: none
    [InlineData("""[1] x""", """[{"k":"v"}]""")]
    public void Append_adds_an_object_after_the_elements_as_written(string? array, string expected) =>
        Assert.Equal(expected, JsonText.Append(array, [new("k", "v")]));

    // ------------------------------------------------------------------
    // The table schema
    // ------------------------------------------------------------------

    [Fact]
    public void A_schema_keeps_metadata_values_that_are_not_strings_as_written()
    {
        StructType schema = StructType.Parse("""
            {"type":"struct","fields":[{"name":"a","type":{"type":"array","elementType":"decimal(5, 2)","containsNull":false},"nullable":false,
             "metadata":{"s":"\u00e9","n":1.50,"o":{ "x" : [1] },"s":"last"}},
             {"name":"m","type":{"type":"map","keyType":"string","valueType":{"type":"struct","fields":[]},"valueContainsNull":true},"nullable":true,"metadata":{}}]}
            """);
        StructField a = schema.Fields[0];
        Assert.Equal("array<decimal(5,2)>", a.Type.ToString());
        Assert.False(((ArrayType)a.Type).ContainsNull);
        Assert.False(a.Nullable);
        Assert.Equal("last", a.Metadata["s"]);
        Assert.Equal("1.50", a.Metadata["n"]);
        Assert.Equal("""{ "x" : [1] }""", a.Metadata["o"]);
        Assert.Equal(["n", "o"], a.JsonMetadataKeys.Order());
        Assert.IsType<MapType>(schema.Fields[1].Type);
    }

    [Theory]
    [InlineData("""{"type":"struct","fields":[}""", "not valid JSON")]
    [InlineData("""{"type":"struct","fields":[]} x""", "not valid JSON")]
    [InlineData("""{"type":"array","elementType":"int","containsNull":true}""", "not a struct")]
    [InlineData("""{"type":"struct"}""", "lacks 'fields'")]
    [InlineData("""{"type":"struct","fields":[{"name":"a","nullable":true}]}""", "lacks 'type'")]
    [InlineData("""{"type":"struct","fields":[{"name":1,"type":"int"}]}""", "not valid")]   // was an InvalidOperationException
    [InlineData("""{"type":"struct","fields":{}}""", "not valid")]
    [InlineData("""{"type":"struct","fields":[{"name":"a","type":{"type":"set"}}]}""", "Unexpected type in the table schema: {\"type\":\"set\"}")]
    [InlineData("""{"type":"struct","fields":[{"name":"a","type":5}]}""", "Unexpected type in the table schema: 5")]
    public void A_schema_that_cannot_be_read_is_a_DeltaException(string json, string message) =>
        Assert.Contains(message, Assert.Throws<DeltaException>(() => StructType.Parse(json)).Message);

    // ------------------------------------------------------------------
    // Field metadata and domains
    // ------------------------------------------------------------------

    [Fact]
    public void Nested_ids_are_read_and_text_that_is_not_JSON_is_refused()
    {
        StructField With(string ids) => new()
        {
            Name = "f", Type = new DeltaPrimitive(DeltaPrimitive.Integer), Nullable = true,
            Metadata = new Dictionary<string, string> { [IcebergCompat.NestedIdsKey] = ids },
        };
        Assert.Equal([("a.element", 7), ("b", 9)],
            IcebergCompat.NestedIds(With("""{"a.element":7,"b":8,"b":9,"c":1.5,"d":"3","e":4294967296}""")).Select(p => (p.Key, p.Value)).Order());
        Assert.Empty(IcebergCompat.NestedIds(With("[1]")));
        Assert.Contains("is not JSON", Assert.Throws<DeltaProtocolException>(() => IcebergCompat.NestedIds(With("{"))).Message);
    }

    [Theory]
    [InlineData("""[{"fromType":"integer","toType":"long"},{"fromType":"short","toType":"integer","fieldPath":"element"}]""", "integer>long>;short>integer>element")]
    [InlineData("""[{"fromType":"integer","toType":"long","fieldPath":null}]""", "integer>long>")]  // a null path is ""
    [InlineData("""[{"fromType":1,"toType":"long"}]""", ">long>(none)")]
    [InlineData("""[]""", "")]
    [InlineData("""{"fromType":"integer"}""", null)]
    [InlineData("""[1]""", null)]
    [InlineData("""[{"fromType":"integer"}""", null)]
    public void Type_changes_are_read_or_null_when_not_an_array_of_objects(string json, string? expected)
    {
        var field = new StructField
        {
            Name = "f", Type = new DeltaPrimitive(DeltaPrimitive.Long), Nullable = true,
            Metadata = new Dictionary<string, string> { [SchemaEvolution.TypeChangesKey] = json },
        };
        List<SchemaEvolution.TypeChange>? changes = SchemaEvolution.TypeChanges(field);
        Assert.Equal(expected, changes is null ? null : string.Join(";", changes.Select(c => $"{c.FromType}>{c.ToType}>{c.FieldPath ?? (c.FromType is null ? "(none)" : "")}")));
    }

    [Theory]
    [InlineData("""{"clusteringColumns":[["a"],["s","x"]]}""", "a;s.x")]
    [InlineData("""{"clusteringColumns":[]}""", "")]
    [InlineData("""{"clusteringColumns":[["a"]],"clusteringColumns":[["b"]]}""", "b")]
    [InlineData("""{"other":1}""", null)]
    [InlineData("""{"clusteringColumns":[["a",null]]}""", null)]
    [InlineData("""{"clusteringColumns":[[1]]}""", null)]
    [InlineData("""{"clusteringColumns":["a"]}""", null)]
    [InlineData("""[]""", null)]
    [InlineData("""{"clusteringColumns":[]""", null)]
    public void Clustering_columns_are_read_or_refused(string configuration, string? expected)
    {
        var domains = new Dictionary<string, DomainMetadataAction>
        {
            [Clustering.Domain] = new() { Domain = Clustering.Domain, Configuration = configuration, Removed = false },
        };
        if (expected is null) Assert.Throws<DeltaProtocolException>(() => Clustering.PhysicalColumns(domains));
        else Assert.Equal(expected, string.Join(";", Clustering.PhysicalColumns(domains)!.Select(c => string.Join('.', c))));
    }

    [Theory]
    [InlineData("""{"rowIdHighWaterMark":41}""", 41L)]
    [InlineData("""{"other":1}""", null)]
    [InlineData("""{"rowIdHighWaterMark":1,"rowIdHighWaterMark":2}""", 2L)]
    public void High_water_marks_are_read(string configuration, long? expected) =>
        Assert.Equal(expected, RowTracking.HighWaterMark(new DomainMetadataAction { Domain = RowTracking.Domain, Configuration = configuration, Removed = false }));

    [Theory]
    [InlineData("""{"rowIdHighWaterMark":null}""")]
    [InlineData("""{"rowIdHighWaterMark":"4"}""")]
    [InlineData("""{"rowIdHighWaterMark":4.5}""")]
    [InlineData("""[1]""")]
    [InlineData("""{"rowIdHighWaterMark":4""")]
    public void High_water_marks_that_cannot_be_read_are_refused(string configuration) =>
        Assert.Throws<DeltaProtocolException>(() =>
            RowTracking.HighWaterMark(new DomainMetadataAction { Domain = RowTracking.Domain, Configuration = configuration, Removed = false }));

    // ------------------------------------------------------------------
    // Checkpoint typed statistics
    // ------------------------------------------------------------------

    // A checkpoint's stats_parsed of one file of a table, as CheckpointRead shows it.
    private static string? TypedStatistics(string schema, string stats)
    {
        var metadata = new MetadataAction { Id = "t", SchemaString = schema };
        List<DeltaAction> actions = [new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 }, metadata, new AddAction { Path = "f.parquet", Size = 1, Stats = stats }];
        var fs = new MemoryFileSystem();
        Assert.True(fs.TryCreate("_delta_log/00000000000000000000.json", ActionWriter.WriteCommit(actions)));
        var written = new MemoryFileSystem();
        string path = Checkpoints.Write(written, Kaminari.Seseragi.Lakehouse.Delta.Snapshot.Load(fs), DateTimeOffset.UnixEpoch);
        return CheckpointRead.Column(written.ReadAll(path)!, "add", "stats_parsed").Skip(2).Single();
    }

    [Fact]
    public void A_float_statistic_is_read_from_its_text_not_through_a_double()
    {
        // Just above the halfway point between 1 and the next float: the float above (through a double: the halfway point, then 1).
        string? stats = TypedStatistics("""{"type":"struct","fields":[{"name":"f","type":"float","nullable":true,"metadata":{}}]}""",
            """{"numRecords":1,"minValues":{"f":1.0000000596046447753906251},"maxValues":{"f":1.0000000596046447753906251}}""");
        Assert.Contains("minValues:{f:1.0000001192092896}", stats); // the float 1 + 2^-23 (printed as a double)
    }

    [Theory]
    [InlineData(62, true)]  // the statistics nest 64 levels: read
    [InlineData(63, false)] // 65: no statistics, as a JSON document reader refuses them
    public void Statistics_of_structs_nested_deeper_than_a_JSON_document_reader_reads_are_none(int structs, bool read)
    {
        string type = """ "long" """;
        for (int i = 0; i < structs; i++) type = $$$"""{"type":"struct","fields":[{"name":"s","type":{{{type}}},"nullable":true,"metadata":{}}]}""";
        string schema = $$$"""{"type":"struct","fields":[{"name":"s","type":{{{type}}},"nullable":true,"metadata":{}}]}""";
        string value = "1";
        for (int i = 0; i < structs; i++) value = $$"""{"s":{{value}}}""";
        string? stats = TypedStatistics(schema, $$$"""{"numRecords":1,"minValues":{"s":{{{value}}}}}""");
        Assert.Equal(read, stats is not null);
    }

    // ------------------------------------------------------------------
    // UniForm metrics: against the JSON document reading they had before
    // ------------------------------------------------------------------

    private static string Column(int id, string name, string type) =>
        $$$"""{"name":"{{{name}}}","type":{{{type}}},"nullable":true,"metadata":{"delta.columnMapping.id":{{{id}}},"delta.columnMapping.physicalName":"col-{{{id}}}"}}""";

    private static readonly MetadataAction Table = new()
    {
        Id = "t",
        SchemaString = $$"""{"type":"struct","fields":[{{Column(1, "i", "\"integer\"")}},{{Column(2, "l", "\"long\"")}},{{Column(3, "d", "\"double\"")}},{{
            Column(4, "ts", "\"timestamp\"")}},{{Column(5, "day", "\"date\"")}},{{Column(6, "s", "\"string\"")}},{{Column(7, "price", "\"decimal(10,2)\"")}},{{
            Column(8, "f", "\"float\"")}},{{Column(9, "b", "\"boolean\"")}},{{Column(10, "ntz", "\"timestamp_ntz\"")}},{{
            Column(11, "st", $$"""{"type":"struct","fields":[{{Column(12, "x", "\"integer\"")}},{{Column(13, "y", "\"string\"")}},{{
                Column(14, "z", $$"""{"type":"struct","fields":[{{Column(15, "q", "\"long\"")}}]}""")}}]}""")}},{{
            """{"name":"noid","type":"integer","nullable":true,"metadata":{"delta.columnMapping.physicalName":"col-99"}}"""}}]}""",
    };

    [Theory]
    [InlineData("""
        {"numRecords":3,
         "minValues":{"col-1":-2,"col-2":-5000000000,"col-3":"NaN","col-4":"2024-01-02T03:04:05.123Z","col-5":"2024-01-02","col-6":"ab","col-7":-1.5,"col-8":-0.5,"col-9":false,"col-10":"2024-01-02T03:04:05.123"},
         "maxValues":{"col-1":7,"col-2":6000000000,"col-3":2.5,"col-4":"2024-01-02T03:04:05.124Z","col-5":"2024-01-03","col-6":"b","col-7":12.25,"col-8":1.5,"col-9":true},
         "nullCount":{"col-1":0,"col-2":1,"col-3":0,"col-4":0,"col-5":0,"col-6":2,"col-7":0,"col-8":0,"col-9":1,"col-99":4}}
        """)]
    [InlineData("""{"nullCount":{"col-1":1,"col-1":"x","col-2":2},"minValues":{"col-1":1},"minValues":{"col-2":5}}""")] // names given twice: the last
    [InlineData("""{"nullCount":{"col-1":1,"col-3":4},"nullCount":{"col-2":2},"maxValues":{"col-1":1},"maxValues":{"col-2":5}}""")] // a section given twice: the last only
    [InlineData("""{"nullCount":{"col-11":{"col-12":1,"col-14":{"col-15":2}},"col-11":{"col-13":3}},"maxValues":{"col-11":{"col-12":9,"col-13":"z"},"col-11":{"col-12":8}}}""")]
    [InlineData("""{"nullCount":{"col-11":5,"col-14":1},"minValues":{"col-11":5,"col-12":1},"maxValues":{"col-11":null}}""")] // a struct's own count; nested names at the top
    [InlineData("""{"nullCount":{"col-1":null,"col-2":1.5,"col-3":9223372036854775808,"col-4":-1},"minValues":[1],"maxValues":"x"}""")]
    [InlineData("""{"minValues":{"col\u002d1":3,"col-2":"5","col-3":"1","col-7":"12.345","col-7":"-0.5"},"maxValues":{"col-7":1e1,"col-8":3.5e38,"col-3":1e400,"col-1":2147483648}}""")]
    [InlineData("""{"minValues":{"col-8":1.00000005960464477539,"col-6":"\u00e9\uD83D\uDE00","col-4":"2024-01-02 03:04:05","col-5":"2024-1-2","col-10":"2024-01-02T03:04:05Z"}}""")]
    [InlineData("""{"minValues":{"col-6":"\uD800"},"maxValues":{"col-6":"a"}}""")]   // a lone surrogate: no bound, as before
    [InlineData("""{"other":{"col-1":1},"minValues":{},"maxValues":{"zzz":1,"col-1":{"a":1}}}""")]
    [InlineData("""{"numRecords":1}""")]
    [InlineData("""[]""")]
    public void Metrics_are_what_the_document_reading_made_of_them(string stats)
    {
        var files = new UniformFiles("file:///tmp/t", Table, new PartitionSpec(0, []), TimeZoneInfo.Utc);
        var (nulls, lower, upper) = files.Metrics(stats);
        var (n, lo, hi) = JsonDocumentUniformMetrics.Metrics(StructType.Parse(Table.SchemaString), stats, TimeZoneInfo.Utc);
        Assert.Equal(n, nulls);
        Assert.Equal(lo.Select(Hex), lower.Select(Hex));
        Assert.Equal(hi.Select(Hex), upper.Select(Hex));

        static (int, string) Hex((int Id, byte[] Value) b) => (b.Id, Convert.ToHexString(b.Value));
    }

    /// <summary>UniForm metrics as they were read before (a <see cref="JsonDocument"/> per file), kept as the oracle.</summary>
    private static class JsonDocumentUniformMetrics
    {
        public static ((int Id, long Value)[] Nulls, (int Id, byte[] Value)[] Lower, (int Id, byte[] Value)[] Upper) Metrics(StructType delta, string statsJson, TimeZoneInfo zone)
        {
            List<(int, long)> nulls = [];
            List<(int, byte[])> lower = [], upper = [];
            using JsonDocument doc = JsonDocument.Parse(statsJson);
            JsonElement root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return ([], [], []); // (the document reading threw here; FileStats refused such text first)
            if (root.TryGetProperty("nullCount", out JsonElement nc)) NullCounts(nc, delta, nulls);
            if (root.TryGetProperty("minValues", out JsonElement min)) Bounds(min, delta, lower, upper: false, zone);
            if (root.TryGetProperty("maxValues", out JsonElement max)) Bounds(max, delta, upper, upper: true, zone);
            return ([.. nulls], [.. lower], [.. upper]);
        }

        private static void NullCounts(JsonElement stats, StructType type, List<(int, long)> into)
        {
            if (stats.ValueKind != JsonValueKind.Object) return;
            foreach (StructField field in type.Fields)
            {
                if (!stats.TryGetProperty(field.PhysicalName, out JsonElement v)) continue;
                if (field.Type is StructType nested && v.ValueKind == JsonValueKind.Object) NullCounts(v, nested, into);
                else if (v.ValueKind == JsonValueKind.Number && v.TryGetInt64(out long n) && field.FieldId is int id) into.Add((id, n));
            }
        }

        private static void Bounds(JsonElement stats, StructType type, List<(int, byte[])> into, bool upper, TimeZoneInfo zone)
        {
            if (stats.ValueKind != JsonValueKind.Object) return;
            foreach (StructField field in type.Fields)
            {
                if (!stats.TryGetProperty(field.PhysicalName, out JsonElement v) || v.ValueKind == JsonValueKind.Null) continue;
                if (field.Type is StructType nested)
                {
                    Bounds(v, nested, into, upper, zone);
                    continue;
                }
                if (field.FieldId is int id && Bound(v, field.Type, upper, zone) is { } bytes) into.Add((id, bytes));
            }
        }

        private static byte[]? Bound(JsonElement v, DeltaType type, bool upper, TimeZoneInfo zone)
        {
            try
            {
                object? value = type switch
                {
                    DecimalType d when v.ValueKind is JsonValueKind.Number or JsonValueKind.String =>
                        Decimal(v.ValueKind == JsonValueKind.String ? v.GetString()! : v.GetRawText(), d),
                    DeltaPrimitive p => p.Name switch
                    {
                        DeltaPrimitive.String when v.ValueKind == JsonValueKind.String => v.GetString()!,
                        DeltaPrimitive.Integer or DeltaPrimitive.Short or DeltaPrimitive.Byte when v.TryGetInt32(out int i) => i,
                        DeltaPrimitive.Long when v.TryGetInt64(out long l) => l,
                        DeltaPrimitive.Float when v.ValueKind == JsonValueKind.Number && v.GetSingle() is var f && !float.IsNaN(f) => f,
                        DeltaPrimitive.Double when v.ValueKind == JsonValueKind.Number && v.GetDouble() is var x && !double.IsNaN(x) => x,
                        DeltaPrimitive.Date when v.ValueKind == JsonValueKind.String && SparkDates.TryParseDate(v.GetString(), out int days) => days,
                        DeltaPrimitive.Timestamp when v.ValueKind == JsonValueKind.String && SparkDates.TryParseTimestamp(v.GetString(), zone, historicOffsets: false, out long micros) =>
                            micros + (upper ? 999 : 0),
                        DeltaPrimitive.TimestampNtz when v.ValueKind == JsonValueKind.String && SparkDates.TryParseTimestampNtz(v.GetString(), allowZone: false, out long wall) =>
                            wall + (upper ? 999 : 0),
                        _ => null,
                    },
                    _ => null,
                };
                return value is null ? null : PartitionSummaries.SingleValue(value);
            }
            catch (Exception e) when (e is FormatException or OverflowException or InvalidOperationException)
            {
                return null;
            }
        }

        private static IcebergDecimal Decimal(ReadOnlySpan<char> text, DecimalType type) =>
            DecimalText.TryParse(text, type.Precision, type.Scale, out Int128 unscaled)
                ? new IcebergDecimal(unscaled, type.Scale)
                : throw new FormatException("not a decimal of the type");
    }
}
