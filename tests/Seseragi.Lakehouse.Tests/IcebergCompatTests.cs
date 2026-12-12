using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// IcebergCompat's rules on their own (the writer side of UniForm), as Delta Spark 4.4 states them in
/// <c>IcebergCompat.scala</c> and <c>DeltaColumnDefaults.scala</c>; the table-level behavior is tested through the
/// Delta API (DeltaIcebergCompatTests).
/// </summary>
public class IcebergCompatTests
{
    private const string Schema = """{"type":"struct","fields":[{"name":"id","type":"integer","nullable":true,"metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"col-1","delta.columnMapping.nested.ids":{}}}]}""";

    private static ProtocolAction Protocol(params string[] features) => new()
    {
        MinReaderVersion = 3, MinWriterVersion = 7, ReaderFeatures = ["columnMapping", .. features.Where(TableFeatures.IsReaderWriterFeature)],
        WriterFeatures = ["columnMapping", .. features],
    };

    private static MetadataAction Metadata(Dictionary<string, string> configuration) => new()
    {
        Id = "t", SchemaString = Schema,
        Configuration = new Dictionary<string, string>(configuration) { ["delta.columnMapping.mode"] = "name", ["delta.columnMapping.maxColumnId"] = "1" },
    };

    private static readonly Dictionary<string, string> UniformV2 = new()
    {
        ["delta.enableIcebergCompatV2"] = "true", ["delta.universalFormat.enabledFormats"] = "iceberg",
    };

    [Fact]
    public void ACatalogManagedTable_WithUniformIcebergV2_IsNotWritten_ButV3Is()
    {
        var e = Assert.Throws<DeltaException>(() =>
            TableFeatures.EnsureWritable(Protocol("icebergCompatV2", "catalogManaged"), Metadata(UniformV2)));
        Assert.Contains("managed by its catalog", e.Message);
        Assert.Contains("IcebergCompatV3 only", e.Message);
        // V3: the kernel converts its Iceberg metadata with each catalog commit.
        TableFeatures.EnsureWritable(Protocol("icebergCompatV3", "catalogManaged"),
            Metadata(new() { ["delta.enableIcebergCompatV3"] = "true", ["delta.universalFormat.enabledFormats"] = "iceberg" }));
        // Without UniForm Iceberg (compat alone) it is written, and so is a table no catalog manages.
        TableFeatures.EnsureWritable(Protocol("icebergCompatV2", "catalogManaged"), Metadata(new() { ["delta.enableIcebergCompatV2"] = "true" }));
        TableFeatures.EnsureWritable(Protocol("icebergCompatV2"), Metadata(UniformV2));
    }

    [Fact]
    public void ATableWithCompatV1On_IsNotWritten_ButTheFeatureAloneIsFine()
    {
        var e = Assert.Throws<DeltaException>(() =>
            TableFeatures.EnsureWritable(Protocol("icebergCompatV1"), Metadata(new() { ["delta.enableIcebergCompatV1"] = "true" })));
        Assert.Contains("UpgradeUniform", e.Message);
        // A table upgraded from version 1 lists the feature with the property off (as Spark leaves it).
        TableFeatures.EnsureWritable(Protocol("icebergCompatV1", "icebergCompatV2"),
            Metadata(new(UniformV2) { ["delta.enableIcebergCompatV1"] = "false" }));
    }

    [Fact]
    public void EveryAddedFile_NeedsItsRowCount()
    {
        ProtocolAction protocol = Protocol("icebergCompatV2");
        MetadataAction metadata = Metadata(UniformV2);
        IcebergCompat.Check(protocol, metadata, null, [new AddAction { Path = "a", Stats = """{"numRecords":3,"minValues":{}}""" }], "WRITE");
        IcebergCompat.Check(protocol, metadata, null, [new AddAction { Path = "a", Stats = """{"minValues":{"n":{"numRecords":1}},"numRecords":0}""" }], "WRITE");
        foreach (string? stats in new[] { null, "{}", """{"minValues":{"numRecords":3}}""", """{"numRecords":null}""", "not json" })
        {
            var e = Assert.Throws<DeltaException>(() =>
                IcebergCompat.Check(protocol, metadata, null, [new AddAction { Path = "a", Stats = stats }], "WRITE"));
            Assert.Contains("numRecords", e.Message);
        }
        // A removed file needs none.
        IcebergCompat.Check(protocol, metadata, null, [new RemoveAction { Path = "a" }], "DELETE");
    }

    [Fact]
    public void TheFeatures_TheVersionNeeds_MustBeInTheProtocol()
    {
        var e = Assert.Throws<DeltaException>(() => IcebergCompat.Check(Protocol(), Metadata(UniformV2), null, [], "WRITE"));
        Assert.Contains("'icebergCompatV2'", e.Message);
        e = Assert.Throws<DeltaException>(() => IcebergCompat.Check(
            Protocol("icebergCompatV3"), Metadata(new() { ["delta.enableIcebergCompatV3"] = "true", ["delta.enableRowTracking"] = "true" }), null, [], "WRITE"));
        Assert.Contains("'rowTracking'", e.Message);
    }

    [Fact]
    public void ForNewTable_SetsWhatIsMissing_AndRefusesWhatIsWrong()
    {
        IReadOnlyDictionary<string, string> v3 = IcebergCompat.ForNewTable(new Dictionary<string, string> { ["delta.enableIcebergCompatV3"] = "true" });
        Assert.Equal("name", v3["delta.columnMapping.mode"]);
        Assert.Equal("true", v3["delta.enableRowTracking"]);
        Assert.Equal("true", v3["delta.universalFormat.iceberg.atomicConversion.supported"]);
        // Mapping by id stays (IcebergCompat takes either); a replaced table's own atomic value is kept.
        IReadOnlyDictionary<string, string> kept = IcebergCompat.ForNewTable(
            new Dictionary<string, string> { ["delta.enableIcebergCompatV2"] = "true", ["delta.columnMapping.mode"] = "id" },
            new Dictionary<string, string> { ["delta.universalFormat.iceberg.atomicConversion.supported"] = "false" });
        Assert.Equal("id", kept["delta.columnMapping.mode"]);
        Assert.Equal("false", kept["delta.universalFormat.iceberg.atomicConversion.supported"]);
        Assert.False(kept.ContainsKey("delta.enableRowTracking"));
        // Without a compat version nothing changes.
        var plain = new Dictionary<string, string> { ["a"] = "b" };
        Assert.Same(plain, IcebergCompat.ForNewTable(plain));

        Assert.Contains("delta.enableRowTracking = true", Assert.Throws<DeltaException>(() => IcebergCompat.ForNewTable(
            new Dictionary<string, string> { ["delta.enableIcebergCompatV3"] = "true", ["delta.enableRowTracking"] = "false" })).Message);
        Assert.Contains("delta.columnMapping.mode = name", Assert.Throws<DeltaException>(() => IcebergCompat.ForNewTable(
            new Dictionary<string, string> { ["delta.enableIcebergCompatV2"] = "true", ["delta.columnMapping.mode"] = "none" })).Message);
    }

    [Theory]
    [InlineData("'x'", "string", true)]
    [InlineData("\"x\"", "string", true)]
    [InlineData("x", "string", false)]
    [InlineData("concat('a', 'b')", "string", false)]
    [InlineData("42", "integer", true)]
    [InlineData("-3", "short", true)]
    [InlineData("4.5", "integer", false)]
    [InlineData("9000000000L", "long", true)]
    [InlineData("9000000000", "long", true)]
    [InlineData("1.5", "double", true)]
    [InlineData("1.25", "decimal(10,2)", true)]
    [InlineData("true", "boolean", true)]
    [InlineData("not_a_boolean", "boolean", true)] // Spark parses with Java's Boolean.valueOf, which never fails
    [InlineData("'2024-01-02'", "date", true)]
    [InlineData("2024-01-02", "date", false)]
    [InlineData("current_date()", "date", false)]
    [InlineData("'2024-01-02 03:04:05'", "timestamp_ntz", true)]
    [InlineData("'2024-01-02T03:04:05Z'", "timestamp", true)]
    [InlineData("X'0102'", "binary", true)]
    [InlineData("'ab'", "binary", true)]
    [InlineData("ab", "binary", false)]
    [InlineData("unhex('01')", "binary", false)]
    public void ColumnDefaults_AreLiterals_AsDeltaJudgesThem(string text, string type, bool literal)
    {
        DeltaType parsed = StructType.Parse($$$"""{"type":"struct","fields":[{"name":"c","type":"{{{type}}}","nullable":true,"metadata":{}}]}""").Fields[0].Type;
        Assert.Equal(literal, IcebergCompat.IsLiteral(text, parsed));
    }
}
