using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Geo;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Schema;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// <see cref="GeoColumns"/> and the tagging in <see cref="ArrowMapping"/> over schemas built by hand: what no writer at
/// hand produces (repeated keys, annotations on other physical types, PROJJSON keys inside structs).
/// </summary>
public sealed class ParquetGeoColumnsTests
{
    private static SchemaElement Root(int children) => new() { Name = "schema", NumChildren = children };

    private static SchemaElement Leaf(string name, ParquetType type = ParquetType.ByteArray, LogicalType? logical = null) =>
        new() { Name = name, Type = type, Repetition = FieldRepetition.Optional, LogicalType = logical };

    private static SchemaElement Group(string name, int children) => new() { Name = name, Repetition = FieldRepetition.Optional, NumChildren = children };

    private static LogicalType Geometry(string? crs = null) => new(LogicalTypeKind.Geometry) { Crs = crs };

    private static Apache.Arrow.Schema Map(SchemaElement[] elements, KeyValue[]? keyValues) =>
        ArrowMapping.Map(ParquetSchemaTree.Build(elements), null, new ParquetReadOptions(), GeoColumns.Of(elements, keyValues)).Schema;

    private static string? Metadata(Field field) => field.Metadata?.GetValueOrDefault(GeoArrowWkb.MetadataKey);

    private static void AssertJson(string expected, string? actual) =>
        Assert.True(actual is not null && JsonNode.DeepEquals(JsonNode.Parse(expected), JsonNode.Parse(actual)), $"expected {expected}, got {actual}");

    private static string GeoKey(string crs) =>
        """{"version":"1.0.0","primary_column":"g","columns":{"g":{"encoding":"WKB","crs":""" + $"\"{crs}\"" + ""","geometry_types":[]}}}""";

    [Fact]
    public void TheLastOfRepeatedKeys_Counts()
    {
        SchemaElement[] elements = [Root(2), Leaf("g"), Leaf("h", logical: Geometry("projjson:p"))];
        KeyValue[] keyValues = [new("geo", GeoKey("first")), new("p", """{"n":1}"""), new("geo", GeoKey("last")), new("p", """{"n":2}""")];
        Apache.Arrow.Schema schema = Map(elements, keyValues);
        AssertJson("""{"crs":"last"}""", Metadata(schema.GetFieldByName("g")));
        AssertJson("""{"crs":{"n":2},"crs_type":"projjson"}""", Metadata(schema.GetFieldByName("h")));
    }

    [Fact]
    public void AnnotationsOnOtherPhysicalTypes_AreIgnored()
    {
        // GEOMETRY applies to BYTE_ARRAY only: on an INT32 the annotation is ignored, and so is the tag.
        Apache.Arrow.Schema schema = Map([Root(1), Leaf("g", ParquetType.Int32, Geometry())], null);
        Field g = schema.GetFieldByName("g");
        Assert.IsType<Int32Type>(g.DataType);
        Assert.Null(Metadata(g));
    }

    [Fact]
    public void ProjJsonKeys_ResolveInsideStructsAndLists()
    {
        SchemaElement list = new() { Name = "shapes", Repetition = FieldRepetition.Optional, NumChildren = 1, LogicalType = new LogicalType(LogicalTypeKind.List) };
        SchemaElement repeated = new() { Name = "list", Repetition = FieldRepetition.Repeated, NumChildren = 1 };
        SchemaElement[] elements = [Root(2), Group("place", 1), Leaf("where", logical: Geometry("projjson:p")), list, repeated, Leaf("element", logical: Geometry("projjson:p"))];
        Apache.Arrow.Schema schema = Map(elements, [new("p", """{"n":3}""")]);
        Field where = ((StructType)schema.GetFieldByName("place").DataType).Fields.Single();
        AssertJson("""{"crs":{"n":3},"crs_type":"projjson"}""", Metadata(where));
        AssertJson("""{"crs":{"n":3},"crs_type":"projjson"}""", Metadata(((ListType)schema.GetFieldByName("shapes").DataType).ValueField));
    }

    [Fact]
    public void ProjJsonKeys_TheFileLacksOrDamaged_ReadAsTheirText()
    {
        SchemaElement[] elements = [Root(2), Leaf("missing", logical: Geometry("projjson:none")), Leaf("damaged", logical: Geometry("projjson:bad"))];
        Apache.Arrow.Schema schema = Map(elements, [new("bad", "{not json")]);
        AssertJson("""{"crs":"projjson:none"}""", Metadata(schema.GetFieldByName("missing")));
        AssertJson("""{"crs":"projjson:bad"}""", Metadata(schema.GetFieldByName("damaged")));
    }

    [Fact]
    public void Geographies_NameTheirAlgorithm()
    {
        SchemaElement[] elements = [Root(2), Leaf("s", logical: new LogicalType(LogicalTypeKind.Geography)),
            Leaf("k", logical: new LogicalType(LogicalTypeKind.Geography) { Algorithm = EdgeInterpolationAlgorithm.Karney, Crs = "EPSG:4326" })];
        Apache.Arrow.Schema schema = Map(elements, null);
        AssertJson("""{"crs":"OGC:CRS84","crs_type":"authority_code","edges":"spherical"}""", Metadata(schema.GetFieldByName("s")));
        AssertJson("""{"crs":"EPSG:4326","edges":"karney"}""", Metadata(schema.GetFieldByName("k")));
    }

    [Fact]
    public void FootersWithoutGeoMetadata_HaveNone()
    {
        Assert.Null(GeoColumns.Of([Root(1), Leaf("g", logical: Geometry("srid:1"))], [new("x", "y")]));
        Assert.Null(GeoColumns.Of([Root(1), Leaf("g")], null));
        Assert.NotNull(GeoColumns.Of([Root(1), Leaf("g", logical: Geometry("projjson:p"))], [new("p", "{}")]));
    }

    [Fact]
    public void GeospatialStatistics_PairTheirBounds_AndDropTypeListsThatTellNothing()
    {
        var box = new BoundingBox(1, 2, 3, 4) { ZMin = 5, MMax = 9 }; // half pairs: left out
        ParquetGeospatialStatistics geo = ParquetMetadata.Geospatial(new GeospatialStatistics { BoundingBox = box, GeospatialTypes = [1, 1003, 1] });
        Assert.Equal(new GeoBox(1, 2, 3, 4), geo.BoundingBox);
        Assert.Equal([new WkbType(WkbShape.Point), new WkbType(WkbShape.Polygon, HasZ: true)], geo.Types);
        Assert.Empty(ParquetMetadata.Geospatial(new GeospatialStatistics { GeospatialTypes = [1, 99] }).Types);
        Assert.Empty(ParquetMetadata.Geospatial(new GeospatialStatistics { GeospatialTypes = [4001] }).Types);
        Assert.Empty(ParquetMetadata.Geospatial(new GeospatialStatistics()).Types);
        Assert.Null(ParquetMetadata.Geospatial(new GeospatialStatistics()).BoundingBox);
        var full = new BoundingBox(1, 2, 3, 4) { ZMin = 5, ZMax = 6, MMin = 7, MMax = 8 };
        Assert.Equal(new GeoBox(1, 2, 3, 4, 5, 6, 7, 8), ParquetMetadata.Geospatial(new GeospatialStatistics { BoundingBox = full }).BoundingBox);
    }
}
