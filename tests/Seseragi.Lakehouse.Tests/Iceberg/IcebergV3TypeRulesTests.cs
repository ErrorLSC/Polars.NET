using System.Text;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Xunit;

namespace Seseragi.Lakehouse.Tests.Iceberg;

/// <summary>
/// The rules of format version 3's types: which schemas a version 2 table refuses (Java: "Invalid schema for v2"),
/// geometry and geography types between Iceberg's names and GeoArrow's metadata, and the Avro schemas of their data
/// files as Spark 4.1 (variants) and Iceberg's Java API (nanosecond timestamps) write them.
/// </summary>
public sealed class IcebergV3TypeRulesTests
{
    private static IcebergSchema Schema(string json) => MetadataParser.ParseSchema(Encoding.UTF8.GetBytes(json));

    [Theory]
    [InlineData("timestamp_ns", "ts")]
    [InlineData("timestamptz_ns", "ts")]
    [InlineData("variant", "ts")]
    [InlineData("unknown", "ts")]
    [InlineData("geometry(OGC:CRS84)", "ts")]
    [InlineData("geography(OGC:CRS84, spherical)", "ts")]
    public void A_version_2_schema_refuses_each_type_of_version_3(string type, string column)
    {
        IcebergSchema schema = Schema($$"""{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"int"},{"id":2,"name":"{{column}}","required":false,"type":"{{type}}"}]}""");
        Assert.Equal(3, FormatVersionTypes.Needs(schema.Struct));
        FormatVersionTypes.Check(schema.Struct, 3, "t");
        string message = Assert.Throws<IcebergException>(() => FormatVersionTypes.Check(schema.Struct, 2, "at /t")).Message;
        Assert.StartsWith($"The column '{column}' is of type {type}, which tables of format version 3 have; the table at /t is of version 2", message);
        Assert.Equal(type.EndsWith("_ns", StringComparison.Ordinal), message.Contains("cast the column to microseconds", StringComparison.Ordinal));
    }

    [Fact]
    public void Types_inside_structs_lists_and_maps_are_found_by_their_path()
    {
        IcebergSchema schema = Schema("""
            {"type":"struct","schema-id":0,"fields":[
              {"id":1,"name":"s","required":false,"type":{"type":"struct","fields":[{"id":4,"name":"a","required":false,"type":"int"}]}},
              {"id":2,"name":"l","required":false,"type":{"type":"list","element-id":5,"element":"string","element-required":false}},
              {"id":3,"name":"m","required":false,"type":{"type":"map","key-id":6,"key":"string","value-id":7,"value":{"type":"list","element-id":8,"element":"variant","element-required":false},"value-required":false}}]}
            """);
        Assert.Contains("The column 'm.value.element' is of type variant", Assert.Throws<IcebergException>(() => FormatVersionTypes.Check(schema.Struct, 2, "t")).Message);
        IcebergSchema plain = Schema("""{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"s","required":false,"type":{"type":"struct","fields":[{"id":2,"name":"t","required":false,"type":"timestamptz"}]}}]}""");
        Assert.Equal(1, FormatVersionTypes.Needs(plain.Struct));
        FormatVersionTypes.Check(plain.Struct, 2, "t");
    }

    [Theory]
    [InlineData(null, "geometry", null)]
    [InlineData("""{}""", "geometry", null)]
    [InlineData("""{"crs":"OGC:CRS84"}""", "geometry(OGC:CRS84)", null)]
    [InlineData("""{"crs":"4326","crs_type":"srid"}""", "geometry(srid:4326)", null)]
    [InlineData("""{"crs":"srid:4326","crs_type":"srid"}""", "geometry(srid:4326)", null)]
    [InlineData("""{"crs":"EPSG:3857","crs_type":"authority_code"}""", "geometry(EPSG:3857)", null)]
    [InlineData("""{"edges":"planar"}""", "geometry", null)]
    [InlineData("""{"edges":"spherical"}""", "geography", "spherical")]
    [InlineData("""{"crs":"OGC:CRS84","edges":"Vincenty"}""", "geography(OGC:CRS84, vincenty)", "vincenty")]
    public void GeoArrow_metadata_names_the_Iceberg_type(string? metadata, string type, string? algorithm)
    {
        IcebergPrimitive p = IcebergGeo.OfExtension(metadata, "g");
        Assert.Equal(type, p.ToString());
        Assert.Equal(algorithm, p.Algorithm);
    }

    [Theory]
    [InlineData("""{"crs":{"type":"GeographicCRS"}}""", "PROJJSON object")]
    [InlineData("""{"edges":"geodesic"}""", "none of Iceberg's geography algorithms")]
    [InlineData("""[1]""", "cannot be read")]
    public void GeoArrow_metadata_without_an_Iceberg_type_is_refused(string metadata, string reason)
    {
        Assert.Contains(reason, Assert.Throws<IcebergException>(() => IcebergGeo.OfExtension(metadata, "g")).Message);
    }

    [Fact]
    public void Types_carry_their_CRS_and_edges_into_GeoArrow_metadata_with_Iceberg_defaults()
    {
        Assert.Equal("""{"crs":"OGC:CRS84","crs_type":"authority_code"}""", IcebergGeo.ExtensionMetadata(new IcebergPrimitive(PrimitiveKind.Geometry)));
        Assert.Equal("""{"crs":"OGC:CRS84","crs_type":"authority_code","edges":"spherical"}""", IcebergGeo.ExtensionMetadata(new IcebergPrimitive(PrimitiveKind.Geography)));
        Assert.Equal("""{"crs":"4326","crs_type":"srid","edges":"karney"}""",
            IcebergGeo.ExtensionMetadata(new IcebergPrimitive(PrimitiveKind.Geography, Crs: "srid:4326", Algorithm: "karney")));
        Assert.Equal("""{"crs":"EPSG:3857"}""", IcebergGeo.ExtensionMetadata(new IcebergPrimitive(PrimitiveKind.Geometry, Crs: "EPSG:3857")));
        // As Java writes a new column's type (geometry(OGC:CRS84), geography(OGC:CRS84, spherical)).
        IcebergType written = IcebergGeo.WithDefaults(new IcebergList(1, false, new IcebergPrimitive(PrimitiveKind.Geography)));
        Assert.Equal("geography(OGC:CRS84, spherical)", ((IcebergList)written).Element.ToString());
        Assert.Contains("PROJJSON definition", Assert.Throws<IcebergException>(() =>
            IcebergGeo.CheckWritable(new([new(1, "g", false, new IcebergPrimitive(PrimitiveKind.Geometry, Crs: "projjson:crs_prop"))]))).Message);
    }

    [Theory]
    [InlineData(false, null, null, "OGC:CRS84", null, true)]           // no CRS named: the table's
    [InlineData(false, "ogc:crs84", null, "OGC:CRS84", null, true)]    // CRS names compare without case
    [InlineData(false, "EPSG:3857", null, "OGC:CRS84", null, false)]
    [InlineData(false, "OGC:CRS84", null, null, null, true)]           // a table's CRS not named is OGC:CRS84
    [InlineData(true, null, "spherical", null, null, true)]            // a table's edges not named are spherical
    [InlineData(true, null, "vincenty", "OGC:CRS84", "spherical", false)]
    public void Values_fit_a_column_of_their_kind_CRS_and_edges(bool geography, string? dataCrs, string? dataAlgorithm, string? tableCrs, string? tableAlgorithm, bool fits)
    {
        PrimitiveKind kind = geography ? PrimitiveKind.Geography : PrimitiveKind.Geometry;
        Assert.Equal(fits, IcebergGeo.Fits(new IcebergPrimitive(kind, Crs: dataCrs, Algorithm: dataAlgorithm), new IcebergPrimitive(kind, Crs: tableCrs, Algorithm: tableAlgorithm)));
        Assert.False(IcebergGeo.Fits(new IcebergPrimitive(PrimitiveKind.Geometry), new IcebergPrimitive(PrimitiveKind.Geography)));
    }

    [Theory]
    // Spark 4.1's Avro data file of a table (id int, v variant) on format version 3 (probe1, table va).
    [InlineData("""{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"int"},{"id":2,"name":"v","required":true,"type":"variant"}]}""",
        """{"type":"record","name":"table","fields":[{"name":"id","type":"int","field-id":1},{"name":"v","type":{"type":"record","name":"r2","fields":[{"name":"metadata","type":"bytes"},{"name":"value","type":"bytes"}],"logicalType":"variant"},"field-id":2}]}""")]
    // The Java API's Avro data file of (id int, ts timestamp_ns, tz timestamptz_ns) (probe2, table nsu).
    [InlineData("""{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"int"},{"id":2,"name":"ts","required":false,"type":"timestamp_ns"},{"id":3,"name":"tz","required":false,"type":"timestamptz_ns"}]}""",
        """{"type":"record","name":"table","fields":[{"name":"id","type":"int","field-id":1},{"name":"ts","type":["null",{"type":"long","logicalType":"timestamp-nanos","adjust-to-utc":false}],"default":null,"field-id":2},{"name":"tz","type":["null",{"type":"long","logicalType":"timestamp-nanos","adjust-to-utc":true}],"default":null,"field-id":3}]}""")]
    public void Avro_data_files_of_version_3_types_have_the_schema_Spark_and_Java_write(string table, string avro)
    {
        Assert.Equal(AvroSchema.Parse(avro).ToJson(), IcebergAvroSchema.Of(Schema(table)).ToJson());
    }
}
