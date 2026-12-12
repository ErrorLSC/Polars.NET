using System.Buffers.Binary;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Geo;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// GEOMETRY and GEOGRAPHY columns, and the WKB columns of GeoParquet's <c>geo</c> key, read as <c>geoarrow.wkb</c>
/// binaries with the CRS and edges in the extension metadata, mapped as Arrow C++ (pyarrow 26) maps them; the
/// annotation's parameters in <see cref="ParquetSchemaElement.Geo"/>. Fixtures: parquet-testing's geospatial files,
/// <c>TestData/parquet/geo</c> (made by <c>geo_fixtures.py</c> with pyarrow and DuckDB, <c>geo_spark.py</c> with Spark 4.2).
/// </summary>
public sealed class ParquetGeoTests
{
    private const string Crs84 = """{"crs":"OGC:CRS84","crs_type":"authority_code"}""";
    private const string Crs84Spherical = """{"crs":"OGC:CRS84","crs_type":"authority_code","edges":"spherical"}""";

    private static string Apache(string name) => Path.Combine("apache", "data", "geospatial", name);

    private static string Geo(string name) => Path.Combine("geo", name);

    private static Apache.Arrow.Schema Schema(string fixture, ParquetReadOptions? options = null)
    {
        using var file = ParquetFile.Open(ParquetFixtures.FullPath(fixture));
        using var reader = file.OpenReader(options);
        return reader.Schema;
    }

    /// <summary>The extension name and metadata of a field, or nulls.</summary>
    private static (string? Name, string? Metadata) Extension(Field field) =>
        (field.Metadata?.GetValueOrDefault(GeoArrowWkb.NameKey), field.Metadata?.GetValueOrDefault(GeoArrowWkb.MetadataKey));

    private static void AssertTag(string expectedJson, Field field)
    {
        var (name, metadata) = Extension(field);
        Assert.Equal(GeoArrowWkb.ExtensionName, name);
        Assert.NotNull(metadata);
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(expectedJson), JsonNode.Parse(metadata)), $"{field.Name}: expected {expectedJson}, got {metadata}");
    }

    private static void AssertUntagged(Field field) => Assert.Equal((null, null), Extension(field));

    public static TheoryData<string, string, string> NativeFixtures => new()
    {
        { Apache("crs-default.parquet"), "geometry", Crs84 },
        { Apache("crs-geography.parquet"), "geography", Crs84Spherical },
        { Apache("crs-srid.parquet"), "geometry", """{"crs":"5070","crs_type":"srid"}""" },
        { Apache("geospatial.parquet"), "geometry", Crs84 },
        { Apache("geospatial-with-nan.parquet"), "geometry", Crs84 },
        { Apache("geography-points.parquet"), "geometry", Crs84Spherical },
        { Apache("geography-lines.parquet"), "geometry", Crs84Spherical },
        { Apache("geography-polygons.parquet"), "geometry", Crs84Spherical },
        // pyarrow writes an SRID without the prefix: a plain string
        { Geo("nested_geometry.parquet"), "shapes", """{"crs":"5070"}""" },
        // Spark writes "SRID:0": the prefix read in any case (Arrow C++ keeps the text as a string)
        { Geo("spark_geometry_srid0.parquet"), "g", """{"crs":"0","crs_type":"srid"}""" },
        // Spark names OGC:CRS84 itself: a string, as Arrow C++ maps it
        { Geo("spark_geography.parquet"), "g", """{"crs":"OGC:CRS84","edges":"spherical"}""" },
    };

    [Theory]
    [MemberData(nameof(NativeFixtures))]
    public void GeospatialColumns_AreTaggedGeoArrowWkb_WithTheirCrsAndEdges(string fixture, string column, string expected)
    {
        foreach (bool views in (bool[])[true, false])
        {
            Field field = Schema(fixture, new ParquetReadOptions { ViewTypes = views }).GetFieldByName(column);
            Field leaf = field.DataType is ListType list ? list.ValueField : field;
            Assert.IsType(views ? typeof(BinaryViewType) : typeof(BinaryType), leaf.DataType);
            AssertTag(expected, leaf);
            if (field != leaf) AssertUntagged(field); // the list itself is no geometry
        }
    }

    [Fact]
    public void OtherColumns_AreNotTagged()
    {
        Apache.Arrow.Schema schema = Schema(Apache("geospatial.parquet"));
        AssertUntagged(schema.GetFieldByName("group"));
        AssertUntagged(schema.GetFieldByName("wkt"));
        AssertUntagged(Schema(Geo("plain_binary.parquet")).GetFieldByName("g"));
        AssertUntagged(Schema(Geo("nested_geometry.parquet")).GetFieldByName("place"));
    }

    [Fact]
    public void ProjJsonKeys_ResolveThroughTheFileMetadata_OverTheStoredSchemasHint()
    {
        // The writer stored {"crs": "projjson:projjson_epsg_5070"} in ARROW:schema: the logical type wins, its key resolved.
        using var file = ParquetFile.Open(ParquetFixtures.FullPath(Apache("crs-projjson.parquet")));
        string projJson = file.Metadata.KeyValueMetadata.Single(kv => kv.Key == "projjson_epsg_5070").Value!;
        using var reader = file.OpenReader();
        AssertTag($$"""{"crs":{{projJson}},"crs_type":"projjson"}""", reader.Schema.GetFieldByName("geometry"));
    }

    [Fact]
    public void InlineProjJson_IsAnObject()
    {
        using var file = ParquetFile.Open(ParquetFixtures.FullPath(Apache("crs-arbitrary-value.parquet")));
        string crs = file.Metadata.Schema.Single(e => e.Name == "geometry").Geo!.Crs!;
        Assert.StartsWith("{", crs, StringComparison.Ordinal);
        using var reader = file.OpenReader();
        AssertTag($$"""{"crs":{{crs}}}""", reader.Schema.GetFieldByName("geometry"));
    }

    [Fact]
    public void NestedGeometries_AreTagged_InListsAndStructs()
    {
        Apache.Arrow.Schema schema = Schema(Geo("nested_geometry.parquet"));
        var place = (StructType)schema.GetFieldByName("place").DataType;
        AssertTag("""{"crs":"5070"}""", place.Fields.Single(f => f.Name == "where"));
        AssertUntagged(place.Fields.Single(f => f.Name == "id"));
        AssertTag("""{"crs":"5070"}""", ((ListType)schema.GetFieldByName("shapes").DataType).ValueField);
    }

    [Fact]
    public void SchemaElements_ExposeTheAnnotation()
    {
        ParquetSchemaElement Element(string fixture, string name)
        {
            using var file = ParquetFile.Open(ParquetFixtures.FullPath(fixture));
            return file.Metadata.Schema.Single(e => e.Name == name);
        }

        Assert.Equal(new ParquetGeoType(false, null, null), Element(Apache("crs-default.parquet"), "geometry").Geo);
        Assert.Equal(new ParquetGeoType(false, "srid:5070", null), Element(Apache("crs-srid.parquet"), "geometry").Geo);
        Assert.Equal(new ParquetGeoType(false, "projjson:projjson_epsg_5070", null), Element(Apache("crs-projjson.parquet"), "geometry").Geo);
        Assert.Equal(new ParquetGeoType(true, null, ParquetEdgeInterpolation.Spherical), Element(Apache("crs-geography.parquet"), "geography").Geo);
        Assert.Equal(new ParquetGeoType(true, "OGC:CRS84", ParquetEdgeInterpolation.Spherical), Element(Geo("spark_geography.parquet"), "g").Geo);
        Assert.Equal("GEOMETRY", Element(Apache("crs-default.parquet"), "geometry").Annotation);
        Assert.Null(Element(Apache("crs-default.parquet"), "wkt").Geo);
    }

    // ---- GeoParquet's "geo" key -------------------------------------------------------------------------------------

    [Fact]
    public void GeoParquetWkbColumns_AreTagged_DuckDbDefault()
    {
        Apache.Arrow.Schema schema = Schema(Geo("duckdb_geoparquet_v1.parquet"));
        AssertTag(Crs84, schema.GetFieldByName("geom")); // crs absent: OGC:CRS84 (DuckDB reads GEOMETRY('OGC:CRS84'))
        AssertUntagged(schema.GetFieldByName("i"));
    }

    [Fact]
    public void GeoParquetColumns_MapCrsAndEdges_AndSkipOtherEncodings()
    {
        using var file = ParquetFile.Open(ParquetFixtures.FullPath(Geo("geoparquet_1_1.parquet")));
        using var reader = file.OpenReader();
        Apache.Arrow.Schema schema = reader.Schema;
        AssertTag("""{"edges":"spherical"}""", schema.GetFieldByName("g")); // crs null: not known
        AssertTag("""
            {"crs":{"type":"GeographicCRS","name":"WGS 84","id":{"authority":"EPSG","code":4326}},"crs_type":"projjson"}
            """, schema.GetFieldByName("h"));
        AssertUntagged(schema.GetFieldByName("p")); // the "point" encoding: a struct, no WKB
        AssertUntagged(schema.GetFieldByName("k")); // a binary the key gives another encoding
        AssertTag("""{"crs":"EPSG:3857"}""", schema.GetFieldByName("after")); // after a nested column; "wkb" in any case
        AssertUntagged(schema.GetFieldByName("s"));
        Assert.Null(file.Metadata.Schema.Single(e => e.Name == "g").Geo); // no annotation of its own
    }

    [Fact]
    public void GeoParquetColumns_StayStrings_UnderBinaryAsString()
    {
        Field g = Schema(Geo("geoparquet_single.parquet"), new ParquetReadOptions { BinaryAsString = true }).GetFieldByName("g");
        Assert.IsType<StringViewType>(g.DataType);
        AssertUntagged(g);
        // An annotated column stays a binary.
        Field geometry = Schema(Apache("crs-default.parquet"), new ParquetReadOptions { BinaryAsString = true }).GetFieldByName("geometry");
        Assert.IsType<BinaryViewType>(geometry.DataType);
        AssertTag(Crs84, geometry);
    }

    [Fact]
    public void DamagedGeoParquetMetadata_TagsNothing() => AssertUntagged(Schema(Geo("geoparquet_damaged.parquet")).GetFieldByName("g"));

    [Fact]
    public void TheLogicalType_WinsOverTheGeoKey() =>
        AssertTag("""{"crs":"5070"}""", Schema(Geo("logical_and_geoparquet.parquet")).GetFieldByName("g")); // the key says crs null

    [Fact]
    public void FootersOfOneSchema_ShareAShape_OnlyWhenTheirGeoMetadataAgrees()
    {
        var interner = new Kaminari.Seseragi.Files.Parquet.Schema.FooterInterner();
        FileMetaData Parse(string name)
        {
            byte[] file = File.ReadAllBytes(ParquetFixtures.FullPath(Geo(name)));
            var (offset, length) = ParquetMetadata.FooterRange(file, file.Length, name);
            return FileMetaData.Parse(file.AsSpan((int)offset, length).ToArray(), interner);
        }

        FileMetaData plain = Parse("plain_binary.parquet"), damaged = Parse("geoparquet_damaged.parquet"), single = Parse("geoparquet_single.parquet");
        Assert.Same(plain.Schema, single.Schema);
        Assert.Same(plain.Shape, damaged.Shape); // a geo key that says nothing reads as none
        Assert.NotSame(plain.Shape, single.Shape);
        AssertUntagged(plain.Shape!.Mapping(new ParquetReadOptions()).Schema.GetFieldByName("g"));
        AssertTag(Crs84, single.Shape!.Mapping(new ParquetReadOptions()).Schema.GetFieldByName("g"));
        Assert.Same(single.Shape, Parse("geoparquet_single.parquet").Shape);
    }

    [Fact]
    public void Datasets_CarryTheTags_InTheirSchemaAndBatches()
    {
        var store = new MemoryFileStore();
        store.Add("d/a.parquet", File.ReadAllBytes(ParquetFixtures.FullPath(Geo("geoparquet_1_1.parquet"))));
        store.Add("d/b.parquet", File.ReadAllBytes(ParquetFixtures.FullPath(Geo("geoparquet_1_1.parquet"))));
        using ParquetDataset dataset = ParquetDataset.Open("d/", new ParquetDatasetOptions { Store = store });
        AssertTag("""{"edges":"spherical"}""", dataset.Schema.GetFieldByName("g"));
        using var reader = dataset.OpenReader();
        int rows = 0;
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch)
            {
                rows += batch.Length;
                AssertTag("""{"edges":"spherical"}""", batch.Schema.GetFieldByName("g"));
                AssertUntagged(batch.Schema.GetFieldByName("s"));
            }
        }
        Assert.Equal(6, rows);
    }

    // ---- statistics (G2) ------------------------------------------------------------------------------------------

    /// <summary>The statistics pyarrow 26 reads (geo_stats.json, made by geo_stats_oracle.py): file → row groups → path → stats.</summary>
    private static readonly Lazy<JsonDocument> Oracle = new(() => JsonDocument.Parse(File.ReadAllBytes(ParquetFixtures.FullPath(Geo("geo_stats.json")))));

    public static TheoryData<string> OracleFiles => [.. Oracle.Value.RootElement.EnumerateObject().Select(static p => p.Name)];

    [Theory]
    [MemberData(nameof(OracleFiles))]
    public void Statistics_AreWhatPyarrowReads(string fixture)
    {
        using var file = ParquetFile.Open(ParquetFixtures.FullPath(fixture));
        JsonElement[] groups = [.. Oracle.Value.RootElement.GetProperty(fixture).EnumerateArray()];
        Assert.Equal(groups.Length, file.Metadata.RowGroups.Count);
        int compared = 0;
        for (int g = 0; g < groups.Length; g++)
        {
            foreach (ParquetColumnChunk chunk in file.Metadata.RowGroups[g].Columns)
            {
                if (!groups[g].TryGetProperty(string.Join('.', chunk.Path), out JsonElement expected))
                {
                    Assert.Null(chunk.Geospatial);
                    continue;
                }
                ParquetGeospatialStatistics geo = Assert.IsType<ParquetGeospatialStatistics>(chunk.Geospatial);
                JsonElement box = expected.GetProperty("bbox");
                if (box.ValueKind == JsonValueKind.Null) Assert.Null(geo.BoundingBox);
                else
                {
                    double?[] b = [.. box.EnumerateArray().Select(static v => v.ValueKind == JsonValueKind.Null ? (double?)null : v.GetDouble())];
                    Assert.Equal(new GeoBox(b[0]!.Value, b[1]!.Value, b[2]!.Value, b[3]!.Value, b[4], b[5], b[6], b[7]), geo.BoundingBox);
                }
                JsonElement types = expected.GetProperty("types");
                Assert.Equal(types.ValueKind == JsonValueKind.Null ? [] : types.EnumerateArray().Select(static t => t.GetInt32()).ToArray(),
                    geo.Types.Select(static t => t.Code).ToArray());
                compared++;
            }
        }
        Assert.True(compared >= groups.Length);
    }

    public static TheoryData<string, string> PlanarColumns => new()
    {
        { Apache("crs-default.parquet"), "geometry" },
        { Apache("crs-srid.parquet"), "geometry" },
        { Apache("crs-projjson.parquet"), "geometry" },
        { Apache("crs-arbitrary-value.parquet"), "geometry" },
        { Apache("geospatial.parquet"), "geometry" },
        { Apache("geospatial-with-nan.parquet"), "geometry" },
        { Geo("spark_geometry_srid0.parquet"), "g" },
        { Geo("logical_and_geoparquet.parquet"), "g" },
        { Geo("nested_geometry.parquet"), "shapes" },
        { Geo("nested_geometry.parquet"), "place" },
        { Geo("row_groups.parquet"), "g" },
    };

    /// <summary>The geometries of a column read whole: a binary column, a list's values, a struct's binary field.</summary>
    private static IArrowArray Geometries(IArrowArray column) => column switch
    {
        ListArray list => list.Values,
        StructArray s => s.Fields.Single(f => f is BinaryViewArray),
        _ => column,
    };

    [Theory]
    [MemberData(nameof(PlanarColumns))]
    public void TheKernel_RecomputesTheStoredStatistics(string fixture, string column)
    {
        // GEOMETRY bounds are the vertices' (a GEOGRAPHY's would need edges on the sphere: not compared).
        using var file = ParquetFile.Open(ParquetFixtures.FullPath(fixture));
        for (int g = 0; g < file.Metadata.RowGroups.Count; g++)
        {
            ParquetGeospatialStatistics? stored = file.Metadata.RowGroups[g].Columns.Single(c => c.Path[0] == column && c.Geospatial is not null).Geospatial;
            var bounds = new GeoBoundsBuilder();
            using var reader = file.OpenReader(new ParquetReadOptions { RowGroups = [g], Columns = [column] });
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch) bounds.Add(WkbBounds.Of(Geometries(batch.Column(0))));
            }
            Assert.NotNull(stored);
            Assert.Equal(stored.BoundingBox, bounds.Box);
            if (stored.Types.Count > 0) Assert.Equal(stored.Types, bounds.Types);
        }
    }

    /// <summary>The points of each row group of a POINT column (WKB in either byte order).</summary>
    private static List<(double X, double Y)>[] Points(ParquetFile file, string column)
    {
        var groups = new List<(double, double)>[file.Metadata.RowGroups.Count];
        for (int g = 0; g < groups.Length; g++)
        {
            groups[g] = [];
            using var reader = file.OpenReader(new ParquetReadOptions { RowGroups = [g], Columns = [column] });
            foreach (RecordBatch batch in reader.ReadBatches())
            {
                using (batch)
                {
                    var values = (BinaryViewArray)batch.Column(0);
                    for (int i = 0; i < values.Length; i++)
                    {
                        if (values.IsNull(i)) continue;
                        ReadOnlySpan<byte> wkb = values.GetBytes(i);
                        Assert.Equal(21, wkb.Length);
                        groups[g].Add((Read(wkb, 5), Read(wkb, 13)));
                    }
                }
            }
        }
        return groups;

        static double Read(ReadOnlySpan<byte> wkb, int at) =>
            wkb[0] == 1 ? BinaryPrimitives.ReadDoubleLittleEndian(wkb[at..]) : BinaryPrimitives.ReadDoubleBigEndian(wkb[at..]);
    }

    [Fact]
    public void RowGroupsIntersecting_KeepsEveryGroupWithAPointInside_AndPrunesTheRest()
    {
        // 500 points over the sphere in 50 row groups, some boxes wrapping around the antimeridian.
        using var file = ParquetFile.Open(ParquetFixtures.FullPath(Apache("geography-points.parquet")));
        List<(double X, double Y)>[] points = Points(file, "geometry");
        var random = new Random(20261129);
        int pruned = 0, wrappingQueries = 0;
        for (int q = 0; q < 2000; q++)
        {
            double x1 = random.Next(-180, 181), x2 = random.Next(-180, 181), y1 = random.Next(-90, 91), y2 = random.Next(-90, 91);
            var query = new GeoBox(x1, x2, Math.Min(y1, y2), Math.Max(y1, y2)); // wraps when x1 > x2
            wrappingQueries += query.WrapsX ? 1 : 0;
            int[] kept = file.Metadata.RowGroupsIntersecting("geometry", query);
            Assert.Equal(kept.Order(), kept);
            for (int g = 0; g < points.Length; g++)
            {
                bool inside = points[g].Any(p => (query.WrapsX ? p.X >= query.XMin || p.X <= query.XMax : p.X >= query.XMin && p.X <= query.XMax)
                                                 && p.Y >= query.YMin && p.Y <= query.YMax);
                if (inside) Assert.Contains(g, kept);
            }
            pruned += points.Length - kept.Length;
        }
        Assert.True(pruned > 2000 * 50 / 4, $"pruned {pruned}");
        Assert.True(wrappingQueries > 500);
    }

    [Fact]
    public void RowGroupsIntersecting_KeepsGroupsWithoutBoxes()
    {
        // row_groups.parquet: [POINT (1 2), POINT (3 4)], [null, null], [POINT (50 60), null]. pyarrow writes no null
        // counts for geospatial columns, and the null group's statistics have no box: nothing tells, it is kept.
        using var file = ParquetFile.Open(ParquetFixtures.FullPath(Geo("row_groups.parquet")));
        Assert.Null(file.Metadata.RowGroups[1].Columns[0].Statistics);
        Assert.Equal([0, 1], file.Metadata.RowGroupsIntersecting("g", new GeoBox(0, 2, 0, 3)));
        Assert.Equal([1, 2], file.Metadata.RowGroupsIntersecting(["g"], new GeoBox(40, 60, 50, 70)));
        Assert.Equal([0, 1, 2], file.Metadata.RowGroupsIntersecting("g", new GeoBox(-180, 180, -90, 90)));
        Assert.Equal([1], file.Metadata.RowGroupsIntersecting("g", new GeoBox(5, 6, 5, 6)));
        Assert.Throws<ArgumentException>(() => file.Metadata.RowGroupsIntersecting("nope", new GeoBox(0, 1, 0, 1)));

        // geospatial.parquet: group 1 holds empty geometries (no box), group 2 writes no types nor box: both kept.
        using var geospatial = ParquetFile.Open(ParquetFixtures.FullPath(Apache("geospatial.parquet")));
        Assert.Equal([1, 2], geospatial.Metadata.RowGroupsIntersecting("geometry", new GeoBox(1000, 1001, 1000, 1001)));
    }

    [Fact]
    public void RowGroupsIntersecting_FollowsNestedPaths_AndHandBuiltViews()
    {
        using var file = ParquetFile.Open(ParquetFixtures.FullPath(Geo("nested_geometry.parquet")));
        Assert.Equal([0], file.Metadata.RowGroupsIntersecting(["shapes", "list", "element"], new GeoBox(4, 6, 5, 7)));
        Assert.Empty(file.Metadata.RowGroupsIntersecting(["shapes", "list", "element"], new GeoBox(100, 101, 5, 7)));
        Assert.Throws<ArgumentException>(() => file.Metadata.RowGroupsIntersecting("shapes", new GeoBox(4, 6, 5, 7))); // a list, not its leaf

        // A view built by hand: an empty group, an encrypted chunk (no path), no statistics, a box, only nulls.
        var geo = new ParquetGeospatialStatistics(new GeoBox(0, 1, 0, 1), []);
        var view = new ParquetMetadata
        {
            Schema = [], RowCount = 4,
            RowGroups =
            [
                new ParquetRowGroup(0, [new ParquetColumnChunk(["g"], 0, null)]),
                new ParquetRowGroup(1, [new ParquetColumnChunk([], -1, null)]),
                new ParquetRowGroup(1, [new ParquetColumnChunk(["g"], 1, null)]),
                new ParquetRowGroup(2, [new ParquetColumnChunk(["g"], 2, new(null, null, 1)) { Geospatial = geo }]),
                new ParquetRowGroup(2, [new ParquetColumnChunk(["g"], 2, new(null, null, 2))]),
            ],
        };
        Assert.Equal([1, 2, 3], view.RowGroupsIntersecting("g", new GeoBox(0.5, 2, 0.5, 2)));
        Assert.Equal([1, 2], view.RowGroupsIntersecting("g", new GeoBox(5, 6, 5, 6)));
        Assert.Empty(new ParquetMetadata { Schema = [], RowCount = 0 }.RowGroupsIntersecting("g", new GeoBox(0, 1, 0, 1)));
    }
}
