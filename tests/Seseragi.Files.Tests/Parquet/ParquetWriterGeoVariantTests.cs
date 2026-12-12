using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Geo;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// Writing <c>geoarrow.wkb</c> binaries as GEOMETRY / GEOGRAPHY (CRS and edges, geospatial statistics, no min / max)
/// and <c>arrow.parquet.variant</c> structs as VARIANT groups (unshredded, or shredded by <see cref="VariantShredder"/>),
/// read back by this reader; and, opted in with SESERAGI_PARQUET_PYTHON, by pyarrow and DuckDB (geo_variant_interop.py).
/// </summary>
public sealed class ParquetWriterGeoVariantTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("geo-variant-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private static byte[] Write(Apache.Arrow.Schema schema, IArrowArray[] columns, ParquetWriteOptions? options = null)
    {
        using var stream = new MemoryStream();
        using (var writer = ParquetWriter.Create(stream, schema, options ?? new ParquetWriteOptions()))
        {
            writer.Write(new RecordBatch(schema, columns, columns[0].Length));
            writer.Complete();
        }
        return stream.ToArray();
    }

    // ---- geometries -------------------------------------------------------------------------------------------------

    private static byte[] Point(double x, double y, double? z = null)
    {
        var b = new List<byte> { 1 };
        b.AddRange(BitConverter.GetBytes(z is null ? 1u : 1001u));
        b.AddRange(BitConverter.GetBytes(x));
        b.AddRange(BitConverter.GetBytes(y));
        if (z is { } zz) b.AddRange(BitConverter.GetBytes(zz));
        return [.. b];
    }

    private static byte[] Line(params (double X, double Y)[] points)
    {
        var b = new List<byte> { 1 };
        b.AddRange(BitConverter.GetBytes(2u));
        b.AddRange(BitConverter.GetBytes((uint)points.Length));
        foreach (var (x, y) in points)
        {
            b.AddRange(BitConverter.GetBytes(x));
            b.AddRange(BitConverter.GetBytes(y));
        }
        return [.. b];
    }

    /// <summary>200 geometries in four row groups of 50: random points (some with Z) and lines, every 7th null, the third group all null.</summary>
    private static byte[]?[] Geometries()
    {
        var random = new Random(20261129);
        return [.. Enumerable.Range(0, 200).Select(i => i / 50 == 2 || i % 7 == 0 ? null : (i % 3) switch
        {
            0 => Point(random.Next(-180, 180), random.Next(-90, 90), random.Next(2) == 0 ? random.Next(100) : null),
            1 => Line((random.Next(-180, 180), random.Next(-90, 90)), (random.Next(-180, 180), random.Next(-90, 90))),
            _ => Point(i, -i),
        })];
    }

    private static IArrowArray Binaries(byte[]?[] values, ArrowTypeId layout)
    {
        switch (layout)
        {
            case ArrowTypeId.LargeBinary:
            {
                var b = new LargeBinaryArray.Builder();
                foreach (byte[]? v in values) { if (v is null) b.AppendNull(); else b.Append(v.AsSpan()); }
                return b.Build(PooledArrowAllocator.Instance);
            }
            case ArrowTypeId.BinaryView:
            {
                var b = new BinaryViewArray.Builder();
                foreach (byte[]? v in values) { if (v is null) b.AppendNull(); else b.Append(v.AsSpan()); }
                return b.Build(PooledArrowAllocator.Instance);
            }
            default:
            {
                var b = new BinaryArray.Builder();
                foreach (byte[]? v in values) { if (v is null) b.AppendNull(); else b.Append(v.AsSpan()); }
                return b.Build(PooledArrowAllocator.Instance);
            }
        }
    }

    private static Field GeoField(string name, IArrowType type, string? metadata)
    {
        Dictionary<string, string> m = new() { [GeoArrowWkb.NameKey] = GeoArrowWkb.ExtensionName };
        if (metadata is not null) m[GeoArrowWkb.MetadataKey] = metadata;
        return new Field(name, type, true, m);
    }

    private const string ProjJson = """{"type":"GeographicCRS","name":"JGD2011","id":{"authority":"EPSG","code":6668}}""";

    public static TheoryData<string?, bool, string?, string> CrsCases => new()
    {
        // metadata written, geography, the crs in the file, the metadata read back
        { null, false, null, """{"crs":"OGC:CRS84","crs_type":"authority_code"}""" },
        { "{}", false, null, """{"crs":"OGC:CRS84","crs_type":"authority_code"}""" },
        { """{"crs":"OGC:CRS84","crs_type":"authority_code"}""", false, null, """{"crs":"OGC:CRS84","crs_type":"authority_code"}""" },
        { """{"crs":"5070","crs_type":"srid"}""", false, "srid:5070", """{"crs":"5070","crs_type":"srid"}""" },
        { """{"crs":"EPSG:3857"}""", false, "EPSG:3857", """{"crs":"EPSG:3857"}""" },
        { $$"""{"crs":{{ProjJson}},"crs_type":"projjson"}""", false, ProjJson, $$"""{"crs":{{ProjJson}}}""" },
        { """{"crs":"OGC:CRS84","edges":"spherical"}""", true, null, """{"crs":"OGC:CRS84","crs_type":"authority_code","edges":"spherical"}""" },
        { """{"crs":"EPSG:4326","edges":"karney"}""", true, "EPSG:4326", """{"crs":"EPSG:4326","edges":"karney"}""" },
        { """{"edges":"planar"}""", false, null, """{"crs":"OGC:CRS84","crs_type":"authority_code"}""" },
    };

    [Theory]
    [MemberData(nameof(CrsCases))]
    public void GeoArrowColumns_AreWrittenAsGeometryOrGeography(string? metadata, bool geography, string? crs, string readBack)
    {
        byte[]?[] values = Geometries();
        var schema = new Apache.Arrow.Schema([GeoField("g", BinaryType.Default, metadata)], null);
        byte[] file = Write(schema, [Binaries(values, ArrowTypeId.Binary)], new ParquetWriteOptions { RowGroupRows = 50 });
        using var parquet = ParquetFile.Open(file);
        ParquetSchemaElement element = parquet.Metadata.Schema.Single(e => e.Name == "g");
        Assert.Equal(geography, element.Geo!.IsGeography);
        Assert.Equal(crs, element.Geo.Crs);
        using (var reader = parquet.OpenReader())
        {
            string actual = reader.Schema.GetFieldByName("g").Metadata[GeoArrowWkb.MetadataKey];
            Assert.True(JsonNode.DeepEquals(JsonNode.Parse(readBack), JsonNode.Parse(actual)), actual);
        }
        AssertStatistics(parquet, values, geography, spherical: metadata?.Contains("spherical") == true);
    }

    /// <summary>
    /// Each row group: no min / max, the null count, the box and types as the kernel bounds its values: a geometry's
    /// planar box, a spherical geography's box on the sphere, other geographies' types alone.
    /// </summary>
    private static void AssertStatistics(ParquetFile parquet, byte[]?[] values, bool geography, int perGroup = 50, bool spherical = false)
    {
        for (int g = 0; g < parquet.Metadata.RowGroups.Count; g++)
        {
            byte[]?[] group = [.. values.Skip(g * perGroup).Take(perGroup)];
            ParquetColumnChunk chunk = parquet.Metadata.RowGroups[g].Columns[0];
            Assert.Null(chunk.Statistics!.Min);
            Assert.Null(chunk.Statistics.Max);
            Assert.Equal(group.Count(static v => v is null), chunk.Statistics.NullCount);
            var bounds = new GeoBoundsBuilder();
            var sphere = new GeographyBoundsBuilder();
            foreach (byte[]? v in group)
            {
                if (v is null) continue;
                bounds.Add(v);
                sphere.Add(v);
            }
            ParquetGeospatialStatistics geo = chunk.Geospatial!;
            Assert.Equal(!geography ? bounds.Box : spherical ? sphere.Box : null, geo.BoundingBox);
            if (spherical && group.Any(static v => v is not null)) Assert.NotNull(geo.BoundingBox);
            Assert.Equal(bounds.Types, geo.Types);
            // No column index of bounds (their order is undefined): one of null pages only, for a chunk of nulls.
            Assert.True(parquet.Thrift.RowGroups[g].Columns[0].ColumnIndexOffset is null || group.All(static v => v is null));
        }
    }

    [Theory]
    [InlineData(ArrowTypeId.Binary)]
    [InlineData(ArrowTypeId.LargeBinary)]
    [InlineData(ArrowTypeId.BinaryView)]
    public void EveryBinaryLayout_IsBounded(ArrowTypeId layout)
    {
        byte[]?[] values = Geometries();
        IArrowArray column = Binaries(values, layout);
        byte[] file = Write(new Apache.Arrow.Schema([GeoField("g", column.Data.DataType, null)], null), [column], new ParquetWriteOptions { RowGroupRows = 50 });
        using var parquet = ParquetFile.Open(file);
        AssertStatistics(parquet, values, geography: false);
        // Pruning by the statistics written: the all-null group goes, and groups whose box misses.
        int[] all = parquet.Metadata.RowGroupsIntersecting("g", new GeoBox(-1000, 1000, -1000, 1000));
        Assert.Equal([0, 1, 3], all);
    }

    [Fact]
    public void NestedGeometries_AreBoundedOverTheirElements()
    {
        byte[]?[] values = [.. Geometries().Where(static v => v is not null).Take(30)];
        IArrowArray items = Binaries(values, ArrowTypeId.Binary);
        var offsets = new ArrowBuffer.Builder<int>();
        for (int i = 0; i <= 10; i++) offsets.Append(i * 3);
        var listType = new ListType(GeoField("element", BinaryType.Default, """{"crs":"EPSG:3857"}"""));
        var list = new ListArray(listType, 10, offsets.Build(PooledArrowAllocator.Instance), items, ArrowBuffer.Empty);
        byte[] file = Write(new Apache.Arrow.Schema([new Field("shapes", listType, true)], null), [list]);
        using var parquet = ParquetFile.Open(file);
        Assert.Equal("EPSG:3857", parquet.Metadata.Schema.Single(e => e.Geo is not null).Geo!.Crs);
        var bounds = new GeoBoundsBuilder();
        foreach (byte[]? v in values) bounds.Add(v);
        Assert.Equal(bounds.Box, parquet.Metadata.RowGroups[0].Columns[0].Geospatial!.BoundingBox);
    }

    [Fact]
    public void BadGeometries_AreRefused()
    {
        var schema = new Apache.Arrow.Schema([GeoField("g", BinaryType.Default, null)], null);
        Assert.Contains("Column 'g' holds a value that is no well-known binary geometry",
            Assert.Throws<ArgumentException>(() => Write(schema, [Binaries([Point(1, 2), [1, 2, 3]], ArrowTypeId.Binary)])).Message);
        Assert.Contains("not JSON", Assert.Throws<ArgumentException>(() =>
            Write(new Apache.Arrow.Schema([GeoField("g", BinaryType.Default, "{bad")], null), [Binaries([Point(1, 2)], ArrowTypeId.Binary)])).Message);
        Assert.Contains("names no algorithm", Assert.Throws<ArgumentException>(() =>
            Write(new Apache.Arrow.Schema([GeoField("g", BinaryType.Default, """{"edges":"great-circle"}""")], null), [Binaries([Point(1, 2)], ArrowTypeId.Binary)])).Message);
        // Untagged binaries are plain binaries, whatever they hold.
        byte[] plain = Write(new Apache.Arrow.Schema([new Field("b", BinaryType.Default, true)], null), [Binaries([[1, 2, 3]], ArrowTypeId.Binary)]);
        using var parquet = ParquetFile.Open(plain);
        Assert.Null(parquet.Metadata.Schema.Single(e => e.Name == "b").Geo);
    }

    // ---- variants ---------------------------------------------------------------------------------------------------

    private static readonly Dictionary<string, string> VariantTag = new() { ["ARROW:extension:name"] = "arrow.parquet.variant" };

    /// <summary>Unshredded variants of the given values: struct&lt;metadata, value&gt; (null where null).</summary>
    private static StructArray Unshredded((byte[] Metadata, byte[] Value)?[] values, bool views = false)
    {
        IArrowArray Column(Func<(byte[] Metadata, byte[] Value), byte[]> part)
        {
            byte[]?[] bytes = [.. values.Select(v => v is { } x ? part(x) : [])];
            return Binaries(bytes, views ? ArrowTypeId.BinaryView : ArrowTypeId.Binary);
        }
        IArrowType binary = views ? BinaryViewType.Default : BinaryType.Default;
        var type = new StructType([new Field("metadata", binary, false), new Field("value", binary, false)]);
        var valid = new ArrowBuffer.BitmapBuilder();
        foreach (var v in values) valid.Append(v is not null);
        int nulls = values.Count(static v => v is null);
        return new StructArray(type, values.Length, [Column(static v => v.Metadata), Column(static v => v.Value)], nulls == 0 ? ArrowBuffer.Empty : valid.Build(PooledArrowAllocator.Instance), nulls);
    }

    /// <summary>The corpus values of a nested_case file's top-level column, and its shredded layout (the column read without its annotation).</summary>
    private static ((byte[] Metadata, byte[] Value)?[] Values, StructType Layout) Corpus(string number)
    {
        string path = ParquetFixtures.FullPath(Path.Combine("variant", $"nested_case-{number}.parquet"));
        using var raw = ParquetFile.Open(path);
        using var rawReader = raw.OpenReader(new ParquetReadOptions { Columns = ["v"], ViewTypes = false });
        StructType layout = (StructType)rawReader.Schema.GetFieldByName("v").DataType;
        using var annotated = ParquetFile.Open(ShreddedVariantTests.Annotate(File.ReadAllBytes(path), "v"));
        using var reader = annotated.OpenReader(new ParquetReadOptions { Columns = ["v"], ViewTypes = false });
        using RecordBatch batch = reader.ReadBatches().Single();
        return ([.. ShreddedVariantTests.Rows(batch.Column(0))], layout);
    }

    private static (byte[] Metadata, byte[] Value)?[] ReadVariants(byte[] file, string column, bool views = false)
    {
        using var parquet = ParquetFile.Open(file);
        using var reader = parquet.OpenReader(new ParquetReadOptions { ViewTypes = views });
        List<(byte[] Metadata, byte[] Value)?> rows = [];
        foreach (RecordBatch batch in reader.ReadBatches())
        {
            using (batch) rows.AddRange(ShreddedVariantTests.Rows(batch.Column(column)));
        }
        return [.. rows];
    }

    private static string? Json((byte[] Metadata, byte[] Value)? v) => v is { } x ? VariantJson.ToJson(x.Metadata, x.Value) : null;

    /// <summary>A value with its kinds (JSON alone does not tell an INT8 from an INT32, nor a decimal's scale).</summary>
    private static string? Typed((byte[] Metadata, byte[] Value)? v) => v is { } x ? Kinds(new VariantValue(new VariantMetadata(x.Metadata), x.Value)) : null;

    private static string Kinds(VariantValue v)
    {
        switch (v.Kind)
        {
            case VariantKind.Object or VariantKind.Array:
                List<string> parts = [];
                for (int i = 0; i < v.Count; i++)
                    parts.Add(v.Kind == VariantKind.Object ? System.Text.Encoding.UTF8.GetString(v.FieldName(i)) + ":" + Kinds(v.FieldValue(i)) : Kinds(v[i]));
                return (v.Kind == VariantKind.Object ? "{" : "[") + string.Join(',', parts) + (v.Kind == VariantKind.Object ? "}" : "]");
            case VariantKind.Decimal4 or VariantKind.Decimal8 or VariantKind.Decimal16:
                return $"{v.Kind}:{v.GetDecimal(out int scale)}e-{scale}";
            default:
                return $"{v.Kind}:{VariantJson.ToJson(v.Metadata.Bytes, v.Bytes)}";
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void UnshreddedVariants_AreWrittenAsTheyAre(bool views)
    {
        var (values, _) = Corpus("083");
        StructArray column = Unshredded(values, views);
        byte[] file = Write(new Apache.Arrow.Schema([new Field("v", column.Data.DataType, true, VariantTag)], null), [column]);
        using (var parquet = ParquetFile.Open(file)) Assert.True(parquet.Metadata.Schema.Single(e => e.Name == "v").IsVariant);
        var read = ReadVariants(file, "v");
        Assert.Equal(values.Select(static v => v?.Value), read.Select(static v => v?.Value));
        Assert.Equal(values.Select(static v => v?.Metadata), read.Select(static v => v?.Metadata));
    }

    [Theory]
    [InlineData("045")]
    [InlineData("083")]
    [InlineData("126")]
    [InlineData("134")]
    [InlineData("136")]
    public void ShreddedVariants_AreWritten_AndReadBack(string number)
    {
        var (values, layout) = Corpus(number);
        using StructArray shredded = VariantShredder.Shred(Unshredded(values), layout);
        byte[] file = Write(new Apache.Arrow.Schema([new Field("v", layout, true, VariantTag)], null), [shredded]);
        Assert.Equal(values.Select(Json), ReadVariants(file, "v").Select(Json));
        // Shredded as the corpus is: the same values reach the typed columns (the reassembly gives the same bytes).
        using StructArray again = VariantShredding.Unshred(shredded);
        Assert.Equal(values.Select(static v => v?.Value), ShreddedVariantTests.Rows(again).Select(static v => v?.Value));
    }

    [Fact]
    public void Shredding_PutsBackWhatItTakesApart()
    {
        // Values of every kind into layouts of primitives, objects and arrays; put back, they are what they were.
        var random = new Random(5);
        string[] names = ["a", "b", "c", "d"];
        var output = new ArrayBufferWriter<byte>();
        VariantMetadataWriter.Write(names, output);
        byte[] metadata = output.WrittenSpan.ToArray();
        var dictionary = new VariantMetadata(metadata);
        using var builder = new VariantBuilder();
        var values = new (byte[] Metadata, byte[] Value)?[400];
        for (int i = 0; i < values.Length; i++)
        {
            if (i % 37 == 0) continue; // a null row
            builder.Clear();
            Value(builder, random, 0, dictionary);
            values[i] = (metadata, builder.Written.ToArray());
        }
        StructArray column = Unshredded(values);
        StructType Group(IArrowType typed) => new([new Field("value", BinaryType.Default, true), new Field("typed_value", typed, true)]);
        StructType[] layouts =
        [
            new([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true), new Field("typed_value", Int64Type.Default, true)]),
            new([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true),
                new Field("typed_value", new StructType([new Field("a", Group(Int64Type.Default), false), new Field("b", Group(StringType.Default), false),
                    new Field("c", Group(new StructType([new Field("d", Group(new Decimal128Type(9, 2)), false)])), false)]), true)]),
            new([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true),
                new Field("typed_value", new ListType(new Field("element", Group(new StructType([new Field("a", Group(DoubleType.Default), false)])), false)), true)]),
            // Narrower types than the values may be: an INT8 is no INT32, a decimal of another scale or more digits no decimal(4, 2).
            new([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true), new Field("typed_value", Int32Type.Default, true)]),
            new([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true), new Field("typed_value", new Decimal128Type(4, 2), true)]),
        ];
        foreach (StructType layout in layouts)
        {
            using StructArray shredded = VariantShredder.Shred(column, layout);
            using StructArray back = VariantShredding.Unshred(shredded);
            Assert.Equal(values.Select(Typed), ShreddedVariantTests.Rows(back).Select(Typed));
        }
        // Decimals of scale 2 and at most 4 digits went into decimal(4, 2), the others into value.
        using (StructArray decimals = VariantShredder.Shred(column, layouts[4]))
        {
            int typed = 0;
            for (int i = 0; i < values.Length; i++)
            {
                if (values[i] is not { } v) continue;
                var source = new VariantValue(new VariantMetadata(v.Metadata), v.Value);
                bool fits = source.Kind == VariantKind.Decimal4 && source.GetDecimal(out int scale) is var u && scale == 2 && Int128.Abs(u) < 10_000;
                Assert.Equal(fits, !decimals.Fields[2].IsNull(i));
                typed += fits ? 1 : 0;
            }
            Assert.True(typed > 0);
        }
        // The object layout shreds a, b and c: an object without d leaves nothing in value, one with d leaves {"d": …}.
        using (StructArray objects = VariantShredder.Shred(column, layouts[1]))
        {
            var value = (BinaryArray)objects.Fields[1];
            for (int i = 0; i < values.Length; i++)
            {
                if (values[i] is not { } v) continue;
                var source = new VariantValue(new VariantMetadata(v.Metadata), v.Value);
                if (source.Kind != VariantKind.Object) Assert.False(value.IsNull(i));
                else Assert.Equal(!source.TryGetField("d", out _), value.IsNull(i));
            }
        }
        // Without a value column, a value the typed value cannot hold has nowhere to go.
        var typedOnly = new StructType([new Field("metadata", BinaryType.Default, false), new Field("typed_value", Int64Type.Default, true)]);
        Assert.Contains("its layout has no 'value' for", Assert.Throws<InvalidDataException>(() => VariantShredder.Shred(column, typedOnly)).Message);
    }

    /// <summary>A random value: ints, strings, decimals, doubles, nulls, objects of the names, arrays.</summary>
    private static void Value(VariantBuilder b, Random r, int depth, in VariantMetadata dictionary)
    {
        switch (depth > 2 ? r.Next(5) : r.Next(8))
        {
            case 0: b.Int64(r.NextInt64(-1000, 1000)); break;
            case 1: b.Int8((sbyte)r.Next(-100, 100)); break;
            case 2: b.String(new string('s', r.Next(0, 70))); break;
            case 3: b.Decimal4(r.Next(-99999, 99999), r.Next(0, 4)); break;
            case 4: b.Null(); break;
            case 5: b.Double(r.NextDouble()); break;
            case 6:
                int obj = b.BeginObject();
                foreach (int id in Enumerable.Range(0, 4).Where(_ => r.Next(2) == 0))
                {
                    b.Field(id);
                    Value(b, r, depth + 1, dictionary);
                }
                b.EndObject(obj, dictionary);
                break;
            default:
                int arr = b.BeginArray();
                for (int i = r.Next(4); i > 0; i--) Value(b, r, depth + 1, dictionary);
                b.EndArray(arr);
                break;
        }
    }

    [Fact]
    public void VariantLayouts_TheSpecificationForbids_AreRefused()
    {
        var (values, _) = Corpus("134");
        StructArray good = Unshredded(values);
        void Refused(string message, StructType type, IArrowArray column) => Assert.Contains(message,
            Assert.Throws<ArgumentException>(() => Write(new Apache.Arrow.Schema([new Field("v", type, true, VariantTag)], null), [column])).Message);
        var nullableMetadata = new StructType([new Field("metadata", BinaryType.Default, true), new Field("value", BinaryType.Default, false)]);
        Refused("whose metadata is nullable", nullableMetadata, good);
        var nullableValue = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true)]);
        Refused("whose value is nullable without a typed_value", nullableValue, good);
        var other = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, false), new Field("extra", Int32Type.Default, true)]);
        Refused("has a field 'extra'", other, good);
        var nullableGroup = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true),
            new Field("typed_value", new StructType([new Field("a", new StructType([new Field("typed_value", Int32Type.Default, true)]), true)]), true)]);
        Refused("is a shredded field group that is nullable", nullableGroup, good);
        var nullableElement = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true),
            new Field("typed_value", new ListType(new Field("element", new StructType([new Field("typed_value", Int32Type.Default, true)]), true)), true)]);
        Refused("is a shredded array whose element is nullable", nullableElement, good);
        // A row with a value beside its primitive typed value.
        var conflict = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true), new Field("typed_value", Int64Type.Default, true)]);
        BinaryArray meta = new BinaryArray.Builder().Append([0x11, 0, 0]).Build(PooledArrowAllocator.Instance);
        BinaryArray value = new BinaryArray.Builder().Append([0]).Build(PooledArrowAllocator.Instance);
        Int64Array typed = new Int64Array.Builder().Append(7).Build(PooledArrowAllocator.Instance);
        var bad = new StructArray(conflict, 1, [meta, value, typed], ArrowBuffer.Empty);
        Refused("Row 0: The shredded variant has both a value and a shredded value", conflict, bad);
        // The same row in a struct's field: checked there too.
        var outer = new StructType([new Field("w", conflict, true, VariantTag)]);
        Assert.Contains("Column 'v.w': Row 0", Assert.Throws<ArgumentException>(() =>
            Write(new Apache.Arrow.Schema([new Field("v", outer, true)], null), [new StructArray(outer, 1, [bad], ArrowBuffer.Empty)])).Message);
    }

    [Fact]
    public void Uuids_InTypedValues_AreAnnotatedUuid()
    {
        var layout = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true),
            new Field("typed_value", new FixedSizeBinaryType(16), true)]);
        using var builder = new VariantBuilder();
        builder.Uuid(Guid.Parse("f24f9b64-81fa-49d1-b74e-8c09a6e31c56"));
        StructArray column = Unshredded([([0x11, 0, 0], builder.Written.ToArray())]);
        using StructArray shredded = VariantShredder.Shred(column, layout);
        Assert.Equal(0, shredded.Fields[2].NullCount); // in the typed value
        byte[] file = Write(new Apache.Arrow.Schema([new Field("v", layout, true, VariantTag)], null), [shredded]);
        using (var parquet = ParquetFile.Open(file)) Assert.Equal("UUID", parquet.Metadata.Schema.Single(e => e.Name == "typed_value").Annotation);
        Assert.Equal("\"f24f9b64-81fa-49d1-b74e-8c09a6e31c56\"", Json(ReadVariants(file, "v").Single()));
        // An untagged struct of the same fields is a plain group.
        byte[] plain = Write(new Apache.Arrow.Schema([new Field("v", layout, true)], null), [shredded]);
        using var p = ParquetFile.Open(plain);
        Assert.False(p.Metadata.Schema.Single(e => e.Name == "v").IsVariant);
    }

    // ---- other readers ------------------------------------------------------------------------------------------

    [Fact]
    public async Task PyArrow_AndDuckDb_ReadOurFiles()
    {
        // Geometries (stats and CRS), geographies, variants unshredded and shredded.
        byte[]?[] geometries = Geometries();
        File.WriteAllBytes(Path.Combine(_dir, "geometry.parquet"), Write(new Apache.Arrow.Schema([GeoField("g", BinaryType.Default, """{"crs":"5070","crs_type":"srid"}""")], null),
            [Binaries(geometries, ArrowTypeId.Binary)], new ParquetWriteOptions { RowGroupRows = 50 }));
        File.WriteAllBytes(Path.Combine(_dir, "geography.parquet"), Write(new Apache.Arrow.Schema([GeoField("g", BinaryType.Default, """{"edges":"spherical"}""")], null),
            [Binaries(geometries, ArrowTypeId.Binary)], new ParquetWriteOptions { RowGroupRows = 50 }));
        var (values, layout) = Corpus("083");
        StructArray unshredded = Unshredded(values);
        File.WriteAllBytes(Path.Combine(_dir, "variant.parquet"), Write(new Apache.Arrow.Schema([new Field("v", unshredded.Data.DataType, true, VariantTag)], null), [unshredded]));
        using StructArray shredded = VariantShredder.Shred(unshredded, layout);
        File.WriteAllBytes(Path.Combine(_dir, "shredded.parquet"), Write(new Apache.Arrow.Schema([new Field("v", layout, true, VariantTag)], null), [shredded]));
        File.WriteAllText(Path.Combine(_dir, "variants.json"), JsonSerializer.Serialize(values.Select(Json).ToArray(), GeoVariantJson.Default.StringArray));

        string? python = Environment.GetEnvironmentVariable("SESERAGI_PARQUET_PYTHON");
        if (string.IsNullOrEmpty(python)) return;
        var psi = new ProcessStartInfo(python, ["-I", ParquetFixtures.FullPath("geo_variant_interop.py"), _dir]) { RedirectStandardOutput = true, RedirectStandardError = true };
        using var process = Process.Start(psi)!;
        Task<string> stdout = process.StandardOutput.ReadToEndAsync(), stderr = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        string output = await stdout + await stderr;
        Assert.True(process.ExitCode == 0, output);
    }
}

[System.Text.Json.Serialization.JsonSerializable(typeof(string[]))]
internal sealed partial class GeoVariantJson : System.Text.Json.Serialization.JsonSerializerContext;
