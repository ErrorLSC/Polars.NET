using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Variants;
using Kaminari.Seseragi.Files.Parquet;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// <see cref="VariantShredding"/> called directly: on shredded groups read as plain structs (the nested fixtures
/// without their annotation), on hand-built arrays for what no file at hand holds (a time outside a day, a field
/// name the metadata lacks), and on layouts it refuses.
/// </summary>
public sealed class VariantShreddingTests
{
    [Theory]
    [InlineData("083", true)]
    [InlineData("083", false)]
    [InlineData("136", true)]
    public void PlainStructs_UnshredAsTheReaderDoes(string number, bool views)
    {
        string path = ParquetFixtures.FullPath(Path.Combine("variant", $"nested_case-{number}.parquet"));
        using var file = ParquetFile.Open(path);
        using var reader = file.OpenReader(new ParquetReadOptions { Columns = ["v"], ViewTypes = views });
        using var annotated = ParquetFile.Open(ShreddedVariantTests.Annotate(File.ReadAllBytes(path), "v"));
        using var expectedReader = annotated.OpenReader(new ParquetReadOptions { Columns = ["v"], ViewTypes = views });
        using RecordBatch raw = reader.ReadBatches().Single(), expected = expectedReader.ReadBatches().Single();
        using StructArray unshredded = VariantShredding.Unshred((StructArray)raw.Column(0), views);
        Assert.Equal(expected.Column(0).Data.DataType.ToString(), unshredded.Data.DataType.ToString());
        Assert.Equal(raw.Column(0).NullCount, unshredded.NullCount);
        var want = ShreddedVariantTests.Rows(expected.Column(0));
        var got = ShreddedVariantTests.Rows(unshredded);
        Assert.Equal(want.Select(static r => r?.Value), got.Select(static r => r?.Value));
        Assert.Equal(want.Select(static r => r?.Metadata), got.Select(static r => r?.Metadata));
        Assert.False(VariantShredding.IsUnshredded((StructType)raw.Column(0).Data.DataType));
        Assert.True(VariantShredding.IsUnshredded((StructType)unshredded.Data.DataType));
    }

    private static readonly byte[] Names = [0x11, 1, 0, 1, (byte)'a']; // sorted metadata: ["a"]

    /// <summary>A one-row variant: metadata, no value, the typed value given.</summary>
    private static StructArray Variant(IArrowArray typed, byte[]? metadata = null)
    {
        BinaryArray meta = new BinaryArray.Builder().Append((metadata ?? Names).AsSpan()).Build(PooledArrowAllocator.Instance);
        BinaryArray value = new BinaryArray.Builder().AppendNull().Build(PooledArrowAllocator.Instance);
        var type = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true), new Field("typed_value", typed.Data.DataType, true)]);
        return new StructArray(type, 1, [meta, value, typed], ArrowBuffer.Empty);
    }

    [Fact]
    public void TimesOutsideADay_AreRefused()
    {
        var times = new Time64Array.Builder(new Time64Type(TimeUnit.Microsecond)).Append(86_400_000_000).Build(PooledArrowAllocator.Instance);
        using StructArray variant = Variant(times);
        Assert.Contains("outside a day", Assert.Throws<InvalidDataException>(() => VariantShredding.UnshredValues(variant)).Message);
    }

    [Fact]
    public void ShreddedNames_TheMetadataLacks_AreRefused()
    {
        // typed_value { b { typed_value: int32 } } with metadata naming only "a".
        Int32Array ints = new Int32Array.Builder().Append(7).Build(PooledArrowAllocator.Instance);
        var field = new StructArray(new StructType([new Field("typed_value", Int32Type.Default, true)]), 1, [ints], ArrowBuffer.Empty);
        var obj = new StructArray(new StructType([new Field("b", field.Data.DataType, false)]), 1, [field], ArrowBuffer.Empty);
        using StructArray variant = Variant(obj);
        Assert.Contains("shreds field 'b', which the metadata does not name", Assert.Throws<InvalidDataException>(() => VariantShredding.UnshredValues(variant)).Message);
        // Named "a": an object {"a": 7}.
        var named = new StructArray(new StructType([new Field("a", field.Data.DataType, false)]), 1, [field], ArrowBuffer.Empty);
        using StructArray good = Variant(named);
        using IArrowArray values = VariantShredding.UnshredValues(good);
        Assert.Equal("""{"a":7}""", VariantJson.ToJson(Names, ((BinaryArray)values).GetBytes(0)));
    }

    [Fact]
    public void AValueBesideAShreddedArray_IsRefused()
    {
        // typed_value [7] and a value (null) beside it.
        Int32Array ints = new Int32Array.Builder().Append(7).Build(PooledArrowAllocator.Instance);
        var element = new StructArray(new StructType([new Field("typed_value", Int32Type.Default, true)]), 1, [ints], ArrowBuffer.Empty);
        var list = new ListArray(new ListType(new Field("element", element.Data.DataType, false)), 1,
            new ArrowBuffer.Builder<int>().Append(0).Append(1).Build(PooledArrowAllocator.Instance), element, ArrowBuffer.Empty);
        BinaryArray meta = new BinaryArray.Builder().Append(Names.AsSpan()).Build(PooledArrowAllocator.Instance);
        BinaryArray value = new BinaryArray.Builder().Append([0]).Build(PooledArrowAllocator.Instance);
        var type = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true), new Field("typed_value", list.Data.DataType, true)]);
        using var variant = new StructArray(type, 1, [meta, value, list], ArrowBuffer.Empty);
        Assert.Contains("has both a value and a shredded array", Assert.Throws<InvalidDataException>(() => VariantShredding.UnshredValues(variant)).Message);
    }

    [Fact]
    public void AResidualNamingOneFieldTwice_IsRefusedAsData()
    {
        // Metadata ["x", "x", "a"] (not sorted); value {0: null, 1: null}: "x" twice; typed_value { a: 1 }.
        byte[] metadata = [0x01, 3, 0, 1, 2, 3, (byte)'x', (byte)'x', (byte)'a'];
        BinaryArray meta = new BinaryArray.Builder().Append(metadata.AsSpan()).Build(PooledArrowAllocator.Instance);
        BinaryArray value = new BinaryArray.Builder().Append((byte[])[2, 2, 0, 1, 0, 1, 2, 0, 0]).Build(PooledArrowAllocator.Instance);
        Int32Array ints = new Int32Array.Builder().Append(1).Build(PooledArrowAllocator.Instance);
        var group = new StructArray(new StructType([new Field("typed_value", Int32Type.Default, true)]), 1, [ints], ArrowBuffer.Empty);
        var obj = new StructArray(new StructType([new Field("a", group.Data.DataType, false)]), 1, [group], ArrowBuffer.Empty);
        var type = new StructType([new Field("metadata", BinaryType.Default, false), new Field("value", BinaryType.Default, true), new Field("typed_value", obj.Data.DataType, true)]);
        using var variant = new StructArray(type, 1, [meta, value, obj], ArrowBuffer.Empty);
        Assert.Contains("Row 0: The shredded variant has a value object that names a field twice (The object has field 'x' twice)", Assert.Throws<InvalidDataException>(() => VariantShredding.UnshredValues(variant)).Message);
    }

    // ---- an object in the value where an object is shredded -----------------------------------------------------

    private static readonly byte[] Abc = [0x11, 3, 0, 1, 2, 3, (byte)'a', (byte)'b', (byte)'c']; // sorted metadata: ["a", "b", "c"]
    private static readonly byte[] BX = [0x02, 1, 1, 0, 2, 0x05, (byte)'x']; // {"b": "x"}
    private static readonly byte[] A2BY = [0x02, 2, 0, 1, 0, 2, 4, 0x0C, 2, 0x05, (byte)'y']; // {"a": 2, "b": "y"}
    private static readonly byte[] Empty = [0x02, 0, 0]; // {}
    private static readonly byte[] Five = [0x0C, 5]; // 5

    private static BinaryArray Binaries(params byte[]?[] values)
    {
        var builder = new BinaryArray.Builder();
        foreach (byte[]? v in values)
        {
            if (v is null) builder.AppendNull();
            else builder.Append(v.AsSpan());
        }
        return builder.Build(PooledArrowAllocator.Instance);
    }

    private static StructArray Group(bool[] valid, params (string Name, IArrowArray Array, bool Nullable)[] children)
    {
        var bits = new ArrowBuffer.BitmapBuilder();
        foreach (bool v in valid) bits.Append(v);
        int nulls = valid.Count(static v => !v);
        return new StructArray(new StructType([.. children.Select(static c => new Field(c.Name, c.Array.Data.DataType, c.Nullable))]), valid.Length,
            [.. children.Select(static c => c.Array)], nulls == 0 ? ArrowBuffer.Empty : bits.Build(PooledArrowAllocator.Instance), nulls);
    }

    private static bool[] All(int n) => [.. Enumerable.Repeat(true, n)];

    /// <summary>Variants shredding one field, a: int32; per row whether the object's typed value is set, a, and the value.</summary>
    private static StructArray ObjectShredded(bool[] typed, int?[] a, byte[]?[] values)
    {
        int n = typed.Length;
        var ints = new Int32Array.Builder();
        foreach (int? x in a)
        {
            if (x is { } v) ints.Append(v);
            else ints.AppendNull();
        }
        StructArray field = Group(All(n), ("value", Binaries(new byte[]?[n]), true), ("typed_value", ints.Build(PooledArrowAllocator.Instance), true));
        StructArray obj = Group(typed, ("a", field, false));
        return Group(All(n), ("metadata", Binaries([.. Enumerable.Repeat(Abc, n)]), false), ("value", Binaries(values), true), ("typed_value", obj, true));
    }

    private static string[] Json(IArrowArray values) =>
        [.. Enumerable.Range(0, values.Length).Select(r => VariantJson.ToJson(Abc, ((BinaryArray)values).GetBytes(r)))];

    [Fact]
    public void AnObjectValue_WhereAnObjectIsShredded_IsRefused()
    {
        // Row 0: {"a": 1, "b": "x"} partially shredded; a value that is no object beside a null typed value is fine.
        using (StructArray good = ObjectShredded([true, false], [1, null], [BX, Five]))
        using (IArrowArray values = VariantShredding.UnshredValues(good))
        {
            Assert.Equal(["""{"a":1,"b":"x"}""", "5"], Json(values));
        }
        foreach (byte[] value in (byte[][])[A2BY, BX, Empty])
        {
            // The typed value null and an object in the value (the shredded field in it, or not; even empty).
            using StructArray bad = ObjectShredded([true, false], [1, null], [BX, value]);
            const string message = "Row 1: The shredded variant holds an object in its value while its typed_value is null (an object must be shredded into typed_value).";
            Assert.Equal(message, Assert.Throws<InvalidDataException>(() => VariantShredding.UnshredValues(bad)).Message);
            // Paths read it as well: through the value (b) or where the shredded field would be (a), and the whole variant.
            foreach (string path in (string[])["$.b", "$.a", "$"])
            {
                Assert.Equal(message, Assert.Throws<InvalidDataException>(() => VariantGet.Variants(bad, VariantPath.Parse(path)).Dispose()).Message);
            }
            Assert.Equal(message, Assert.Throws<InvalidDataException>(() => VariantGet.As(bad, VariantPath.Parse("$.a"), Int64Type.Default).Dispose()).Message);
        }
    }

    [Fact]
    public void AnObjectValue_WhereANestedObjectIsShredded_IsRefusedThere()
    {
        // typed_value { a { value, typed_value { c { typed_value: int32 } } } }: row 0 {"a": {"c": 3}} shredded, row 1 a's
        // typed value null and its value the object {"c": 3}.
        Int32Array ints = new Int32Array.Builder().Append(3).AppendNull().Build(PooledArrowAllocator.Instance);
        StructArray c = Group(All(2), ("typed_value", ints, true));
        StructArray inner = Group([true, false], ("c", c, false));
        StructArray a = Group(All(2), ("value", Binaries(null, [0x02, 1, 2, 0, 2, 0x0C, 3]), true), ("typed_value", inner, true));
        StructArray obj = Group(All(2), ("a", a, false));
        using StructArray variant = Group(All(2), ("metadata", Binaries(Abc, Abc), false), ("value", Binaries(null, null), true), ("typed_value", obj, true));
        const string message = "Row 1: The shredded variant at 'a' holds an object in its value while its typed_value is null (an object must be shredded into typed_value).";
        Assert.Equal(message, Assert.Throws<InvalidDataException>(() => VariantShredding.UnshredValues(variant)).Message);
        foreach (string path in (string[])["$.a.c", "$.a", "$"])
        {
            Assert.Equal(message, Assert.Throws<InvalidDataException>(() => VariantGet.Variants(variant, VariantPath.Parse(path)).Dispose()).Message);
        }
    }

    [Fact]
    public void RowsOfOtherMetadata_OfOneLength_PutTogetherByTheirOwnNames()
    {
        // Row 0's metadata ["a", "b", "c"] (sorted), row 1's ["c", "b", "a"] (not sorted): as long, other ids. Each
        // row's shredded a and residual b are named by its own dictionary.
        byte[] cba = [0x01, 3, 0, 1, 2, 3, (byte)'c', (byte)'b', (byte)'a'];
        Int32Array ints = new Int32Array.Builder().Append(1).Append(7).Build(PooledArrowAllocator.Instance);
        StructArray field = Group(All(2), ("value", Binaries(null, null), true), ("typed_value", ints, true));
        StructArray obj = Group(All(2), ("a", field, false));
        byte[] by = [0x02, 1, 1, 0, 2, 0x05, (byte)'y']; // {b: "y"}: b is id 1 in both
        byte[] bx = [0x02, 1, 1, 0, 2, 0x05, (byte)'x'];
        using StructArray variant = Group(All(2), ("metadata", Binaries(Abc, cba), false), ("value", Binaries(bx, by), true), ("typed_value", obj, true));
        using IArrowArray values = VariantShredding.UnshredValues(variant);
        var binary = (BinaryArray)values;
        Assert.Equal("""{"a":1,"b":"x"}""", VariantJson.ToJson(Abc, binary.GetBytes(0)));
        Assert.Equal("""{"a":7,"b":"y"}""", VariantJson.ToJson(cba, binary.GetBytes(1))); // fields in the order of their names
        VariantValue.Validate(cba, binary.GetBytes(1));
    }

    [Fact]
    public void AUuid_ConvertsToItsText()
    {
        var id = Guid.Parse("f24f9b64-81fa-49d1-b74e-8c09a6e31c56");
        byte[] uuid = [20 << 2, .. id.ToByteArray(bigEndian: true)];
        using StructArray variant = Group(All(1), ("metadata", Binaries(Abc), false), ("value", Binaries(uuid), false));
        using var text = (StringViewArray)VariantGet.As(variant, VariantPath.Parse("$"), StringViewType.Default);
        Assert.Equal("f24f9b64-81fa-49d1-b74e-8c09a6e31c56", text.GetString(0));
    }

    [Fact]
    public void AShreddedField_InTheValueToo_IsRefused()
    {
        // typed_value { a } and the value {"a": 2, "b": "y"}: a both shredded (1, or missing) and in the value.
        foreach (int? a in (int?[])[1, null])
        {
            using StructArray bad = ObjectShredded([true, true], [1, a], [BX, A2BY]);
            const string message = "Row 1: The shredded variant holds the shredded field 'a' in its value too (a shredded field must not be in the value).";
            Assert.Equal(message, Assert.Throws<InvalidDataException>(() => VariantShredding.UnshredValues(bad)).Message);
            // Paths that read the value see it; a path into the shredded field reads that field alone.
            foreach (string path in (string[])["$.b", "$"])
            {
                Assert.Equal(message, Assert.Throws<InvalidDataException>(() => VariantGet.Variants(bad, VariantPath.Parse(path)).Dispose()).Message);
            }
            using var taken = (Int64Array)VariantGet.As(bad, VariantPath.Parse("$.a"), Int64Type.Default);
            Assert.Equal([1, a], taken.ToArray());
        }
    }

    [Fact]
    public void AValueThatIsNoObject_BesideAShreddedObject_IsRefusedByPaths()
    {
        // typed_value { a: 1 } and the value 5: no object to hold the fields that are not shredded.
        using StructArray bad = ObjectShredded([true], [1], [Five]);
        const string message = "Row 0: The shredded variant shreds fields of a value that is no object (Int8).";
        Assert.Equal(message, Assert.Throws<InvalidDataException>(() => VariantShredding.UnshredValues(bad)).Message);
        Assert.Equal(message, Assert.Throws<InvalidDataException>(() => VariantGet.Variants(bad, VariantPath.Parse("$.b")).Dispose()).Message);
    }

    [Fact]
    public void AnObjectValue_WhereAnObjectIsShredded_IsRefusedByTheReaderAndTheWriter()
    {
        // Written as a plain group (the writer checks VARIANT columns only), then annotated.
        byte[] File(StructArray variants)
        {
            var schema = new Schema([new Field("v", variants.Data.DataType, true)], null);
            using var stream = new MemoryStream();
            using (var writer = ParquetWriter.Create(stream, schema))
            {
                writer.Write(new RecordBatch(schema, [variants], variants.Length)); // the caller owns the column
            }
            return ShreddedVariantTests.Annotate(stream.ToArray(), "v");
        }
        static List<RecordBatch> Read(ParquetFile file, ParquetReadOptions options)
        {
            using var reader = file.OpenReader(options);
            return [.. reader.ReadBatches()];
        }
        ParquetReadOptions Field(string path, IArrowType? type = null) => new() { Columns = [], ViewTypes = false, VariantFields = [new VariantField("x", "v", path, type)] };

        using (var good = ParquetFile.Open(File(ObjectShredded([true, true, false], [1, 1, null], [BX, null, Five]))))
        {
            RecordBatch whole = Read(good, new ParquetReadOptions { ViewTypes = false }).Single();
            Assert.Equal(["""{"a":1,"b":"x"}""", """{"a":1}""", "5"], Json(((StructArray)whole.Column(0)).Fields[1]));
            whole.Dispose();
            // b from the value beside the shredded field (read with it to see whether the object is there).
            using RecordBatch b = Read(good, Field("$.b", StringType.Default)).Single();
            var strings = (StringArray)b.Column(0);
            Assert.Equal(["x", null, null], Enumerable.Range(0, strings.Length).Select(i => strings.GetString(i)));
        }

        using StructArray bad = ObjectShredded([true, false, false], [1, null, null], [BX, A2BY, Five]);
        using var file = ParquetFile.Open(File(bad));
        const string message = "Row 1: The shredded variant holds an object in its value while its typed_value is null (an object must be shredded into typed_value).";
        Assert.Contains($"Column 'v': {message}", Assert.Throws<ParquetFormatException>(() => Read(file, new ParquetReadOptions())).Message);
        Assert.Contains($"Column 'x' ($.b of the variant column 'v'): {message}", Assert.Throws<ParquetFormatException>(() => Read(file, Field("$.b"))).Message);
        // A path to the shredded field reads its columns only, as the specification lets readers (the value unread).
        using (RecordBatch a = Read(file, Field("$.a", Int32Type.Default)).Single())
        {
            Assert.Equal([1, null, null], ((Int32Array)a.Column(0)).ToArray());
        }

        // The writer refuses the rows in a VARIANT column.
        var tagged = new Schema([new Field("v", bad.Data.DataType, true, new Dictionary<string, string> { ["ARROW:extension:name"] = "arrow.parquet.variant" })], null);
        using var output = new MemoryStream();
        using var variantWriter = ParquetWriter.Create(output, tagged);
        var refused = Assert.Throws<ArgumentException>(() => variantWriter.Write(new RecordBatch(tagged, [bad], bad.Length)));
        Assert.Contains($"Column 'v': {message}", refused.Message);
    }

    [Fact]
    public void AFieldShreddedTwice_IsRefused()
    {
        var group = new StructType([new Field("typed_value", Int32Type.Default, true)]);
        var layout = new StructType([new Field("metadata", BinaryType.Default, false),
            new Field("typed_value", new StructType([new Field("a", group, false), new Field("a", group, false)]), true)]);
        Assert.Contains("it shreds one field twice", Assert.Throws<ArgumentException>(() => VariantShredding.CheckLayout(layout)).Message);
    }

    public static TheoryData<string, IArrowType> RefusedTypes => new()
    {
        { "is not a type Variant values are shredded as", new Time32Type(TimeUnit.Millisecond) },
        { "is not a type Variant values are shredded as", new TimestampType(TimeUnit.Millisecond, "UTC") },
        { "is not a type Variant values are shredded as", new FixedSizeBinaryType(8) },
        { "is not a type Variant values are shredded as", UInt32Type.Default },
        { "has more digits than a Variant decimal", new Decimal256Type(40, 2) },
        { "decimal32(9, 2) is not taken: declare it as decimal128(9, 2)", new Decimal32Type(9, 2) },
        { "decimal64(18, 3) is not taken: declare it as decimal128(18, 3)", new Decimal64Type(18, 3) },
        { "is not a type Variant values are shredded as", HalfFloatType.Default },
    };

    [Theory]
    [MemberData(nameof(RefusedTypes))]
    public void ShreddedTypes_OutsideTheSpecification_AreRefused(string message, IArrowType type)
    {
        var layout = new StructType([new Field("metadata", BinaryType.Default, false), new Field("typed_value", type, true)]);
        Assert.Contains(message, Assert.Throws<ArgumentException>(() => VariantShredding.CheckLayout(layout)).Message);
    }

    [Fact]
    public void Layouts_TheSpecificationDoesNotDefine_AreRefused()
    {
        Field metadata = new("metadata", BinaryType.Default, false);
        void Refused(string message, params Field[] fields) =>
            Assert.Contains(message, Assert.Throws<ArgumentException>(() => VariantShredding.CheckLayout(new StructType(fields))).Message);
        Refused("it has no 'metadata'", new Field("value", BinaryType.Default, true));
        Refused("its 'metadata' is no binary", new Field("metadata", StringType.Default, false));
        Refused("its 'value' is no binary", metadata, new Field("value", Int32Type.Default, true));
        Refused("has a field 'other'", metadata, new Field("other", BinaryType.Default, true));
        Refused("a shredded field is a group", metadata, new Field("typed_value", new StructType([new Field("a", Int32Type.Default, true)]), true));
        Refused("a shredded array's element is a group", metadata, new Field("typed_value", new ListType(Int32Type.Default), true));
        VariantShredding.CheckLayout(new StructType([metadata, new Field("value", BinaryViewType.Default, true)]));
    }
}
