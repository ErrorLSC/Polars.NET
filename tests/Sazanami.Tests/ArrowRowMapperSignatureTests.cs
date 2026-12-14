using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Data.Mapping;

namespace Sazanami.Tests;

/// <summary>
/// A compiled row mapper is used only for the types it was compiled for, those of nested fields included: read with the width of
/// another type, a buffer gives values of other rows and of other memory.
/// </summary>
public sealed class ArrowRowMapperSignatureTests
{
    private sealed record Inner(long Id);
    private sealed record Outer(Inner In);
    private sealed record Row(Outer Out);

    [Fact]
    public void A_nested_field_of_another_type_is_read_as_its_own()
    {
        Assert.Equal([1, 2, 3], Read(new Int64Array.Builder().AppendRange([1, 2, 3]).Build()));
        Assert.Equal([1, 2, 3], Read(new Int32Array.Builder().AppendRange([1, 2, 3]).Build()));
        Assert.Equal([1, 2, 3], Read(new Int16Array.Builder().AppendRange([1, 2, 3]).Build()));
        Assert.Equal([1, 2, 3], Read(new Int64Array.Builder().AppendRange([1, 2, 3]).Build()));
    }

    [Fact]
    public void Signatures_tell_types_apart_at_any_depth()
    {
        IArrowType[] types =
        [
            Int32Type.Default, Int64Type.Default, new TimestampType(TimeUnit.Microsecond, default(string?)), new TimestampType(TimeUnit.Millisecond, default(string?)), new TimestampType(TimeUnit.Microsecond, "UTC"),
            new Decimal128Type(10, 2), new Decimal128Type(10, 3), new FixedSizeBinaryType(16), new FixedSizeBinaryType(12),
            new DictionaryType(Int32Type.Default, StringType.Default, false), new DictionaryType(UInt32Type.Default, StringType.Default, false),
        ];
        string[] signatures =
        [
            .. types.Select(Signature), .. types.Select(t => Signature(Struct(t))), .. types.Select(t => Signature(Struct(Struct(t)))),
            .. types.Select(t => Signature(new ListType(t))), .. types.Select(t => Signature(new ListType(Struct(t)))),
            .. types.Select(t => Signature(new FixedSizeListType(t, 2))), Signature(new FixedSizeListType(types[0], 3)),
        ];
        Assert.Equal(signatures.Length, signatures.Distinct().Count());
        // A name holds any character.
        Assert.NotEqual(Named("a", "b:Int32 ,1:c"), Named("a:Int32 ,1:b", "c"));

        static StructType Struct(IArrowType field) => new([new Field("f", field, true)]);
        static string Signature(IArrowType type) => ArrowRowMapper<Row>.ComputeSchemaSignature(new Schema([new Field("c", type, true)], null));
        static string Named(params string[] names) => ArrowRowMapper<Row>.ComputeSchemaSignature(new Schema([.. names.Select(n => new Field(n, Int32Type.Default, true))], null));
    }

    /// <summary>The innermost values of a column of structs within structs, read as rows.</summary>
    private static long[] Read(IArrowArray ids)
    {
        StructType inner = new([new Field("Id", ids.Data.DataType, true)]), outer = new([new Field("In", inner, true)]);
        StructArray ins = new(inner, ids.Length, [ids], ArrowBuffer.Empty), outs = new(outer, ids.Length, [ins], ArrowBuffer.Empty);
        using RecordBatch batch = new(new Schema([new Field("Out", outer, true)], null), [outs], ids.Length);
        using var cursor = ArrowRowMapper<Row>.CreateCursor(batch);
        return [.. Enumerable.Range(0, ids.Length).Select(i => cursor.ReadRow(i).Out.In.Id)];
    }
}
