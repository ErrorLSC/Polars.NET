using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Data.Database;
using Kaminari.Sazanami.Data.Mapping;

namespace Sazanami.Tests;

/// <summary>Arrow's decimals are fixed-size binaries by their class: they are read as numbers all the same, in every width, and binaries of 16 bytes alone as Guids.</summary>
public sealed class FixedBinaryKindsTests
{
    private sealed record Row(decimal Value, decimal? Maybe);

    private static IArrowArray Decimals(IArrowType type, params int?[] unscaled)
    {
        int width = ((FixedWidthType)type).BitWidth / 8;
        byte[] bytes = new byte[unscaled.Length * width], valid = new byte[(unscaled.Length + 7) / 8];
        for (int i = 0; i < unscaled.Length; i++)
        {
            if (unscaled[i] is not { } value) continue;
            valid[i >> 3] |= (byte)(1 << (i & 7));
            bytes.AsSpan(i * width, width).Fill(value < 0 ? (byte)0xFF : (byte)0);
            MemoryMarshal.Write(bytes.AsSpan(i * width), value);
        }
        return ArrowArrayFactory.BuildArray(new ArrayData(type, unscaled.Length, unscaled.Count(static v => v is null), 0, [new ArrowBuffer(valid), new ArrowBuffer(bytes)]));
    }

    public static TheoryData<int> Widths => [32, 64, 128, 256];

    private static IArrowType Type(int bits, int precision = 9, int scale = 2) => bits switch
    {
        32 => new Decimal32Type(precision, scale),
        64 => new Decimal64Type(precision, scale),
        128 => new Decimal128Type(precision, scale),
        _ => new Decimal256Type(precision, scale),
    };

    [Theory]
    [MemberData(nameof(Widths))]
    public void DecimalsOfEveryWidthAreReadAsDecimals(int bits)
    {
        IArrowType type = Type(bits);
        Assert.False(ArrowTypes.IsFixedBinary(type));
        Assert.Equal(typeof(decimal), ArrowTypeResolver.GetNetTypeFromArrowType(type));
        int?[] unscaled = [123_456_789, null, -5, 0, -100];
        decimal?[] expected = [1_234_567.89m, null, -0.05m, 0m, -1m];

        Assert.Equal(expected, ArrowReader.ReadColumn<decimal?>(Decimals(type, unscaled)));
        IArrowArray sliced = ArrowArrayFactory.Slice(Decimals(type, unscaled), 2, 3);
        Assert.Equal(expected[2..], ArrowReader.ReadColumn<decimal?>(sliced));
        Assert.Equal(-0.05m, ArrowReader.ReadItem<decimal>(sliced, 0));
        Func<int, object?> read = ArrowReader.CreateAccessor(sliced, typeof(decimal));
        Assert.Equal([-0.05m, 0m, -1m], Enumerable.Range(0, 3).Select(read));
        Assert.Equal(-0.05m, sliced.GetDecimalValue(0));
        Assert.Equal("-0.05", sliced.FormatValue(0));

        Schema schema = new([new Field("Value", type, false), new Field("Maybe", type, true)], null);
        using (RecordBatch rows = new(schema, [Decimals(type, 7, -8), Decimals(type, null, 9)], 2))
        {
            using var cursor = ArrowRowMapper<Row>.CreateCursor(rows);
            Assert.Equal([new Row(0.07m, null), new Row(-0.08m, 0.09m)], [cursor.ReadRow(0), cursor.ReadRow(1)]);
        }
        // The same class of rows at another scale: read by its own.
        IArrowType finer = Type(bits, 9, 4);
        using (RecordBatch rows = new(new Schema([new Field("Value", finer, false), new Field("Maybe", finer, true)], null), [Decimals(finer, 7), Decimals(finer, 9)], 1))
        {
            using var cursor = ArrowRowMapper<Row>.CreateCursor(rows);
            Assert.Equal(new Row(0.0007m, 0.0009m), cursor.ReadRow(0));
        }
        string[] signatures = [.. ((IArrowType[])[type, finer, Type(bits, 8, 2)]).Select(static t => ArrowRowMapperHelpers.SchemaSignature(new Schema([new Field("c", t, true)], null)))];
        Assert.Equal(3, signatures.Distinct().Count());

        using ArrowToDbStream stream = new([new RecordBatch(schema, [Decimals(type, 7), Decimals(type, (int?)null)], 1)]);
        Assert.True(stream.Read());
        Assert.Equal(typeof(decimal), stream.GetFieldType(0));
        Assert.Equal(0.07m, stream.GetDecimal(0));
        Assert.True(stream.IsDBNull(1));
        var column = stream.GetSchemaTable()!.Rows[0];
        Assert.Equal(((short)9, (short)2), ((short)column["NumericPrecision"], (short)column["NumericScale"]));
    }

    [Fact]
    public void BinariesOf16BytesAloneAreGuids()
    {
        Assert.Equal(typeof(Guid), ArrowTypeResolver.GetNetTypeFromArrowType(new FixedSizeBinaryType(16)));
        Assert.Equal(typeof(byte[]), ArrowTypeResolver.GetNetTypeFromArrowType(new FixedSizeBinaryType(4)));
        Assert.True(ArrowTypes.IsFixedBinary(new FixedSizeBinaryType(16)));
        Assert.False(ArrowTypes.IsFixedBinary(BinaryType.Default));
        IArrowArray four = ArrowArrayFactory.BuildArray(new ArrayData(new FixedSizeBinaryType(4), 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer((byte[])[1, 2, 3, 4])]));
        using ArrowToDbStream stream = new([new RecordBatch(new Schema([new Field("b", new FixedSizeBinaryType(4), false)], null), [four], 1)]);
        Assert.True(stream.Read());
        Assert.Equal((byte[])[1, 2, 3, 4], (byte[])stream.GetValue(0));
    }
}
