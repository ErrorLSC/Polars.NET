using System.Text.Json;
using Kaminari.Sazanami.Kernels;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Thrift;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// A Parquet footer's statistics folded into a file's, as Delta's stats JSON and Iceberg's data file metrics both
/// take them (one fold, one trust rule): which statistics count (column orders), unsigned integers, NaN, -0 and +0.
/// The footers are built by hand; Delta's are read both parsed and in place from their bytes, to the same JSON.
/// </summary>
public class FooterStatisticsRulesTests
{
    private const int Rows = 10;

    /// <summary>A leaf of the footer: its name, physical type, annotation, and Delta and Iceberg types.</summary>
    private sealed record Column(string Name, ParquetType Type, DeltaType Delta, IcebergPrimitive Iceberg, LogicalType? Logical = null);

    private static readonly Column I = new("i", ParquetType.Int64, new PrimitiveType(PrimitiveType.Long), IcebergPrimitive.Long);
    private static readonly Column S = new("s", ParquetType.ByteArray, new PrimitiveType(PrimitiveType.String), IcebergPrimitive.String, new LogicalType(LogicalTypeKind.String));
    private static readonly Column U = new("u", ParquetType.Int32, new PrimitiveType(PrimitiveType.Long), IcebergPrimitive.Int,
        new LogicalType(LogicalTypeKind.Integer) { BitWidth = 32, IsSigned = false });
    private static readonly Column D = new("d", ParquetType.Double, new PrimitiveType(PrimitiveType.Double), IcebergPrimitive.Double);

    /// <summary>A footer of <paramref name="columns"/>, a row group per entry of <paramref name="groups"/> (each column's statistics).</summary>
    private static FileMetaData Footer(Column[] columns, bool orders, params Statistics?[][] groups) =>
        Footer(columns, orders ? [.. columns.Select(_ => ColumnOrder.TypeDefinedOrder)] : null, groups);

    private static FileMetaData Footer(Column[] columns, ColumnOrder[]? orders, params Statistics?[][] groups) => new()
    {
        Version = 2,
        Schema = [new SchemaElement { Name = "root", NumChildren = columns.Length },
            .. columns.Select((c, i) => new SchemaElement { Name = c.Name, Type = c.Type, Repetition = FieldRepetition.Optional, LogicalType = c.Logical, FieldId = i + 1 })],
        NumRows = Rows * groups.Length,
        RowGroups = [.. groups.Select(g => new RowGroup
        {
            TotalByteSize = 1, NumRows = Rows,
            Columns = [.. columns.Select((c, i) => new ColumnChunk
            {
                MetaData = new ColumnMetaData
                {
                    Type = c.Type, Encodings = [ParquetEncoding.Plain], PathInSchema = [c.Name], Codec = CompressionCodec.Uncompressed,
                    NumValues = Rows, TotalUncompressedSize = 1, TotalCompressedSize = 1, DataPageOffset = 4, Statistics = g[i],
                },
            })],
        })],
        ColumnOrders = orders,
    };

    /// <summary>Delta's statistics of the footer: parsed and read in place, the same.</summary>
    private static JsonElement Delta(FileMetaData footer, Column[] columns)
    {
        StructField[] fields = [.. columns.Select(c => new StructField { Name = c.Name, Type = c.Delta, Nullable = true })];
        string parsed = FileStatistics.FromParquet(ParquetMetadata.FromThrift(footer), fields);
        var w = new ThriftCompactWriter();
        footer.Write(w);
        using ParquetFooter bytes = ParquetFooter.Of(w.WrittenSpan);
        Assert.Equal(parsed, FileStatistics.FromFooter(bytes, new StatisticsLeaves(FileStatistics.IndexedLeaves(fields, null))));
        return JsonDocument.Parse(parsed).RootElement.Clone();
    }

    private static string? Bound(JsonElement stats, string part, string column) =>
        stats.TryGetProperty(part, out JsonElement values) && values.TryGetProperty(column, out JsonElement v) ? v.GetRawText() : null;

    /// <summary>Iceberg's lower and upper bounds of the footer, by column name (hex).</summary>
    private static (Dictionary<string, string> Lower, Dictionary<string, string> Upper) Iceberg(FileMetaData footer, Column[] columns)
    {
        var schema = new IcebergSchema(0, new IcebergStruct([.. columns.Select((c, i) => new IcebergField(i + 1, c.Name, false, c.Iceberg))]), []);
        ContentFile file = DataFileMetrics.Of("f.parquet", 1, footer, schema, new MetricsConfig(schema, new Dictionary<string, string> { ["write.metadata.metrics.default"] = "full" }), [], 0);
        Dictionary<string, string> Named((int, byte[])[] bounds) => bounds.ToDictionary(b => columns[b.Item1 - 1].Name, b => Convert.ToHexString(b.Item2));
        return (Named(file.LowerBounds!), Named(file.UpperBounds!));
    }

    private static Statistics Typed(byte[] min, byte[] max, long nulls = 0) => new() { MinValue = min, MaxValue = max, NullCount = nulls };

    private static Statistics Legacy(byte[] min, byte[] max, long nulls = 0) => new() { Min = min, Max = max, NullCount = nulls };

    private static byte[] L(long v) => LittleEndianBytes.Int64(v);

    private static byte[] Utf8(string s) => System.Text.Encoding.UTF8.GetBytes(s);

    [Fact]
    public void With_column_orders_only_min_value_and_max_value_count()
    {
        // Row group 0's deprecated min / max lie (as the lying-statistics probe has them): they are not read.
        Column[] columns = [I, S];
        FileMetaData footer = Footer(columns, orders: true,
            [new Statistics { MinValue = L(5), MaxValue = L(9), Min = L(-100), Max = L(100), NullCount = 0 }, Typed(Utf8("b"), Utf8("c"))],
            [Typed(L(10), L(19)), Typed(Utf8("a"), Utf8("d"))]);
        JsonElement delta = Delta(footer, columns);
        Assert.Equal(("5", "19", "\"a\"", "\"d\""), (Bound(delta, "minValues", "i"), Bound(delta, "maxValues", "i"), Bound(delta, "minValues", "s"), Bound(delta, "maxValues", "s")));
        var (lower, upper) = Iceberg(footer, columns);
        Assert.Equal((Convert.ToHexString(L(5)), Convert.ToHexString(L(19)), "61", "64"), (lower["i"], upper["i"], lower["s"], upper["s"]));

        // A row group with only deprecated bounds has none that count: the file has none.
        footer = Footer(columns, orders: true, [Legacy(L(0), L(9)), Legacy(Utf8("a"), Utf8("b"))], [Typed(L(10), L(19)), Typed(Utf8("a"), Utf8("d"))]);
        delta = Delta(footer, columns);
        Assert.Null(Bound(delta, "minValues", "i"));
        Assert.Null(Bound(delta, "minValues", "s"));
        Assert.Empty(Iceberg(footer, columns).Lower);
    }

    [Fact]
    public void A_chunk_bound_Delta_cannot_read_leaves_the_file_without_that_bound()
    {
        // Row group 0's maximum is cut inside a character (not UTF-8): though below row group 1's, the file has no maximum.
        Column[] columns = [S];
        FileMetaData footer = Footer(columns, orders: true, [Typed(Utf8("a"), [(byte)'b', 0xC3])], [Typed(Utf8("a"), Utf8("z"))]);
        JsonElement delta = Delta(footer, columns);
        Assert.Equal(("\"a\"", null), (Bound(delta, "minValues", "s"), Bound(delta, "maxValues", "s")));
    }

    [Fact]
    public void A_leaf_whose_column_order_does_not_fit_its_type_has_no_bounds()
    {
        // IEEE 754 total order is a float's, not an integer's: the integer's min_value / max_value mean nothing here.
        Column[] columns = [I, D];
        byte[] one = LittleEndianBytes.Double(1);
        FileMetaData footer = Footer(columns, [ColumnOrder.Ieee754TotalOrder, ColumnOrder.Ieee754TotalOrder], [Typed(L(1), L(2)), Typed(one, one)]);
        JsonElement delta = Delta(footer, columns);
        Assert.Equal((null, "1"), (Bound(delta, "minValues", "i"), Bound(delta, "minValues", "d")));
        var (lower, _) = Iceberg(footer, columns);
        Assert.False(lower.ContainsKey("i"));
        Assert.True(lower.ContainsKey("d"));
    }

    [Fact]
    public void Without_column_orders_the_deprecated_bounds_of_signed_fixed_width_types_count()
    {
        // min_value without column orders means nothing (Parquet's rule; pyarrow and Polars ignore it); the
        // deprecated min / max of integers and floats were in their signed order, those of strings were not.
        Column[] columns = [I, S];
        FileMetaData footer = Footer(columns, orders: false,
            [new Statistics { MinValue = L(50), MaxValue = L(90), Min = L(0), Max = L(9), NullCount = 0 }, Legacy(Utf8("a"), Utf8("b"))],
            [Legacy(L(10), L(19)), Typed(Utf8("a"), Utf8("d"))]);
        JsonElement delta = Delta(footer, columns);
        Assert.Equal(("0", "19"), (Bound(delta, "minValues", "i"), Bound(delta, "maxValues", "i")));
        Assert.Null(Bound(delta, "minValues", "s"));
        Assert.Equal("0", delta.GetProperty("nullCount").GetProperty("s").GetRawText());
        var (lower, upper) = Iceberg(footer, columns);
        Assert.Equal((Convert.ToHexString(L(0)), Convert.ToHexString(L(19))), (lower["i"], upper["i"]));
        Assert.False(lower.ContainsKey("s") || upper.ContainsKey("s"));
    }

    [Fact]
    public void Unsigned_integers_order_unsigned_and_a_value_past_the_signed_type_is_no_bound()
    {
        // UINT32 (read by Delta as a long, as CONVERT types it): 4294967280 is the greatest. Iceberg's int cannot hold it.
        Column[] columns = [U];
        FileMetaData footer = Footer(columns, orders: true,
            [Typed(LittleEndianBytes.Int32(1), LittleEndianBytes.Int32(2))], [Typed(LittleEndianBytes.Int32(3), LittleEndianBytes.Int32(unchecked((int)0xFFFFFFF0)))]);
        JsonElement delta = Delta(footer, columns);
        Assert.Equal(("1", "4294967280"), (Bound(delta, "minValues", "u"), Bound(delta, "maxValues", "u")));
        var (lower, upper) = Iceberg(footer, columns);
        Assert.Equal("01000000", lower["u"]);
        Assert.False(upper.ContainsKey("u"));
    }

    [Fact]
    public void NaN_is_no_bound_and_minus_zero_is_below_zero()
    {
        Column[] columns = [D];
        static byte[] F(double v) => LittleEndianBytes.Double(v);
        // A NaN bound: the file has no such bound.
        FileMetaData footer = Footer(columns, orders: true, [Typed(F(1), F(double.NaN))], [Typed(F(2), F(3))]);
        JsonElement delta = Delta(footer, columns);
        Assert.Equal(("1", null), (Bound(delta, "minValues", "d"), Bound(delta, "maxValues", "d")));
        var (lower, upper) = Iceberg(footer, columns);
        Assert.Equal(Convert.ToHexString(F(1)), lower["d"]);
        Assert.False(upper.ContainsKey("d"));

        // A group of NaN and nulls only (its NaN count given) changes no bound in Iceberg's metrics.
        footer = Footer(columns, orders: true, [new Statistics { NullCount = 4, NanCount = 6 }], [Typed(F(2), F(3))]);
        (lower, upper) = Iceberg(footer, columns);
        Assert.Equal((Convert.ToHexString(F(2)), Convert.ToHexString(F(3))), (lower["d"], upper["d"]));

        // -0 below +0 (Java's order), whichever group holds which.
        footer = Footer(columns, orders: true, [Typed(F(0.0), F(0.0))], [Typed(F(-0.0), F(-0.0))]);
        delta = Delta(footer, columns);
        Assert.Equal(("-0", "0"), (Bound(delta, "minValues", "d"), Bound(delta, "maxValues", "d")));
        (lower, upper) = Iceberg(footer, columns);
        Assert.Equal((Convert.ToHexString(F(-0.0)), Convert.ToHexString(F(0.0))), (lower["d"], upper["d"]));
    }
}
