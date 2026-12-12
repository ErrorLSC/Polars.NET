using Kaminari.Sazanami.Kernels;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Pruning;
using Kaminari.Seseragi.Files.Pruning;

namespace Seseragi.Files.Tests.Parquet;

/// <summary>
/// The fold of a leaf's footer statistics over row groups that Delta's file statistics and Iceberg's data file
/// metrics share: which statistics are trusted (<see cref="FooterBounds"/>), how bounds order, when a file's bound is
/// known.
/// </summary>
public class FooterBoundsFoldTests
{
    private static ParquetSchemaElement Leaf(int physical, bool unsigned = false, int? scale = null, string? annotation = null) =>
        new("c", physical, 1, 0, physical == 7 ? 2 : null, scale, null, IsUnsigned: unsigned, Annotation: annotation);

    [Fact]
    public void Orders_follow_the_physical_type_and_annotation()
    {
        Assert.Equal(new BoundOrder(StoredBounds.Boolean), BoundOrder.Of(Leaf(0)));
        Assert.Equal(new BoundOrder(StoredBounds.Int32, Unsigned: true), BoundOrder.Of(Leaf(1, unsigned: true)));
        Assert.Equal(new BoundOrder(StoredBounds.Int64), BoundOrder.Of(Leaf(2)));
        Assert.Null(BoundOrder.Of(Leaf(3))); // INT96
        Assert.Equal(new BoundOrder(StoredBounds.BigEndianVariable), BoundOrder.Of(Leaf(6, scale: 2)));
        Assert.Equal(new BoundOrder(StoredBounds.BigEndianVariable), BoundOrder.Of(Leaf(7, scale: 2)));
        Assert.Equal(new BoundOrder(StoredBounds.Half), BoundOrder.Of(Leaf(7, annotation: "FLOAT16")));
        Assert.Null(BoundOrder.Of(Leaf(7, annotation: "INTERVAL")));
        Assert.Equal(new BoundOrder(StoredBounds.Bytes), BoundOrder.Of(Leaf(6)));
        Assert.Equal(new BoundOrder(StoredBounds.Int32), BoundOrder.Of(Leaf(1, scale: 2))); // a decimal of INT32 orders as one
    }

    [Fact]
    public void Bounds_compare_in_the_types_order()
    {
        static int Sign(BoundOrder o, byte[] a, byte[] b) => Math.Sign(o.Compare(a, b));
        Assert.Equal(-1, Sign(new(StoredBounds.Int32), LittleEndianBytes.Int32(-1), LittleEndianBytes.Int32(1)));
        Assert.Equal(1, Sign(new(StoredBounds.Int32, Unsigned: true), LittleEndianBytes.Int32(-1), LittleEndianBytes.Int32(1)));
        Assert.Equal(1, Sign(new(StoredBounds.Int64, Unsigned: true), LittleEndianBytes.Int64(long.MinValue), LittleEndianBytes.Int64(long.MaxValue)));
        Assert.Equal(-1, Sign(new(StoredBounds.Int64), LittleEndianBytes.Int64(long.MinValue), LittleEndianBytes.Int64(long.MaxValue)));
        // -0 below +0, as Java's Double.compare orders them; otherwise by value.
        Assert.Equal(-1, Sign(new(StoredBounds.Double), LittleEndianBytes.Double(-0.0), LittleEndianBytes.Double(0.0)));
        Assert.Equal(1, Sign(new(StoredBounds.Float), LittleEndianBytes.Single(0.0f), LittleEndianBytes.Single(-0.0f)));
        Assert.Equal(-1, Sign(new(StoredBounds.Double), LittleEndianBytes.Double(-2), LittleEndianBytes.Double(-1)));
        Assert.Equal(-1, Sign(new(StoredBounds.Half), [0x00, 0xBC], [0x00, 0x3C])); // -1 < 1, though its bytes are greater
        Assert.Equal(-1, Sign(new(StoredBounds.BigEndianVariable), [0xFF, 0x7F], [0x01])); // -129 < 1, of other lengths
        Assert.Equal(1, Sign(new(StoredBounds.Bytes), [0xC3, 0xA9], [0x7A])); // é after z: unsigned bytes
        Assert.Equal(1, Sign(new(StoredBounds.Boolean), [0x01], [0x00]));
    }

    [Fact]
    public void A_bound_of_another_width_or_NaN_is_none()
    {
        Assert.False(new BoundOrder(StoredBounds.Int32).Usable([1, 0]));
        Assert.True(new BoundOrder(StoredBounds.Int32).Usable([1, 0, 0, 0]));
        Assert.False(new BoundOrder(StoredBounds.Int32).Usable([1, 0, 0, 0, 0]));
        Assert.False(new BoundOrder(StoredBounds.Int64).Usable([1, 0, 0, 0]));
        Assert.False(new BoundOrder(StoredBounds.Double).Usable(LittleEndianBytes.Double(double.NaN)));
        Assert.False(new BoundOrder(StoredBounds.Float).Usable(LittleEndianBytes.Single(float.NaN)));
        Assert.False(new BoundOrder(StoredBounds.Half).Usable([0x00, 0x7E]));
        Assert.True(new BoundOrder(StoredBounds.Double).Usable(LittleEndianBytes.Double(double.PositiveInfinity)));
        Assert.False(new BoundOrder(StoredBounds.BigEndianVariable).Usable([]));
        Assert.True(new BoundOrder(StoredBounds.Bytes).Usable([]));
    }

    private static readonly BoundOrder s_long = new(StoredBounds.Int64);

    private static BoundBytes B(long v) => BoundBytes.Of(LittleEndianBytes.Int64(v));

    private static long V(BoundBytes b) => BitConverter.ToInt64(b.Array!);

    [Fact]
    public void A_file_bound_is_the_least_and_greatest_of_its_chunks()
    {
        var fold = new LeafBoundsFold();
        fold.Add(B(5), B(9), 1, null, 10, s_long, []);
        fold.Add(B(-3), B(7), 0, null, 10, s_long, []);
        fold.Add(B(6), B(12), 2, null, 10, s_long, []);
        Assert.True(fold.HasMin && fold.HasMax);
        Assert.Equal((-3, 12), (V(fold.Min), V(fold.Max)));
        Assert.Equal((3, false), (fold.NullCount, fold.NullsUnknown));
    }

    [Fact]
    public void Chunks_without_values_change_no_bound()
    {
        var fold = new LeafBoundsFold();
        fold.Add(B(1), B(2), 0, null, 10, s_long, []);
        fold.Add(default, default, 10, null, 10, s_long, []);        // nulls only
        fold.Add(default, default, 4, 6, 10, s_long, []);            // nulls and NaN only
        fold.Add(default, default, null, null, 0, s_long, []);       // no values
        Assert.Equal((1, 2), (V(fold.Min), V(fold.Max)));
        Assert.True(fold.HasMin && fold.HasMax);
        Assert.True(fold.NullsUnknown); // one chunk gave no null count
    }

    [Fact]
    public void A_chunk_with_values_but_no_usable_bound_leaves_the_file_without_one()
    {
        var fold = new LeafBoundsFold();
        fold.Add(B(1), B(2), 0, null, 10, s_long, []);
        fold.Add(default, B(3), null, null, 10, s_long, []); // nulls unknown: values may be there
        Assert.False(fold.HasMin);
        Assert.True(fold.HasMax);
        fold.Add(BoundBytes.Of([1, 2]), B(4), 0, null, 10, s_long, []); // of another width
        Assert.False(fold.HasMin);
        Assert.Equal(4, V(fold.Max));

        var none = new LeafBoundsFold();
        none.Add(B(1), B(2), 0, null, 10, null, []); // a type without an order
        Assert.False(none.HasMin || none.HasMax);
        Assert.Equal(0, none.NullCount);

        var nan = new LeafBoundsFold();
        nan.Add(BoundBytes.Of(LittleEndianBytes.Double(1)), BoundBytes.Of(LittleEndianBytes.Double(double.NaN)), 0, null, 10, new(StoredBounds.Double), []);
        Assert.True(nan.HasMin);
        Assert.False(nan.HasMax);
    }

    [Fact]
    public void Bounds_read_in_place_are_ranges_of_the_footer()
    {
        byte[] footer = [0xAA, .. LittleEndianBytes.Int64(7), .. LittleEndianBytes.Int64(-7), 0xBB];
        var fold = new LeafBoundsFold();
        fold.Add(BoundBytes.At(1, 8), BoundBytes.At(1, 8), 0, null, 1, s_long, footer);
        fold.Add(BoundBytes.At(9, 8), BoundBytes.At(9, 8), 0, null, 1, s_long, footer);
        Assert.Equal(-7, BitConverter.ToInt64(fold.Min.In(footer)));
        Assert.Equal(7, BitConverter.ToInt64(fold.Max.In(footer)));
        Assert.Null(fold.Min.Array);
    }

    private static string Hex((byte[]? Min, byte[]? Max) bounds) => $"{Convert.ToHexString(bounds.Min ?? [])}-{Convert.ToHexString(bounds.Max ?? [])}";

    [Fact]
    public void Statistics_are_trusted_as_Arrow_Cpp_trusts_them()
    {
        var both = new Statistics { MinValue = [1], MaxValue = [2], Min = [3], Max = [4] };
        BoundOrder signed = new(StoredBounds.Int32), unsigned = new(StoredBounds.Int32, Unsigned: true), text = new(StoredBounds.Bytes), real = new(StoredBounds.Double);
        // With column orders: min_value / max_value under an order that fits the type.
        var ordered = new FooterBounds([ColumnOrder.TypeDefinedOrder, ColumnOrder.Ieee754TotalOrder], 2);
        Assert.Equal("01-02", Hex(ordered.Pick(both, 0, signed)));
        Assert.Equal("01-02", Hex(ordered.Pick(both, 1, real)));
        Assert.Equal("-", Hex(ordered.Pick(both, 1, signed))); // IEEE 754 total order is no integer's
        Assert.Equal("-", Hex(ordered.Pick(both, 0, null))); // a type without an order
        Assert.Equal("-", Hex(ordered.Pick(null, 0, signed)));
        Assert.Equal("-", Hex(new FooterBounds([ColumnOrder.TypeDefinedOrder], 2).Pick(both, 0, signed))); // orders of another count
        // Without: the deprecated min / max of signed fixed-width types only.
        var old = new FooterBounds(null, 2);
        Assert.Equal("03-04", Hex(old.Pick(both, 0, signed)));
        Assert.Equal("03-04", Hex(old.Pick(both, 0, real)));
        Assert.Equal("-", Hex(old.Pick(both, 0, unsigned)));
        Assert.Equal("-", Hex(old.Pick(both, 0, text)));
    }
}
