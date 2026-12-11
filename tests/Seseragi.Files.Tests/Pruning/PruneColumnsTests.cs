using Apache.Arrow.Types;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Pruning;
using Kaminari.Seseragi.Files.Parquet.Schema;
using Kaminari.Seseragi.Files.Pruning;

namespace Seseragi.Files.Tests.Pruning;

/// <summary>
/// The columns a filter names, as formats give them to the shared compiler: struct fields found under their struct
/// (not a top-level column of the same name), Parquet's repeated leaves not compared, and which footer statistics a
/// Parquet leaf's bounds may be read from (column orders, the deprecated signed min and max).
/// </summary>
public class PruneColumnsTests
{
    [Fact]
    public void A_struct_field_is_found_under_its_struct_not_by_its_name_alone()
    {
        var tree = new PruneTree();
        int top = tree.AddLeaf(null, "x", new LeafColumn(Int64Type.Default, StoredBounds.Int64));
        PruneColumn n = tree.AddStruct(null, "n");
        int nested = tree.AddLeaf(n, "x", new LeafColumn(Int32Type.Default, StoredBounds.Int32));
        int other = tree.AddLeaf(null, "y", null);

        Assert.Equal(top, tree.Find(null, "x")!.Value.Leaf);
        Assert.Equal(nested, tree.Find(tree.Find(null, "n"), "x")!.Value.Leaf);
        Assert.False(tree.Find(null, "n")!.Value.IsLeaf);
        Assert.Null(tree.Find(tree.Find(null, "n"), "y")); // a top-level column is no field of the struct
        Assert.Null(tree.Leaf(other)); // numbered, not compared
        Assert.Equal(3, tree.LeafCount);
    }

    [Fact]
    public void A_parquet_leaf_under_a_repeated_field_is_not_compared()
    {
        ParquetSchemaTree tree = ParquetSchemaTree.Build([
            new SchemaElement { Name = "schema", NumChildren = 2 },
            new SchemaElement { Name = "r", Type = ParquetType.Int32, Repetition = FieldRepetition.Repeated },
            new SchemaElement { Name = "o", Type = ParquetType.Int32, Repetition = FieldRepetition.Optional },
        ]);
        var columns = new ParquetPruneColumns(tree, new ParquetReadOptions());
        Assert.Null(columns.Leaf(columns.Find(null, "r")!.Value.Leaf));
        Assert.Equal(new LeafColumn(Int32Type.Default, StoredBounds.Int32), columns.Leaf(columns.Find(null, "o")!.Value.Leaf));
    }

    [Fact]
    public void Footer_bounds_are_read_under_an_order_that_fits_or_signed_without_orders()
    {
        LeafDomain integer = LeafDomain.Create(0, new LeafColumn(Int32Type.Default, StoredBounds.Int32))!;
        LeafDomain unsigned = LeafDomain.Create(0, new LeafColumn(UInt32Type.Default, StoredBounds.Int32))!;
        LeafDomain floating = LeafDomain.Create(0, new LeafColumn(DoubleType.Default, StoredBounds.Double))!;
        LeafDomain text = LeafDomain.Create(0, new LeafColumn(StringType.Default, StoredBounds.Bytes))!;

        var typed = new FooterBounds([ColumnOrder.TypeDefinedOrder], 1);
        Assert.True(typed.Typed(integer));
        Assert.True(typed.Typed(text));
        Assert.False(typed.Legacy(integer)); // with orders, only min_value / max_value

        var ieee = new FooterBounds([ColumnOrder.Ieee754TotalOrder], 1);
        Assert.True(ieee.Typed(floating));
        Assert.False(ieee.Typed(integer)); // IEEE 754 total order fits floating leaves only

        Assert.False(new FooterBounds([ColumnOrder.TypeDefinedOrder, ColumnOrder.TypeDefinedOrder], 1).Typed(integer)); // not one per leaf

        var none = new FooterBounds(null, 1);
        Assert.False(none.Typed(integer));
        Assert.True(none.Legacy(integer));
        Assert.True(none.Legacy(floating));
        Assert.False(none.Legacy(unsigned)); // the old order was signed
        Assert.False(none.Legacy(text));
    }
}
