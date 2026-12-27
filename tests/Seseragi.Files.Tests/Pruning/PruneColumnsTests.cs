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

/// <summary>A list of whole numbers looked for as one, against the equalities it stands for.</summary>
public class IntegerListNodeTests
{
    private sealed class Unit(LeafStatistics? statistics, HashSet<Int128>? bloom) : IUnitStatistics
    {
        public bool TryGet(int leaf, LeafDomain domain, out LeafStatistics found)
        {
            found = statistics.GetValueOrDefault();
            return statistics is not null;
        }

        public bool MightContain(int leaf, LeafDomain domain, in Bound literal) => bloom?.Contains(literal.Integer) != false;
    }

    [Fact]
    public void A_list_gives_what_an_equality_with_each_gives()
    {
        LeafDomain domain = LeafDomain.Create(0, new LeafColumn(Int64Type.Default, StoredBounds.Int64))!;
        Random random = new(9);
        for (int round = 0; round < 40_000; round++)
        {
            Int128[] values = [.. Enumerable.Range(0, random.Next(2, 9)).Select(_ => (Int128)(random.Next(12) == 0 ? long.MaxValue : random.Next(-9, 10))).Distinct().Order()];
            byte[]? Bytes(int extreme) => random.Next(8) switch { 0 => null, 1 when random.Next(6) == 0 => [1], 2 => BitConverter.GetBytes(extreme < 0 ? long.MinValue : long.MaxValue), _ => BitConverter.GetBytes((long)random.Next(-11, 12)) };
            byte[]? min = Bytes(-1), max = random.Next(5) == 0 ? min : Bytes(1); // the least above the greatest too: damage
            long count = random.Next(1, 5);
            LeafStatistics? statistics = random.Next(20) == 0 ? null : new(min, max, random.Next(4) == 0 ? null : random.Next((int)count + 1), count, null);
            HashSet<Int128>? bloom = random.Next(2) == 0 ? null : [.. values.Where(_ => random.Next(3) == 0)];
            Unit unit = new(statistics, bloom);
            PruneNode apart = new OrNode([.. values.Select(v => new LeafNode(domain, LeafTest.Eq, new Bound(v), excludeNaN: false))]);
            Outcomes expected = apart.Evaluate(unit), given = new IntegerListNode(domain, values, blooms: true).Evaluate(unit);
            // (Of a least above the greatest nothing is assumed: the list then keeps what the equalities may leave out.)
            bool damaged = min is { Length: 8 } && max is { Length: 8 } && BitConverter.ToInt64(min) > BitConverter.ToInt64(max);
            Assert.True(damaged ? (expected & ~given) == 0 : expected == given, $"{string.Join(",", values)} in {(min is null ? "?" : Convert.ToHexString(min))}..{(max is null ? "?" : Convert.ToHexString(max))}, {statistics}: {given}, not {expected}");
        }
    }
}
