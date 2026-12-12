using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Schema;
using Kaminari.Seseragi.Files.Pruning;

namespace Kaminari.Seseragi.Files.Parquet.Pruning;

/// <summary>
/// A Parquet file's columns as the filter compiler names them: its schema tree, each leaf read as
/// <see cref="LeafTypes"/> maps it (with the reader's options) and its bounds stored as its physical type stores them.
/// A leaf under a repeated field, or of a type whose bounds are not modelled (INT96 and 12-byte timestamps, intervals,
/// binaries), holds nothing the filter can test.
/// </summary>
internal sealed class ParquetPruneColumns(ParquetSchemaTree tree, ParquetReadOptions options) : PruneColumns
{
    public override PruneColumn? Find(PruneColumn? parent, string name)
    {
        var node = (SchemaNode?)parent?.Node ?? tree.Root;
        foreach (SchemaNode child in node.Children)
        {
            if (child.Name == name) return new PruneColumn(child, child.LeafIndex);
        }
        return null;
    }

    public override LeafColumn? Leaf(int leaf)
    {
        try
        {
            return Column(tree.Leaves[leaf], options);
        }
        catch (ParquetFormatException)
        {
            return null; // the read reports a type it cannot map; pruning just keeps
        }
    }

    /// <summary>What <paramref name="leaf"/> holds; null when nothing about it can be tested.</summary>
    /// <exception cref="ParquetFormatException">The leaf's type does not map (<see cref="LeafTypes.Resolve"/>).</exception>
    public static LeafColumn? Column(SchemaNode leaf, ParquetReadOptions options)
    {
        if (leaf.MaxRepetition != 0) return null; // a row holds many values: no row-level meaning
        LeafType type = LeafTypes.Resolve(leaf.Element, options);
        StoredBounds? stored = type.Kind switch
        {
            ValueKind.Boolean => StoredBounds.Boolean,
            ValueKind.Int32 or ValueKind.Int8 or ValueKind.Int16 or ValueKind.UInt8 or ValueKind.UInt16 or ValueKind.DecimalFromInt32 => StoredBounds.Int32,
            ValueKind.Int64 or ValueKind.DecimalFromInt64 => StoredBounds.Int64,
            ValueKind.Float => StoredBounds.Float,
            ValueKind.Double => StoredBounds.Double,
            ValueKind.Float16 => StoredBounds.Half,
            ValueKind.DecimalFromBytes => leaf.Element.Type == ParquetType.FixedLenByteArray ? StoredBounds.BigEndianFixed : StoredBounds.BigEndianVariable,
            ValueKind.Utf8 => StoredBounds.Bytes,
            _ => null, // INT96 and 12-byte timestamps, intervals, binaries, nulls
        };
        return stored is { } s ? new LeafColumn(type.ArrowType, s, leaf.Element.TypeLength ?? 0) : null;
    }
}

/// <summary>
/// Which statistics of a Parquet footer a leaf's bounds may be read from (probed against pyarrow 26 / Arrow C++, see
/// the pushdown notes): with column orders, only <c>min_value</c> / <c>max_value</c> and only under an order that fits
/// the type; without, only the deprecated <c>min</c> / <c>max</c>, and only for signed fixed-width physical types
/// (their old byte order was signed comparison).
/// </summary>
/// <param name="Orders">The file's column orders, or null when it has none.</param>
/// <param name="LeafCount">The number of leaves of the file (column orders must give one each).</param>
internal readonly record struct FooterBounds(ColumnOrder[]? Orders, int LeafCount)
{
    public static FooterBounds Of(FileMetaData meta, ParquetSchemaTree tree) => new(meta.ColumnOrders, tree.Leaves.Length);

    /// <summary>Whether <c>min_value</c> / <c>max_value</c> may be used (the file gives this leaf an order that fits it).</summary>
    public bool Typed(LeafDomain domain) => Typed(domain.Leaf, domain.Kind == DomainKind.Floating);

    /// <summary>Whether the deprecated signed <c>min</c> / <c>max</c> may be used (no column orders, a signed fixed-width type).</summary>
    public bool Legacy(LeafDomain domain) => Legacy(domain.Stored, domain.Unsigned);

    /// <inheritdoc cref="Typed(LeafDomain)"/>
    public bool Typed(int leaf, BoundOrder order) => Typed(leaf, order.Stored is StoredBounds.Float or StoredBounds.Double or StoredBounds.Half);

    /// <inheritdoc cref="Legacy(LeafDomain)"/>
    public bool Legacy(BoundOrder order) => Legacy(order.Stored, order.Unsigned);

    /// <summary>
    /// The bounds of a chunk's statistics that may be used for <paramref name="leaf"/> (of <paramref name="order"/>):
    /// <c>min_value</c> / <c>max_value</c>, the deprecated <c>min</c> / <c>max</c>, or none.
    /// </summary>
    public (byte[]? Min, byte[]? Max) Pick(Statistics? statistics, int leaf, BoundOrder? order) => statistics is null || order is not { } o ? default
        : Typed(leaf, o) ? (statistics.MinValue, statistics.MaxValue)
        : Legacy(o) ? (statistics.Min, statistics.Max)
        : default;

    /// <summary><see cref="Typed(int, BoundOrder)"/> by a file's column orders read elsewhere (in place from a footer's bytes).</summary>
    public static bool Typed(ReadOnlySpan<ColumnOrder> orders, int leafCount, int leaf, BoundOrder order) =>
        Typed(orders, leafCount, leaf, order.Stored is StoredBounds.Float or StoredBounds.Double or StoredBounds.Half);

    private bool Typed(int leaf, bool floating) => Orders is not null && Typed(Orders, LeafCount, leaf, floating);

    private static bool Typed(ReadOnlySpan<ColumnOrder> orders, int leafCount, int leaf, bool floating)
    {
        if (orders.Length != leafCount || (uint)leaf >= (uint)leafCount) return false;
        ColumnOrder order = orders[leaf];
        return order == ColumnOrder.TypeDefinedOrder || order == ColumnOrder.Ieee754TotalOrder && floating;
    }

    private bool Legacy(StoredBounds stored, bool unsigned) =>
        Orders is null && stored is StoredBounds.Int32 or StoredBounds.Int64 or StoredBounds.Float or StoredBounds.Double && !unsigned;
}

/// <summary>The statistics of a row group's column chunks, by the rules of each leaf, and its Bloom filters when loaded.</summary>
internal sealed class RowGroupStatistics(RowGroup group, FooterBounds bounds, Func<int, Kaminari.Sazanami.Filters.SplitBlockBloomFilter?>? blooms = null)
    : IUnitStatistics
{
    public bool MightContain(int leaf, LeafDomain domain, in Bound literal)
    {
        if (blooms?.Invoke(leaf) is not { } bloom) return true;
        byte[][] keys = domain.BloomKeys(literal);
        if (keys.Length == 0) return true;
        foreach (byte[] key in keys)
        {
            if (bloom.MightContain(BloomFilters.Hash(key))) return true;
        }
        return false;
    }

    public bool TryGet(int leaf, LeafDomain domain, out LeafStatistics statistics)
    {
        statistics = default;
        if ((uint)leaf >= (uint)group.Columns.Length || group.Columns[leaf].MetaData is not ColumnMetaData meta) return false;
        // A flat leaf holds a value or a null per row; any other count is damage, about which nothing is assumed.
        if (meta.NumValues != group.NumRows) return false;
        Statistics? s = meta.Statistics;
        byte[]? min = null, max = null;
        if (s is not null && bounds.Typed(domain)) (min, max) = (s.MinValue, s.MaxValue);
        else if (s is not null && bounds.Legacy(domain)) (min, max) = (s.Min, s.Max);
        long? nulls = s?.NullCount is long n && n >= 0 && n <= meta.NumValues ? n : null;
        long? nans = s?.NanCount is long m && m >= 0 && m <= meta.NumValues ? m : null;
        statistics = new LeafStatistics(min, max, nulls, meta.NumValues, nans);
        return true;
    }
}
