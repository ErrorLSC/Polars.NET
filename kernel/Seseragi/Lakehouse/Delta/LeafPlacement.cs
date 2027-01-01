using System.Text;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Parquet.Pruning;
using Kaminari.Seseragi.Files.Parquet.Schema;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// Where leaves are in one file's schema: each one's schema element (-1 where the file has none) and column chunk
/// (its ordinal among the schema's leaves), and the leaves each chunk gives statistics for.
/// </summary>
internal sealed class LeafPlacement
{
    public required object Key { get; init; }
    public required IReadOnlyList<ParquetSchemaElement> Schema { get; init; }
    public required string[][] Paths { get; init; }
    /// <summary>The paths in UTF-8, encoded when first asked for (only a footer's bytes are read by them).</summary>
    public byte[][][] Utf8Paths => _utf8Paths ??= [.. Paths.Select(static path => path.Select(Encoding.UTF8.GetBytes).ToArray())];

    private byte[][][]? _utf8Paths;
    public required DeltaType[] Types { get; init; }
    /// <summary>How each placed leaf's bounds are ordered (null: no bounds, or none the file's type orders).</summary>
    public required BoundOrder?[] Orders { get; init; }
    /// <summary>Whether some placed leaf has bounds (an order).</summary>
    public required bool Bounded { get; init; }
    public required int[] Element { get; init; }
    public required int[] Ordinal { get; init; }
    public required int LeafCount { get; init; }
    public required int[][] LeavesAt { get; init; }

    public int Count => Paths.Length;

    /// <summary>A type with no bounds: the top-level leaves of <see cref="FileStatistics.NullCounts(ParquetMetadata)"/> are counted only.</summary>
    private static readonly PrimitiveType Counted = new(PrimitiveType.Boolean);

    /// <summary>Whether statistics hold a minimum and a maximum of values of the type.</summary>
    public static bool HasBounds(DeltaType type) =>
        type is DecimalType || type is PrimitiveType { Name: not (PrimitiveType.Boolean or PrimitiveType.Binary) };

    /// <summary>The placement for a parsed schema: the last one of the write when its files' schemas are equal, else placed now.</summary>
    public static LeafPlacement Placed(StatisticsLeaves leaves, IReadOnlyList<ParquetSchemaElement> schema, bool topLevel)
    {
        if ((topLevel ? leaves.PlacedTopLevel : leaves.Placed) is LeafPlacement kept && Same(kept.Schema, schema)) return kept;
        LeafPlacement placement = Place(schema, schema, topLevel ? null : leaves);
        if (topLevel) leaves.PlacedTopLevel = placement;
        else leaves.Placed = placement;
        return placement;

        static bool Same(IReadOnlyList<ParquetSchemaElement> a, IReadOnlyList<ParquetSchemaElement> b)
        {
            if (ReferenceEquals(a, b)) return true;
            if (a.Count != b.Count) return false;
            for (int i = 0; i < a.Count; i++)
            {
                if (!a[i].Equals(b[i])) return false;
            }
            return true;
        }
    }

    /// <summary>
    /// The placement for a schema read from a footer's bytes: the last one of the write when its files share the schema
    /// (the interner gives them one array), else placed now, after checking that the schema makes a tree.
    /// </summary>
    /// <exception cref="ParquetFormatException">It does not.</exception>
    public static LeafPlacement Placed(StatisticsLeaves leaves, SchemaElement[] schema, bool topLevel)
    {
        if ((topLevel ? leaves.PlacedTopLevel : leaves.Placed) is LeafPlacement kept && ReferenceEquals(kept.Key, schema)) return kept;
        int leafCount = SchemaTree.CountLeaves(schema);
        LeafPlacement placement = Place(schema, [.. schema.Select(ParquetMetadata.SchemaElement)], topLevel ? null : leaves);
        if (placement.LeafCount != leafCount) throw new ParquetFormatException("The schema's leaves were miscounted.");
        if (topLevel) leaves.PlacedTopLevel = placement;
        else leaves.Placed = placement;
        return placement;
    }

    /// <summary>
    /// Places <paramref name="leaves"/> in <paramref name="schema"/>, or (without leaves) its top-level leaves that
    /// are not repeated, each name once, for their null counts.
    /// </summary>
    public static LeafPlacement Place(object key, IReadOnlyList<ParquetSchemaElement> schema, StatisticsLeaves? leaves)
    {
        int elements = schema.Count;
        int[] ends = new int[elements], ordinals = new int[elements];
        (int rootEnd, int leafCount) = Index(schema, ends, ordinals);
        string[][] paths;
        DeltaType[] types;
        int[] element;
        if (leaves is null)
        {
            List<int> found = [];
            HashSet<string> names = [];
            for (int at = 1; at < rootEnd; at = ends[at])
            {
                if (schema[at].ChildCount == 0 && schema[at].Repetition != 2 && names.Add(schema[at].Name)) found.Add(at);
            }
            element = [.. found];
            paths = [.. found.Select(at => (string[])[schema[at].Name])];
            types = [.. found.Select(_ => (DeltaType)Counted)];
        }
        else
        {
            (paths, types) = (leaves.Paths, leaves.Types);
            element = [.. paths.Select(path => Find(schema, ends, rootEnd, path))];
        }
        int[] ordinal = [.. element.Select(e => e < 0 ? -1 : ordinals[e])];
        var byChunk = new List<int>?[leafCount];
        for (int i = 0; i < ordinal.Length; i++)
        {
            if (ordinal[i] >= 0) (byChunk[ordinal[i]] ??= []).Add(i);
        }
        BoundOrder?[] orders = [.. element.Select((e, i) => e < 0 || !HasBounds(types[i]) ? null : BoundOrder.Of(schema[e]))];
        return new LeafPlacement
        {
            Key = key, Schema = schema, Paths = paths, Types = types, Element = element, Ordinal = ordinal,
            Orders = orders, Bounded = orders.Any(static o => o is not null),
            LeafCount = leafCount, LeavesAt = [.. byChunk.Select(l => l is null ? [] : (int[])[.. l])],
        };

        // Indexes the flattened schema: for each element the index after its subtree and the ordinal of its first leaf (a
        // leaf's column chunk in every row group). Returns the index after the root's children, and the leaves.
        static (int RootEnd, int Leaves) Index(IReadOnlyList<ParquetSchemaElement> schema, int[] ends, int[] ordinals)
        {
            if (schema.Count == 0) return (0, 0);
            int at = 1, leaf = 0;
            for (int child = 0; child < schema[0].ChildCount && at < schema.Count; child++) at = Walk(schema, at, ends, ordinals, ref leaf);
            return (at, leaf);

            static int Walk(IReadOnlyList<ParquetSchemaElement> schema, int at, int[] ends, int[] ordinals, ref int leaf)
            {
                ParquetSchemaElement element = schema[at];
                ordinals[at] = leaf;
                int next = at + 1;
                if (element.ChildCount == 0) leaf++;
                for (int i = 0; i < element.ChildCount; i++) next = Walk(schema, next, ends, ordinals, ref leaf);
                ends[at] = next;
                return next;
            }
        }

        // The schema element of the leaf at path (names from a top-level column down), or -1 when the
        // file has none there or the leaf is repeated or under a repeated group (a list or map). Of equal names, the last.
        static int Find(IReadOnlyList<ParquetSchemaElement> schema, int[] ends, int rootEnd, string[] path)
        {
            int from = 1, to = rootEnd;
            for (int depth = 0; depth < path.Length; depth++)
            {
                int found = -1;
                for (int at = from; at < to; at = ends[at])
                {
                    if (schema[at].Name == path[depth]) found = at;
                }
                if (found < 0 || schema[found].Repetition == 2) return -1;
                bool last = depth == path.Length - 1;
                if (last != (schema[found].ChildCount == 0)) return -1;
                (from, to) = (found + 1, ends[found]);
                if (last) return found;
            }
            return -1;
        }
    }
}
