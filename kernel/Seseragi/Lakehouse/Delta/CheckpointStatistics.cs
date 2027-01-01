using System.Text.Json;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Files.Parquet.Writing;
using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// The typed columns a classic checkpoint carries beside the text ones, as delta-spark writes them
/// (<c>delta.checkpoint.writeStatsAsStruct</c>, on by default): <c>add.stats_parsed</c>, the file statistics as a
/// struct in the table's own types, and <c>add.partitionValues_parsed</c>, the partition values typed. Readers then
/// skip files without parsing JSON. Fields are named by physical name.
/// </summary>
/// <remarks>
/// The struct follows the table's current schema and statistics columns: <c>minValues</c> / <c>maxValues</c> hold
/// the indexed leaves of a type with bounds, <c>nullCount</c> every indexed leaf (booleans, binaries, arrays and maps
/// too), <c>tightBounds</c> comes with deletion vectors; an empty struct is left out. Each file's JSON statistics are
/// read into it; a value missing there, or not readable as the column's type, is null.
/// </remarks>
internal sealed partial class CheckpointStatistics
{
    /// <summary>The table property that writes the text <c>stats</c> column (on by default).</summary>
    public const string WriteJsonKey = "delta.checkpoint.writeStatsAsJson";

    /// <summary>The table property that writes <c>stats_parsed</c> and <c>partitionValues_parsed</c> (on by default).</summary>
    public const string WriteStructKey = "delta.checkpoint.writeStatsAsStruct";

    /// <summary>The column of <c>add</c> with the typed partition values.</summary>
    public const string PartitionsName = "partitionValues_parsed";

    /// <summary>The column of <c>add</c> with the typed statistics.</summary>
    public const string StatsName = "stats_parsed";

    private const string NumRecords = "numRecords", MinValues = "minValues", MaxValues = "maxValues", NullCount = "nullCount", TightBounds = "tightBounds";

    private readonly Leaf[] _bounds;
    private readonly string[][] _nullCounts;
    private readonly bool _tightBounds;
    private readonly Leaf[] _partitions;
    private readonly TimeZoneInfo _zone;

    /// <summary>A typed column: its path of physical names, its Delta type and its Parquet leaf.</summary>
    private sealed record Leaf(string[] Path, DeltaType Type, ParquetLeaf Node, ValueKind Kind);

    private CheckpointStatistics(Leaf[] bounds, string[][] nullCounts, bool tightBounds, Leaf[] partitions, TimeZoneInfo zone)
    {
        _bounds = bounds;
        _nullCounts = nullCounts;
        _tightBounds = tightBounds;
        _partitions = partitions;
        _zone = zone;
    }

    /// <summary>Whether the checkpoint has the text <c>stats</c> column.</summary>
    public static bool WritesJson(MetadataAction metadata) => IsOn(metadata, WriteJsonKey);

    /// <summary>The typed columns of a table, or null when the table writes none (<see cref="WriteStructKey"/> false).</summary>
    /// <param name="metadata">The table's metadata.</param>
    /// <param name="protocol">The table's protocol.</param>
    /// <param name="zone">
    /// The zone timestamps written without one are read in (the session time zone, <see cref="DeltaSession.Zone"/>, when
    /// not given).
    /// </param>
    public static CheckpointStatistics? For(MetadataAction metadata, ProtocolAction protocol, TimeZoneInfo? zone = null)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(protocol);
        if (!IsOn(metadata, WriteStructKey)) return null;

        StructType schema = StructType.Parse(metadata.SchemaString);
        var partitionNames = new HashSet<string>(metadata.PartitionColumns, StringComparer.Ordinal);
        StructField[] dataFields = [.. schema.Fields.Where(f => !partitionNames.Contains(f.Name))];
        IReadOnlyList<StructField[]> indexed = StatisticsColumns.IndexedLeaves(dataFields, metadata.Configuration, includeContainers: true);

        Leaf[] bounds = [.. indexed.Where(p => Clustering.HasStatistics(p[^1].Type)).Select(p => LeafOf(p, p[^1].Type))];
        string[][] nullCounts = [.. indexed.Select(Physical)];
        bool tightBounds = (protocol.ReaderFeatures ?? []).Contains(TableFeatures.DeletionVectors);
        Leaf[] partitions = [.. metadata.PartitionColumns
            .Select(name => schema.Field(name) ?? throw new DeltaProtocolException($"The partition column '{name}' is not in the schema."))
            .Select(f => LeafOf([f], f.Type))];
        return new CheckpointStatistics(bounds, nullCounts, tightBounds, partitions, zone ?? DeltaSession.Zone);
    }

    /// <summary>The <c>partitionValues_parsed</c> node; null for a table without partition columns.</summary>
    public ParquetStruct? PartitionNode() =>
        _partitions.Length == 0 ? null : new ParquetStruct(PartitionsName, Repetition.Optional, [.. _partitions.Select(l => l.Node)]);

    /// <summary>The <c>stats_parsed</c> node.</summary>
    public ParquetStruct StatsNode()
    {
        List<ParquetNode> children = [Int64Leaf(NumRecords)];
        if (_bounds.Length > 0)
        {
            children.Add(Nest(MinValues, _bounds.Select(static l => (l.Path, (ParquetNode)l.Node))));
            children.Add(Nest(MaxValues, _bounds.Select(static l => (l.Path, (ParquetNode)l.Node))));
        }
        if (_nullCounts.Length > 0) children.Add(Nest(NullCount, _nullCounts.Select(static p => (p, (ParquetNode)Int64Leaf(p[^1])))));
        if (_tightBounds) children.Add(new ParquetLeaf(TightBounds, Repetition.Optional, PhysicalType.Boolean));
        return new ParquetStruct(StatsName, Repetition.Optional, children);
    }

    // ------------------------------------------------------------------ schema

    private static string[] Physical(StructField[] path) => [.. path.Select(f => f.PhysicalName)];

    /// <summary>A typed column: its Parquet leaf (as the checkpoint schema writes it) and how its values are appended.</summary>
    private static Leaf LeafOf(StructField[] path, DeltaType type)
    {
        string name = path[^1].PhysicalName;
        (ParquetLeaf node, ValueKind kind) = type switch
        {
            DecimalType d when d.Precision <= 9 => (Decimal(name, PhysicalType.Int32, d), ValueKind.Decimal),
            DecimalType d when d.Precision <= 18 => (Decimal(name, PhysicalType.Int64, d), ValueKind.Decimal),
            DecimalType d => (Decimal(name, PhysicalType.FixedLenByteArray, d) with { TypeLength = WriteSchema.DecimalBytes(d.Precision) }, ValueKind.Decimal),
            PrimitiveType p => p.Name switch
            {
                PrimitiveType.Byte => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.Int32, Annotation: Annotation.Int8), ValueKind.Int8),
                PrimitiveType.Short => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.Int32, Annotation: Annotation.Int16), ValueKind.Int16),
                PrimitiveType.Integer => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.Int32), ValueKind.Int32),
                PrimitiveType.Long => (Int64Leaf(name), ValueKind.Int64),
                PrimitiveType.Float => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.Float), ValueKind.Float),
                PrimitiveType.Double => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.Double), ValueKind.Double),
                PrimitiveType.Date => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.Int32, Annotation: Annotation.Date), ValueKind.Date),
                // Spark writes INT96 here; INT64 microseconds is the modern encoding every reader takes for a timestamp.
                PrimitiveType.Timestamp => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.Int64, Annotation: Annotation.TimestampMicros), ValueKind.Timestamp),
                PrimitiveType.TimestampNtz => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.Int64, Annotation: Annotation.LocalTimestampMicros), ValueKind.WallTimestamp),
                PrimitiveType.Boolean => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.Boolean), ValueKind.Boolean),
                PrimitiveType.Binary => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.ByteArray), ValueKind.Binary),
                _ => (new ParquetLeaf(name, Repetition.Optional, PhysicalType.ByteArray, Utf8: true), ValueKind.String),
            },
            _ => throw new DeltaProtocolException($"The column {name} of type {type} has no typed statistics."),
        };
        return new Leaf(Physical(path), type, node, kind);
    }

    private static ParquetLeaf Int64Leaf(string name) => new(name, Repetition.Optional, PhysicalType.Int64);

    private static ParquetLeaf Decimal(string name, PhysicalType physical, DecimalType d) =>
        new(name, Repetition.Optional, physical, Annotation: Annotation.Decimal, Precision: d.Precision, Scale: d.Scale);

    /// <summary>A struct named <paramref name="name"/> holding the leaves at their paths (<see cref="Nested"/>).</summary>
    private static ParquetStruct Nest(string name, IEnumerable<(string[] Path, ParquetNode Leaf)> leaves) => new(name, Repetition.Optional,
        Nested(leaves, static (_, leaf) => leaf, static (name, children) => new ParquetStruct(name, Repetition.Optional, children)));

    /// <summary>
    /// What a section's struct holds: the leaves at their paths, nested structs in first-seen order. Its schema and what
    /// its values are read by are both made here, so that a child is at one place in the two.
    /// </summary>
    /// <param name="leaves">The leaves, each with its path of names.</param>
    /// <param name="leaf">Makes the node of a leaf from its name.</param>
    /// <param name="parent">Makes the node of a struct from its name and children.</param>
    /// <param name="depth">How many names of the paths are behind.</param>
    private static List<TNode> Nested<TLeaf, TNode>(
        IEnumerable<(string[] Path, TLeaf Leaf)> leaves, Func<string, TLeaf, TNode> leaf, Func<string, List<TNode>, TNode> parent, int depth = 0)
    {
        List<TNode> nodes = [];
        foreach (var group in leaves.GroupBy(l => l.Path[depth]))
        {
            (string[] Path, TLeaf Leaf)[] items = [.. group];
            nodes.Add(items is [var single] && single.Path.Length == depth + 1
                ? leaf(group.Key, single.Leaf)
                : parent(group.Key, Nested(items, leaf, parent, depth + 1)));
        }
        return nodes;
    }

    private static bool IsOn(MetadataAction metadata, string key) =>
        !metadata.Configuration.TryGetValue(key, out string? value) || !string.Equals(value, "false", StringComparison.OrdinalIgnoreCase);
}
