using Apache.Arrow;
using Apache.Arrow.Types;

namespace Kaminari.Seseragi.Files.Parquet;

/// <summary>
/// The Arrow schema of nested values described by <see cref="ParquetNode"/>s (the Delta checkpoint schema; the nodes
/// <see cref="MinimalParquetWriter"/> takes), whose types <see cref="ParquetWriter"/> writes back to the same Parquet
/// types: structs, LIST (<c>element</c>), MAP of strings (<c>key_value</c>), and leaves annotated as strings, 8- and
/// 16-bit integers, dates, decimals and timestamps in microseconds (instants in UTC, or local).
/// </summary>
internal static class ParquetNodeArrow
{
    /// <summary>The Arrow schema of batches of rows of these nodes.</summary>
    public static Apache.Arrow.Schema ArrowSchema(IReadOnlyList<ParquetNode> schema) => new([.. schema.Select(FieldOf)], null);

    private static Field FieldOf(ParquetNode node) => new(node.Name, TypeOf(node), node.Repetition != Repetition.Required);

    /// <summary>The Arrow type of a node.</summary>
    public static IArrowType TypeOf(ParquetNode node) => node switch
    {
        ParquetLeaf leaf => LeafType(leaf),
        ParquetStruct s => new StructType([.. s.Children.Select(FieldOf)]),
        ParquetList l => new ListType(FieldOf(l.Element with { Name = "element" })),
        ParquetStringMap => new MapType(new Field("key", StringType.Default, false), new Field("value", StringType.Default, true)),
        _ => throw new NotSupportedException($"No Arrow type for the node {node}."),
    };

    /// <summary>The Arrow type of a leaf.</summary>
    public static IArrowType LeafType(ParquetLeaf leaf) => (leaf.Type, leaf.Annotation) switch
    {
        (_, Annotation.Decimal) => new Decimal128Type(leaf.Precision, leaf.Scale),
        (PhysicalType.Boolean, _) => BooleanType.Default,
        (PhysicalType.Int32, Annotation.Int8) => Int8Type.Default,
        (PhysicalType.Int32, Annotation.Int16) => Int16Type.Default,
        (PhysicalType.Int32, Annotation.Date) => Date32Type.Default,
        (PhysicalType.Int32, _) => Int32Type.Default,
        (PhysicalType.Int64, Annotation.TimestampMicros) => new TimestampType(TimeUnit.Microsecond, "UTC"),
        (PhysicalType.Int64, Annotation.LocalTimestampMicros) => new TimestampType(TimeUnit.Microsecond, (string?)null),
        (PhysicalType.Int64, _) => Int64Type.Default,
        (PhysicalType.Float, _) => FloatType.Default,
        (PhysicalType.Double, _) => DoubleType.Default,
        (PhysicalType.ByteArray, _) => leaf.Utf8 ? StringType.Default : BinaryType.Default,
        (PhysicalType.FixedLenByteArray, _) => new FixedSizeBinaryType(leaf.TypeLength),
        _ => throw new NotSupportedException($"No Arrow type for the leaf {leaf}."),
    };
}
