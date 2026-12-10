namespace Kaminari.Seseragi.Files.Parquet;

// A Parquet schema described as nodes: fields, structs, three-level lists and maps of strings over leaves annotated as
// Spark annotates them (strings, 8- and 16-bit integers, dates, decimals, timestamps). The Delta checkpoint schema is
// written this way; ParquetNodeArrow turns it into the Arrow schema the Parquet writer writes.

/// <summary>The repetition of a Parquet schema node.</summary>
internal enum Repetition { Required = 0, Optional = 1, Repeated = 2 }

/// <summary>The physical types a leaf node may have.</summary>
internal enum PhysicalType { Boolean = 0, Int32 = 1, Int64 = 2, Float = 4, Double = 5, ByteArray = 6, FixedLenByteArray = 7 }

/// <summary>What a leaf's values mean beyond their physical type.</summary>
internal enum Annotation
{
    /// <summary>Plain values.</summary>
    None,
    /// <summary>INT32 holding a signed 8-bit integer.</summary>
    Int8,
    /// <summary>INT32 holding a signed 16-bit integer.</summary>
    Int16,
    /// <summary>INT32 days since 1970-01-01.</summary>
    Date,
    /// <summary>An unscaled decimal: INT32, INT64 (values as numbers) or FIXED_LEN_BYTE_ARRAY (big-endian two's complement bytes).</summary>
    Decimal,
    /// <summary>INT64 microseconds since the epoch, an instant (UTC).</summary>
    TimestampMicros,
    /// <summary>INT64 microseconds since the epoch, a local date-time (no time zone).</summary>
    LocalTimestampMicros,
}

/// <summary>A node of a Parquet schema as the writer sees it.</summary>
internal abstract record ParquetNode(string Name, Repetition Repetition);

/// <summary>
/// A column of values. <see cref="Utf8"/> marks strings; <see cref="Annotation"/> other meanings, with the decimal's
/// <see cref="Precision"/> and <see cref="Scale"/> and a fixed-length array's <see cref="TypeLength"/>.
/// </summary>
internal sealed record ParquetLeaf(
    string Name, Repetition Repetition, PhysicalType Type, bool Utf8 = false, Annotation Annotation = Annotation.None,
    int Precision = 0, int Scale = 0, int TypeLength = 0) : ParquetNode(Name, Repetition);

/// <summary>A struct: values are <c>IReadOnlyDictionary&lt;string, object?&gt;</c> keyed by child name.</summary>
internal sealed record ParquetStruct(string Name, Repetition Repetition, IReadOnlyList<ParquetNode> Children) : ParquetNode(Name, Repetition);

/// <summary>A list of elements: values are <c>IEnumerable</c> of element values.</summary>
internal sealed record ParquetList(string Name, Repetition Repetition, ParquetNode Element) : ParquetNode(Name, Repetition);

/// <summary>A map with string keys and nullable string values: values are <c>IEnumerable&lt;KeyValuePair&lt;string, string?&gt;&gt;</c>.</summary>
internal sealed record ParquetStringMap(string Name, Repetition Repetition) : ParquetNode(Name, Repetition);
