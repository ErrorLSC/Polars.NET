using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using Kaminari.Seseragi.Files.Parquet;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>How much of a column's metrics a data file's entry keeps (<c>write.metadata.metrics.*</c>).</summary>
/// <param name="Counts">Value, null and NaN counts.</param>
/// <param name="Bounds">Lower and upper bounds.</param>
/// <param name="Truncate">The bounds of strings and binaries cut to this many characters (bytes); null for whole.</param>
internal readonly record struct MetricsMode(bool Counts, bool Bounds, int? Truncate)
{
    public static readonly MetricsMode None = new(false, false, null), CountsOnly = new(true, false, null), Full = new(true, true, null);

    /// <summary>The default mode: <c>truncate(16)</c>.</summary>
    public static readonly MetricsMode Default = new(true, true, 16);

    /// <summary>A mode as a table property writes it (<c>none</c>, <c>counts</c>, <c>truncate(N)</c>, <c>full</c>).</summary>
    /// <exception cref="IcebergException">It is none of them.</exception>
    public static MetricsMode Parse(string text, string property)
    {
        string t = text.Trim().ToLowerInvariant();
        if (t == "none") return None;
        if (t == "counts") return CountsOnly;
        if (t == "full") return Full;
        if (t.StartsWith("truncate(", StringComparison.Ordinal) && t.EndsWith(')')
            && int.TryParse(t.AsSpan(9, t.Length - 10), NumberStyles.None, CultureInfo.InvariantCulture, out int length) && length > 0)
            return new MetricsMode(true, true, length);
        throw new IcebergException($"The table property {property} is '{text}', which is no metrics mode: use none, counts, truncate(N) or full.");
    }
}

/// <summary>
/// The metrics modes of a table's columns, as Iceberg's Java library takes them from the table properties: the default
/// mode (<c>write.metadata.metrics.default</c>, <c>truncate(16)</c>) for the first
/// <c>write.metadata.metrics.max-inferred-column-defaults</c> (100) primitive columns in schema order, none for the
/// others, and a column's own mode (<c>write.metadata.metrics.column.&lt;dotted name&gt;</c>) over either.
/// </summary>
internal sealed class MetricsConfig
{
    private readonly Dictionary<int, MetricsMode> _modes = [];
    private readonly MetricsMode _fallback;

    public MetricsConfig(IcebergSchema schema, IReadOnlyDictionary<string, string> properties)
    {
        MetricsMode defaults = properties.TryGetValue("write.metadata.metrics.default", out string? d)
            ? MetricsMode.Parse(d, "write.metadata.metrics.default")
            : MetricsMode.Default;
        int limit = properties.TryGetValue("write.metadata.metrics.max-inferred-column-defaults", out string? l)
                    && int.TryParse(l, NumberStyles.None, CultureInfo.InvariantCulture, out int n) ? n : 100;
        // Explicitly configured defaults apply to every column; inferred ones to the first columns only.
        bool explicitDefault = d is not null;
        int given = 0;
        foreach (var (id, path) in Primitives(schema.Struct, ""))
        {
            MetricsMode mode = explicitDefault || given < limit ? defaults : MetricsMode.None;
            given++;
            if (properties.TryGetValue("write.metadata.metrics.column." + path, out string? own))
                mode = MetricsMode.Parse(own, "write.metadata.metrics.column." + path);
            _modes[id] = mode;
        }
        // Structs, lists and maps (whose metrics ORC files keep: sizes and counts): the default mode unless it was
        // inferred for the first columns only and some were left out, their own mode over it.
        MetricsMode containers = explicitDefault || given <= limit ? defaults : MetricsMode.None;
        foreach (var (id, path) in Containers(schema.Struct, ""))
            _modes[id] = properties.TryGetValue("write.metadata.metrics.column." + path, out string? own)
                ? MetricsMode.Parse(own, "write.metadata.metrics.column." + path)
                : containers;
        _fallback = MetricsMode.None;
    }

    /// <summary>The struct, list and map fields at any depth with their dotted names, in schema order.</summary>
    private static IEnumerable<(int Id, string Path)> Containers(IcebergType type, string path)
    {
        switch (type)
        {
            case IcebergStruct s:
                foreach (IcebergField f in s.Fields)
                {
                    string at = path.Length == 0 ? f.Name : $"{path}.{f.Name}";
                    if (f.Type is IcebergPrimitive) continue;
                    yield return (f.Id, at);
                    foreach (var inner in Containers(f.Type, at)) yield return inner;
                }
                break;
            case IcebergList l when l.Element is not IcebergPrimitive:
                yield return (l.ElementId, path + ".element");
                foreach (var inner in Containers(l.Element, path + ".element")) yield return inner;
                break;
            case IcebergMap m:
                if (m.Key is not IcebergPrimitive)
                {
                    yield return (m.KeyId, path + ".key");
                    foreach (var inner in Containers(m.Key, path + ".key")) yield return inner;
                }
                if (m.Value is not IcebergPrimitive)
                {
                    yield return (m.ValueId, path + ".value");
                    foreach (var inner in Containers(m.Value, path + ".value")) yield return inner;
                }
                break;
        }
    }

    public MetricsMode this[int fieldId] => _modes.GetValueOrDefault(fieldId, _fallback);

    /// <summary>The primitive fields at any depth with their dotted names (list elements <c>.element</c>, maps <c>.key</c>/<c>.value</c>), in schema order.</summary>
    private static IEnumerable<(int Id, string Path)> Primitives(IcebergType type, string path)
    {
        switch (type)
        {
            case IcebergStruct s:
                foreach (IcebergField f in s.Fields)
                {
                    string at = path.Length == 0 ? f.Name : $"{path}.{f.Name}";
                    if (f.Type is IcebergPrimitive) yield return (f.Id, at);
                    else foreach (var inner in Primitives(f.Type, at)) yield return inner;
                }
                break;
            case IcebergList l:
                if (l.Element is IcebergPrimitive) yield return (l.ElementId, path + ".element");
                else foreach (var inner in Primitives(l.Element, path + ".element")) yield return inner;
                break;
            case IcebergMap m:
                if (m.Key is IcebergPrimitive) yield return (m.KeyId, path + ".key");
                else foreach (var inner in Primitives(m.Key, path + ".key")) yield return inner;
                if (m.Value is IcebergPrimitive) yield return (m.ValueId, path + ".value");
                else foreach (var inner in Primitives(m.Value, path + ".value")) yield return inner;
                break;
        }
    }
}

/// <summary>
/// A data file's metrics from its Parquet footer, as Iceberg's Java library takes them: each leaf's size on disk; for
/// leaves outside lists and maps (at the top level or in structs) their value and null counts, NaN counts of floats
/// and doubles, and bounds in Iceberg's single-value serialization, strings and binaries cut to the column's mode (the
/// upper bound raised past the cut). The bounds of floats and doubles are the exact ones the writer gathered when it
/// gives them (NaN left out, -0 below +0, as Java's metrics bound them), else the footer's.
/// </summary>
internal static class DataFileMetrics
{
    /// <summary>
    /// A data file of the table as its manifest entry describes it (no sequence numbers: a commit gives them); the
    /// bounds of its floats and doubles from <paramref name="exact"/> (<see cref="ParquetFooter.Exact"/>, by column)
    /// when given, else from the footer.
    /// </summary>
    public static ContentFile Of(string path, long size, FileMetaData footer, IcebergSchema schema, MetricsConfig config, object?[] partition, int specId,
        FloatingBounds?[]? exact = null)
    {
        Dictionary<int, long> sizes = [], values = [], nulls = [], nans = [];
        Dictionary<int, byte[]> lower = [], upper = [];
        HashSet<int> noLower = [], noUpper = [];
        Dictionary<int, (double XMin, double XMax, double YMin, double YMax)?> boxes = [];
        Leaf[] leaves = Leaves(footer.Schema);
        foreach (RowGroup group in footer.RowGroups)
        {
            for (int c = 0; c < group.Columns.Length && c < leaves.Length; c++)
            {
                Leaf leaf = leaves[c];
                ColumnMetaData? meta = group.Columns[c].MetaData;
                if (leaf.FieldId is not int id || meta is null) continue;
                // A variant's leaves carry no field ids (Java counts no size for them); its metadata leaf counts its values.
                if (!leaf.Variant) sizes[id] = sizes.GetValueOrDefault(id) + meta.TotalCompressedSize;
                if (leaf.Repeated || schema.FindField(id)?.Type is not IcebergPrimitive type) continue;
                MetricsMode mode = config[id];
                if (!mode.Counts) continue;
                values[id] = values.GetValueOrDefault(id) + meta.NumValues;
                Statistics? stats = meta.Statistics;
                if (stats?.NullCount is long n) nulls[id] = nulls.GetValueOrDefault(id) + n;
                else nulls[id] = long.MinValue; // unknown in this group: the file's count is unknown
                if (type.Kind is PrimitiveKind.Float or PrimitiveKind.Double)
                    nans[id] = stats?.NanCount is long nan && nans.GetValueOrDefault(id) >= 0 ? nans.GetValueOrDefault(id) + nan : long.MinValue;
                if (!mode.Bounds || leaf.Variant) continue;
                if (type.Kind == PrimitiveKind.Geometry)
                {
                    MergeBox(id, meta.GeospatialStatistics?.BoundingBox, stats?.NullCount is long known ? meta.NumValues - known : 1);
                    continue;
                }
                if (exact is not null && type.Kind is PrimitiveKind.Float or PrimitiveKind.Double) continue; // the exact bounds, below
                // A group of nulls only (and NaN) has no bounds and changes none.
                long nonNull = meta.NumValues - (stats?.NullCount ?? 0) - (stats?.NanCount ?? 0);
                if (stats?.NullCount is not null && nonNull <= 0) continue;
                Merge(id, Decode(stats?.MinValue ?? stats?.Min, leaf, type), lower, noLower, below: true);
                Merge(id, Decode(stats?.MaxValue ?? stats?.Max, leaf, type), upper, noUpper, below: false);
            }
        }

        // A float or double leaf's exact bounds (a leaf without a number has none).
        for (int c = 0; exact is not null && c < leaves.Length && c < exact.Length; c++)
        {
            if (exact[c] is not { } e || leaves[c] is not { FieldId: int id, Repeated: false } || !config[id].Bounds
                || schema.FindField(id)?.Type is not IcebergPrimitive { Kind: PrimitiveKind.Float or PrimitiveKind.Double } type)
                continue;
            bool single = type.Kind == PrimitiveKind.Float;
            (lower[id], upper[id]) = (Bound(e.Min, single), Bound(e.Max, single));
        }

        foreach (var (id, box) in boxes)
        {
            if (box is not var (xMin, xMax, yMin, yMax)) continue;
            (lower[id], upper[id]) = (Point(xMin, yMin), Point(xMax, yMax));
        }

        (int, byte[])[] lowerBounds = [.. lower.Where(p => !noLower.Contains(p.Key)).Select(p => (p.Key, Cut(p.Value, Kind(schema, p.Key), config[p.Key].Truncate, upper: false)))
            .Where(p => p.Item2 is not null).Select(p => (p.Key, p.Item2!))];
        (int, byte[])[] upperBounds = [.. upper.Where(p => !noUpper.Contains(p.Key)).Select(p => (p.Key, Cut(p.Value, Kind(schema, p.Key), config[p.Key].Truncate, upper: true)))
            .Where(p => p.Item2 is not null).Select(p => (p.Key, p.Item2!))];
        return new ContentFile
        {
            Status = EntryStatus.Added,
            DataSequenceNumber = 0,
            FileSequenceNumber = 0,
            Content = FileContent.Data,
            FilePath = path,
            FileFormat = "PARQUET",
            SpecId = specId,
            Partition = partition,
            RecordCount = footer.NumRows,
            FileSizeInBytes = size,
            ColumnSizes = [.. sizes.Select(p => (p.Key, p.Value))],
            ValueCounts = [.. values.Select(p => (p.Key, p.Value))],
            NullValueCounts = [.. nulls.Where(p => p.Value >= 0).Select(p => (p.Key, p.Value))],
            NanValueCounts = [.. nans.Where(p => p.Value >= 0).Select(p => (p.Key, p.Value))],
            LowerBounds = lowerBounds,
            UpperBounds = upperBounds,
            SplitOffsets = [.. footer.RowGroups.Select(Start).Order()],
            SortOrderId = 0,
        };

        // A geometry's bound as Java writes it: the point x:y (8-byte little-endian doubles each; z and m left out).
        static byte[] Point(double x, double y)
        {
            byte[] bytes = new byte[16];
            BinaryPrimitives.WriteDoubleLittleEndian(bytes, x);
            BinaryPrimitives.WriteDoubleLittleEndian(bytes.AsSpan(8), y);
            return bytes;
        }

        // A geometry column's x and y box over the row groups: a group of values without a box leaves the file without
        // bounds (its values are not known to be inside any); a group of nulls (or of empty geometries) widens none.
        void MergeBox(int id, BoundingBox? box, long nonNull)
        {
            if (boxes.TryGetValue(id, out var now) && now is null) return;
            if (box is null)
            {
                if (nonNull != 0) boxes[id] = null;
                return;
            }
            boxes[id] = now is var (x0, x1, y0, y1)
                ? (Math.Min(x0, box.XMin), Math.Max(x1, box.XMax), Math.Min(y0, box.YMin), Math.Max(y1, box.YMax))
                : (box.XMin, box.XMax, box.YMin, box.YMax);
        }

        // Iceberg's single-value serialization of a float or double: little-endian IEEE 754.
        static byte[] Bound(double value, bool single)
        {
            byte[] bytes = new byte[single ? 4 : 8];
            if (single) BinaryPrimitives.WriteSingleLittleEndian(bytes, (float)value);
            else BinaryPrimitives.WriteDoubleLittleEndian(bytes, value);
            return bytes;
        }

        void Merge(int id, byte[]? value, Dictionary<int, byte[]> bounds, HashSet<int> unknown, bool below)
        {
            if (value is null)
            {
                unknown.Add(id);
                return;
            }
            PrimitiveKind kind = Kind(schema, id);
            if (!bounds.TryGetValue(id, out byte[]? now) || (below ? Compare(value, now, kind) < 0 : Compare(value, now, kind) > 0)) bounds[id] = value;
        }
    }

    private static PrimitiveKind Kind(IcebergSchema schema, int id) => ((IcebergPrimitive)schema.FindField(id)!.Type).Kind;

    /// <summary>Where a row group starts: its first column's first page.</summary>
    internal static long Start(RowGroup group)
    {
        if (group.FileOffset is long offset and > 0) return offset;
        ColumnMetaData? first = group.Columns.Length > 0 ? group.Columns[0].MetaData : null;
        return first is null ? 0 : first.DictionaryPageOffset is long d and > 0 ? Math.Min(d, first.DataPageOffset) : first.DataPageOffset;
    }

    /// <summary>
    /// A leaf column of the file: its field id, whether it is inside a list or map, and its physical type. A variant's
    /// <c>metadata</c> leaf stands for the variant (its group's field id, <see cref="Variant"/>); its other leaves have none.
    /// </summary>
    private readonly record struct Leaf(int? FieldId, bool Repeated, ParquetType Physical, SchemaElement Element, bool Variant = false);

    /// <summary>The leaves of a flattened Parquet schema (the root first), in column order.</summary>
    private static Leaf[] Leaves(SchemaElement[] schema)
    {
        List<Leaf> leaves = [];
        int at = 1;
        for (int child = 0; child < (schema[0].NumChildren ?? 0); child++) Walk(false, null);
        return [.. leaves];

        // A variant's leaves are walked with its field id (the metadata leaf takes it, the others none).
        void Walk(bool repeated, int? variant)
        {
            SchemaElement e = schema[at++];
            bool inside = repeated || e.Repetition == FieldRepetition.Repeated;
            if (e.NumChildren is int children and > 0)
            {
                int? id = variant ?? (e.LogicalType?.Kind == LogicalTypeKind.Variant ? e.FieldId : null);
                bool top = variant is null && id is not null;
                for (int i = 0; i < children; i++)
                {
                    // Only the variant's own metadata leaf (not one inside its shredded typed_value) stands for it.
                    bool metadata = top && schema[at].Name == "metadata" && schema[at].NumChildren is null or 0;
                    if (metadata)
                    {
                        SchemaElement m = schema[at++];
                        leaves.Add(new Leaf(id, inside, m.Type ?? ParquetType.ByteArray, m, Variant: true));
                    }
                    else Walk(inside, id);
                }
                return;
            }
            leaves.Add(new Leaf(variant is null ? e.FieldId : null, inside, e.Type ?? ParquetType.ByteArray, e));
        }
    }

    // ------------------------------------------------------------------ values

    /// <summary>A footer bound (plain-encoded) as Iceberg's single-value serialization of the column's type; null when it cannot be read.</summary>
    private static byte[]? Decode(byte[]? plain, Leaf leaf, IcebergPrimitive type)
    {
        if (plain is null) return null;
        switch (type.Kind)
        {
            case PrimitiveKind.Boolean:
                return plain.Length >= 1 ? [(byte)(plain[0] != 0 ? 1 : 0)] : null;
            case PrimitiveKind.Int or PrimitiveKind.Date:
                return leaf.Physical == ParquetType.Int32 && plain.Length == 4 ? plain : null;
            case PrimitiveKind.Long or PrimitiveKind.Time or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz:
                // Microseconds: the writer stores these columns as 64-bit integers of microseconds (the table's unit).
                return leaf.Physical == ParquetType.Int64 && plain.Length == 8 && Micros(leaf.Element) ? plain : null;
            case PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs:
                return leaf.Physical == ParquetType.Int64 && plain.Length == 8 && leaf.Element.LogicalType is { Kind: LogicalTypeKind.Timestamp, Unit: ParquetTimeUnit.Nanos }
                    ? plain : null;
            case PrimitiveKind.Float:
                return leaf.Physical == ParquetType.Float && plain.Length == 4 ? plain : null;
            case PrimitiveKind.Double:
                return leaf.Physical == ParquetType.Double && plain.Length == 8 ? plain : null;
            case PrimitiveKind.String or PrimitiveKind.Binary or PrimitiveKind.Fixed or PrimitiveKind.Uuid:
                return plain;
            case PrimitiveKind.Decimal:
                Int128? unscaled = leaf.Physical switch
                {
                    ParquetType.Int32 when plain.Length == 4 => BinaryPrimitives.ReadInt32LittleEndian(plain),
                    ParquetType.Int64 when plain.Length == 8 => BinaryPrimitives.ReadInt64LittleEndian(plain),
                    ParquetType.FixedLenByteArray or ParquetType.ByteArray when plain.Length is > 0 and <= 16 => BigEndian(plain),
                    _ => null,
                };
                return unscaled is Int128 u ? MinimalBigEndian(u) : null;
            default:
                return null;
        }
    }

    /// <summary>Whether a 64-bit leaf counts microseconds (a time or timestamp of another unit is not this table's).</summary>
    private static bool Micros(SchemaElement e) => e.LogicalType switch
    {
        null => e.ConvertedType is null or ConvertedType.TimeMicros or ConvertedType.TimestampMicros or ConvertedType.Int64,
        { Kind: LogicalTypeKind.Time or LogicalTypeKind.Timestamp } t => t.Unit == ParquetTimeUnit.Micros,
        _ => true,
    };

    private static Int128 BigEndian(ReadOnlySpan<byte> bytes)
    {
        Int128 value = (sbyte)bytes[0] < 0 ? Int128.NegativeOne : Int128.Zero;
        foreach (byte b in bytes) value = (value << 8) | b;
        return value;
    }

    /// <summary>A decimal's unscaled value in the fewest big-endian two's-complement bytes.</summary>
    internal static byte[] MinimalBigEndian(Int128 value)
    {
        Span<byte> full = stackalloc byte[16];
        BinaryPrimitives.WriteInt128BigEndian(full, value);
        int start = 0;
        while (start < 15 && ((full[start] == 0x00 && (full[start + 1] & 0x80) == 0) || (full[start] == 0xFF && (full[start + 1] & 0x80) != 0))) start++;
        return full[start..].ToArray();
    }

    /// <summary>Orders two single values of a type: numbers by value (-0.0 below 0.0), strings and binaries by their bytes.</summary>
    internal static int Compare(byte[] a, byte[] b, PrimitiveKind kind) => kind switch
    {
        PrimitiveKind.Boolean => a[0].CompareTo(b[0]),
        PrimitiveKind.Int or PrimitiveKind.Date => BinaryPrimitives.ReadInt32LittleEndian(a).CompareTo(BinaryPrimitives.ReadInt32LittleEndian(b)),
        PrimitiveKind.Long or PrimitiveKind.Time or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs =>
            BinaryPrimitives.ReadInt64LittleEndian(a).CompareTo(BinaryPrimitives.ReadInt64LittleEndian(b)),
        PrimitiveKind.Float => BinaryPrimitives.ReadSingleLittleEndian(a).CompareTo(BinaryPrimitives.ReadSingleLittleEndian(b)) is int c and not 0 ? c
            : BitSign(BinaryPrimitives.ReadInt32LittleEndian(a)).CompareTo(BitSign(BinaryPrimitives.ReadInt32LittleEndian(b))),
        PrimitiveKind.Double => BinaryPrimitives.ReadDoubleLittleEndian(a).CompareTo(BinaryPrimitives.ReadDoubleLittleEndian(b)) is int c and not 0 ? c
            : BitSign(BinaryPrimitives.ReadInt64LittleEndian(a)).CompareTo(BitSign(BinaryPrimitives.ReadInt64LittleEndian(b))),
        PrimitiveKind.Decimal => BigEndian(a).CompareTo(BigEndian(b)),
        _ => a.AsSpan().SequenceCompareTo(b),
    };

    // -0.0 (sign bit set) sorts below 0.0, as Java's Float.compare and Double.compare order them.
    private static int BitSign(long bits) => bits < 0 ? -1 : 1;

    /// <summary>
    /// A bound cut to <paramref name="length"/> characters (a string) or bytes (a binary), as Java cuts them: the lower
    /// bound the prefix, the upper bound the prefix with its last character (byte) raised, the ones that cannot be
    /// raised dropped; null when none can be (no upper bound then). Other types, and values within the length, whole.
    /// </summary>
    internal static byte[]? Cut(byte[] value, PrimitiveKind kind, int? length, bool upper)
    {
        if (length is not int max) return value;
        if (kind == PrimitiveKind.String)
        {
            string text = Encoding.UTF8.GetString(value);
            int[] points = [.. CodePoints(text)];
            if (points.Length <= max) return value;
            if (!upper) return Utf8(points.AsSpan(0, max));
            for (int last = max - 1; last >= 0; last--)
            {
                int next = points[last] + 1;
                if (next is >= 0xD800 and <= 0xDFFF) next = 0xE000; // past the surrogates
                if (next > 0x10FFFF) continue;
                int[] raised = points[..(last + 1)];
                raised[last] = next;
                return Utf8(raised);
            }
            return null;
        }
        if (kind == PrimitiveKind.Binary)
        {
            if (value.Length <= max) return value;
            if (!upper) return value[..max];
            for (int last = max - 1; last >= 0; last--)
            {
                if (value[last] == 0xFF) continue;
                byte[] raised = value[..(last + 1)];
                raised[last]++;
                return raised;
            }
            return null;
        }
        return value;

        static IEnumerable<int> CodePoints(string s)
        {
            for (int i = 0; i < s.Length; i += char.IsSurrogatePair(s, i) ? 2 : 1) yield return char.ConvertToUtf32(s, i);
        }

        static byte[] Utf8(ReadOnlySpan<int> points)
        {
            var text = new StringBuilder();
            foreach (int p in points) text.Append(char.ConvertFromUtf32(p));
            return Encoding.UTF8.GetBytes(text.ToString());
        }
    }
}

/// <summary>The entry of an Avro data file written: as Iceberg's Java library makes it, without column metrics (Avro files have none).</summary>
internal static class AvroDataFiles
{
    public static ContentFile Of(string path, long size, long rows, object?[] partition, int specId) => new()
    {
        Status = EntryStatus.Added,
        DataSequenceNumber = 0,
        FileSequenceNumber = 0,
        Content = FileContent.Data,
        FilePath = path,
        FileFormat = "AVRO",
        SpecId = specId,
        Partition = partition,
        RecordCount = rows,
        FileSizeInBytes = size,
        SortOrderId = 0,
    };
}

