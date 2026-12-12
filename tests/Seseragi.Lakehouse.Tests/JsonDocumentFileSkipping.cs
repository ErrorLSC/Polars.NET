using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Text;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files.Pruning;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using DecimalType = Kaminari.Seseragi.Lakehouse.Delta.Schema.DecimalType;
using StructType = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;
using Arrow = Apache.Arrow.Types;

using Kaminari.Seseragi.Lakehouse.Delta.Skipping;

namespace Seseragi.Lakehouse.Tests;

/// <summary>
/// The oracle of <see cref="FileSkipping"/>: file skipping as it was before it read the statistics token by token (a
/// <see cref="JsonDocument"/> per file, as <see cref="AddAction.ParsedStats"/> read them then), kept as it was.
/// </summary>
internal sealed class JsonDocumentFileSkipping
{
    private const long MicrosPerMilli = 1000;

    private readonly PruneNode _root;
    private readonly Leaf[] _leaves;

    private JsonDocumentFileSkipping(PruneNode root, Leaf[] leaves) => (_root, _leaves) = (root, leaves);

    /// <summary>The filter compiled for the table; null when the statistics can rule no file out.</summary>
    /// <param name="schema">The table's schema.</param>
    /// <param name="partitionColumns">The partition columns, by logical name.</param>
    /// <param name="filter">The rows a query keeps.</param>
    public static JsonDocumentFileSkipping? Create(StructType schema, IReadOnlyList<string> partitionColumns, ScalarExpr filter)
    {
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(partitionColumns);
        ArgumentNullException.ThrowIfNull(filter);
        List<Leaf> leaves = [];
        var tree = new PruneTree();
        foreach (StructField field in schema.Fields)
        {
            Add(tree, null, field, [], partitionColumns.Contains(field.Name), leaves);
        }
        if (leaves.Count == 0) return null;
        var compiler = new FilterCompiler(tree);
        // The canonical shapes the compiler reads (a StartsWith call as the operator, constants folded), as a reader's filter.
        return compiler.Compile(FilterShapes.normalize(filter)) is { } root ? new JsonDocumentFileSkipping(root, [.. leaves]) : null;
    }

    /// <summary>Whether <paramref name="file"/> may hold a row the filter keeps.</summary>
    public bool MightMatch(AddAction file) => (_root.Evaluate(new FileStatistics(file, _leaves)) & Outcomes.True) != 0;

    // ------------------------------------------------------------------ the table as leaves

    /// <summary>How a leaf's statistics are read.</summary>
    private enum Kind { Integer, Float, Double, Decimal, String, Boolean, Date, Timestamp }

    /// <param name="Physical">The path of physical names (the keys of the statistics and partition values).</param>
    /// <param name="Kind">How the leaf's statistics are read.</param>
    /// <param name="IsPartition">A partition column: its value is in the file's partition values.</param>
    /// <param name="Float32Stats">A double column widened from float: older files' statistics are float values.</param>
    /// <param name="Scale">The scale of a decimal.</param>
    /// <param name="Storage">The stored width of an integer or decimal: 4, 8, or the bytes of a fixed-length decimal.</param>
    private sealed record Leaf(string[] Physical, Kind Kind, bool IsPartition, bool Float32Stats, int Scale, int Storage, bool Wall = false);

    /// <summary>Adds the field's leaves under <paramref name="parent"/>; a struct's fields under it, those with no testable leaf left out.</summary>
    private static void Add(PruneTree tree, PruneColumn? parent, StructField field, string[] parentPath, bool partition, List<Leaf> leaves)
    {
        string[] physical = [.. parentPath, field.PhysicalName];
        if (field.Type is StructType nested)
        {
            PruneColumn group = tree.AddStruct(parent, field.Name);
            foreach (StructField child in nested.Fields) Add(tree, group, child, physical, partition: false, leaves);
            return;
        }
        if (Compared(field, physical, partition) is not var (column, leaf)) return;
        tree.AddLeaf(parent, field.Name, column);
        leaves.Add(leaf);
    }

    /// <summary>
    /// How a primitive field is compared, as Spark writes it to Parquet (its statistics in that form), and how its
    /// statistics are read; null for a field without statistics of its values.
    /// </summary>
    private static (LeafColumn?, Leaf)? Compared(StructField field, string[] physical, bool partition)
    {
        Leaf L(Kind kind, int storage = 0, int scale = 0, bool float32 = false, bool wall = false) => new(physical, kind, partition, float32, scale, storage, wall);

        switch (field.Type)
        {
            case DecimalType d:
            {
                Arrow.IArrowType? type = d.Precision >= 1 && d.Scale >= 0 && d.Scale <= d.Precision
                    ? d.Precision <= 38 ? new Arrow.Decimal128Type(d.Precision, d.Scale) : new Arrow.Decimal256Type(d.Precision, d.Scale)
                    : null;
                // Spark's widths: INT32 up to 9 digits, INT64 up to 18, 16 bytes past (which hold 38 digits).
                if (d.Precision <= 9) return (new LeafColumn(type ?? Arrow.Int32Type.Default, StoredBounds.Int32), L(Kind.Decimal, 4, d.Scale));
                if (d.Precision <= 18) return (new LeafColumn(type ?? Arrow.Int64Type.Default, StoredBounds.Int64), L(Kind.Decimal, 8, d.Scale));
                return (type is not null && d.Precision <= 38 ? new LeafColumn(type, StoredBounds.BigEndianFixed, 16) : null, L(Kind.Decimal, 16, d.Scale));
            }
            case PrimitiveType p:
                return p.Name switch
                {
                    PrimitiveType.Byte => (new LeafColumn(Arrow.Int8Type.Default, StoredBounds.Int32), L(Kind.Integer, 4)),
                    PrimitiveType.Short => (new LeafColumn(Arrow.Int16Type.Default, StoredBounds.Int32), L(Kind.Integer, 4)),
                    PrimitiveType.Integer => (new LeafColumn(Arrow.Int32Type.Default, StoredBounds.Int32), L(Kind.Integer, 4)),
                    PrimitiveType.Long => (new LeafColumn(Arrow.Int64Type.Default, StoredBounds.Int64), L(Kind.Integer, 8)),
                    PrimitiveType.Float => (new LeafColumn(Arrow.FloatType.Default, StoredBounds.Float), L(Kind.Float)),
                    PrimitiveType.Double => (new LeafColumn(Arrow.DoubleType.Default, StoredBounds.Double), L(Kind.Double, float32: WidenedFrom(field, PrimitiveType.Float))),
                    PrimitiveType.String => (new LeafColumn(Arrow.StringType.Default, StoredBounds.Bytes), L(Kind.String)),
                    PrimitiveType.Boolean => (new LeafColumn(Arrow.BooleanType.Default, StoredBounds.Boolean), L(Kind.Boolean)),
                    PrimitiveType.Date => (new LeafColumn(Arrow.Date32Type.Default, StoredBounds.Int32), L(Kind.Date, 4)),
                    PrimitiveType.Timestamp => (new LeafColumn(new Arrow.TimestampType(Arrow.TimeUnit.Microsecond, "UTC"), StoredBounds.Int64), L(Kind.Timestamp, 8)),
                    PrimitiveType.TimestampNtz => (new LeafColumn(new Arrow.TimestampType(Arrow.TimeUnit.Microsecond, (string?)null), StoredBounds.Int64), L(Kind.Timestamp, 8, wall: true)),
                    _ => null, // binary, variant: no statistics of their values
                };
            default:
                return null; // arrays and maps: many values per row
        }
    }

    /// <summary>
    /// Whether the field itself (not an element or entry inside it) once had the type <paramref name="fromType"/>,
    /// as its type widening history (<c>delta.typeChanges</c>) records.
    /// </summary>
    private static bool WidenedFrom(StructField field, string fromType)
    {
        if (!field.Metadata.TryGetValue(SchemaEvolution.TypeChangesKey, out string? json)) return false;
        try
        {
            using JsonDocument doc = JsonDocument.Parse(json);
            if (doc.RootElement.ValueKind != JsonValueKind.Array) return true; // unreadable history: assume the worst
            foreach (JsonElement change in doc.RootElement.EnumerateArray())
            {
                if (change.ValueKind != JsonValueKind.Object) return true;
                if (change.TryGetProperty("fieldPath", out _)) continue; // a change inside an array or map
                if (change.TryGetProperty("fromType", out JsonElement from) && from.ValueKind == JsonValueKind.String && from.GetString() == fromType)
                    return true;
            }
            return false;
        }
        catch (JsonException)
        {
            return true;
        }
    }

    // ------------------------------------------------------------------ a file's statistics

    /// <summary>A data file as one unit: its statistics by leaf, in the stored representation of Parquet statistics.</summary>
    private sealed class FileStatistics(AddAction file, Leaf[] leaves) : IUnitStatistics
    {
        public bool TryGet(int leaf, LeafDomain domain, out LeafStatistics statistics)
        {
            statistics = default;
            if ((uint)leaf >= (uint)leaves.Length) return false;
            Leaf column = leaves[leaf];
            DocumentStats? stats = DocumentStats.Of(file);
            long? records = stats?.NumRecords is long n && n >= 0 ? n : null;

            if (column.IsPartition)
            {
                // Every row holds the partition value; a missing entry tells nothing.
                if (!file.PartitionValues.TryGetValue(column.Physical[0], out string? text)) return false;
                long rows = Math.Max(records ?? 1, 1);
                if (string.IsNullOrEmpty(text)) // an empty value is null, as the protocol says
                {
                    statistics = new LeafStatistics(null, null, rows, rows, 0);
                    return true;
                }
                if (FromText(text, column) is not { } value) return false;
                statistics = new LeafStatistics(value, value, 0, rows, 0);
                return true;
            }

            if (stats is null || records is not long count) return false;
            long? nulls = stats.NullCount(column.Physical) is long k && k >= 0 && k <= count ? k : null;
            byte[]? min = stats.TryGetMin(column.Physical, out JsonElement minJson) ? FromStat(minJson, column) : null;
            byte[]? max = stats.TryGetMax(column.Physical, out JsonElement maxJson) ? FromStat(maxJson, column) : null;
            switch (column.Kind)
            {
                case Kind.Timestamp when max is not null:
                    // Cut to milliseconds: the true maximum may be up to 999 microseconds later.
                    max = Int64Bytes(BinaryPrimitives.ReadInt64LittleEndian(max) + MicrosPerMilli - 1);
                    break;
                case Kind.Double when column.Float32Stats:
                    // Statistics of a file from before the widening are float values, as their decimal text.
                    if (min is not null) min = DoubleBytes(MathF.BitDecrement((float)BitConverter.ToDouble(min)));
                    if (max is not null) max = DoubleBytes(MathF.BitIncrement((float)BitConverter.ToDouble(max)));
                    break;
            }
            statistics = new LeafStatistics(min, max, nulls, count, null); // NaN counts are not written
            return true;
        }
    }

    /// <summary>
    /// A file's statistics as a <see cref="JsonDocument"/> read them (what <see cref="FileStats"/> was before it read
    /// them with Sazanami's JSON readers): parsed once per file, kept with it.
    /// </summary>
    private sealed class DocumentStats
    {
        private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<AddAction, DocumentStats> Parsed = [];

        private readonly JsonElement _root;

        private DocumentStats(JsonElement root) => _root = root;

        public static DocumentStats? Of(AddAction file)
        {
            DocumentStats stats = Parsed.GetValue(file, static f => new DocumentStats(Parse(f.Stats)));
            return stats._root.ValueKind == JsonValueKind.Object ? stats : null;

            static JsonElement Parse(string? json)
            {
                if (string.IsNullOrEmpty(json)) return default;
                try
                {
                    using JsonDocument doc = JsonDocument.Parse(json);
                    return doc.RootElement.Clone();
                }
                catch (JsonException)
                {
                    return default; // unreadable statistics are the same as none
                }
            }
        }

        public long? NumRecords =>
            _root.TryGetProperty("numRecords", out JsonElement n) && n.ValueKind == JsonValueKind.Number && n.TryGetInt64(out long v) ? v : null;

        public bool TryGetMin(ReadOnlySpan<string> path, out JsonElement value) => TryGet("minValues", path, out value);

        public bool TryGetMax(ReadOnlySpan<string> path, out JsonElement value) => TryGet("maxValues", path, out value);

        public long? NullCount(ReadOnlySpan<string> path) =>
            TryGet("nullCount", path, out JsonElement v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt64(out long n) ? n : null;

        private bool TryGet(string section, ReadOnlySpan<string> path, out JsonElement value)
        {
            value = default;
            if (!_root.TryGetProperty(section, out JsonElement current)) return false;
            foreach (string segment in path)
            {
                if (current.ValueKind != JsonValueKind.Object || !current.TryGetProperty(segment, out current)) return false;
            }
            if (current.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined) return false;
            value = current;
            return true;
        }
    }

    /// <summary>A statistics value (a JSON number, or text for dates, timestamps, strings and decimals) as stored bytes; null when unusable.</summary>
    private static byte[]? FromStat(JsonElement stat, Leaf column) => stat.ValueKind switch
    {
        JsonValueKind.Number => column.Kind switch
        {
            Kind.Integer when stat.TryGetInt64(out long l) => IntegerBytes(l, column.Storage),
            Kind.Float when stat.TryGetDouble(out double d) && Fits((float)d, d) => FloatBytes((float)d),
            Kind.Double when stat.TryGetDouble(out double d) && double.IsFinite(d) => DoubleBytes(d),
            Kind.Decimal => DecimalBytes(stat.GetRawText(), column),
            _ => null,
        },
        // Integers and floats as text are not trusted; booleans have no statistics.
        JsonValueKind.String when column.Kind is Kind.String or Kind.Date or Kind.Timestamp or Kind.Decimal => Text(stat) is { } text ? FromText(text, column) : null,
        _ => null,
    };

    /// <summary>A string's value; null when it holds half a surrogate pair (the reader refuses to give it).</summary>
    private static string? Text(JsonElement stat)
    {
        try
        {
            return stat.GetString()!;
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }

    /// <summary>A value as the log writes partition values (text) as stored bytes; null when unusable.</summary>
    private static byte[]? FromText(string text, Leaf column)
    {
        switch (column.Kind)
        {
            case Kind.Integer when long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out long l):
                return IntegerBytes(l, column.Storage);
            case Kind.Float when float.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out float f) && float.IsFinite(f):
                return FloatBytes(f);
            case Kind.Double when double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out double d) && double.IsFinite(d):
                return DoubleBytes(d);
            case Kind.Decimal:
                return DecimalBytes(text, column);
            case Kind.String:
                return Encoding.UTF8.GetBytes(text);
            case Kind.Boolean when bool.TryParse(text, out bool b):
                return [b ? (byte)1 : (byte)0];
            // As Spark reads them: its cast for a partition value, its JSON reader for statistics.
            case Kind.Date when SparkDates.TryParseDate(text, out int days):
                return IntegerBytes(days, 4);
            case Kind.Timestamp when column.Wall && SparkDates.TryParseTimestampNtz(text, allowZone: column.IsPartition, out long wall):
                return Int64Bytes(wall);
            case Kind.Timestamp when !column.Wall && SparkDates.TryParseTimestamp(text, out long micros):
                return Int64Bytes(micros);
            default:
                return null;
        }
    }

    private static bool Fits(float f, double d) => float.IsFinite(f) && double.IsFinite(d);

    private static byte[]? IntegerBytes(long value, int width)
    {
        if (width == 4)
        {
            if (value is < int.MinValue or > int.MaxValue) return null;
            byte[] four = new byte[4];
            BinaryPrimitives.WriteInt32LittleEndian(four, (int)value);
            return four;
        }
        return Int64Bytes(value);
    }

    private static byte[] Int64Bytes(long value)
    {
        byte[] bytes = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(bytes, value);
        return bytes;
    }

    private static byte[] FloatBytes(float value) => BitConverter.GetBytes(value);

    private static byte[] DoubleBytes(double value) => BitConverter.GetBytes(value);

    /// <summary>A decimal's text (plain, as the log writes it) as its unscaled value in the column's storage; null when it does not fit exactly.</summary>
    private static byte[]? DecimalBytes(string text, Leaf column)
    {
        if (!TryUnscaled(text, column.Scale, out BigInteger unscaled)) return null;
        switch (column.Storage)
        {
            case 4 or 8:
                return unscaled >= long.MinValue && unscaled <= long.MaxValue ? IntegerBytes((long)unscaled, column.Storage) : null;
            default:
            {
                // Big-endian two's complement, sign-extended to the fixed length.
                byte[] bytes = unscaled.ToByteArray(isUnsigned: false, isBigEndian: true);
                if (bytes.Length > column.Storage) return null;
                byte[] fixedLength = new byte[column.Storage];
                if (unscaled.Sign < 0) fixedLength.AsSpan(0, column.Storage - bytes.Length).Fill(0xFF);
                bytes.CopyTo(fixedLength, column.Storage - bytes.Length);
                return fixedLength;
            }
        }
    }

    /// <summary>
    /// The value of a decimal text (sign, digits, optional fraction and exponent) times 10^scale; false when inexact, not a
    /// number, of more than 38 significant digits, or 10^38 or more.
    /// </summary>
    private static bool TryUnscaled(string text, int scale, out BigInteger unscaled)
    {
        unscaled = default;
        ReadOnlySpan<char> s = text;
        bool negative = s.StartsWith("-");
        if (negative || s.StartsWith("+")) s = s[1..];
        int e = s.IndexOfAny('e', 'E');
        int exponent = 0;
        if (e >= 0)
        {
            if (!int.TryParse(s[(e + 1)..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out exponent) || Math.Abs(exponent) > 400) return false;
            s = s[..e];
        }
        int dot = s.IndexOf('.');
        ReadOnlySpan<char> whole = dot < 0 ? s : s[..dot], fraction = dot < 0 ? [] : s[(dot + 1)..];
        if (whole.IsEmpty && fraction.IsEmpty) return false;
        foreach (char c in whole) if (!char.IsAsciiDigit(c)) return false;
        foreach (char c in fraction) if (!char.IsAsciiDigit(c)) return false;
        string digits = string.Concat(whole, fraction).TrimStart('0');
        if (digits.TrimEnd('0').Length > 38) return false; // zeros at the end are not digits to keep
        BigInteger value = digits.Length == 0 ? BigInteger.Zero : BigInteger.Parse(digits, CultureInfo.InvariantCulture);
        // value * 10^(exponent - fraction digits + scale), which must be a whole number.
        int shift = exponent - fraction.Length + scale;
        if (shift >= 0) value *= BigInteger.Pow(10, shift);
        else
        {
            BigInteger divisor = BigInteger.Pow(10, -shift);
            if (!(value % divisor).IsZero) return false;
            value /= divisor;
        }
        if (value >= BigInteger.Pow(10, 38)) return false;
        unscaled = negative ? -value : value;
        return true;
    }
}
