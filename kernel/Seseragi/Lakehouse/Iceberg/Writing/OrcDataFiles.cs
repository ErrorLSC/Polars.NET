using System.Buffers.Binary;
using System.Globalization;
using Kaminari.Seseragi.Files.Orc;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// The entry of an ORC data file written, with its metrics as Iceberg's Java library takes them from an ORC file
/// (<c>OrcMetrics</c>, checked against Spark's files of the same rows): for each column outside lists and maps
/// (top-level, in structs, and the structs, lists and maps themselves) whose mode is not none its bytes on disk, value
/// and null counts (null: the file's rows less its values when it has nulls; value: its values plus those), its bounds from the file's statistics (integers,
/// dates, timestamps, decimals at the type's scale, booleans, strings cut to the mode's length, none for a string ORC
/// kept no bound of: longer than its statistics keep), floats and doubles bounded by the values the writer saw (NaN
/// left out, -0.0 below 0.0; ORC's own statistics take NaN in). Binaries (uuid, fixed) have no bounds, as ORC keeps
/// none. NaN counts of those floats and doubles (none inside lists and maps); stripe offsets as split offsets when the file has more than one stripe.
/// </summary>
internal static class OrcDataFiles
{
    public static ContentFile Of(string path, long size, OrcWriteResult file, IcebergSchema schema, MetricsConfig config, object?[] partition, int specId)
    {
        Dictionary<int, long> sizes = [], values = [], nulls = [], nans = [];
        List<(int, byte[])> lower = [], upper = [];
        IReadOnlyList<OrcWriteNode> types = file.Types;
        foreach (int column in StatsColumns(types))
        {
            if (FieldId(types[column]) is not int id || schema.FindField(id) is not { } field) continue;
            OrcColumnStatistics stats = file.Statistics[column];
            MetricsMode mode = config[id];
            if (!mode.Counts) continue;
            sizes[id] = (long)file.ColumnBytes[column];
            // NaN counts of floats and doubles from what the writer saw (ORC's statistics keep none).
            if (types[column].Kind is OrcTypeKind.Float or OrcTypeKind.Double) nans[id] = (long)file.NanCounts[column];
            long present = (long)(stats.Values ?? 0);
            long nullCount = stats.HasNull == true ? file.Rows - present : 0;
            nulls[id] = nullCount;
            values[id] = present + nullCount;
            if (!mode.Bounds || present == 0 || field.Type is not IcebergPrimitive type) continue;
            var (low, high) = Bounds(type, stats, file.NumberRanges[column]);
            if (low is not null && DataFileMetrics.Cut(low, type.Kind, mode.Truncate, upper: false) is { } l) lower.Add((id, l));
            if (high is not null && DataFileMetrics.Cut(high, type.Kind, mode.Truncate, upper: true) is { } h) upper.Add((id, h));
        }
        return new ContentFile
        {
            Status = EntryStatus.Added,
            DataSequenceNumber = 0,
            FileSequenceNumber = 0,
            Content = FileContent.Data,
            FilePath = path,
            FileFormat = "ORC",
            SpecId = specId,
            Partition = partition,
            RecordCount = file.Rows,
            FileSizeInBytes = size,
            ColumnSizes = [.. sizes.Select(static p => (p.Key, p.Value))],
            ValueCounts = [.. values.Select(static p => (p.Key, p.Value))],
            NullValueCounts = [.. nulls.Select(static p => (p.Key, p.Value))],
            NanValueCounts = [.. nans.Select(static p => (p.Key, p.Value))],
            LowerBounds = [.. lower],
            UpperBounds = [.. upper],
            SplitOffsets = file.Stripes.Length > 1 ? [.. file.Stripes.Select(static s => (long)s.Offset)] : null,
            SortOrderId = 0,
        };
    }

    /// <summary>The columns outside lists and maps (their fields' ids the ones Iceberg keeps metrics of), below the root.</summary>
    internal static IEnumerable<int> StatsColumns(IReadOnlyList<OrcWriteNode> types)
    {
        Stack<int> structs = new([0]);
        while (structs.TryPop(out int at))
        {
            foreach (int child in types[at].Subtypes)
            {
                yield return child;
                if (types[child].Kind == OrcTypeKind.Struct) structs.Push(child);
            }
        }
    }

    /// <summary>A column's field id: its <c>iceberg.id</c> attribute.</summary>
    internal static int? FieldId(OrcWriteNode node)
    {
        foreach (var (key, value) in node.Attributes)
            if (key == "iceberg.id") return int.Parse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
        return null;
    }

    /// <summary>A column's bounds in Iceberg's single-value serialization (null where it has none).</summary>
    private static (byte[]? Lower, byte[]? Upper) Bounds(IcebergPrimitive type, OrcColumnStatistics s, (double Min, double Max)? range) => type.Kind switch
    {
        PrimitiveKind.Boolean when s.Buckets is [ulong trues, ..] =>
            ([(byte)(trues >= s.Values ? 1 : 0)], [(byte)(trues > 0 ? 1 : 0)]),
        PrimitiveKind.Int when s is { IntMin: long min, IntMax: long max } => (Int((int)min), Int((int)max)),
        PrimitiveKind.Long or PrimitiveKind.Time when s is { IntMin: long min, IntMax: long max } => (Long(min), Long(max)),
        PrimitiveKind.Date when s is { DateMin: int min, DateMax: int max } => (Int(min), Int(max)),
        PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz when s is { TimestampMinUtc: long min, TimestampMaxUtc: long max } =>
            (Long(min * 1000 + MinNanos(s) / 1000), Long(max * 1000 + MaxNanos(s) / 1000)),
        PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs when s is { TimestampMinUtc: long min, TimestampMaxUtc: long max } =>
            (Long(min * 1_000_000 + MinNanos(s)), Long(max * 1_000_000 + MaxNanos(s))),
        PrimitiveKind.Float when range is var (min, max) => (Single((float)min), Single((float)max)),
        PrimitiveKind.Double when range is var (min, max) => (Double(min), Double(max)),
        PrimitiveKind.Decimal when s is { DecimalMin: string min, DecimalMax: string max } =>
            (DataFileMetrics.MinimalBigEndian(Unscaled(min, type.Scale)), DataFileMetrics.MinimalBigEndian(Unscaled(max, type.Scale))),
        // A string ORC cut by its statistics' length keeps no bound on that side (lowerBound / upperBound instead).
        PrimitiveKind.String => (s.StringMin, s.StringMax),
        _ => (null, null),
    };

    // The nanoseconds within the millisecond of a timestamp bound: stored plus one, left out when 0 (least) or 999999 (greatest).
    private static long MinNanos(OrcColumnStatistics s) => s.TimestampMinNanos is int n and not 0 ? n - 1 : 0;

    private static long MaxNanos(OrcColumnStatistics s) => s.TimestampMaxNanos is int n and not 0 ? n - 1 : 999_999;

    private static byte[] Int(int value)
    {
        byte[] bytes = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, value);
        return bytes;
    }

    private static byte[] Long(long value)
    {
        byte[] bytes = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(bytes, value);
        return bytes;
    }

    private static byte[] Single(float value)
    {
        byte[] bytes = new byte[4];
        BinaryPrimitives.WriteSingleLittleEndian(bytes, value);
        return bytes;
    }

    private static byte[] Double(double value)
    {
        byte[] bytes = new byte[8];
        BinaryPrimitives.WriteDoubleLittleEndian(bytes, value);
        return bytes;
    }

    /// <summary>A decimal as ORC's statistics write it (plain text, trailing zeros of the fraction left out) as an unscaled value of <paramref name="scale"/>.</summary>
    internal static Int128 Unscaled(string text, int scale)
    {
        ReadOnlySpan<char> t = text.AsSpan().Trim();
        bool negative = t is ['-', ..];
        if (t is ['-' or '+', ..]) t = t[1..];
        int dot = t.IndexOf('.');
        ReadOnlySpan<char> whole = dot < 0 ? t : t[..dot], fraction = dot < 0 ? [] : t[(dot + 1)..];
        if (fraction.Length > scale) throw new IcebergException($"The ORC decimal statistic {text} has more digits after the point than the scale {scale}.");
        Int128 value = 0;
        foreach (char c in whole) value = value * 10 + (c - '0');
        foreach (char c in fraction) value = value * 10 + (c - '0');
        for (int i = fraction.Length; i < scale; i++) value *= 10;
        return negative ? -value : value;
    }
}
