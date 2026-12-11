using System.Globalization;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using DeltaPrimitive = Kaminari.Seseragi.Lakehouse.Delta.Schema.PrimitiveType;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Seseragi.Lakehouse.Delta.Uniform;

/// <summary>
/// The files of a Delta table as Iceberg manifest entries, as Delta's Iceberg converter makes them
/// (<c>IcebergTransactionUtils.convertFileAction</c>, <c>DeltaToIcebergConvert</c>): a data file at its location as
/// Hadoop writes it, its partition values parsed from the log's text, its row count and metrics from its statistics,
/// its first row id its Delta base row id; a deletion vector as a position delete file of Iceberg's deletion vector
/// kind that points into the Delta vector file (Delta's vector bytes are Iceberg's <c>deletion-vector-v1</c> blob).
/// A timestamp written without a zone is read in the session time zone (<see cref="DeltaSession.Zone"/>, read when this
/// is made), as every other reader of the log reads it (Delta's converter reads it in the JVM's time zone).
/// </summary>
/// <param name="location">The table's location, as its catalog gives it.</param>
/// <param name="metadata">The table's metadata (its schema and partition columns).</param>
/// <param name="spec">The table's Iceberg partition spec.</param>
/// <param name="zone">The zone timestamps written without one are read in (the session time zone when not given).</param>
internal sealed class UniformFiles(string location, MetadataAction metadata, PartitionSpec spec, TimeZoneInfo? zone = null)
{
    private readonly StructType _delta = StructType.Parse(metadata.SchemaString);
    private readonly TimeZoneInfo _zone = zone ?? DeltaSession.Zone;
    /// <summary>A data file's location in Iceberg metadata.</summary>
    public string PathOf(string logPath) => HadoopPaths.Resolve(location, logPath);

    /// <summary>The data file an add action adds.</summary>
    /// <exception cref="DeltaException">The file has no row count in its statistics.</exception>
    public ContentFile DataFile(AddAction add)
    {
        FileStats? stats = add.ParsedStats;
        long rows = stats?.NumRecords ?? throw new DeltaException(
            $"The data file {add.Path} has no row count (numRecords) in its statistics; UniForm Iceberg needs it.");
        var (nulls, lower, upper) = Metrics(add.Stats);
        return new ContentFile
        {
            Status = EntryStatus.Added, DataSequenceNumber = 0, FileSequenceNumber = 0, Content = FileContent.Data,
            FilePath = PathOf(add.Path), FileFormat = "PARQUET", SpecId = spec.SpecId, Partition = Partition(add.PartitionValues),
            RecordCount = rows, FileSizeInBytes = add.Size, NullValueCounts = nulls, LowerBounds = lower, UpperBounds = upper,
            SortOrderId = 0, FirstRowId = add.BaseRowId,
        };
    }

    /// <summary>
    /// The deletion vector of a data file as a delete file: the Delta vector file, its blob at the vector's offset (its
    /// size, then the bitmap, then a checksum: four bytes each side of <see cref="DeletionVectorDescriptor.SizeInBytes"/>).
    /// </summary>
    /// <exception cref="DeltaException">The vector is inline (Iceberg holds deletion vectors in files only).</exception>
    public ContentFile DeleteFile(string dataPath, IReadOnlyDictionary<string, string?>? partitionValues, DeletionVectorDescriptor dv)
    {
        if (dv.IsInline || dv.Offset is not int offset)
            throw new DeltaException($"The deletion vector of {dataPath} is stored inline; UniForm Iceberg needs deletion vectors in files.");
        long blob = dv.SizeInBytes + 8L;
        return new ContentFile
        {
            Status = EntryStatus.Added, DataSequenceNumber = 0, FileSequenceNumber = 0, Content = FileContent.PositionDeletes,
            FilePath = dv.StorageType == "p" ? HadoopPaths.Of(dv.PathOrInlineDv) : HadoopPaths.Resolve(location, Uri.EscapeDataString(dv.FilePath()).Replace("%2F", "/")),
            FileFormat = "PUFFIN", SpecId = spec.SpecId, Partition = Partition(partitionValues ?? EmptyMap.Nullable),
            RecordCount = dv.Cardinality, FileSizeInBytes = offset + blob, ReferencedDataFile = PathOf(dataPath),
            ContentOffset = offset, ContentSizeInBytes = blob,
        };
    }

    /// <summary>
    /// A file's partition values by the spec's fields, parsed from the log's text as Delta's converter parses them
    /// (<c>stringToIcebergPartitionValue</c>): null and Hive's default partition are null.
    /// </summary>
    public object?[] Partition(IReadOnlyDictionary<string, string?> values)
    {
        object?[] partition = new object?[spec.Fields.Count];
        for (int i = 0; i < partition.Length; i++)
        {
            StructField column = _delta.Fields.First(f => f.FieldId == spec.Fields[i].SourceId);
            string? text = values.TryGetValue(column.PhysicalName, out string? v) ? v : values.GetValueOrDefault(column.Name);
            partition[i] = text is null or "__HIVE_DEFAULT_PARTITION__" ? null : PartitionValue(text, column, _zone);
        }
        return partition;
    }

    private static object PartitionValue(string text, StructField column, TimeZoneInfo zone)
    {
        try
        {
            return column.Type switch
            {
                DecimalType d => Decimal(text, d.Scale),
                DeltaPrimitive p => p.Name switch
                {
                    DeltaPrimitive.String => text,
                    DeltaPrimitive.Date => Days(DateOnly.ParseExact(text, "yyyy-MM-dd", CultureInfo.InvariantCulture)),
                    DeltaPrimitive.Integer or DeltaPrimitive.Short or DeltaPrimitive.Byte => int.Parse(text, CultureInfo.InvariantCulture),
                    DeltaPrimitive.Long => long.Parse(text, CultureInfo.InvariantCulture),
                    DeltaPrimitive.Boolean => bool.Parse(text),
                    DeltaPrimitive.Float => float.Parse(text, CultureInfo.InvariantCulture),
                    DeltaPrimitive.Double => double.Parse(text, CultureInfo.InvariantCulture),
                    DeltaPrimitive.Binary => Encoding.UTF8.GetBytes(text),
                    // As Spark's cast reads them (a wall time's zone left out, an instant without one in the session time zone).
                    DeltaPrimitive.TimestampNtz => SparkDates.TryParseTimestampNtz(text, allowZone: true, out long wall)
                        ? wall : throw new FormatException("not a timestamp without time zone"),
                    DeltaPrimitive.Timestamp => SparkDates.TryParseTimestamp(text, zone, historicOffsets: false, out long micros) ? micros
                        : throw new FormatException(SparkDates.TryParseTimestamp(text, zone, historicOffsets: true, out _)
                            ? $"a time before {SparkDates.FirstRegionYear} in a region time zone (its own or the session time zone {zone.Id}), whose offset then this machine cannot give to the second"
                            : "not a timestamp"),
                    _ => throw new FormatException($"no Iceberg partition value of type {p.Name}"),
                },
                _ => throw new FormatException("no Iceberg partition value of a nested type"),
            };
        }
        catch (Exception e) when (e is FormatException or OverflowException)
        {
            throw new DeltaException($"The partition value '{text}' of the column '{column.Name}' cannot be read as its type: {e.Message}", e);
        }
    }

    /// <summary>
    /// The metrics of a file from its Delta statistics, as Delta's converter takes them (<c>IcebergStatsConverter</c>):
    /// each null count of a field with an id; the bounds of strings, numbers, decimals, dates and timestamps. Unlike
    /// Delta's converter, longs get bounds too, NaN is never a bound (the spec forbids it), and a timestamp's upper
    /// bound is the last microsecond of its millisecond (Delta's statistics cut timestamps to milliseconds).
    /// </summary>
    internal ((int Id, long Value)[] Nulls, (int Id, byte[] Value)[] Lower, (int Id, byte[] Value)[] Upper) Metrics(string? statsJson)
    {
        if (string.IsNullOrEmpty(statsJson)) return ([], [], []);
        List<(int, long)> nulls = [];
        List<(int, byte[])> lower = [], upper = [];
        using JsonDocument doc = JsonDocument.Parse(statsJson);
        JsonElement root = doc.RootElement;
        if (root.TryGetProperty("nullCount", out JsonElement nc)) NullCounts(nc, _delta, nulls);
        if (root.TryGetProperty("minValues", out JsonElement min)) Bounds(min, _delta, lower, upper: false, _zone);
        if (root.TryGetProperty("maxValues", out JsonElement max)) Bounds(max, _delta, upper, upper: true, _zone);
        return ([.. nulls], [.. lower], [.. upper]);
    }

    private static void NullCounts(JsonElement stats, StructType type, List<(int, long)> into)
    {
        if (stats.ValueKind != JsonValueKind.Object) return;
        foreach (StructField field in type.Fields)
        {
            if (!stats.TryGetProperty(field.PhysicalName, out JsonElement v)) continue;
            if (field.Type is StructType nested && v.ValueKind == JsonValueKind.Object) NullCounts(v, nested, into);
            else if (v.ValueKind == JsonValueKind.Number && v.TryGetInt64(out long n) && field.FieldId is int id) into.Add((id, n));
        }
    }

    private static void Bounds(JsonElement stats, StructType type, List<(int, byte[])> into, bool upper, TimeZoneInfo zone)
    {
        if (stats.ValueKind != JsonValueKind.Object) return;
        foreach (StructField field in type.Fields)
        {
            if (!stats.TryGetProperty(field.PhysicalName, out JsonElement v) || v.ValueKind == JsonValueKind.Null) continue;
            if (field.Type is StructType nested)
            {
                Bounds(v, nested, into, upper, zone);
                continue;
            }
            if (field.FieldId is int id && Bound(v, field.Type, upper, zone) is { } bytes) into.Add((id, bytes));
        }
    }

    /// <summary>A statistic as an Iceberg single value (binary, the spec's Appendix D); null when Iceberg takes none.</summary>
    private static byte[]? Bound(JsonElement v, DeltaType type, bool upper, TimeZoneInfo zone)
    {
        try
        {
            return type switch
            {
                DecimalType d when v.ValueKind is JsonValueKind.Number or JsonValueKind.String =>
                    TwosComplement.MinimalBigEndian(((IcebergDecimal)Decimal(v.ValueKind == JsonValueKind.String ? v.GetString()! : v.GetRawText(), d.Scale)).Unscaled),
                DeltaPrimitive p => p.Name switch
                {
                    DeltaPrimitive.String when v.ValueKind == JsonValueKind.String => Encoding.UTF8.GetBytes(v.GetString()!),
                    DeltaPrimitive.Integer or DeltaPrimitive.Short or DeltaPrimitive.Byte when v.TryGetInt32(out int i) => LittleEndianBytes.Int32(i),
                    DeltaPrimitive.Long when v.TryGetInt64(out long l) => LittleEndianBytes.Int64(l),
                    DeltaPrimitive.Float when v.ValueKind == JsonValueKind.Number && v.GetSingle() is var f && !float.IsNaN(f) => LittleEndianBytes.Single(f),
                    DeltaPrimitive.Double when v.ValueKind == JsonValueKind.Number && v.GetDouble() is var x && !double.IsNaN(x) => LittleEndianBytes.Double(x),
                    // As Delta's converter reads statistics: Spark's JSON reader (a wall time with a zone is none).
                    DeltaPrimitive.Date when v.ValueKind == JsonValueKind.String && SparkDates.TryParseDate(v.GetString(), out int days) => LittleEndianBytes.Int32(days),
                    DeltaPrimitive.Timestamp when v.ValueKind == JsonValueKind.String && SparkDates.TryParseTimestamp(v.GetString(), zone, historicOffsets: false, out long micros) =>
                        LittleEndianBytes.Int64(micros + (upper ? 999 : 0)),
                    DeltaPrimitive.TimestampNtz when v.ValueKind == JsonValueKind.String && SparkDates.TryParseTimestampNtz(v.GetString(), allowZone: false, out long wall) =>
                        LittleEndianBytes.Int64(wall + (upper ? 999 : 0)),
                    _ => null,
                },
                _ => null,
            };
        }
        catch (Exception e) when (e is FormatException or OverflowException or InvalidOperationException)
        {
            return null; // a statistic that cannot be read is no bound
        }
    }

    /// <summary>A decimal's text as its unscaled value at <paramref name="scale"/> (up to 38 digits; digits past the scale are cut).</summary>
    private static IcebergDecimal Decimal(string text, int scale)
    {
        string t = text.Trim();
        int exponent = 0;
        int e = t.IndexOfAny(['e', 'E']);
        if (e >= 0)
        {
            exponent = int.Parse(t.AsSpan(e + 1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
            t = t[..e];
        }
        bool negative = t.StartsWith('-');
        if (negative || t.StartsWith('+')) t = t[1..];
        int dot = t.IndexOf('.');
        string digits = dot < 0 ? t : t[..dot] + t[(dot + 1)..];
        int fraction = (dot < 0 ? 0 : t.Length - dot - 1) - exponent; // digits after the point
        if (digits.Length == 0 || !digits.All(char.IsAsciiDigit)) throw new FormatException($"'{text}' is not a decimal");
        if (fraction > scale) digits = digits[..Math.Max(0, digits.Length - (fraction - scale))];
        else digits += new string('0', scale - fraction);
        Int128 unscaled = digits.Length == 0 ? Int128.Zero : Int128.Parse(digits, NumberStyles.None, CultureInfo.InvariantCulture);
        return new IcebergDecimal(negative ? -unscaled : unscaled, scale);
    }

    private static int Days(DateOnly date) => date.DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
}
