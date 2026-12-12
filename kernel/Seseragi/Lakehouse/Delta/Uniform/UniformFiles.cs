using System.Buffers.Text;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using DeltaPrimitive = Kaminari.Seseragi.Lakehouse.Delta.Schema.PrimitiveType;
using Kaminari.Sazanami.Network;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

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
            FilePath = dv.StorageType == "p" ? HadoopPaths.Of(dv.PathOrInlineDv) : HadoopPaths.Resolve(location, PercentEncoding.Encode(dv.FilePath(), encodeSlash: false)),
            FileFormat = "PUFFIN", SpecId = spec.SpecId, Partition = Partition(partitionValues ?? EmptyMap.Nullable),
            RecordCount = dv.Cardinality, FileSizeInBytes = offset + blob, ReferencedDataFile = PathOf(dataPath),
            ContentOffset = offset, ContentSizeInBytes = blob,
        };
    }

    /// <summary>
    /// A file's partition values by the spec's fields, read from the log's text by <see cref="PartitionText"/>: null, an
    /// empty value and Hive's default partition are null (as Delta's converter, <c>stringToIcebergPartitionValue</c>,
    /// takes the last).
    /// </summary>
    public object?[] Partition(IReadOnlyDictionary<string, string?> values)
    {
        object?[] partition = new object?[spec.Fields.Count];
        for (int i = 0; i < partition.Length; i++)
        {
            StructField column = _delta.Fields.First(f => f.FieldId == spec.Fields[i].SourceId);
            string? text = values.TryGetValue(column.PhysicalName, out string? v) ? v : values.GetValueOrDefault(column.Name);
            partition[i] = text is null or HivePaths.NullValue ? null : PartitionValue(text, column, _zone);
        }
        return partition;
    }

    private static object? PartitionValue(string text, StructField column, TimeZoneInfo zone)
    {
        PartitionValue value = PartitionText.Parse(text, column.Type, column.Name, file: null, zone, historicOffsets: false);
        return value.Kind switch
        {
            PartitionKind.Null => null,
            PartitionKind.Boolean => value.Boolean,
            PartitionKind.Integer => column.Type is DeltaPrimitive { Name: DeltaPrimitive.Long } ? value.Integer : (object)(int)value.Integer,
            PartitionKind.Float => (float)value.Real,
            PartitionKind.Double => value.Real,
            PartitionKind.Decimal => new IcebergDecimal(value.Unscaled, value.Scale),
            PartitionKind.Date => (int)value.Integer,
            PartitionKind.Timestamp or PartitionKind.TimestampNtz => value.Integer,
            PartitionKind.Binary => Encoding.UTF8.GetBytes(value.Text!),
            _ => value.Text,
        };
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
        return JsonFields.ReadText(statsJson, this, static (utf8, self) => self.Metrics(utf8));
    }

    private static readonly byte[][] Sections = JsonFields.Names("nullCount", "minValues", "maxValues");

    private StatsTree? _statsTree;

    // The statistics read in one pass, field names matched against the schema's (by physical name, in its order). A
    // name given twice takes its last value, as a JSON document's lookup does: each value read clears what an earlier
    // one of the same field (and the fields inside it) gave.
    private ((int Id, long Value)[] Nulls, (int Id, byte[] Value)[] Lower, (int Id, byte[] Value)[] Upper) Metrics(ReadOnlySpan<byte> json)
    {
        StatsTree tree = _statsTree ??= StatsTree.Of(_delta);
        var nulls = new long?[tree.Ids.Length];
        var lower = new byte[]?[tree.Ids.Length];
        var upper = new byte[]?[tree.Ids.Length];
        var reader = JsonTokenReader.Value(json);
        if (reader.Read() && reader.TokenType == JsonTokenType.StartObject)
        {
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                int section = JsonFields.IndexOfName(in reader, Sections);
                reader.Read();
                switch (section)
                {
                    case 0:
                        Array.Clear(nulls);
                        NullCounts(ref reader, tree.Root, nulls);
                        break;
                    case 1:
                        Array.Clear(lower);
                        Bounds(ref reader, tree.Root, lower, upper: false, _zone);
                        break;
                    case 2:
                        Array.Clear(upper);
                        Bounds(ref reader, tree.Root, upper, upper: true, _zone);
                        break;
                    default:
                        reader.Skip();
                        break;
                }
            }
        }
        return (Counts(nulls, tree.Ids), Found(lower, tree.Ids), Found(upper, tree.Ids));

        static (int, long)[] Counts(long?[] values, int?[] ids)
        {
            List<(int, long)> found = [];
            for (int i = 0; i < values.Length; i++)
            {
                if (values[i] is long value && ids[i] is int id) found.Add((id, value));
            }
            return [.. found];
        }

        static (int, byte[])[] Found(byte[]?[] values, int?[] ids)
        {
            List<(int, byte[])> found = [];
            for (int i = 0; i < values.Length; i++)
            {
                if (values[i] is { } value && ids[i] is int id) found.Add((id, value));
            }
            return [.. found];
        }
    }

    private static void NullCounts(ref JsonTokenReader reader, StatsNode node, long?[] into)
    {
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            reader.Skip();
            return;
        }
        int expected = 0;
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            int i = node.Field(in reader, ref expected);
            reader.Read();
            if (i < 0)
            {
                reader.Skip();
                continue;
            }
            int at = node.Index[i];
            Array.Clear(into, at, node.End[i] - at);
            if (node.Children[i] is { } nested && reader.TokenType == JsonTokenType.StartObject)
            {
                NullCounts(ref reader, nested, into);
                continue;
            }
            if (reader.TokenType == JsonTokenType.Number && reader.TryGetInt64(out long n)) into[at] = n;
            reader.Skip();
        }
    }

    private static void Bounds(ref JsonTokenReader reader, StatsNode node, byte[]?[] into, bool upper, TimeZoneInfo zone)
    {
        if (reader.TokenType != JsonTokenType.StartObject)
        {
            reader.Skip();
            return;
        }
        int expected = 0;
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            int i = node.Field(in reader, ref expected);
            reader.Read();
            if (i < 0)
            {
                reader.Skip();
                continue;
            }
            int at = node.Index[i];
            Array.Clear(into, at, node.End[i] - at);
            if (node.Children[i] is { } nested) Bounds(ref reader, nested, into, upper, zone);
            else if (reader.TokenType != JsonTokenType.Null) into[at] = Bound(in reader, node.Fields[i].Type, upper, zone);
            reader.Skip();
        }
    }

    /// <summary>A statistic (the value the reader stands on) as an Iceberg single value (binary, the spec's Appendix D); null when Iceberg takes none.</summary>
    private static byte[]? Bound(in JsonTokenReader v, DeltaType type, bool upper, TimeZoneInfo zone)
    {
        try
        {
            bool isString = v.TokenType == JsonTokenType.String, isNumber = v.TokenType == JsonTokenType.Number;
            // The statistic as the partition value of its type would be, then encoded as one.
            object? value = type switch
            {
                DecimalType d when isNumber || isString => Decimal(isString ? v.GetString()! : Encoding.UTF8.GetString(v.ValueSpan), d),
                DeltaPrimitive p => p.Name switch
                {
                    DeltaPrimitive.String when isString => v.GetString()!,
                    DeltaPrimitive.Integer or DeltaPrimitive.Short or DeltaPrimitive.Byte when isNumber && v.TryGetInt64(out long i) && i is >= int.MinValue and <= int.MaxValue => (int)i,
                    DeltaPrimitive.Long when isNumber && v.TryGetInt64(out long l) => l,
                    DeltaPrimitive.Float when isNumber && Utf8Parser.TryParse(v.ValueSpan, out float f, out int used) && used == v.ValueSpan.Length && !float.IsNaN(f) => f,
                    DeltaPrimitive.Double when isNumber && v.TryGetDouble(out double x) && !double.IsNaN(x) => x,
                    // As Delta's converter reads statistics: Spark's JSON reader (a wall time with a zone is none).
                    DeltaPrimitive.Date when isString && SparkDates.TryParseDate(v.GetString(), out int days) => days,
                    DeltaPrimitive.Timestamp when isString && SparkDates.TryParseTimestamp(v.GetString(), zone, historicOffsets: false, out long micros) =>
                        micros + (upper ? 999 : 0),
                    DeltaPrimitive.TimestampNtz when isString && SparkDates.TryParseTimestampNtz(v.GetString(), allowZone: false, out long wall) =>
                        wall + (upper ? 999 : 0),
                    _ => null,
                },
                _ => null,
            };
            return value is null ? null : PartitionSummaries.SingleValue(value);
        }
        catch (Exception e) when (e is FormatException or OverflowException or InvalidOperationException or JsonSyntaxException)
        {
            return null; // a statistic that cannot be read (or text with a lone surrogate) is no bound
        }
    }

    /// <summary>The schema's fields as the statistics name them: every field (nested ones after their struct) at an index, with its id.</summary>
    private sealed record StatsTree(StatsNode Root, int?[] Ids)
    {
        public static StatsTree Of(StructType schema)
        {
            List<int?> ids = [];
            StatsNode root = Node(schema, ids);
            return new StatsTree(root, [.. ids]);

            static StatsNode Node(StructType type, List<int?> ids)
            {
                int n = type.Fields.Count;
                var (names, fields, index, end, children) = (new byte[n][], new StructField[n], new int[n], new int[n], new StatsNode?[n]);
                for (int i = 0; i < n; i++)
                {
                    StructField field = type.Fields[i];
                    (names[i], fields[i], index[i]) = (Encoding.UTF8.GetBytes(field.PhysicalName), field, ids.Count);
                    ids.Add(field.FieldId);
                    if (field.Type is StructType nested) children[i] = Node(nested, ids);
                    end[i] = ids.Count;
                }
                return new StatsNode(names, fields, index, end, children);
            }
        }
    }

    /// <summary>The fields of a struct: their names, the index of each and the end of the fields inside it, and the structs inside.</summary>
    private sealed record StatsNode(byte[][] Names, StructField[] Fields, int[] Index, int[] End, StatsNode?[] Children)
    {
        /// <summary>The field the property name the reader stands on names (the one after the last found first, as statistics follow the schema), or -1.</summary>
        public int Field(in JsonTokenReader reader, ref int expected)
        {
            int i = expected < Names.Length && !reader.ValueIsEscaped && reader.ValueSpan.SequenceEqual(Names[expected])
                ? expected
                : JsonFields.IndexOfName(in reader, Names);
            if (i >= 0) expected = i + 1;
            return i;
        }
    }

    /// <summary>A decimal's text as its unscaled value at the type's scale: exactly, within its precision (<see cref="DecimalText"/>).</summary>
    private static IcebergDecimal Decimal(ReadOnlySpan<char> text, DecimalType type) =>
        DecimalText.TryParse(text, type.Precision, type.Scale, out Int128 unscaled)
            ? new IcebergDecimal(unscaled, type.Scale)
            : throw new FormatException($"'{text}' is not a {type}: it has more digits after the point than the scale, or more in all than the precision");
}
