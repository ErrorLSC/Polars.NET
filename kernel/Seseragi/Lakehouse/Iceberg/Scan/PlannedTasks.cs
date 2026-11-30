using System.Globalization;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Seseragi.Lakehouse.Catalog.Http;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Scan;

/// <summary>
/// The scan tasks a REST catalog planned (the spec's <c>ScanTasks</c>: <c>file-scan-tasks</c>, <c>delete-files</c>,
/// <c>plan-tasks</c>), as the tasks this kernel plans itself: each data file with the delete files its task references
/// (position delete files, a deletion vector, equality delete files), every file as a manifest would list it (partition
/// values typed by the file's spec, bounds as binary single values).
/// </summary>
internal static class PlannedTasks
{
    private static readonly byte[][] TaskNames = JsonFields.Names("file-scan-tasks", "delete-files", "plan-tasks");
    private static readonly byte[][] FileTaskNames = JsonFields.Names("data-file", "delete-file-references");
    private static readonly byte[][] FileNames = JsonFields.Names("spec-id", "content", "file-path", "file-format", "partition", "file-size-in-bytes",
        "record-count", "split-offsets", "sort-order-id", "column-sizes", "value-counts", "null-value-counts", "nan-value-counts", "lower-bounds",
        "upper-bounds", "equality-ids", "referenced-data-file", "content-offset", "content-size-in-bytes", "first-row-id");
    private static readonly byte[][] MapNames = JsonFields.Names("keys", "values");

    /// <summary>The tasks of a <c>ScanTasks</c> object, and the plan tasks still to fetch.</summary>
    /// <exception cref="IcebergException">A file is not valid: a field missing, a reference out of range, a value not of its type.</exception>
    public static (List<ScanTask> Tasks, string[] PlanTasks) Read(ReadOnlySpan<byte> s, JsonSlot obj, TableMetadata metadata)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[TaskNames.Length];
        CatalogJson.Fields(s, obj, TaskNames, f);
        JsonSlot[] deleteItems = CatalogJson.Items(s, f[1]);
        var deletes = new ContentFile[deleteItems.Length];
        for (int i = 0; i < deleteItems.Length; i++) deletes[i] = File(s, deleteItems[i], metadata);

        List<ScanTask> tasks = [];
        Span<JsonSlot> t = stackalloc JsonSlot[FileTaskNames.Length];
        foreach (JsonSlot item in CatalogJson.Items(s, f[0]))
        {
            CatalogJson.Fields(s, item, FileTaskNames, t);
            ContentFile data = File(s, t[0], metadata);
            if (data.Content != FileContent.Data) throw Invalid($"the data file of a task is {data.Content} ({data.FilePath})");
            List<ContentFile> positions = [], equalities = [];
            ContentFile? vector = null;
            foreach (JsonSlot reference in CatalogJson.Items(s, t[1]))
            {
                int index = CatalogJson.Int(s, reference) is int r && r >= 0 && r < deletes.Length ? r
                    : throw Invalid($"the task of {data.FilePath} references delete file {Encoding(s, reference)}, of {deletes.Length}");
                ContentFile delete = deletes[index];
                if (delete.Content == FileContent.EqualityDeletes) equalities.Add(delete);
                else if (delete.FileFormat == "PUFFIN") vector = vector is null ? delete : throw Invalid($"the task of {data.FilePath} references two deletion vectors");
                else positions.Add(delete);
            }
            // A deletion vector replaces the position delete files of its data file (the spec's scan planning).
            tasks.Add(new ScanTask(data, vector is null ? positions : [], vector, equalities));
        }
        return (tasks, CatalogJson.Strings(s, f[2]));
    }

    /// <summary>A content file (<c>DataFile</c>, <c>PositionDeleteFile</c>, <c>EqualityDeleteFile</c>) as a manifest entry lists it.</summary>
    internal static ContentFile File(ReadOnlySpan<byte> s, JsonSlot obj, TableMetadata metadata)
    {
        if (!CatalogJson.IsObject(obj)) throw Invalid("a content file is not an object");
        Span<JsonSlot> f = stackalloc JsonSlot[FileNames.Length];
        CatalogJson.Fields(s, obj, FileNames, f);
        string path = CatalogJson.Str(s, f[2]) ?? throw Invalid("a content file has no file-path");
        int specId = CatalogJson.Int(s, f[0]) ?? throw Invalid($"{path} has no spec-id");
        FileContent content = CatalogJson.Str(s, f[1]) switch
        {
            "data" => FileContent.Data,
            "position-deletes" => FileContent.PositionDeletes,
            "equality-deletes" => FileContent.EqualityDeletes,
            var other => throw Invalid($"{path} has the content '{other}'"),
        };
        PartitionSpec spec = metadata.Spec(specId);
        JsonSlot[] values = CatalogJson.Items(s, f[4]);
        if (values.Length != spec.Fields.Count) throw Invalid($"{path} has {values.Length} partition values, and its spec {specId} {spec.Fields.Count} fields");
        var partition = new object?[values.Length];
        for (int i = 0; i < values.Length; i++)
            partition[i] = Value(s, values[i], ManifestWriter.ResultType(spec.Fields[i], SchemaOf(metadata, spec.Fields[i].SourceIds[0])), path);
        return new ContentFile
        {
            Status = EntryStatus.Added,
            DataSequenceNumber = 0,
            FileSequenceNumber = 0,
            Content = content,
            FilePath = path,
            FileFormat = (CatalogJson.Str(s, f[3]) ?? throw Invalid($"{path} has no file-format")).ToUpperInvariant(),
            SpecId = specId,
            Partition = partition,
            FileSizeInBytes = CatalogJson.Long(s, f[5]) ?? throw Invalid($"{path} has no file-size-in-bytes"),
            RecordCount = CatalogJson.Long(s, f[6]) ?? throw Invalid($"{path} has no record-count"),
            SplitOffsets = f[7].Type == JsonTokenType.StartArray ? Numbers(s, f[7], path) : null,
            SortOrderId = CatalogJson.Int(s, f[8]),
            ColumnSizes = Counts(s, f[9], path),
            ValueCounts = Counts(s, f[10], path),
            NullValueCounts = Counts(s, f[11], path),
            NanValueCounts = Counts(s, f[12], path),
            LowerBounds = Bounds(s, f[13], path),
            UpperBounds = Bounds(s, f[14], path),
            EqualityIds = f[15].Type == JsonTokenType.StartArray ? [.. Numbers(s, f[15], path).Select(static id => checked((int)id))] : null,
            ReferencedDataFile = CatalogJson.Str(s, f[16]),
            ContentOffset = CatalogJson.Long(s, f[17]),
            ContentSizeInBytes = CatalogJson.Long(s, f[18]),
            FirstRowId = CatalogJson.Long(s, f[19]),
        };
    }

    /// <summary>A schema of the table holding the field (a dropped column is in an older one).</summary>
    private static IcebergSchema SchemaOf(TableMetadata metadata, int fieldId) =>
        metadata.CurrentSchema.FindField(fieldId) is not null ? metadata.CurrentSchema
            : metadata.Schemas.FirstOrDefault(schema => schema.FindField(fieldId) is not null) ?? metadata.CurrentSchema;

    /// <summary>A count map (<c>{"keys": [field ids], "values": [counts]}</c>).</summary>
    private static (int Id, long Value)[] Counts(ReadOnlySpan<byte> s, JsonSlot obj, string path)
    {
        if (!CatalogJson.IsObject(obj)) return [];
        Span<JsonSlot> m = stackalloc JsonSlot[MapNames.Length];
        CatalogJson.Fields(s, obj, MapNames, m);
        JsonSlot[] keys = CatalogJson.Items(s, m[0]), values = CatalogJson.Items(s, m[1]);
        if (keys.Length != values.Length) throw Invalid($"a count map of {path} has {keys.Length} keys and {values.Length} values");
        var counts = new (int, long)[keys.Length];
        for (int i = 0; i < keys.Length; i++) counts[i] = ((int)Number(s, keys[i], path), Number(s, values[i], path));
        return counts;
    }

    /// <summary>A bound map (<c>{"keys": [field ids], "values": [binary single values, hex]}</c>).</summary>
    private static (int Id, byte[] Value)[] Bounds(ReadOnlySpan<byte> s, JsonSlot obj, string path)
    {
        if (!CatalogJson.IsObject(obj)) return [];
        Span<JsonSlot> m = stackalloc JsonSlot[MapNames.Length];
        CatalogJson.Fields(s, obj, MapNames, m);
        JsonSlot[] keys = CatalogJson.Items(s, m[0]), values = CatalogJson.Items(s, m[1]);
        if (keys.Length != values.Length) throw Invalid($"a bound map of {path} has {keys.Length} keys and {values.Length} values");
        var bounds = new (int, byte[])[keys.Length];
        for (int i = 0; i < keys.Length; i++)
            bounds[i] = ((int)Number(s, keys[i], path), Hex(CatalogJson.Str(s, values[i]) ?? throw Invalid($"a bound of {path} is not a string"), path));
        return bounds;
    }

    private static long[] Numbers(ReadOnlySpan<byte> s, JsonSlot array, string path)
    {
        JsonSlot[] items = CatalogJson.Items(s, array);
        var numbers = new long[items.Length];
        for (int i = 0; i < items.Length; i++) numbers[i] = Number(s, items[i], path);
        return numbers;
    }

    private static long Number(ReadOnlySpan<byte> s, JsonSlot slot, string path) =>
        CatalogJson.Long(s, slot) ?? throw Invalid($"{path} has {Encoding(s, slot)} where an integer belongs");

    private static byte[] Hex(string text, string path)
    {
        try
        {
            return Convert.FromHexString(text);
        }
        catch (FormatException)
        {
            throw Invalid($"{path} has '{text}' where hexadecimal bytes belong");
        }
    }

    /// <summary>
    /// A single value (the spec's JSON single-value serialization) of a partition field, as a manifest holds it: dates
    /// as days, times and timestamps as microseconds (nanoseconds for the <c>_ns</c> types), decimals unscaled with
    /// their scale, binaries, fixed values and uuids as bytes.
    /// </summary>
    internal static object? Value(ReadOnlySpan<byte> s, JsonSlot slot, IcebergPrimitive type, string path)
    {
        if (slot.Type == JsonTokenType.Null) return null;
        string? text = CatalogJson.Str(s, slot);
        try
        {
            return (type.Kind, slot.Type) switch
            {
                (PrimitiveKind.Boolean, JsonTokenType.True or JsonTokenType.False) => slot.Type == JsonTokenType.True,
                (PrimitiveKind.Int, JsonTokenType.Number) => checked((int)Number(s, slot, path)),
                (PrimitiveKind.Long, JsonTokenType.Number) => Number(s, slot, path),
                (PrimitiveKind.Float, JsonTokenType.Number) => (float)double.Parse(Encoding(s, slot), CultureInfo.InvariantCulture),
                (PrimitiveKind.Double, JsonTokenType.Number) => double.Parse(Encoding(s, slot), CultureInfo.InvariantCulture),
                (PrimitiveKind.String, JsonTokenType.String) => text,
                (PrimitiveKind.Date, JsonTokenType.String) => DateOnly.ParseExact(text!, "yyyy-MM-dd", CultureInfo.InvariantCulture).DayNumber - EpochDay,
                (PrimitiveKind.Time, JsonTokenType.String) => TimeOnly.Parse(text!, CultureInfo.InvariantCulture).Ticks / 10,
                (PrimitiveKind.Timestamp, JsonTokenType.String) => Since(text!, zoned: false) / 1000,
                (PrimitiveKind.TimestampTz, JsonTokenType.String) => Since(text!, zoned: true) / 1000,
                (PrimitiveKind.TimestampNs, JsonTokenType.String) => Since(text!, zoned: false),
                (PrimitiveKind.TimestampTzNs, JsonTokenType.String) => Since(text!, zoned: true),
                (PrimitiveKind.Decimal, JsonTokenType.String) => Decimal(text!, type.Scale),
                (PrimitiveKind.Uuid, JsonTokenType.String) => Convert.FromHexString(text!.Replace("-", "", StringComparison.Ordinal)),
                (PrimitiveKind.Binary or PrimitiveKind.Fixed, JsonTokenType.String) => Convert.FromHexString(text!),
                _ => throw Invalid($"{path} has the partition value {Encoding(s, slot)}, not a value of {type}"),
            };
        }
        catch (Exception e) when (e is FormatException or OverflowException)
        {
            throw Invalid($"{path} has the partition value {Encoding(s, slot)}, not a value of {type}: {e.Message}");
        }
    }

    private static readonly int EpochDay = DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;

    /// <summary>Nanoseconds since the epoch of an ISO timestamp (with an offset when <paramref name="zoned"/>), up to nine fraction digits.</summary>
    private static long Since(string text, bool zoned)
    {
        // The fraction beyond the ticks .NET parses (100 ns) is taken apart.
        int dot = text.IndexOf('.', StringComparison.Ordinal);
        int end = dot < 0 ? -1 : text.IndexOfAny(['+', '-', 'Z'], dot);
        string fraction = dot < 0 ? "" : end < 0 ? text[(dot + 1)..] : text[(dot + 1)..end];
        string whole = dot < 0 ? text : text[..dot] + (end < 0 ? "" : text[end..]);
        DateTimeOffset at = zoned
            ? DateTimeOffset.Parse(whole, CultureInfo.InvariantCulture, DateTimeStyles.None)
            : new DateTimeOffset(DateTime.Parse(whole, CultureInfo.InvariantCulture, DateTimeStyles.None), TimeSpan.Zero);
        if (fraction.Length > 9 || !fraction.All(char.IsAsciiDigit)) throw new FormatException($"'{text}' has the fraction '{fraction}'");
        long nanos = fraction.Length == 0 ? 0 : long.Parse(fraction.PadRight(9, '0'), CultureInfo.InvariantCulture);
        return (at - DateTimeOffset.UnixEpoch).Ticks / TimeSpan.TicksPerSecond * 1_000_000_000L + nanos;
    }

    /// <summary>A decimal's text (<c>-12.34</c>) unscaled at <paramref name="scale"/>.</summary>
    private static IcebergDecimal Decimal(string text, int scale)
    {
        string t = text.Trim();
        bool negative = t.StartsWith('-');
        if (negative || t.StartsWith('+')) t = t[1..];
        int dot = t.IndexOf('.', StringComparison.Ordinal);
        string digits = dot < 0 ? t : t[..dot], fraction = dot < 0 ? "" : t[(dot + 1)..];
        if (fraction.Length > scale || digits.Length + fraction.Length == 0 || !(digits + fraction).All(char.IsAsciiDigit))
            throw new FormatException($"'{text}' is not a decimal of scale {scale}");
        Int128 unscaled = Int128.Parse(digits + fraction.PadRight(scale, '0'), CultureInfo.InvariantCulture);
        return new IcebergDecimal(negative ? -unscaled : unscaled, scale);
    }

    private static string Encoding(ReadOnlySpan<byte> s, JsonSlot slot) => System.Text.Encoding.UTF8.GetString(JsonFields.Text(s, slot));

    private static IcebergException Invalid(string what) => new($"The catalog planned a scan whose tasks are not valid: {what}.");
}
