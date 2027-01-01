using System.Collections.Concurrent;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Text;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta.Scan;

/// <summary>What a table's log tells of a column's values in all its files: whole numbers, dates as days since 1970-01-01.</summary>
/// <param name="Least">No value is less; null: not known.</param>
/// <param name="Greatest">No value is greater; null: not known.</param>
/// <param name="NullFraction">About what share of the rows is null; null: not known.</param>
internal sealed record LoggedColumn(long? Least, long? Greatest, double? NullFraction);

/// <summary>What the statistics a table's log keeps of its files say of the whole table: no file is opened for it. Safe on any thread.</summary>
/// <param name="snapshot">The table; null: nothing is known.</param>
internal sealed class LogStatistics(Snapshot? snapshot)
{
    /// <summary>The most files whose statistics are read for a column: a planner waits for them.</summary>
    internal const int MostFiles = 20_000;

    private static readonly byte[][] RecordsName = JsonFields.Names("numRecords");

    private readonly Lazy<long?> _rows = new(() => snapshot is null ? null : RowsOf(snapshot));
    private readonly ConcurrentDictionary<string, LoggedColumn?> _columns = new(StringComparer.Ordinal);

    /// <summary>How many rows the table has, those its deletion vectors mark left out; null where a file does not tell.</summary>
    public long? Rows => _rows.Value;

    /// <summary>A column of the table by its name; null where nothing is known of it.</summary>
    public LoggedColumn? Of(string column) => _columns.GetOrAdd(column, Fold);

    private static long? RowsOf(Snapshot snapshot)
    {
        long rows = 0;
        foreach (AddAction file in snapshot.Files)
        {
            if (RecordsOf(file) is not { } own) return null;
            rows += Math.Max(0, own - (file.DeletionVector?.Cardinality ?? 0));
        }
        return rows;
    }

    /// <summary>How many rows a file has, those a deletion vector marks among them; null where its statistics do not tell.</summary>
    public static long? RecordsOf(AddAction file) =>
        Read(file, static json =>
        {
            Span<JsonSlot> found = stackalloc JsonSlot[1];
            return JsonFields.TryObject(json, RecordsName, found, FileStats.MaxDepth) && JsonFields.TryInt64(json, found[0], out long records) && records >= 0 ? records : (long?)null;
        });

    private LoggedColumn? Fold(string column)
    {
        if (snapshot is null || snapshot.Files.Count is 0 or > MostFiles || snapshot.Schema.Field(column) is not { } field) return null;
        bool isDate = field.Type is PrimitiveType { Name: PrimitiveType.Date };
        if (!isDate && field.Type is not PrimitiveType { Name: PrimitiveType.Byte or PrimitiveType.Short or PrimitiveType.Integer or PrimitiveType.Long }) return null;
        string name = field.PhysicalName;
        bool isPartition = snapshot.PartitionColumns.Contains(column);
        JsonUtf8Reader<(long? Least, long? Greatest, long? Nulls, long? Records)> read = json =>
        {
            JsonSlot root = JsonFields.Root(json, FileStats.MaxDepth);
            if (root.Type != JsonTokenType.StartObject) return default;
            return (Value(json, In(json, root, "minValues"), isDate), Value(json, In(json, root, "maxValues"), isDate), Whole(json, In(json, root, "nullCount")), Whole(json, JsonFields.Member(json, root, "numRecords")));
        };
        long? least = null, greatest = null;
        long nulls = 0, rows = 0;
        bool isBounded = true, isCounted = true;
        foreach (AddAction file in snapshot.Files)
        {
            var (low, high, none, records) = isPartition ? OfPartition(file) : Read(file, read);
            rows += records ?? 0;
            nulls += none ?? 0;
            isCounted &= none is not null && records is not null;
            if (none is not null && none == records) continue; // (of nulls alone, or without a row)
            isBounded &= low is not null && high is not null;
            if (!isBounded && !isCounted) return null;
            least = Math.Min(least ?? long.MaxValue, low ?? long.MaxValue);
            greatest = Math.Max(greatest ?? long.MinValue, high ?? long.MinValue);
        }
        return new(isBounded ? least : null, isBounded ? greatest : null, isCounted && rows > 0 ? (double)nulls / rows : null);

        JsonSlot In(ReadOnlySpan<byte> json, JsonSlot root, string section) => JsonFields.Member(json, root, section) is { Type: JsonTokenType.StartObject } values ? JsonFields.Member(json, values, name) : default;

        // A file's rows all have its value.
        (long?, long?, long?, long?) OfPartition(AddAction file)
        {
            long? records = RecordsOf(file);
            if (!file.PartitionValues.TryGetValue(name, out string? text) || !PartitionText.TryParse(text, field.Type, TimeZoneInfo.Utc, historicOffsets: false, out PartitionValue value)) return (null, null, null, records);
            return value.IsNull ? (null, null, records, records) : (value.Integer, value.Integer, 0, records);
        }

        static long? Value(ReadOnlySpan<byte> json, JsonSlot slot, bool isDate) => !isDate ? Whole(json, slot)
            : slot.Type == JsonTokenType.String && SparkDates.TryParseDate(JsonFields.String(json, slot, "A date"), out int days) ? days : null;

        static long? Whole(ReadOnlySpan<byte> json, JsonSlot slot) => JsonFields.TryInt64(json, slot, out long value) ? value : null;
    }

    // A file's statistics read; the default where it has none, or they are no JSON.
    private static T? Read<T>(AddAction file, JsonUtf8Reader<T> read)
    {
        try
        {
            return file.StatsText is { } text ? read(text.Span) : file.Stats is { Length: > 0 } json ? JsonFields.ReadText(json, read) : default;
        }
        catch (JsonSyntaxException)
        {
            return default;
        }
    }
}
