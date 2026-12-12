using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Json;

namespace Kaminari.Seseragi.Lakehouse.Delta.Actions;

/// <summary>
/// The statistics of a data file: row count and, per column, the smallest and largest value and the number of nulls.
/// Columns are addressed by their path of physical names; nested columns nest.
/// </summary>
public sealed class FileStats
{
    private static readonly byte[][] RootNames = JsonFields.Names("numRecords", "tightBounds");

    /// <summary>The deepest nesting of statistics text read, as every reader of statistics takes it (a JSON document reader's limit).</summary>
    internal const int MaxDepth = 64;

    private readonly string _json;

    private FileStats(string json, long? numRecords, bool tightBounds)
    {
        _json = json;
        NumRecords = numRecords;
        TightBounds = tightBounds;
    }

    /// <summary>The number of rows physically in the file, deleted ones included.</summary>
    public long? NumRecords { get; }

    /// <summary>
    /// False when the smallest and largest values are only bounds, as happens once rows are deleted through a
    /// deletion vector. Then a null count is exact only when it is 0 or equals <see cref="NumRecords"/>.
    /// </summary>
    public bool TightBounds { get; }

    /// <summary>
    /// Reads statistics from the JSON text of <c>add.stats</c>. Returns null for text that is not a JSON object (or
    /// nests deeper than <see cref="MaxDepth"/> levels).
    /// </summary>
    public static FileStats? Parse(string? json)
    {
        if (string.IsNullOrEmpty(json)) return null;
        try
        {
            return JsonFields.ReadText(json, json, static (utf8, text) =>
            {
                Span<JsonSlot> f = stackalloc JsonSlot[2];
                if (!JsonFields.TryObject(utf8, RootNames, f, MaxDepth)) return null;
                long? records = JsonFields.TryInt64(utf8, f[0], out long n) ? n : null;
                return new FileStats(text, records, f[1].Type != JsonTokenType.False);
            });
        }
        catch (JsonSyntaxException)
        {
            return null; // unreadable statistics are the same as none
        }
    }

    /// <summary>
    /// The statistics text of a file that now carries a deletion vector: the same (values as written), with
    /// <c>tightBounds</c> false. Null stays null; text that is not a JSON object (as <see cref="Parse"/> reads it) is
    /// dropped (no statistics).
    /// </summary>
    public static string? WithLooseBounds(string? json)
    {
        if (string.IsNullOrEmpty(json)) return null;
        try
        {
            return JsonFields.ReadText(json, static utf8 =>
            {
                JsonSlot root = JsonFields.Root(utf8, MaxDepth);
                if (root.Type != JsonTokenType.StartObject) return null;
                return JsonText.Write(utf8, static (writer, source) =>
                {
                    writer.WriteStartObject();
                    foreach (var (name, value) in JsonFields.Members(source, JsonFields.Root(source), "The statistics"))
                    {
                        if (name == "tightBounds") continue;
                        writer.WritePropertyName(name);
                        JsonFields.WriteRaw(writer, source, value);
                    }
                    writer.WriteBoolean("tightBounds", false);
                    writer.WriteEndObject();
                });
            });
        }
        catch (JsonSyntaxException)
        {
            return null;
        }
    }

    /// <summary>
    /// The smallest value of a column, as its JSON text is written (a string in its quotes), if recorded. The statistics
    /// are kept as text (they are read for their row count): each lookup reads them again.
    /// </summary>
    public bool TryGetMin(ReadOnlySpan<string> path, out string json) => TryGet("minValues", path, out json);

    /// <summary>The largest value of a column, as its JSON text is written (a string in its quotes), if recorded.</summary>
    public bool TryGetMax(ReadOnlySpan<string> path, out string json) => TryGet("maxValues", path, out json);

    /// <summary>The number of nulls of a column, if recorded.</summary>
    public long? NullCount(ReadOnlySpan<string> path) =>
        Find("nullCount", path, static (utf8, at) => JsonFields.TryInt64(utf8, at, out long n) ? n : (long?)null);

    private bool TryGet(string section, ReadOnlySpan<string> path, out string json)
    {
        json = Find(section, path, static (utf8, at) => Encoding.UTF8.GetString(JsonFields.Text(utf8, at)))!;
        return json is not null;
    }

    private delegate T SlotReader<out T>(ReadOnlySpan<byte> utf8, JsonSlot at);

    // The value at a column's path in a section (not null), read; default when not recorded.
    private T? Find<T>(string section, ReadOnlySpan<string> path, SlotReader<T> read) =>
        JsonFields.ReadText(_json, (Section: section, Path: path.ToArray(), Read: read), static (utf8, s) =>
        {
            JsonSlot at = JsonFields.Member(utf8, JsonFields.Root(utf8), s.Section);
            foreach (string segment in s.Path) at = JsonFields.Member(utf8, at, segment);
            return at.HasValue ? s.Read(utf8, at) : default;
        });
}
