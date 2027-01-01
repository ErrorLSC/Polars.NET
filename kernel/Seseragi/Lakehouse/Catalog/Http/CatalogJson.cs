using System.Buffers.Text;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;

namespace Kaminari.Seseragi.Lakehouse.Catalog.Http;

/// <summary>Reads one item of a JSON list: the source and the item's slot of it.</summary>
internal delegate void JsonItemReader(ReadOnlySpan<byte> source, JsonSlot item);

/// <summary>
/// Reads catalog responses leniently, over <see cref="JsonFields"/>: a field of another kind than the one asked for
/// reads as missing (services add, null and retype fields freely); only the response itself must be one JSON object.
/// </summary>
internal static class CatalogJson
{
    /// <summary>The object a response holds.</summary>
    /// <exception cref="CatalogException">The response is not valid JSON, or not an object.</exception>
    public static JsonSlot Root(ReadOnlySpan<byte> source)
    {
        JsonSlot root;
        try
        {
            root = JsonFields.Root(source);
        }
        catch (JsonSyntaxException e)
        {
            throw new CatalogException($"The catalog response is not valid JSON: {e.Message}", e);
        }
        return root.Type == JsonTokenType.StartObject ? root : throw new CatalogException("The catalog response is not a JSON object.");
    }

    /// <summary>The object an error answer holds; nothing (whose fields are all missing) when it is no JSON object.</summary>
    public static JsonSlot RootOrNone(ReadOnlySpan<byte> source)
    {
        try
        {
            return JsonFields.Root(source);
        }
        catch (JsonSyntaxException)
        {
            return default;
        }
    }

    /// <summary>An error's code and message as messages tell them: <c>code: message</c>, either alone; null for neither.</summary>
    public static string? ErrorText(string? code, string? message) =>
        code is null ? message : message is null ? code : $"{code}: {message}";

    /// <summary>Whether the slot holds an object.</summary>
    public static bool IsObject(JsonSlot slot) => slot.Type == JsonTokenType.StartObject;

    /// <summary>
    /// The fields <paramref name="names"/> of the object in <paramref name="obj"/>; none when it is not an object. The
    /// slots are cleared first, so one buffer serves the items of a list in turn.
    /// </summary>
    public static void Fields(ReadOnlySpan<byte> source, JsonSlot obj, byte[][] names, scoped Span<JsonSlot> slots)
    {
        slots.Clear();
        if (IsObject(obj)) JsonFields.Collect(source, obj, names, slots, "The catalog response");
    }

    /// <summary>
    /// The items of one page of a list, each given to <paramref name="read"/> in order; the next page's token (null
    /// when none). <paramref name="names"/>: the list's member, then the token's (the catalogs name them differently).
    /// </summary>
    public static string? Page(ReadOnlySpan<byte> page, byte[][] names, JsonItemReader read)
    {
        Span<JsonSlot> f = stackalloc JsonSlot[2];
        Fields(page, Root(page), names, f);
        foreach (JsonSlot item in Items(page, f[0])) read(page, item);
        return Str(page, f[1]);
    }

    /// <summary>The elements of the array in <paramref name="slot"/>; none when it is not an array.</summary>
    public static JsonSlot[] Items(ReadOnlySpan<byte> source, JsonSlot slot) =>
        slot.Type == JsonTokenType.StartArray ? JsonFields.Items(source, slot, "The catalog response") : [];

    /// <summary>A string; null when missing or of another kind.</summary>
    public static string? Str(ReadOnlySpan<byte> source, JsonSlot slot) =>
        slot.Type == JsonTokenType.String ? JsonFields.String(source, slot, "") : null;

    /// <summary>A string that must be there.</summary>
    /// <exception cref="CatalogException">It is missing or not a string.</exception>
    public static string Required(ReadOnlySpan<byte> source, JsonSlot slot, string name) =>
        Str(source, slot) ?? throw new CatalogException($"The catalog response has no '{name}' field.");

    /// <summary>An integer a long holds; null when missing, of another kind, or not such an integer.</summary>
    public static long? Long(ReadOnlySpan<byte> source, JsonSlot slot) =>
        slot.Type == JsonTokenType.Number && Utf8Parser.TryParse(source.Slice(slot.Start, slot.Length), out long value, out int used) && used == slot.Length
            ? value
            : null;

    /// <summary>An integer an int holds; null otherwise.</summary>
    public static int? Int(ReadOnlySpan<byte> source, JsonSlot slot) => Long(source, slot) is long v and >= int.MinValue and <= int.MaxValue ? (int)v : null;

    /// <summary>A time in milliseconds since the epoch; null when not an integer.</summary>
    public static DateTimeOffset? Millis(ReadOnlySpan<byte> source, JsonSlot slot) =>
        Long(source, slot) is long ms ? DateTimeOffset.FromUnixTimeMilliseconds(ms) : null;

    /// <summary>The strings of an array (other elements left out); none when it is not an array.</summary>
    public static string[] Strings(ReadOnlySpan<byte> source, JsonSlot slot)
    {
        JsonSlot[] items = Items(source, slot);
        List<string> strings = new(items.Length);
        foreach (JsonSlot item in items)
        {
            if (Str(source, item) is { } s) strings.Add(s);
        }
        return [.. strings];
    }

    /// <summary>
    /// The members of an object, each value a string or, when it is not one, its JSON text; null when it is not an
    /// object.
    /// </summary>
    public static Dictionary<string, string>? Map(ReadOnlySpan<byte> source, JsonSlot slot)
    {
        if (!IsObject(slot)) return null;
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, value) in JsonFields.Members(source, slot, "The catalog response"))
            map[name] = Str(source, value) ?? Encoding.UTF8.GetString(JsonFields.Text(source, value));
        return map;
    }

    /// <summary>The members of an object, a value that is not a string read as null; empty when it is not an object.</summary>
    public static Dictionary<string, string?> NullableMap(ReadOnlySpan<byte> source, JsonSlot slot)
    {
        var map = new Dictionary<string, string?>(StringComparer.Ordinal);
        if (!IsObject(slot)) return map;
        foreach (var (name, value) in JsonFields.Members(source, slot, "The catalog response")) map[name] = Str(source, value);
        return map;
    }

    /// <summary>A JSON object with the members <paramref name="writeMembers"/> writes, in native memory (the caller disposes it).</summary>
    public static NativeBufferWriter Write(Action<Utf8JsonWriter> writeMembers)
    {
        var buffer = new NativeBufferWriter(256);
        try
        {
            using var writer = new Utf8JsonWriter(buffer);
            writer.WriteStartObject();
            writeMembers(writer);
            writer.WriteEndObject();
        }
        catch
        {
            buffer.Dispose();
            throw;
        }
        return buffer;
    }

    /// <summary>
    /// Writes the members of the JSON object <paramref name="json"/> but <paramref name="except"/> into the object
    /// <paramref name="writer"/> is in, their values as written.
    /// </summary>
    /// <exception cref="FormatException">The text is not a JSON object.</exception>
    public static void CopyMembers(Utf8JsonWriter writer, string json, string except)
    {
        using var utf8 = new NativeBufferWriter(Encoding.UTF8.GetMaxByteCount(json.Length));
        utf8.WriteUtf8(json);
        ReadOnlySpan<byte> source = utf8.WrittenSpan;
        foreach (var (name, value) in JsonFields.Members(source, JsonFields.Root(source), "The configuration"))
        {
            if (name == except) continue;
            writer.WritePropertyName(name);
            writer.WriteRawValue(JsonFields.Text(source, value));
        }
    }
}
