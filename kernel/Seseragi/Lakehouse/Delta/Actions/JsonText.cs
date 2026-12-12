using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;
using System.Text.Json;

namespace Kaminari.Seseragi.Lakehouse.Delta.Actions;

/// <summary>
/// Small JSON texts the log stores inside strings (operation parameters, field metadata), written with
/// <see cref="Utf8JsonWriter"/>: no reflection, so trimming and native AOT keep working.
/// </summary>
public static class JsonText
{
    /// <summary>A JSON array of strings, such as <c>["a","b"]</c>.</summary>
    public static string StringArray(IEnumerable<string> values)
    {
        ArgumentNullException.ThrowIfNull(values);
        return Write(json =>
        {
            json.WriteStartArray();
            foreach (string value in values) json.WriteStringValue(value);
            json.WriteEndArray();
        });
    }

    /// <summary>A JSON object with string values, such as <c>{"k":"v"}</c>, properties in the order given.</summary>
    public static string Object(IEnumerable<KeyValuePair<string, string>> properties)
    {
        ArgumentNullException.ThrowIfNull(properties);
        return Write(json =>
        {
            json.WriteStartObject();
            foreach (var (name, value) in properties) json.WriteString(name, value);
            json.WriteEndObject();
        });
    }

    /// <summary>A JSON array of objects with string values, such as <c>[{"k":"v"}]</c>.</summary>
    public static string ObjectArray(IEnumerable<IEnumerable<KeyValuePair<string, string>>> objects)
    {
        ArgumentNullException.ThrowIfNull(objects);
        return Write(json =>
        {
            json.WriteStartArray();
            foreach (var properties in objects)
            {
                json.WriteStartObject();
                foreach (var (name, value) in properties) json.WriteString(name, value);
                json.WriteEndObject();
            }
            json.WriteEndArray();
        });
    }

    /// <summary>
    /// A JSON array with one object appended: <paramref name="array"/>'s elements copied as they are (null or not
    /// an array: none), then the new object's string properties.
    /// </summary>
    public static string Append(string? array, IEnumerable<KeyValuePair<string, string>> item)
    {
        ArgumentNullException.ThrowIfNull(item);
        KeyValuePair<string, string>[] added = [.. item];
        if (!string.IsNullOrEmpty(array))
        {
            try
            {
                return JsonFields.ReadText(array, added, static (utf8, added) => Write(utf8, (json, source) =>
                {
                    json.WriteStartArray();
                    JsonSlot root = JsonFields.Root(source);
                    if (root.Type == JsonTokenType.StartArray)
                    {
                        foreach (JsonSlot element in JsonFields.Items(source, root, "The array")) JsonFields.WriteRaw(json, source, element);
                    }
                    WriteItem(json, added);
                    json.WriteEndArray();
                }));
            }
            catch (JsonSyntaxException)
            {
                // not JSON: none
            }
        }
        return Write(json =>
        {
            json.WriteStartArray();
            WriteItem(json, added);
            json.WriteEndArray();
        });

        static void WriteItem(Utf8JsonWriter json, KeyValuePair<string, string>[] item)
        {
            json.WriteStartObject();
            foreach (var (name, value) in item) json.WriteString(name, value);
            json.WriteEndObject();
        }
    }

    /// <summary>A JSON object of numbers, in the order given.</summary>
    public static string NumberObject(IEnumerable<KeyValuePair<string, long>> properties)
    {
        ArgumentNullException.ThrowIfNull(properties);
        return Write(json =>
        {
            json.WriteStartObject();
            foreach (var (name, value) in properties) json.WriteNumber(name, value);
            json.WriteEndObject();
        });
    }

    /// <summary>Writes JSON taken from a source text (<see cref="Write(ReadOnlySpan{byte}, SourceBody)"/>).</summary>
    internal delegate void SourceBody(Utf8JsonWriter json, ReadOnlySpan<byte> source);

    /// <summary>The JSON a body writes from <paramref name="source"/>, with the log's writer options (in native memory).</summary>
    internal static string Write(ReadOnlySpan<byte> source, SourceBody body)
    {
        using var buffer = new NativeBufferWriter(Math.Max(256, source.Length + 64));
        using (var json = new Utf8JsonWriter(buffer, ActionWriter.JsonOptions)) body(json, source);
        return System.Text.Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>The JSON a body writes, with the log's writer options (written in native memory: the string is the only managed copy).</summary>
    internal static string Write(Action<Utf8JsonWriter> body)
    {
        using var buffer = new NativeBufferWriter(256);
        using (var json = new Utf8JsonWriter(buffer, ActionWriter.JsonOptions)) body(json);
        return System.Text.Encoding.UTF8.GetString(buffer.WrittenSpan);
    }
}
