using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Json;

namespace Kaminari.Seseragi.Lakehouse.Storage.Http;

/// <summary>Reads a JSON document held in a span.</summary>
internal delegate T JsonDocumentReader<out T>(ReadOnlySpan<byte> json);

/// <summary>
/// The JSON the stores and credential services answer (listings, object resources, errors, tokens, key files), read
/// by field with Sazanami's <see cref="JsonFields"/> over the answer's bytes: nothing copied but the values kept.
/// Text that is not JSON is a <see cref="JsonSyntaxException"/>, a value of another kind a <see cref="FormatException"/>.
/// </summary>
internal static class StoreJson
{
    /// <summary>The fields <paramref name="names"/> of the object a document holds at its root.</summary>
    /// <exception cref="JsonSyntaxException">It is not JSON.</exception>
    /// <exception cref="FormatException">It is not an object.</exception>
    public static void Root(ReadOnlySpan<byte> json, byte[][] names, scoped Span<JsonSlot> fields) =>
        JsonFields.Collect(json, JsonFields.Root(json), names, fields, "The answer");

    /// <summary>A string field; null when it is missing or of another kind.</summary>
    public static string? Str(ReadOnlySpan<byte> json, JsonSlot field) =>
        field.Type == JsonTokenType.String ? JsonFields.String(json, field, "") : null;

    /// <summary>A string field that must be there.</summary>
    /// <exception cref="FormatException">It is missing, <c>null</c> or not a string.</exception>
    public static string Required(ReadOnlySpan<byte> json, JsonSlot field, string name) =>
        JsonFields.String(json, field, $"'{name}'") ?? throw new FormatException($"'{name}' is missing.");

    /// <summary>A whole number written as a number or as a string of one (GCS's sizes, Microsoft Entra ID's expiries).</summary>
    /// <exception cref="FormatException">It is missing or not such a number.</exception>
    public static long Integer(ReadOnlySpan<byte> json, JsonSlot field, string name) => field.Type == JsonTokenType.String
        ? StoreText.Long(JsonFields.Utf8(json, field, $"'{name}'"))
        : JsonFields.Int64(json, field, $"'{name}'") ?? throw new FormatException($"'{name}' is missing.");

    /// <summary>A time written as a string (ISO 8601 or RFC 1123); <paramref name="missing"/> when the field is not a string.</summary>
    public static DateTimeOffset Time(ReadOnlySpan<byte> json, JsonSlot field, DateTimeOffset missing) =>
        field.Type == JsonTokenType.String ? StoreText.Time(JsonFields.Utf8(json, field, "")) : missing;

    /// <summary>Reads JSON text held in a string (a credentials file's), its UTF-8 in native memory while it is read.</summary>
    public static T ReadText<T>(string text, JsonDocumentReader<T> read)
    {
        using var utf8 = new NativeByteBuffer(Encoding.UTF8.GetMaxByteCount(text.Length));
        return read(utf8.Span[..Encoding.UTF8.GetBytes(text, utf8.Span)]);
    }
}
