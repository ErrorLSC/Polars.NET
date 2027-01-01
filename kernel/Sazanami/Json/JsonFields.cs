using System.Buffers.Text;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Json;

/// <summary>Reads JSON text held in a span (<see cref="JsonFields.ReadText{T}(string, JsonUtf8Reader{T})"/>).</summary>
internal delegate T JsonUtf8Reader<out T>(ReadOnlySpan<byte> json);

/// <summary>Reads JSON text held in a span with a state (<see cref="JsonFields.ReadText{TState, T}(string, TState, JsonUtf8Reader{TState, T})"/>).</summary>
internal delegate T JsonUtf8Reader<in TState, out T>(ReadOnlySpan<byte> json, TState state);

/// <summary>
/// Where a value lies in a JSON text: a string's content (as written, escaped or not), a number's or literal's text,
/// an object's or array's whole text; <c>default</c> (type <see cref="JsonTokenType.None"/>) for a field not there.
/// </summary>
/// <param name="Type">The value's first token.</param>
/// <param name="Start">Where it starts in the text (a string: after its opening quote).</param>
/// <param name="Length">How many bytes (a string: its content's).</param>
/// <param name="Escaped">Whether a string's content holds escapes.</param>
internal readonly record struct JsonSlot(JsonTokenType Type, int Start, int Length, bool Escaped)
{
    /// <summary>Whether the field is there (a JSON <c>null</c> is).</summary>
    public bool IsPresent => Type != JsonTokenType.None;

    /// <summary>Whether the field is there and not <c>null</c>.</summary>
    public bool HasValue => Type is not (JsonTokenType.None or JsonTokenType.Null);
}

/// <summary>
/// Reads JSON objects by field name, a document held whole in one span (<see cref="JsonTokenReader"/>): the fields
/// asked for are found in one pass and kept as <see cref="JsonSlot"/>s (no value copied), then read by type, nested
/// objects and arrays taken apart the same way. For documents read field by field (table metadata, catalog
/// responses); a field named twice keeps its last value, as a JSON document reader does.
/// </summary>
internal static class JsonFields
{
    /// <summary>The longest field name looked up (longer names match none, escaped or not).</summary>
    private const int NameBytes = 256;

    /// <summary>The longest text (in chars) <see cref="ReadText{T}(string, JsonUtf8Reader{T})"/> encodes on the stack (at most 3 bytes a char).</summary>
    private const int ShortText = 256;

    /// <summary>Field names as UTF-8, to look up with <see cref="Collect(ref JsonTokenReader, byte[][], Span{JsonSlot}, int)"/>.</summary>
    public static byte[][] Names(params string[] names) => [.. names.Select(Encoding.UTF8.GetBytes)];

    /// <summary>
    /// The value at the start of <paramref name="text"/> (nothing may follow it), as a slot of the text; values nested
    /// <paramref name="maxDepth"/> levels deep or more are refused (64 is a JSON document reader's limit).
    /// </summary>
    /// <exception cref="JsonSyntaxException">The text is not one JSON value, or nests deeper than <paramref name="maxDepth"/> levels.</exception>
    public static JsonSlot Root(ReadOnlySpan<byte> text, int maxDepth = JsonTokenReader.MaxDepth)
    {
        var reader = JsonTokenReader.Value(text);
        if (!reader.Read()) throw new JsonSyntaxException("The text holds no JSON value.", 0);
        JsonSlot slot = Here(ref reader, maxDepth);
        RequireEnd(text, reader.BytesConsumed);
        return slot;
    }

    /// <summary>
    /// The fields of the object a text holds at its root, read in one pass (the whole text checked, nothing but
    /// whitespace after the root): the last value of each name of <paramref name="names"/> into the slot of the same
    /// index, the others <c>default</c>. False, every slot <c>default</c>, when the root is another value.
    /// </summary>
    /// <exception cref="JsonSyntaxException">The text is not one JSON value, or nests deeper than <paramref name="maxDepth"/> levels.</exception>
    public static bool TryObject(ReadOnlySpan<byte> text, byte[][] names, scoped Span<JsonSlot> slots, int maxDepth = JsonTokenReader.MaxDepth)
    {
        slots.Clear();
        var reader = JsonTokenReader.Value(text);
        if (!reader.Read()) throw new JsonSyntaxException("The text holds no JSON value.", 0);
        bool isObject = reader.TokenType == JsonTokenType.StartObject;
        if (isObject) Collect(ref reader, names, slots, maxDepth);
        else Skip(ref reader, maxDepth);
        RequireEnd(text, reader.BytesConsumed);
        return isObject;
    }

    /// <summary>The fields of the object a text holds at its root, read in one pass (<see cref="TryObject"/>).</summary>
    /// <exception cref="JsonSyntaxException">The text is not one JSON value.</exception>
    /// <exception cref="FormatException">The value is not an object.</exception>
    public static void Object(ReadOnlySpan<byte> text, byte[][] names, scoped Span<JsonSlot> slots, string what)
    {
        if (!TryObject(text, names, slots)) throw new FormatException($"{what} is not a JSON object.");
    }

    /// <summary>
    /// Reads JSON text held in a string: its UTF-8 on the stack when short, else in native memory, while
    /// <paramref name="read"/> reads it.
    /// </summary>
    [SkipLocalsInit] // the bytes are written before they are read
    public static T ReadText<T>(string text, JsonUtf8Reader<T> read)
    {
        ArgumentNullException.ThrowIfNull(text);
        if (text.Length <= ShortText)
        {
            Span<byte> utf8 = stackalloc byte[ShortText * 3];
            return read(utf8[..Encoding.UTF8.GetBytes(text, utf8)]);
        }
        using var buffer = new NativeByteBuffer(Encoding.UTF8.GetMaxByteCount(text.Length));
        return read(buffer.Span[..Encoding.UTF8.GetBytes(text, buffer.Span)]);
    }

    /// <summary>Reads JSON text held in a string with a state (<see cref="ReadText{T}(string, JsonUtf8Reader{T})"/>).</summary>
    [SkipLocalsInit] // the bytes are written before they are read
    public static T ReadText<TState, T>(string text, TState state, JsonUtf8Reader<TState, T> read)
    {
        ArgumentNullException.ThrowIfNull(text);
        if (text.Length <= ShortText)
        {
            Span<byte> utf8 = stackalloc byte[ShortText * 3];
            return read(utf8[..Encoding.UTF8.GetBytes(text, utf8)], state);
        }
        using var buffer = new NativeByteBuffer(Encoding.UTF8.GetMaxByteCount(text.Length));
        return read(buffer.Span[..Encoding.UTF8.GetBytes(text, buffer.Span)], state);
    }

    /// <summary>
    /// The fields of the object the reader stands on (left on its end): the last value of each name of
    /// <paramref name="names"/> into the slot of the same index; the others are passed over. Values nested
    /// <paramref name="maxDepth"/> levels deep or more are refused (the reader's own limit by default; 64 is a JSON
    /// document reader's).
    /// </summary>
    /// <exception cref="JsonSyntaxException">A value is nested deeper than <paramref name="maxDepth"/> levels.</exception>
    [SkipLocalsInit] // the name scratch is written before it is read
    public static void Collect(ref JsonTokenReader reader, byte[][] names, scoped Span<JsonSlot> slots, int maxDepth = JsonTokenReader.MaxDepth)
    {
        Span<byte> scratch = stackalloc byte[NameBytes];
        int expected = 0;
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            ReadOnlySpan<byte> name = Name(in reader, scratch);
            int index = expected < names.Length && name.SequenceEqual(names[expected]) ? expected : Find(name, names);
            reader.Read();
            JsonSlot value = Here(ref reader, maxDepth);
            if (index < 0) continue;
            slots[index] = value;
            expected = index + 1;
        }
    }

    /// <summary>
    /// The index in <paramref name="names"/> of the property name the reader stands on (unescaped when escaped); -1 when
    /// it is none of them.
    /// </summary>
    [SkipLocalsInit] // the name scratch is written before it is read
    public static int IndexOfName(in JsonTokenReader reader, byte[][] names)
    {
        if (!reader.ValueIsEscaped) return Find(reader.ValueSpan, names);
        if (reader.ValueSpan.Length > NameBytes) return -1;
        Span<byte> scratch = stackalloc byte[NameBytes];
        return Find(scratch[..reader.CopyString(scratch)], names);
    }

    /// <summary>The fields of the object in <paramref name="obj"/> (a slot of <paramref name="source"/>), as slots of the source.</summary>
    /// <exception cref="FormatException">The value is not an object.</exception>
    public static void Collect(ReadOnlySpan<byte> source, JsonSlot obj, byte[][] names, scoped Span<JsonSlot> slots, string what)
    {
        if (obj.Type != JsonTokenType.StartObject) throw new FormatException($"{what} is not a JSON object.");
        var reader = Within(source, obj);
        reader.Read();
        Collect(ref reader, names, slots);
        Shift(slots, obj.Start);
    }

    /// <summary>The elements of the array in <paramref name="array"/>, as slots of the source.</summary>
    /// <exception cref="FormatException">The value is not an array.</exception>
    public static JsonSlot[] Items(ReadOnlySpan<byte> source, JsonSlot array, string what)
    {
        if (array.Type != JsonTokenType.StartArray) throw new FormatException($"{what} is not a JSON array.");
        var reader = Within(source, array);
        reader.Read();
        List<JsonSlot> items = [];
        while (reader.Read() && reader.TokenType != JsonTokenType.EndArray) items.Add(Here(ref reader));
        JsonSlot[] slots = [.. items];
        Shift(slots, array.Start);
        return slots;
    }

    /// <summary>The members of the object in <paramref name="obj"/>: each name (unescaped) and value (a slot of the source), in order.</summary>
    /// <exception cref="FormatException">The value is not an object.</exception>
    public static (string Name, JsonSlot Value)[] Members(ReadOnlySpan<byte> source, JsonSlot obj, string what)
    {
        if (obj.Type != JsonTokenType.StartObject) throw new FormatException($"{what} is not a JSON object.");
        var reader = Within(source, obj);
        reader.Read();
        List<(string, JsonSlot)> members = [];
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            string name = reader.GetString()!;
            reader.Read();
            JsonSlot value = Here(ref reader);
            members.Add((name, value with { Start = value.Start + obj.Start }));
        }
        return [.. members];
    }

    /// <summary>The values of the members of the object in <paramref name="obj"/>, in order (names not read), as slots of the source.</summary>
    /// <exception cref="FormatException">The value is not an object.</exception>
    public static JsonSlot[] Values(ReadOnlySpan<byte> source, JsonSlot obj, string what)
    {
        if (obj.Type != JsonTokenType.StartObject) throw new FormatException($"{what} is not a JSON object.");
        var reader = Within(source, obj);
        reader.Read();
        List<JsonSlot> values = [];
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            reader.Read();
            values.Add(Here(ref reader));
        }
        JsonSlot[] slots = [.. values];
        Shift(slots, obj.Start);
        return slots;
    }

    /// <summary>A string field: null when not there or <c>null</c>.</summary>
    /// <exception cref="FormatException">The value is not a string.</exception>
    public static string? String(ReadOnlySpan<byte> source, JsonSlot slot, string what)
    {
        if (!slot.HasValue) return null;
        if (slot.Type != JsonTokenType.String) throw new FormatException($"{what} is not a JSON string.");
        ReadOnlySpan<byte> content = source.Slice(slot.Start, slot.Length);
        if (!slot.Escaped) return Encoding.UTF8.GetString(content);
        byte[] buffer = new byte[content.Length];
        return Encoding.UTF8.GetString(buffer, 0, JsonStrings.Unescape(content, buffer, slot.Start));
    }

    /// <summary>A string field's unescaped UTF-8 (empty when not there or <c>null</c>): the source's own bytes when not escaped.</summary>
    /// <exception cref="FormatException">The value is not a string.</exception>
    public static ReadOnlySpan<byte> Utf8(ReadOnlySpan<byte> source, JsonSlot slot, string what)
    {
        if (!slot.HasValue) return [];
        if (slot.Type != JsonTokenType.String) throw new FormatException($"{what} is not a JSON string.");
        ReadOnlySpan<byte> content = source.Slice(slot.Start, slot.Length);
        if (!slot.Escaped) return content;
        byte[] buffer = new byte[content.Length];
        return buffer.AsSpan(0, JsonStrings.Unescape(content, buffer, slot.Start));
    }

    /// <summary>An integer field: null when not there or <c>null</c>.</summary>
    /// <exception cref="FormatException">The value is not an integer a long holds.</exception>
    public static long? Int64(ReadOnlySpan<byte> source, JsonSlot slot, string what)
    {
        if (!slot.HasValue) return null;
        if (slot.Type == JsonTokenType.Number)
        {
            var reader = JsonTokenReader.Value(source.Slice(slot.Start, slot.Length));
            reader.Read();
            if (reader.TryGetInt64(out long value)) return value;
        }
        throw new FormatException($"{what} is not an integer (a JSON number without a fraction or exponent, of 64 bits).");
    }

    /// <summary>Whether the value is a number that is an integer a long holds (no fraction or exponent), and which; never throws.</summary>
    public static bool TryInt64(ReadOnlySpan<byte> source, JsonSlot slot, out long value)
    {
        value = 0;
        if (slot.Type != JsonTokenType.Number) return false;
        var reader = JsonTokenReader.Value(source.Slice(slot.Start, slot.Length));
        reader.Read();
        return reader.TryGetInt64(out value);
    }

    /// <summary>Whether the value is a number that is an integer an int holds (no fraction or exponent), and which; never throws.</summary>
    public static bool TryInt32(ReadOnlySpan<byte> source, JsonSlot slot, out int value)
    {
        value = 0;
        if (!TryInt64(source, slot, out long wide) || wide is < int.MinValue or > int.MaxValue) return false;
        value = (int)wide;
        return true;
    }

    /// <summary>An integer field of 32 bits: null when not there or <c>null</c>.</summary>
    /// <exception cref="FormatException">The value is not an integer an int holds.</exception>
    public static int? Int32(ReadOnlySpan<byte> source, JsonSlot slot, string what) => Int64(source, slot, what) switch
    {
        null => null,
        >= int.MinValue and <= int.MaxValue and var v => (int)v,
        _ => throw new FormatException($"{what} is not an integer of 32 bits."),
    };

    /// <summary>A number field: null when not there or <c>null</c>.</summary>
    /// <exception cref="FormatException">The value is not a number.</exception>
    public static double? Double(ReadOnlySpan<byte> source, JsonSlot slot, string what)
    {
        if (!slot.HasValue) return null;
        if (slot.Type == JsonTokenType.Number)
        {
            var reader = JsonTokenReader.Value(source.Slice(slot.Start, slot.Length));
            reader.Read();
            if (reader.TryGetDouble(out double value)) return value;
        }
        throw new FormatException($"{what} is not a JSON number.");
    }

    /// <summary>A boolean field: null when not there or <c>null</c>.</summary>
    /// <exception cref="FormatException">The value is not true or false.</exception>
    public static bool? Boolean(JsonSlot slot, string what) => slot.Type switch
    {
        JsonTokenType.None or JsonTokenType.Null => null,
        JsonTokenType.True => true,
        JsonTokenType.False => false,
        _ => throw new FormatException($"{what} is not true or false."),
    };

    /// <summary>
    /// The value of the member <paramref name="name"/> (UTF-8) of the object in <paramref name="obj"/>, as a slot of
    /// the source: its last value when named twice; <c>default</c> when not there or when <paramref name="obj"/> is no object.
    /// </summary>
    [SkipLocalsInit] // the name scratch is written before it is read
    public static JsonSlot Member(ReadOnlySpan<byte> source, JsonSlot obj, ReadOnlySpan<byte> name)
    {
        if (obj.Type != JsonTokenType.StartObject) return default;
        var reader = Within(source, obj);
        reader.Read();
        Span<byte> scratch = stackalloc byte[NameBytes];
        JsonSlot found = default;
        while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
        {
            bool match = reader.ValueIsEscaped ? EscapedEquals(in reader, name, scratch) : reader.ValueSpan.SequenceEqual(name);
            reader.Read();
            JsonSlot value = Here(ref reader);
            if (match) found = value with { Start = value.Start + obj.Start };
        }
        return found;
    }

    /// <summary>The value of the member <paramref name="name"/> of the object in <paramref name="obj"/> (<see cref="Member(ReadOnlySpan{byte}, JsonSlot, ReadOnlySpan{byte})"/>).</summary>
    [SkipLocalsInit] // the name is written before it is read
    public static JsonSlot Member(ReadOnlySpan<byte> source, JsonSlot obj, string name)
    {
        if (obj.Type != JsonTokenType.StartObject) return default;
        if (name.Length > NameBytes / 3) return Member(source, obj, Encoding.UTF8.GetBytes(name));
        Span<byte> utf8 = stackalloc byte[NameBytes];
        return Member(source, obj, utf8[..Encoding.UTF8.GetBytes(name, utf8)]);
    }

    /// <summary>
    /// A number field as the nearest float (an infinity beyond the floats' range), as <see cref="Utf8JsonReader"/> reads
    /// one: from its text, not through a double. Null when not there or <c>null</c>.
    /// </summary>
    /// <exception cref="FormatException">The value is not a number.</exception>
    public static float? Single(ReadOnlySpan<byte> source, JsonSlot slot, string what)
    {
        if (!slot.HasValue) return null;
        if (slot.Type == JsonTokenType.Number)
        {
            ReadOnlySpan<byte> text = source.Slice(slot.Start, slot.Length);
            if (Utf8Parser.TryParse(text, out float value, out int consumed) && consumed == text.Length) return value;
        }
        throw new FormatException($"{what} is not a JSON number.");
    }

    /// <summary>
    /// Writes the value in <paramref name="slot"/> to <paramref name="writer"/> as it is written in the source (its
    /// escapes and spacing kept), where the writer expects a value. The source was checked when the slot was read.
    /// </summary>
    public static void WriteRaw(Utf8JsonWriter writer, ReadOnlySpan<byte> source, JsonSlot slot) =>
        writer.WriteRawValue(Text(source, slot), skipInputValidation: true);

    /// <summary>The value's JSON text as written (a string with its quotes).</summary>
    public static ReadOnlySpan<byte> Text(ReadOnlySpan<byte> source, JsonSlot slot) =>
        slot.Type == JsonTokenType.String ? source.Slice(slot.Start - 1, slot.Length + 2) : source.Slice(slot.Start, slot.Length);

    /// <summary>
    /// Past the value the reader stands on (to its last token), refusing values nested <paramref name="maxDepth"/>
    /// levels deep or more (the reader's own limit by default).
    /// </summary>
    /// <exception cref="JsonSyntaxException">The value is nested deeper than <paramref name="maxDepth"/> levels.</exception>
    public static void Skip(ref JsonTokenReader reader, int maxDepth = JsonTokenReader.MaxDepth)
    {
        if (reader.TokenType is not (JsonTokenType.StartObject or JsonTokenType.StartArray)) return;
        RequireDepth(in reader, maxDepth);
        int depth = reader.CurrentDepth;
        while (reader.Read())
        {
            switch (reader.TokenType)
            {
                case JsonTokenType.StartObject or JsonTokenType.StartArray:
                    RequireDepth(in reader, maxDepth);
                    break;
                case JsonTokenType.EndObject or JsonTokenType.EndArray when reader.CurrentDepth == depth:
                    return;
            }
        }
    }

    /// <summary>Refuses the object or array the reader stands on the start of, when <paramref name="maxDepth"/> others or more are around it.</summary>
    /// <exception cref="JsonSyntaxException">It is nested that deep.</exception>
    public static void RequireDepth(in JsonTokenReader reader, int maxDepth)
    {
        if (reader.CurrentDepth >= maxDepth) throw new JsonSyntaxException($"Nesting deeper than {maxDepth} levels.", reader.TokenStartIndex);
    }

    /// <summary>The slot of the value the reader stands on (left on its last token).</summary>
    private static JsonSlot Here(ref JsonTokenReader reader, int maxDepth = JsonTokenReader.MaxDepth)
    {
        int start = reader.TokenStartIndex;
        JsonTokenType type = reader.TokenType;
        if (type is JsonTokenType.StartObject or JsonTokenType.StartArray)
        {
            Skip(ref reader, maxDepth);
            return new JsonSlot(type, start, reader.BytesConsumed - start, false);
        }
        return new JsonSlot(type, type == JsonTokenType.String ? start + 1 : start, reader.ValueSpan.Length, reader.ValueIsEscaped);
    }

    /// <summary>A reader over the object or array in a slot (its first token the next read).</summary>
    private static JsonTokenReader Within(ReadOnlySpan<byte> source, JsonSlot slot) => JsonTokenReader.Value(source.Slice(slot.Start, slot.Length));

    private static void Shift(Span<JsonSlot> slots, int by)
    {
        foreach (ref JsonSlot s in slots)
        {
            if (s.IsPresent) s = s with { Start = s.Start + by };
        }
    }

    // The name the reader stands on, unescaped (in scratch when escaped; empty when too long to be one looked up).
    private static ReadOnlySpan<byte> Name(in JsonTokenReader reader, Span<byte> scratch)
    {
        if (!reader.ValueIsEscaped) return reader.ValueSpan;
        return reader.ValueSpan.Length > scratch.Length ? [] : scratch[..reader.CopyString(scratch)];
    }

    private static void RequireEnd(ReadOnlySpan<byte> text, int after)
    {
        int extra = text[after..].IndexOfAnyExcept(" \t\r\n"u8);
        if (extra >= 0) throw new JsonSyntaxException("Only whitespace may follow the JSON value.", after + extra);
    }

    // Whether the escaped name the reader stands on is `name` (unescaped in scratch, or on the heap when longer).
    private static bool EscapedEquals(in JsonTokenReader reader, ReadOnlySpan<byte> name, Span<byte> scratch)
    {
        if (reader.ValueSpan.Length < name.Length) return false; // unescaping never lengthens
        Span<byte> into = reader.ValueSpan.Length <= scratch.Length ? scratch : new byte[reader.ValueSpan.Length];
        return into[..reader.CopyString(into)].SequenceEqual(name);
    }

    private static int Find(ReadOnlySpan<byte> name, byte[][] names)
    {
        for (int i = 0; i < names.Length; i++)
        {
            if (name.SequenceEqual(names[i])) return i;
        }
        return -1;
    }
}
