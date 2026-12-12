using System.Buffers;
using System.Buffers.Binary;
using System.Text;
using System.Text.Json;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Encodings;
using Kaminari.Sazanami.Text;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>
/// Encodes a field's JSON <c>default</c> as Avro binary for its schema (specification, "Schema Record"): null as
/// nothing, numbers as their encoding, <c>bytes</c> / <c>fixed</c> as strings whose code points 0-255 are the bytes,
/// enums as their symbol, records and maps as objects, arrays as arrays, and a union as the first branch the value
/// matches. Encoding validates the default; reading with a reader schema replays the bytes for a missing field.
/// </summary>
internal static class AvroDefaults
{
    /// <summary>The default value (its JSON text) encoded for <paramref name="schema"/>.</summary>
    /// <exception cref="ArgumentException">The value is not JSON or does not match the schema; the message names <paramref name="path"/>.</exception>
    public static byte[] Encode(AvroSchema schema, string json, string path)
    {
        var buffer = new ArrayBufferWriter<byte>();
        string? error;
        try
        {
            error = JsonFields.ReadText(json, (Writer: buffer, Schema: schema), static (utf8, s) =>
                TryWrite(s.Writer, s.Schema, utf8, JsonFields.Root(utf8), out string? error) ? null : error);
        }
        catch (JsonSyntaxException e)
        {
            error = $"it is not valid JSON ({e.Message})";
        }
        if (error is not null) throw new ArgumentException($"The default of '{path}' ({Utf8Text.Shown(json)}) does not match its type: {error}.");
        return buffer.WrittenSpan.ToArray();
    }

    private static bool TryWrite(ArrayBufferWriter<byte> w, AvroSchema schema, ReadOnlySpan<byte> json, JsonSlot v, out string? error)
    {
        error = null;
        switch (schema)
        {
            case AvroUnionSchema union:
                // The first branch the value matches (each attempt writes into its own buffer).
                for (int i = 0; i < union.Branches.Count; i++)
                {
                    var attempt = new ArrayBufferWriter<byte>();
                    if (!TryWrite(attempt, union.Branches[i], json, v, out _)) continue;
                    WriteLong(w, i);
                    w.Write(attempt.WrittenSpan);
                    return true;
                }
                return Fail(out error, "it matches no branch of the union");

            case AvroRecordSchema record:
                if (v.Type != JsonTokenType.StartObject) return Fail(out error, $"record '{record.FullName}' needs a JSON object");
                foreach (var field in record.Fields)
                {
                    string? inner;
                    if (JsonFields.Member(json, v, field.Name) is { IsPresent: true } given)
                    {
                        if (!TryWrite(w, field.Schema, json, given, out inner)) return Fail(out error, $"field '{field.Name}': {inner}");
                    }
                    else if (field.DefaultJson is { } fallback)
                    {
                        // The field's own default, its own text.
                        inner = JsonFields.ReadText(fallback, (Writer: w, field.Schema), static (utf8, s) =>
                            TryWrite(s.Writer, s.Schema, utf8, JsonFields.Root(utf8), out string? e) ? null : e);
                        if (inner is not null) return Fail(out error, $"field '{field.Name}': {inner}");
                    }
                    else return Fail(out error, $"field '{field.Name}' of record '{record.FullName}' is missing and has no default");
                }
                return true;

            case AvroEnumSchema e:
                if (v.Type != JsonTokenType.String) return Fail(out error, $"enum '{e.FullName}' needs a symbol string");
                string name = JsonFields.String(json, v, "A symbol")!;
                int symbol = AvroLists.IndexOf(e.Symbols, name);
                if (symbol < 0) return Fail(out error, $"'{name}' is not a symbol of enum '{e.FullName}'");
                WriteLong(w, symbol);
                return true;

            case AvroFixedSchema f:
                if (!TryLatin1(json, v, out byte[]? fixedBytes)) return Fail(out error, $"fixed '{f.FullName}' needs a string of code points 0-255");
                if (fixedBytes.Length != f.Size) return Fail(out error, $"fixed '{f.FullName}' needs {f.Size} bytes, not {fixedBytes.Length}");
                w.Write(fixedBytes);
                return true;

            case AvroArraySchema a:
            {
                if (v.Type != JsonTokenType.StartArray) return Fail(out error, "an array needs a JSON array");
                JsonSlot[] items = JsonFields.Items(json, v, "An array");
                if (items.Length > 0)
                {
                    WriteLong(w, items.Length);
                    foreach (JsonSlot item in items)
                        if (!TryWrite(w, a.Items, json, item, out string? inner)) return Fail(out error, $"array item: {inner}");
                }
                WriteLong(w, 0);
                return true;
            }

            case AvroMapSchema m:
            {
                if (v.Type != JsonTokenType.StartObject) return Fail(out error, "a map needs a JSON object");
                (string Name, JsonSlot Value)[] entries = JsonFields.Members(json, v, "A map");
                if (entries.Length > 0)
                {
                    WriteLong(w, entries.Length);
                    foreach (var (key, value) in entries)
                    {
                        WriteString(w, key);
                        if (!TryWrite(w, m.Values, json, value, out string? inner)) return Fail(out error, $"map value '{key}': {inner}");
                    }
                }
                WriteLong(w, 0);
                return true;
            }

            default:
                return TryWritePrimitive(w, schema.Type, json, v, out error);
        }
    }

    private static bool TryWritePrimitive(ArrayBufferWriter<byte> w, AvroType type, ReadOnlySpan<byte> json, JsonSlot v, out string? error)
    {
        error = null;
        switch (type)
        {
            case AvroType.Null:
                return v.Type == JsonTokenType.Null || Fail(out error, "null needs JSON null");
            case AvroType.Boolean:
                if (v.Type is not (JsonTokenType.True or JsonTokenType.False)) return Fail(out error, "boolean needs true or false");
                w.Write([(byte)(v.Type == JsonTokenType.True ? 1 : 0)]);
                return true;
            case AvroType.Int:
                if (!JsonFields.TryInt32(json, v, out int i)) return Fail(out error, "int needs a 32-bit integer");
                WriteLong(w, i);
                return true;
            case AvroType.Long:
                if (!JsonFields.TryInt64(json, v, out long l)) return Fail(out error, "long needs a 64-bit integer");
                WriteLong(w, l);
                return true;
            case AvroType.Float:
                if (v.Type != JsonTokenType.Number || JsonFields.Double(json, v, "A float") is not double fd) return Fail(out error, "float needs a number");
                if (!float.IsFinite((float)fd)) return Fail(out error, "float needs a number within float's range");
                BinaryPrimitives.WriteSingleLittleEndian(w.GetSpan(4), (float)fd);
                w.Advance(4);
                return true;
            case AvroType.Double:
                if (v.Type != JsonTokenType.Number || JsonFields.Double(json, v, "A double") is not double d) return Fail(out error, "double needs a number");
                BinaryPrimitives.WriteDoubleLittleEndian(w.GetSpan(8), d);
                w.Advance(8);
                return true;
            case AvroType.Bytes:
                if (!TryLatin1(json, v, out byte[]? bytes)) return Fail(out error, "bytes needs a string of code points 0-255");
                WriteLong(w, bytes.Length);
                w.Write(bytes);
                return true;
            case AvroType.String:
                if (v.Type != JsonTokenType.String) return Fail(out error, "string needs a JSON string");
                WriteString(w, JsonFields.String(json, v, "A string")!);
                return true;
            default:
                return Fail(out error, $"unexpected type {type}");
        }
    }

    private static bool TryLatin1(ReadOnlySpan<byte> json, JsonSlot v, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out byte[]? bytes)
    {
        bytes = null;
        if (v.Type != JsonTokenType.String) return false;
        string s = JsonFields.String(json, v, "A byte string")!;
        var result = new byte[s.Length];
        for (int i = 0; i < s.Length; i++)
        {
            if (s[i] > 0xFF) return false;
            result[i] = (byte)s[i];
        }
        bytes = result;
        return true;
    }

    private static void WriteString(ArrayBufferWriter<byte> w, string s)
    {
        int count = Encoding.UTF8.GetByteCount(s);
        WriteLong(w, count);
        Encoding.UTF8.GetBytes(s, w.GetSpan(count));
        w.Advance(count);
    }

    private static void WriteLong(ArrayBufferWriter<byte> w, long value) =>
        w.Advance(Varint.Write(w.GetSpan(Varint.MaxLength), Varint.ToZigZag(value)));

    private static bool Fail(out string? error, string message)
    {
        error = message;
        return false;
    }
}
