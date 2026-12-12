using System.Text.Json;

namespace Kaminari.Sazanami.Json;

internal static class JsonNormalizeHelper
{
    // The default encoder is JsonValueEncoder.Encode (applied by the public JsonNormalize entry points,
    // which carry its trimming/AOT annotations).

    private static void NormalizeJson(
        IDictionary<string, object?> data,
        string keyString,
        IDictionary<string, object?> normalizedDict,
        string separator,
        int maxLevel,
        Func<object?, string> encoder)
    {
        if (maxLevel > 0)
        {
            string keyRoot = string.IsNullOrEmpty(keyString) ? "" : $"{keyString}{separator}";
            int nestedMaxLevel = maxLevel - 1;

            foreach (var kvp in data)
            {
                string newKey = $"{keyRoot}{kvp.Key}";

                if (kvp.Value is IDictionary<string, object?> nestedDict)
                {
                    NormalizeJson(nestedDict, newKey, normalizedDict, separator, nestedMaxLevel, encoder);
                }
                else
                {
                    normalizedDict[newKey] = kvp.Value;
                }
            }
        }
        else
        {
            normalizedDict[keyString] = encoder(data);
        }
    }

    private static Dictionary<string, object?> NormalizeJsonOrdered(
        IDictionary<string, object?> data,
        string separator,
        int maxLevel,
        Func<object?, string> encoder)
    {
        var top = new Dictionary<string, object?>();
        var nestedData = new Dictionary<string, object?>();

        foreach (var kvp in data)
        {
            if (kvp.Value is IDictionary<string, object?> nestedDict)
            {
                nestedData[kvp.Key] = nestedDict;
            }
            else
            {
                top[kvp.Key] = kvp.Value;
            }
        }

        var normalized = new Dictionary<string, object?>(top);

        NormalizeJson(
            data: nestedData,
            keyString: "",
            normalizedDict: normalized,
            separator: separator,
            maxLevel: maxLevel,
            encoder: encoder
        );

        return normalized;
    }

    internal static object SimpleJsonNormalize(
        object data,
        string separator,
        int maxLevel,
        Func<object?, string> encoder)
    {
        if (maxLevel > 0)
        {
            if (data is IDictionary<string, object?> dictData)
            {
                return NormalizeJsonOrdered(dictData, separator, maxLevel, encoder);
            }
            else if (data is IEnumerable<IDictionary<string, object?>> listData)
            {
                var normalizedList = new List<IDictionary<string, object?>>();
                foreach (var row in listData)
                {
                    var normalizedRow = SimpleJsonNormalize(row, separator, maxLevel, encoder);
                    normalizedList.Add((IDictionary<string, object?>)normalizedRow);
                }
                return normalizedList;
            }
        }

        return data;
    }
    /// <summary>
    /// JSON text as CLR objects, read in one pass: null; <c>bool</c>; <c>string</c>; a number as a <c>long</c> when it
    /// is an integer a long holds, else a <c>double</c>; a <see cref="Dictionary{TKey, TValue}"/> for an object (a
    /// name given twice keeps its last value, in the place of its first); a <see cref="List{T}"/> for an array.
    /// </summary>
    /// <exception cref="JsonException">The text is not one JSON value.</exception>
    public static object? Parse(string json)
    {
        ArgumentNullException.ThrowIfNull(json);
        try
        {
            return JsonFields.ReadText(json, static utf8 =>
            {
                var reader = JsonTokenReader.Value(utf8);
                if (!reader.Read()) throw new JsonSyntaxException("The text holds no JSON value.", 0);
                object? value = Value(ref reader);
                int after = reader.BytesConsumed;
                if (utf8[after..].IndexOfAnyExcept(" \t\r\n"u8) is >= 0 and int extra)
                    throw new JsonSyntaxException("Only whitespace may follow the JSON value.", after + extra);
                return value;
            });
        }
        catch (JsonSyntaxException e)
        {
            throw new JsonException(e.Message, null, null, e.Position, e); // the exception the public entry points have always thrown
        }
    }

    // The value the reader stands on (left on its last token).
    private static object? Value(ref JsonTokenReader reader)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.StartObject:
            {
                var dict = new Dictionary<string, object?>();
                while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
                {
                    string name = reader.GetString()!;
                    reader.Read();
                    dict[name] = Value(ref reader);
                }
                return dict;
            }
            case JsonTokenType.StartArray:
            {
                var list = new List<object?>();
                while (reader.Read() && reader.TokenType != JsonTokenType.EndArray) list.Add(Value(ref reader));
                return list;
            }
            case JsonTokenType.String:
                return reader.GetString();
            case JsonTokenType.Number:
                if (reader.TryGetInt64(out long i)) return i;
                if (reader.TryGetDouble(out double d)) return d;
                return System.Text.Encoding.UTF8.GetString(reader.ValueSpan);
            case JsonTokenType.True:
                return true;
            case JsonTokenType.False:
                return false;
            default:
                return null;
        }
    }
}