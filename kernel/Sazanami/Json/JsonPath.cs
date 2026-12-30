using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;

namespace Kaminari.Sazanami.Json;

/// <summary>What a JSON value is.</summary>
internal enum JsonKind : byte
{
    /// <summary>There is no value.</summary>
    Missing,
    Null,
    True,
    False,
    Number,
    String,
    Object,
    Array,
}

/// <summary>Where a value stands in a JSON text: of a string its content, without the quotes and with its escapes.</summary>
internal readonly record struct JsonFound(JsonKind Kind, int Start, int Length, bool IsEscaped);

/// <summary>
/// The way to a value inside a JSON text: <c>$</c> the whole, <c>.name</c>, <c>."any name"</c> or <c>['any name']</c> the member of an object, <c>[0]</c> the item of an array, counted
/// from the end below 0 (<c>[-1]</c>, <c>[#-1]</c>). Of members of one name the last counts, as JSON readers have it.
/// </summary>
internal sealed class JsonPath
{
    private const int MostSteps = 100;

    private readonly Step[] _steps;

    private readonly record struct Step(byte[]? Name, int Index);

    private JsonPath(Step[] steps) => _steps = steps;

    /// <summary>The path that <paramref name="path"/> says; a <see cref="FormatException"/> tells what is wrong with it.</summary>
    public static JsonPath Parse(string path)
    {
        if (path.Length == 0 || path[0] != '$') throw new FormatException("A path begins with $");
        List<Step> steps = [];
        int i = 1;
        while (i < path.Length)
        {
            if (steps.Count == MostSteps) throw new FormatException($"A path has at most {MostSteps} steps");
            if (path[i] == '.')
            {
                i++;
                if (i < path.Length && path[i] == '"')
                {
                    steps.Add(new(Quoted(path, ref i), 0));
                    continue;
                }
                int end = path.AsSpan(i).IndexOfAny('.', '[') is >= 0 and var length ? i + length : path.Length;
                if (end == i) throw new FormatException(i < path.Length && path[i] == '.' ? "'..' (at any depth) is not supported" : $"There is no name behind the point at character {i}");
                if (path[i..end] == "*") throw Wildcard();
                steps.Add(new(Encoding.UTF8.GetBytes(path[i..end]), 0));
                i = end;
            }
            else if (path[i] == '[')
            {
                i++;
                if (i < path.Length && path[i] is '"' or '\'') steps.Add(new(Quoted(path, ref i), 0));
                else
                {
                    int end = path.IndexOf(']', i);
                    string index = end < 0 ? path[i..] : path[i..end];
                    if (index == "*") throw Wildcard();
                    bool fromEnd = index.StartsWith("#-", StringComparison.Ordinal);
                    if (!int.TryParse(fromEnd ? index.AsSpan(1) : index, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int number) || index.StartsWith('+'))
                        throw new FormatException($"'{index}' between brackets is no whole number and no name in quotes");
                    steps.Add(new(null, number));
                    i = end < 0 ? path.Length : end;
                }
                if (i >= path.Length || path[i] != ']') throw new FormatException("A bracket is not closed");
                i++;
            }
            else throw new FormatException($"Character {i + 1} is none that begins a step: . or [");
        }
        return new([.. steps]);
    }

    private static FormatException Wildcard() => new("'*' (every one there is) is not supported: a path names one value");

    // The name between the quotes, the first of which is at i, moved behind the last; a backslash before a quote or another backslash.
    private static byte[] Quoted(string path, ref int i)
    {
        char quote = path[i++];
        StringBuilder name = new();
        for (; i < path.Length; i++)
        {
            if (path[i] == quote)
            {
                i++;
                return Encoding.UTF8.GetBytes(name.ToString());
            }
            if (path[i] == '\\' && i + 1 < path.Length && path[i + 1] is '\\' or '"' or '\'') i++;
            name.Append(path[i]);
        }
        throw new FormatException($"A name is not closed: no {quote} at its end");
    }

    /// <summary>The path to the member <paramref name="name"/> of the whole.</summary>
    public static string OfName(string name) => $"$.\"{name.Replace("\\", "\\\\").Replace("\"", "\\\"")}\"";

    /// <summary>The path to the item <paramref name="index"/> of the whole.</summary>
    public static string OfIndex(int index) => string.Create(CultureInfo.InvariantCulture, $"$[{index}]");

    /// <summary>Finds the value in <paramref name="text"/> (valid UTF-8), which is checked to its end: false where it is no JSON.</summary>
    public bool TryFind(ReadOnlySpan<byte> text, out JsonFound found)
    {
        found = default;
        int end = Walk(text, JsonScan.White(text, 0), 0, ref found);
        return end >= 0 && JsonScan.White(text, end) == text.Length;
    }

    // From the value at p on, `step` steps into the path: the place behind it, -1 where it is none.
    private int Walk(ReadOnlySpan<byte> text, int p, int step, ref JsonFound found)
    {
        byte c = JsonScan.At(text, p);
        if (step == _steps.Length)
        {
            if (c == '"')
            {
                int close = JsonScan.String(text, p, out bool escaped);
                found = new(JsonKind.String, p + 1, close - p - 2, escaped);
                return close;
            }
            int end = JsonScan.Value(text, p, step);
            JsonKind kind = c switch { (byte)'{' => JsonKind.Object, (byte)'[' => JsonKind.Array, (byte)'t' => JsonKind.True, (byte)'f' => JsonKind.False, (byte)'n' => JsonKind.Null, _ => JsonKind.Number };
            found = new(kind, p, end - p, false);
            return end;
        }
        ref readonly Step next = ref _steps[step];
        return next.Name is { } name && c == '{' ? Member(text, p, name, step, ref found)
            : next.Name is null && c == '[' ? Item(text, p, next.Index, step, ref found)
            : JsonScan.Value(text, p, step);
    }

    private int Member(ReadOnlySpan<byte> text, int p, byte[] name, int step, ref JsonFound found)
    {
        p = JsonScan.White(text, p + 1);
        if (JsonScan.At(text, p) == '}') return p + 1;
        while (true)
        {
            if (JsonScan.At(text, p) != '"') return -1;
            int quote = p;
            p = JsonScan.String(text, p, out bool escaped);
            if (p < 0) return -1;
            ReadOnlySpan<byte> written = text[(quote + 1)..(p - 1)];
            p = JsonScan.White(text, p);
            if (JsonScan.At(text, p) != ':') return -1;
            p = JsonScan.White(text, p + 1);
            if (escaped ? JsonStrings.UnescapesTo(written, name) : written.SequenceEqual(name))
            {
                found = default;
                p = Walk(text, p, step + 1, ref found);
            }
            else p = JsonScan.Value(text, p, step + 1);
            if (p < 0) return -1;
            p = JsonScan.White(text, p);
            byte c = JsonScan.At(text, p);
            if (c == '}') return p + 1;
            if (c != ',') return -1;
            p = JsonScan.White(text, p + 1);
        }
    }

    private int Item(ReadOnlySpan<byte> text, int p, int index, int step, ref JsonFound found)
    {
        if (index < 0)
        {
            int end = JsonScan.Nested(text, p, step, out int count);
            if (end < 0 || index + count < 0) return end;
            index += count;
        }
        p = JsonScan.White(text, p + 1);
        if (JsonScan.At(text, p) == ']') return p + 1;
        for (int i = 0; ; i++)
        {
            p = i == index ? Walk(text, p, step + 1, ref found) : JsonScan.Value(text, p, step + 1);
            if (p < 0) return -1;
            p = JsonScan.White(text, p);
            byte c = JsonScan.At(text, p);
            if (c == ']') return p + 1;
            if (c != ',') return -1;
            p = JsonScan.White(text, p + 1);
        }
    }
}
