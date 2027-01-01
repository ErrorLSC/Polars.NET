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

/// <summary>Takes the values a path leads to, in their order.</summary>
internal interface IJsonSink
{
    /// <summary>How many there are.</summary>
    int Count { get; }

    void Add(in JsonFound found);

    /// <summary>Takes back all but the first <paramref name="count"/>: a member of the same name came behind the one they were found in.</summary>
    void KeepFirst(int count);
}

/// <summary>Where a value stands in a JSON text: of a string its content, without the quotes and with its escapes; and how many items an array has.</summary>
internal readonly record struct JsonFound(JsonKind Kind, int Start, int Length, bool IsEscaped, int Items = 0);

/// <summary>
/// The way to a value inside a JSON text: <c>$</c> the whole, <c>.name</c>, <c>."any name"</c> or <c>['any name']</c> the member of an object, <c>[0]</c> the item of an array, counted
/// from the end below 0 (<c>[-1]</c>, <c>[#-1]</c>); <c>[#]</c> is the place behind the last, where there is none yet. Of members of one name the last counts, as JSON readers have it. <c>[*]</c> is every item and <c>.*</c> every member: such a path
/// leads to any number of values (<see cref="IsMany"/>).
/// </summary>
internal sealed class JsonPath
{
    private const int MostSteps = 100;

    /// <summary>The number of the item behind an array's last (<c>[#]</c>).</summary>
    public const int Behind = int.MaxValue;

    private readonly Step[] _steps;

    private enum StepKind : byte { Name, Index, EveryItem, EveryMember }

    private readonly record struct Step(StepKind Kind, byte[] Name, int Index);

    private JsonPath(Step[] steps)
    {
        _steps = steps;
        IsMany = steps.Any(static step => step.Kind is StepKind.EveryItem or StepKind.EveryMember);
    }

    /// <summary>Its steps, where it leads to one value: the name of a member, or the number of an item.</summary>
    public IEnumerable<(byte[]? Name, int Index)> Steps => _steps.Select(static step => step.Kind == StepKind.Name ? (step.Name, 0) : ((byte[]?)null, step.Index));

    /// <summary>The same with each name as <see cref="JsonTape"/> has it, in quotes.</summary>
    public (byte[]? Name, int Index)[] Written => _written ??= [.. Steps.Select(static step => (step.Name is null ? null : JsonValueText.Quoted(step.Name), step.Index))];

    private (byte[]? Name, int Index)[]? _written;

    /// <summary>Whether it may lead to more than one value.</summary>
    public bool IsMany { get; }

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
                    steps.Add(new(StepKind.Name, Quoted(path, ref i), 0));
                    continue;
                }
                int end = path.AsSpan(i).IndexOfAny('.', '[') is >= 0 and var length ? i + length : path.Length;
                if (end == i) throw new FormatException(i < path.Length && path[i] == '.' ? "'..' (at any depth) is not supported" : $"There is no name behind the point at character {i}");
                steps.Add(path[i..end] == "*" ? new(StepKind.EveryMember, [], 0) : new(StepKind.Name, Encoding.UTF8.GetBytes(path[i..end]), 0));
                i = end;
            }
            else if (path[i] == '[')
            {
                i++;
                if (i < path.Length && path[i] is '"' or '\'') steps.Add(new(StepKind.Name, Quoted(path, ref i), 0));
                else
                {
                    int end = path.IndexOf(']', i);
                    string index = end < 0 ? path[i..] : path[i..end];
                    bool fromEnd = index.StartsWith("#-", StringComparison.Ordinal);
                    if (index == "*") steps.Add(new(StepKind.EveryItem, [], 0));
                    else if (index == "#") steps.Add(new(StepKind.Index, [], Behind));
                    else if (int.TryParse(fromEnd ? index.AsSpan(1) : index, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int number) && !index.StartsWith('+')) steps.Add(new(StepKind.Index, [], number));
                    else throw new FormatException($"'{index}' between brackets is no whole number, no * and no name in quotes");
                    i = end < 0 ? path.Length : end;
                }
                if (i >= path.Length || path[i] != ']') throw new FormatException("A bracket is not closed");
                i++;
            }
            else throw new FormatException($"Character {i + 1} is none that begins a step: . or [");
        }
        return new([.. steps]);
    }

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
        One one = default;
        bool isJson = TryFind(text, ref one);
        found = one.Found;
        return isJson;
    }

    /// <summary>The same with all values there are.</summary>
    public bool TryFind<TSink>(ReadOnlySpan<byte> text, ref TSink sink) where TSink : struct, IJsonSink
    {
        int end = Walk(text, JsonScan.White(text, 0), 0, ref sink);
        return end >= 0 && JsonScan.White(text, end) == text.Length;
    }

    // The first value found.
    private struct One : IJsonSink
    {
        public JsonFound Found;

        public readonly int Count => Found.Kind == JsonKind.Missing ? 0 : 1;

        public void Add(in JsonFound found)
        {
            if (Found.Kind == JsonKind.Missing) Found = found;
        }

        public void KeepFirst(int count)
        {
            if (count == 0) Found = default;
        }
    }

    // From the value at p on, `step` steps into the path: the place behind it, -1 where it is none.
    private int Walk<TSink>(ReadOnlySpan<byte> text, int p, int step, ref TSink sink) where TSink : struct, IJsonSink
    {
        byte c = JsonScan.At(text, p);
        if (step == _steps.Length)
        {
            if (c == '"')
            {
                int close = JsonScan.String(text, p, out bool escaped);
                if (close >= 0) sink.Add(new(JsonKind.String, p + 1, close - p - 2, escaped));
                return close;
            }
            int items = 0, end = c == '[' ? JsonScan.Nested(text, p, step, out items) : JsonScan.Value(text, p, step);
            if (end >= 0) sink.Add(new(JsonScan.KindOf(c), p, end - p, false, items));
            return end;
        }
        ref readonly Step next = ref _steps[step];
        return c == '{' && next.Kind is StepKind.Name or StepKind.EveryMember ? Members(text, p, next, step, ref sink)
            : c == '[' && next.Kind is StepKind.Index or StepKind.EveryItem ? Items(text, p, next, step, ref sink)
            : JsonScan.Value(text, p, step);
    }

    private int Members<TSink>(ReadOnlySpan<byte> text, int p, in Step wanted, int step, ref TSink sink) where TSink : struct, IJsonSink
    {
        bool every = wanted.Kind == StepKind.EveryMember;
        int before = sink.Count;
        p = JsonScan.White(text, p + 1);
        if (JsonScan.At(text, p) == '}') return p + 1;
        while (true)
        {
            p = JsonScan.Name(text, p, out ReadOnlySpan<byte> written, out bool escaped);
            if (p < 0) return -1;
            if (every || (escaped ? JsonStrings.UnescapesTo(written, wanted.Name) : written.SequenceEqual(wanted.Name)))
            {
                if (!every) sink.KeepFirst(before);
                p = Walk(text, p, step + 1, ref sink);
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

    private int Items<TSink>(ReadOnlySpan<byte> text, int p, in Step wanted, int step, ref TSink sink) where TSink : struct, IJsonSink
    {
        bool every = wanted.Kind == StepKind.EveryItem;
        int index = wanted.Index;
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
            p = every || i == index ? Walk(text, p, step + 1, ref sink) : JsonScan.Value(text, p, step + 1);
            if (p < 0) return -1;
            p = JsonScan.White(text, p);
            byte c = JsonScan.At(text, p);
            if (c == ']') return p + 1;
            if (c != ',') return -1;
            p = JsonScan.White(text, p + 1);
        }
    }
}
