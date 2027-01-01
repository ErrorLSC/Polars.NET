using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Json;

/// <summary>What <see cref="JsonEditor"/> makes of a JSON text, or of two.</summary>
internal enum JsonEdit
{
    /// <summary>The same without blanks.</summary>
    Compact,

    /// <summary>The same over lines, four spaces a level.</summary>
    Pretty,

    /// <summary>The same without blanks, the members of each object ordered by their names' bytes.</summary>
    Sorted,

    /// <summary>The same without the members whose value is null; the items of arrays stay.</summary>
    WithoutNulls,

    /// <summary>What is in it: for each value the name of its type, for an array that of all its items.</summary>
    Structure,

    /// <summary>The first with the members of the second in place of its own, objects merged in turn and a null for a member to go (RFC 7396).</summary>
    MergePatch,

    /// <summary>The same with a null for a member that stays as it is.</summary>
    DeepMerge,

    /// <summary>What <see cref="MergePatch"/> makes the second of the first by.</summary>
    Difference,

    /// <summary>The first with the second at a path, be there a value or not.</summary>
    Set,

    /// <summary>The same where there is none.</summary>
    Insert,

    /// <summary>The same where there is one.</summary>
    Replace,

    /// <summary>The first without the value at a path.</summary>
    Remove,
}

/// <summary>
/// Makes one JSON text of another, or of two, and compares them. It reads each whole onto a <see cref="JsonTape"/> (<see cref="First"/>, <see cref="Second"/>) and writes what is made without
/// blanks. Of members of one name the last counts, and where one is changed it alone stays, in the place of the first. One for each thread; it holds native memory.
/// </summary>
/// <param name="path">Where a value is set or taken away, a path to one value; null: nowhere.</param>
internal sealed class JsonEditor(JsonPath? path = null) : IDisposable
{
    private readonly (byte[]? Name, int Index)[] _steps = path?.Written ?? [];
    private readonly NativeArray<int> _order = new();
    private JsonShapes? _shapes;
    private int _ordered;

    public JsonTape First { get; } = new();

    public JsonTape Second { get; } = new();

    /// <summary>Where what is made is written.</summary>
    public NativeBufferWriter Made { get; } = new();

    /// <summary>
    /// Writes what <paramref name="change"/> makes of <see cref="First"/> (and <see cref="Second"/>): false where nothing is left, the whole taken away.
    /// </summary>
    public bool Write(JsonEdit change, ref TextOut o)
    {
        switch (change)
        {
            case JsonEdit.Compact:
                o.Bytes(First.Text);
                return true;
            case JsonEdit.Pretty:
                Pretty(0, 0, ref o);
                return true;
            case JsonEdit.Sorted:
                _ordered = 0;
                Sorted(0, ref o);
                return true;
            case JsonEdit.WithoutNulls:
                WithoutNulls(0, ref o);
                return true;
            case JsonEdit.Structure:
                (_shapes ??= new()).Write(First, ref o);
                return true;
            case JsonEdit.MergePatch or JsonEdit.DeepMerge:
                Merged(0, 0, change == JsonEdit.DeepMerge, ref o);
                return true;
            case JsonEdit.Difference:
                if (First[0].Kind != JsonKind.Object || Second[0].Kind != JsonKind.Object) o.Bytes(Second.Text);
                else Difference(0, 0, ref o);
                return true;
            default:
                if (_steps.Length == 0)
                {
                    o.Bytes(change == JsonEdit.Insert ? First.Text : Second.Text);
                    return change != JsonEdit.Remove;
                }
                Changed(0, 0, change, ref o);
                return true;
        }
    }

    private void Pretty(int node, int level, ref TextOut o)
    {
        JsonNode value = First[node];
        if (value.Count == 0)
        {
            o.Bytes(First.TextOf(node));
            return;
        }
        bool isObject = value.Kind == JsonKind.Object;
        o.Byte(isObject ? (byte)'{' : (byte)'[');
        for (int m = node + 1; m < value.Next; m = First[m].Next)
        {
            if (m > node + 1) o.Byte((byte)',');
            Line(level + 1, ref o);
            if (isObject)
            {
                o.Bytes(First.TextOf(m++));
                o.Bytes(": "u8);
            }
            Pretty(m, level + 1, ref o);
        }
        Line(level, ref o);
        o.Byte(isObject ? (byte)'}' : (byte)']');

        static void Line(int level, ref TextOut o)
        {
            o.Byte((byte)'\n');
            o.Room(4 * level)[..(4 * level)].Fill((byte)' ');
            o.Advance(4 * level);
        }
    }

    private void Sorted(int node, ref TextOut o)
    {
        JsonNode value = First[node];
        if (value.Count == 0)
        {
            o.Bytes(First.TextOf(node));
            return;
        }
        if (value.Kind == JsonKind.Array)
        {
            o.Byte((byte)'[');
            for (int m = node + 1; m < value.Next; m = First[m].Next)
            {
                if (m > node + 1) o.Byte((byte)',');
                Sorted(m, ref o);
            }
            o.Byte((byte)']');
            return;
        }
        int from = _ordered;
        _order.Grow(from + value.Count, from);
        for (int m = node + 1; m < value.Next; m = First[m + 1].Next) _order[_ordered++] = m;
        _order.AsSpan(from, value.Count).Sort(new ByName(First));
        o.Byte((byte)'{');
        for (int i = 0; i < value.Count; i++)
        {
            int m = _order[from + i];
            if (i > 0) o.Byte((byte)',');
            o.Bytes(First.TextOf(m));
            o.Byte((byte)':');
            Sorted(m + 1, ref o);
        }
        o.Byte((byte)'}');
        _ordered = from;
    }

    // Names by the bytes they stand for; those alike in their order.
    private readonly struct ByName(JsonTape tape) : IComparer<int>
    {
        public int Compare(int x, int y)
        {
            ReadOnlySpan<byte> a = tape.TextOf(x)[1..^1], b = tape.TextOf(y)[1..^1];
            int order = a.Contains((byte)'\\') || b.Contains((byte)'\\') ? Unescaped(a, b) : a.SequenceCompareTo(b);
            return order != 0 ? order : x.CompareTo(y);
        }

        private static int Unescaped(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b)
        {
            Span<byte> one = stackalloc byte[12];
            while (!a.IsEmpty && !b.IsEmpty)
            {
                int order = Next(ref a, one).CompareTo(Next(ref b, one));
                if (order != 0) return order;
            }
            return a.Length.CompareTo(b.Length);
        }

        // (An escape that a string needs stands for one byte.)
        private static byte Next(ref ReadOnlySpan<byte> text, scoped Span<byte> one)
        {
            int length = text[0] == '\\' ? JsonStrings.EscapeLength(text) : 1;
            if (length == 1) one[0] = text[0];
            else JsonStrings.Unescape(text[..length], one, 0);
            text = text[length..];
            return one[0];
        }
    }

    private void WithoutNulls(int node, ref TextOut o)
    {
        JsonNode value = First[node];
        if (value.Count == 0)
        {
            o.Bytes(First.TextOf(node));
            return;
        }
        Members members = new(value.Kind, ref o);
        for (int m = node + 1; m < value.Next; m = First[m].Next)
        {
            if (value.Kind == JsonKind.Object)
            {
                if (First[m + 1].Kind == JsonKind.Null)
                {
                    m++;
                    continue;
                }
                members.Name(First.TextOf(m++), ref o);
            }
            else members.Item(ref o);
            WithoutNulls(m, ref o);
        }
        members.End(ref o);
    }

    // What is between the brackets of an object or an array as it is written.
    private struct Members
    {
        private readonly JsonKind _kind;

        public Members(JsonKind kind, ref TextOut o)
        {
            _kind = kind;
            o.Byte(kind == JsonKind.Object ? (byte)'{' : (byte)'[');
        }

        /// <summary>Whether there is any.</summary>
        public bool Any { get; private set; }

        public void Item(ref TextOut o)
        {
            if (Any) o.Byte((byte)',');
            Any = true;
        }

        public void Name(ReadOnlySpan<byte> name, ref TextOut o)
        {
            Item(ref o);
            o.Bytes(name);
            o.Byte((byte)':');
        }

        public readonly void End(ref TextOut o) => o.Byte(_kind == JsonKind.Object ? (byte)'}' : (byte)']');
    }

    // `old` of the first (-1: there is none) with the changes of `patch`, a value of the second.
    private void Merged(int old, int patch, bool deep, ref TextOut o)
    {
        JsonNode after = Second[patch];
        bool isMerged = old >= 0 && First[old].Kind == JsonKind.Object;
        if (after.Kind != JsonKind.Object || deep && !isMerged)
        {
            o.Bytes(deep && old >= 0 && after.Kind == JsonKind.Null ? First.TextOf(old) : Second.TextOf(patch));
            return;
        }
        Members members = new(JsonKind.Object, ref o);
        if (isMerged)
        {
            JsonNode before = First[old];
            for (int m = old + 1; m < before.Next; m = First[m + 1].Next)
            {
                int changed = Second.Find(patch, First.TextOf(m));
                if (changed >= 0 && !(deep && Second[changed].Kind == JsonKind.Null)) continue;
                members.Name(First.TextOf(m), ref o);
                o.Bytes(First.TextOf(m + 1));
            }
        }
        for (int m = patch + 1; m < after.Next; m = Second[m + 1].Next)
        {
            if (Second[m + 1].Kind == JsonKind.Null || Second.Find(patch, Second.TextOf(m)) != m + 1) continue;
            members.Name(Second.TextOf(m), ref o);
            Merged(isMerged ? First.Find(old, Second.TextOf(m)) : -1, m + 1, deep, ref o);
        }
        members.End(ref o);
    }

    // Two objects: whether anything differs.
    private bool Difference(int old, int now, ref TextOut o)
    {
        JsonNode before = First[old], after = Second[now];
        Members members = new(JsonKind.Object, ref o);
        for (int m = old + 1; m < before.Next; m = First[m + 1].Next)
        {
            if (First.Find(old, First.TextOf(m)) != m + 1 || Second.Find(now, First.TextOf(m)) >= 0) continue;
            members.Name(First.TextOf(m), ref o);
            o.Bytes("null"u8);
        }
        for (int m = now + 1; m < after.Next; m = Second[m + 1].Next)
        {
            int value = m + 1;
            if (Second.Find(now, Second.TextOf(m)) != value) continue;
            int had = First.Find(old, Second.TextOf(m));
            bool isNested = had >= 0 && First[had].Kind == JsonKind.Object && Second[value].Kind == JsonKind.Object;
            if (had >= 0 && !isNested && AreEqual(had, value)) continue;
            long start = o.Written;
            Members without = members;
            members.Name(Second.TextOf(m), ref o);
            if (!isNested) o.Bytes(Second.TextOf(value));
            else if (!Difference(had, value, ref o))
            {
                o.Back(start);
                members = without;
            }
        }
        members.End(ref o);
        return members.Any;
    }

    // Whether a value of the first is one of the second, the members of objects in any order.
    private bool AreEqual(int first, int second)
    {
        if (First.TextOf(first).SequenceEqual(Second.TextOf(second))) return true;
        JsonNode a = First[first], b = Second[second];
        if (a.Kind != b.Kind || a.Count != b.Count || a.Count == 0) return false;
        int n = second + 1;
        for (int m = first + 1; m < a.Next; m = First[m].Next)
        {
            if (a.Kind == JsonKind.Object) n = Second.Find(second, First.TextOf(m++));
            if (n < 0 || !AreEqual(m, n)) return false;
            n = Second[n].Next;
        }
        return true;
    }

    /// <summary>
    /// Whether the second is the first or anywhere in it: an object where each of its members is in an object there, an array where each of its items is in an array, in any order
    /// and counted once, another value as it is written.
    /// </summary>
    public bool Contains()
    {
        for (int node = 0; node < First.Count; node++)
        {
            if (!First[node].IsName && Holds(node, 0)) return true;
        }
        return false;
    }

    private bool Holds(int first, int second)
    {
        JsonNode a = First[first], b = Second[second];
        if (a.Kind != b.Kind) return false;
        if (a.Kind is not (JsonKind.Object or JsonKind.Array)) return First.TextOf(first).SequenceEqual(Second.TextOf(second));
        for (int n = second + 1; n < b.Next; n = Second[n].Next)
        {
            if (a.Kind == JsonKind.Object)
            {
                int m = First.Find(first, Second.TextOf(n++));
                if (m < 0 || !Holds(m, n)) return false;
            }
            else if (!Any(n)) return false;
        }
        return true;

        bool Any(int wanted)
        {
            for (int m = first + 1; m < First[first].Next; m = First[m].Next)
            {
                if (Holds(m, wanted)) return true;
            }
            return false;
        }
    }

    // The value at `node`, `step` steps into the path, with what is changed in it.
    private void Changed(int node, int step, JsonEdit change, ref TextOut o)
    {
        if (step == _steps.Length)
        {
            o.Bytes(change == JsonEdit.Insert ? First.TextOf(node) : Second.Text);
            return;
        }
        JsonNode value = First[node];
        (byte[]? name, int index) = _steps[step];
        bool isLast = step == _steps.Length - 1, makes = change is JsonEdit.Set or JsonEdit.Insert && IsMade(step + 1);
        if (name is not null && value.Kind == JsonKind.Object)
        {
            int found = First.Find(node, name);
            if (found < 0 && !makes)
            {
                o.Bytes(First.TextOf(node));
                return;
            }
            bool isWritten = false;
            Members members = new(JsonKind.Object, ref o);
            for (int m = node + 1; m < value.Next; m = First[m + 1].Next)
            {
                if (found >= 0 && First.TextOf(m).SequenceEqual(name))
                {
                    if (isWritten || isLast && change == JsonEdit.Remove) continue;
                    isWritten = true;
                    members.Name(name, ref o);
                    Changed(found, step + 1, change, ref o);
                    continue;
                }
                members.Name(First.TextOf(m), ref o);
                o.Bytes(First.TextOf(m + 1));
            }
            if (found < 0)
            {
                members.Name(name, ref o);
                NewAt(step + 1, ref o);
            }
            members.End(ref o);
            return;
        }
        int at = index < 0 ? value.Count + index : index == JsonPath.Behind ? value.Count : index;
        if (name is not null || value.Kind != JsonKind.Array || at < 0 || at > value.Count || at == value.Count && !(makes && index >= 0))
        {
            o.Bytes(First.TextOf(node));
            return;
        }
        Members items = new(JsonKind.Array, ref o);
        int i = 0;
        for (int m = node + 1; m < value.Next; m = First[m].Next, i++)
        {
            if (i == at && isLast && change == JsonEdit.Remove) continue;
            items.Item(ref o);
            if (i == at) Changed(m, step + 1, change, ref o);
            else o.Bytes(First.TextOf(m));
        }
        if (at == value.Count)
        {
            items.Item(ref o);
            NewAt(step + 1, ref o);
        }
        items.End(ref o);
    }

    // Whether the values the path leads through from `step` on can be made: of an array its first item alone.
    private bool IsMade(int step)
    {
        for (; step < _steps.Length; step++)
        {
            if (_steps[step] is (null, not (0 or JsonPath.Behind))) return false;
        }
        return true;
    }

    private void NewAt(int step, ref TextOut o)
    {
        if (step == _steps.Length)
        {
            o.Bytes(Second.Text);
            return;
        }
        byte[]? name = _steps[step].Name;
        Members members = new(name is null ? JsonKind.Array : JsonKind.Object, ref o);
        if (name is null) members.Item(ref o);
        else members.Name(name, ref o);
        NewAt(step + 1, ref o);
        members.End(ref o);
    }

    public void Dispose()
    {
        First.Dispose();
        Second.Dispose();
        Made.Dispose();
        _order.Dispose();
        _shapes?.Dispose();
    }
}
