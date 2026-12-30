namespace Kaminari.Sazanami.Json;

/// <summary>Several paths into one JSON text (<see cref="JsonPath"/>, each to one value), whose values are found in a single pass over it.</summary>
internal sealed class JsonPaths
{
    private readonly Node _root = new();

    /// <summary>Where some of the paths have come: those that end here, and the steps of the others.</summary>
    private sealed class Node
    {
        public List<(byte[] Name, Node Next)> Names { get; } = [];

        public List<(int Index, Node Next)> Items { get; } = [];

        /// <summary>The numbers of the paths that lead here.</summary>
        public List<int> Ends { get; } = [];

        /// <summary>The numbers of all paths that lead here or go on from here.</summary>
        public List<int> Under { get; } = [];

        /// <summary>Whether an item is counted from the end of its array.</summary>
        public bool CountsBack { get; set; }
    }

    public JsonPaths(ReadOnlySpan<JsonPath> paths)
    {
        Count = paths.Length;
        for (int i = 0; i < paths.Length; i++)
        {
            if (paths[i].IsMany) throw new ArgumentException("A path that leads to many values is found alone.", nameof(paths));
            Node node = _root;
            node.Under.Add(i);
            foreach (var (name, index) in paths[i].Steps)
            {
                Node? next = name is not null ? node.Names.Find(n => n.Name.AsSpan().SequenceEqual(name)).Next : node.Items.Find(n => n.Index == index).Next;
                if (next is null)
                {
                    next = new();
                    if (name is not null) node.Names.Add((name, next));
                    else node.Items.Add((index, next));
                    node.CountsBack |= name is null && index < 0;
                }
                next.Under.Add(i);
                node = next;
            }
            node.Ends.Add(i);
        }
    }

    public int Count { get; }

    /// <summary>Finds the value of each path in <paramref name="text"/> (valid UTF-8), which is checked to its end: false where it is no JSON.</summary>
    public bool TryFind(ReadOnlySpan<byte> text, Span<JsonFound> found)
    {
        found.Clear();
        int end = Walk(text, JsonScan.White(text, 0), _root, 0, found);
        return end >= 0 && JsonScan.White(text, end) == text.Length;
    }

    // The value at p, `depth` levels deep, which `node` tells what to find in: the place behind it, -1 where it is none.
    private static int Walk(ReadOnlySpan<byte> text, int p, Node node, int depth, Span<JsonFound> found)
    {
        byte c = JsonScan.At(text, p);
        int end, items = 0;
        bool escaped = false;
        if (c == '{' && node.Names.Count > 0) end = Members(text, p, node, depth, found);
        else if (c == '[' && node.Items.Count > 0) end = Items(text, p, node, depth, found, out items);
        else if (c == '"') end = JsonScan.String(text, p, out escaped);
        else end = c == '[' ? JsonScan.Nested(text, p, depth, out items) : JsonScan.Value(text, p, depth);
        if (end >= 0 && node.Ends.Count > 0)
        {
            JsonFound value = c == '"' ? new(JsonKind.String, p + 1, end - p - 2, escaped) : new(JsonScan.KindOf(c), p, end - p, false, items);
            foreach (int path in node.Ends) found[path] = value;
        }
        return end;
    }

    private static int Members(ReadOnlySpan<byte> text, int p, Node node, int depth, Span<JsonFound> found)
    {
        p = JsonScan.White(text, p + 1);
        if (JsonScan.At(text, p) == '}') return p + 1;
        while (true)
        {
            int value = JsonScan.Name(text, p, out ReadOnlySpan<byte> name, out bool escaped);
            if (value < 0) return -1;
            Node? next = null;
            foreach (var (wanted, to) in node.Names)
            {
                if (escaped ? !JsonStrings.UnescapesTo(name, wanted) : !name.SequenceEqual(wanted)) continue;
                next = to;
                break;
            }
            if (next is null) p = JsonScan.Value(text, value, depth + 1);
            else
            {
                // (Of members of one name the last counts.)
                foreach (int path in next.Under) found[path] = default;
                p = Walk(text, value, next, depth + 1, found);
            }
            if (p < 0) return -1;
            p = JsonScan.White(text, p);
            byte c = JsonScan.At(text, p);
            if (c == '}') return p + 1;
            if (c != ',') return -1;
            p = JsonScan.White(text, p + 1);
        }
    }

    private static int Items(ReadOnlySpan<byte> text, int p, Node node, int depth, Span<JsonFound> found, out int items)
    {
        int count = 0;
        items = 0;
        if (node.CountsBack && JsonScan.Nested(text, p, depth, out count) < 0) return -1;
        p = JsonScan.White(text, p + 1);
        if (JsonScan.At(text, p) == ']') return p + 1;
        for (int i = 0; ; i++)
        {
            int end = -1;
            // (An item may be asked for from either end.)
            foreach (var (index, next) in node.Items)
            {
                if (index == i || index + count == i && index < 0) end = Walk(text, p, next, depth + 1, found);
            }
            p = end >= 0 ? end : JsonScan.Value(text, p, depth + 1);
            if (p < 0) return -1;
            p = JsonScan.White(text, p);
            byte c = JsonScan.At(text, p);
            items = i + 1;
            if (c == ']') return p + 1;
            if (c != ',') return -1;
            p = JsonScan.White(text, p + 1);
        }
    }
}
