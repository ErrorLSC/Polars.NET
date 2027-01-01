using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Sazanami.Json;

/// <summary>A value on a <see cref="JsonTape"/>, or the name of a member before its value (<paramref name="IsName"/>).</summary>
/// <param name="Kind">What it is; a name is a string.</param>
/// <param name="IsName">Whether it is a name.</param>
/// <param name="Start">Where its text starts in <see cref="JsonTape.Text"/>, a string's at its quote.</param>
/// <param name="Length">The bytes of its text.</param>
/// <param name="Next">The place on the tape behind it and all it holds.</param>
/// <param name="Count">The items or members it holds.</param>
internal record struct JsonNode(JsonKind Kind, bool IsName, int Start, int Length, int Next, int Count)
{
    /// <summary>Whether the members of an object are in the table they are looked up in.</summary>
    public bool IsIndexed;
}

/// <summary>
/// One JSON text read whole, to be changed or compared: its values in their order, each object before its members, a name before its value, and the text itself written anew without the
/// blanks between them, its strings and numbers in the one form <see cref="JsonValueText"/> gives them. Values, and names, that are written alike are equal, and a part is copied by its bytes.
/// Used for one text after another; it holds native memory.
/// </summary>
internal sealed class JsonTape : IDisposable
{
    /// <summary>The members up to which an object is looked through one by one.</summary>
    private const int Few = 8;

    private readonly NativeBufferWriter _text = new();
    private readonly NativeArray<JsonNode> _nodes = new(64);
    private readonly JsonNames _names = new();

    /// <summary>The places on the tape.</summary>
    public int Count { get; private set; }

    /// <summary>The whole text.</summary>
    public ReadOnlySpan<byte> Text => _text.WrittenSpan;

    public ref JsonNode this[int node]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => ref _nodes.At(node);
    }

    /// <summary>The text of a value or a name.</summary>
    public ReadOnlySpan<byte> TextOf(int node) => _text.WrittenSpan.Slice(_nodes.At(node).Start, _nodes.At(node).Length);

    /// <summary>Reads <paramref name="text"/> (valid UTF-8); false where it is no JSON.</summary>
    public bool TryRead(ReadOnlySpan<byte> text)
    {
        Count = 0;
        _text.ResetWrittenCount();
        _names.Clear();
        if (!JsonScan.IsValid(text)) return false;
        TextOut o = new(_text);
        Read(text, ref o);
        o.Commit();
        return true;
    }

    // (The text is JSON: what is looked for is there.)
    private void Read(ReadOnlySpan<byte> text, ref TextOut o)
    {
        // The object or array around; the one around that is kept in its Next until it ends.
        int open = -1, p = JsonScan.White(text, 0);
        bool isName = false;
        while (true)
        {
            byte c = text[p];
            if (isName)
            {
                p = Simple(text, p, ref o, isName: true);
                o.Byte((byte)':');
                p = JsonScan.White(text, JsonScan.White(text, p) + 1);
                isName = false;
                continue;
            }
            if (open >= 0) _nodes.At(open).Count++;
            if (c is (byte)'{' or (byte)'[')
            {
                Add(new(JsonScan.KindOf(c), false, (int)o.Written, 0, open, 0));
                open = Count - 1;
                o.Byte(c);
                p = JsonScan.White(text, p + 1);
                if (text[p] is not ((byte)'}' or (byte)']'))
                {
                    isName = c == '{';
                    continue;
                }
            }
            else p = Simple(text, p, ref o, isName: false);
            // What stands behind a value: another one, or the end of those around it.
            while (true)
            {
                if (open < 0) return;
                p = JsonScan.White(text, p);
                c = text[p];
                p++;
                o.Byte(c);
                ref JsonNode around = ref _nodes.At(open);
                if (c == ',')
                {
                    isName = around.Kind == JsonKind.Object;
                    p = JsonScan.White(text, p);
                    break;
                }
                open = around.Next;
                around.Next = Count;
                around.Length = (int)o.Written - around.Start;
            }
        }
    }

    // A value that holds no other, or a name: the place behind it in the text.
    private int Simple(ReadOnlySpan<byte> text, int p, ref TextOut o, bool isName)
    {
        int start = (int)o.Written, end;
        JsonKind kind = JsonScan.KindOf(text[p]);
        if (kind == JsonKind.String)
        {
            end = JsonScan.String(text, p, out bool escaped);
            if (escaped) JsonValueText.Canonical(ref o, text[(p + 1)..(end - 1)]);
            else o.Bytes(text[p..end]);
        }
        else
        {
            end = JsonScan.Value(text, p, 0);
            if (kind == JsonKind.Number) JsonValueText.Number(ref o, text[p..end]);
            else o.Bytes(text[p..end]);
        }
        Add(new(kind, isName, start, (int)o.Written - start, Count + 1, 0));
        return end;
    }

    private void Add(in JsonNode node)
    {
        _nodes.Grow(Count + 1, Count);
        _nodes.At(Count++) = node;
    }

    /// <summary>The value of the member of <paramref name="node"/>, an object, whose name is written as <paramref name="name"/> (in quotes): of several the last; -1 where there is none.</summary>
    public int Find(int node, ReadOnlySpan<byte> name)
    {
        ref JsonNode around = ref _nodes.At(node);
        if (around.Count > Few)
        {
            if (!around.IsIndexed)
            {
                for (int m = node + 1; m < around.Next; m = _nodes.At(m + 1).Next) _names.Set(node, TextOf(m), m, m + 1, this);
                around.IsIndexed = true;
            }
            return _names.Find(node, name, this);
        }
        int found = -1;
        for (int m = node + 1; m < around.Next; m = _nodes.At(m + 1).Next)
        {
            if (TextOf(m).SequenceEqual(name)) found = m + 1;
        }
        return found;
    }

    /// <summary>The place of the value at <paramref name="path"/>, one that leads to one value: -1 where there is none.</summary>
    public int At(JsonPath path)
    {
        int node = 0;
        foreach ((byte[]? name, int index) in path.Written)
        {
            JsonNode value = _nodes.At(node);
            if (name is not null) node = value.Kind == JsonKind.Object ? Find(node, name) : -1;
            else
            {
                int item = index < 0 ? value.Count + index : index;
                if (value.Kind != JsonKind.Array || (uint)item >= (uint)value.Count) return -1;
                node++;
                for (; item > 0; item--) node = _nodes.At(node).Next;
            }
            if (node < 0) return -1;
        }
        return node;
    }

    public void Dispose()
    {
        _text.Dispose();
        _nodes.Dispose();
        _names.Dispose();
    }
}

/// <summary>A table of names, each within something that has a number: what was last set for it. The names stand on a <see cref="JsonTape"/>.</summary>
internal sealed class JsonNames : IDisposable
{
    private readonly record struct Slot(uint Hash, int Owner, int Name, int Value);

    private NativeArray<Slot>? _slots;
    private int _count, _mask;

    /// <summary>Forgets all names.</summary>
    public void Clear()
    {
        // (A table that one great text made is not cleared for every small one behind it.)
        if (_mask >= 1024 && _count < _mask / 16)
        {
            _slots!.Dispose();
            (_slots, _mask) = (null, 0);
        }
        else if (_count > 0) _slots!.AsSpan(0, _mask + 1).Clear();
        _count = 0;
    }

    /// <summary>The value of <paramref name="name"/> within <paramref name="owner"/>; -1 where there is none.</summary>
    public int Find(int owner, ReadOnlySpan<byte> name, JsonTape tape) => _count == 0 ? -1 : At(owner, name, HashOf(owner, name), tape) is { Hash: not 0 } slot ? slot.Value : -1;

    /// <summary>Sets it; the name stands at <paramref name="node"/>.</summary>
    public void Set(int owner, ReadOnlySpan<byte> name, int node, int value, JsonTape tape)
    {
        if (_slots is null || 2 * (_count + 1) > _mask + 1) Enlarge();
        uint hash = HashOf(owner, name);
        ref Slot slot = ref At(owner, name, hash, tape);
        if (slot.Hash == 0) _count++;
        slot = new(hash, owner, node, value);
    }

    // (0 is a slot that is free.)
    private static uint HashOf(int owner, ReadOnlySpan<byte> name) => (uint)ByteHash.Of(name) * 31 + (uint)owner * 0x9E3779B9 | 1;

    private ref Slot At(int owner, ReadOnlySpan<byte> name, uint hash, JsonTape tape)
    {
        for (int i = (int)(hash >> 1) & _mask; ; i = i + 1 & _mask)
        {
            ref Slot slot = ref _slots!.At(i);
            if (slot.Hash == 0 || slot.Hash == hash && slot.Owner == owner && tape.TextOf(slot.Name).SequenceEqual(name)) return ref slot;
        }
    }

    private void Enlarge()
    {
        NativeArray<Slot>? before = _slots;
        int had = _slots is null ? 0 : _mask + 1, size = Math.Max(64, 2 * had);
        _slots = new(size);
        _slots.AsSpan(0, size).Clear();
        _mask = size - 1;
        for (int k = 0; k < had; k++)
        {
            if (before!.At(k) is not { Hash: not 0 } slot) continue;
            int i = (int)(slot.Hash >> 1) & _mask;
            while (_slots.At(i).Hash != 0) i = i + 1 & _mask;
            _slots.At(i) = slot;
        }
        before?.Dispose();
    }

    public void Dispose() => _slots?.Dispose();
}
