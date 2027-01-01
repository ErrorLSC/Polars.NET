using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Json;

/// <summary>
/// What values a JSON text has, as a JSON text of the types SQL reads them in: <c>{"a":"UBIGINT","b":["VARCHAR"]}</c>. An array's items are of one type: numbers meet in the one that holds
/// them, objects in one with the members of all, a null in the other's, and values of two kinds in JSON.
/// </summary>
internal sealed class JsonShapes : IDisposable
{
    /// <summary>The members up to which those of an object are looked through one by one.</summary>
    private const int Few = 8;

    private enum Kind : byte { Null, Boolean, Text, Unsigned, Negative, Whole, Floating, Array, Object, Mixed }

    // A type: of an array's items, or of each member (its first and its last, and behind each the next); the name a member has on the tape.
    private record struct Shape(Kind Kind, int Name, int First, int Last, int Next, int Count);

    private readonly NativeArray<Shape> _shapes = new(16);
    private readonly JsonNames _names = new();
    private int _count;

    /// <summary>Writes those of the one value on <paramref name="tape"/>.</summary>
    public void Write(JsonTape tape, ref TextOut o)
    {
        _count = 0;
        _names.Clear();
        Meet(New(-1), 0, tape);
        Write(0, tape, ref o);
    }

    private int New(int name)
    {
        _shapes.Grow(_count + 1, _count);
        _shapes.At(_count) = new(Kind.Null, name, -1, -1, -1, 0);
        return _count++;
    }

    // The type at `shape` as one of the value at `node` too.
    private void Meet(int shape, int node, JsonTape tape)
    {
        JsonNode value = tape[node];
        Kind had = _shapes.At(shape).Kind, kind = value.Kind switch
        {
            JsonKind.Null => Kind.Null,
            JsonKind.True or JsonKind.False => Kind.Boolean,
            JsonKind.String => Kind.Text,
            JsonKind.Array => Kind.Array,
            JsonKind.Object => Kind.Object,
            _ => JsonScan.NumberOf(tape.TextOf(node)) switch { JsonNumber.Unsigned => Kind.Unsigned, JsonNumber.Negative => Kind.Negative, _ => Kind.Floating },
        };
        if (kind == Kind.Null || had == Kind.Mixed) return;
        _shapes.At(shape).Kind = had == Kind.Null || had == kind ? kind
            : had is Kind.Unsigned or Kind.Negative or Kind.Whole or Kind.Floating && kind is Kind.Unsigned or Kind.Negative or Kind.Floating ? (had == Kind.Floating || kind == Kind.Floating ? Kind.Floating : Kind.Whole)
            : Kind.Mixed;
        if (_shapes.At(shape).Kind == Kind.Array)
        {
            if (_shapes.At(shape).First < 0)
            {
                int items = New(-1);
                _shapes.At(shape).First = items;
            }
            for (int m = node + 1; m < value.Next; m = tape[m].Next) Meet(_shapes.At(shape).First, m, tape);
        }
        else if (_shapes.At(shape).Kind == Kind.Object)
        {
            // Objects that follow one another have their members in one order, mostly: the one behind the last found is looked at first.
            int likely = _shapes.At(shape).First;
            for (int m = node + 1; m < value.Next; m = tape[m + 1].Next)
            {
                int member = likely >= 0 && tape.TextOf(_shapes.At(likely).Name).SequenceEqual(tape.TextOf(m)) ? likely : Member(shape, m, tape);
                likely = _shapes.At(member).Next;
                Meet(member, m + 1, tape);
            }
        }
    }

    // The type of the member named at `name`, a new one where there is none.
    private int Member(int shape, int name, JsonTape tape)
    {
        ReadOnlySpan<byte> written = tape.TextOf(name);
        if (_shapes.At(shape).Count > Few)
        {
            if (_names.Find(shape, written, tape) is >= 0 and var known) return known;
        }
        else
        {
            for (int m = _shapes.At(shape).First; m >= 0; m = _shapes.At(m).Next)
            {
                if (tape.TextOf(_shapes.At(m).Name).SequenceEqual(written)) return m;
            }
        }
        int made = New(name);
        ref Shape around = ref _shapes.At(shape);
        if (around.Last < 0) around.First = made;
        else _shapes.At(around.Last).Next = made;
        around.Last = made;
        around.Count++;
        if (around.Count == Few + 1)
        {
            for (int m = around.First; m >= 0; m = _shapes.At(m).Next) _names.Set(shape, tape.TextOf(_shapes.At(m).Name), _shapes.At(m).Name, m, tape);
        }
        else if (around.Count > Few) _names.Set(shape, written, name, made, tape);
        return made;
    }

    private void Write(int shape, JsonTape tape, ref TextOut o)
    {
        Shape type = _shapes.At(shape);
        switch (type.Kind)
        {
            case Kind.Array:
                o.Byte((byte)'[');
                Write(type.First, tape, ref o);
                o.Byte((byte)']');
                break;
            case Kind.Object when type.Count > 0:
                o.Byte((byte)'{');
                for (int m = type.First; m >= 0; m = _shapes.At(m).Next)
                {
                    if (m != type.First) o.Byte((byte)',');
                    o.Bytes(tape.TextOf(_shapes.At(m).Name));
                    o.Byte((byte)':');
                    Write(m, tape, ref o);
                }
                o.Byte((byte)'}');
                break;
            default:
                o.Bytes(type.Kind switch
                {
                    Kind.Null => "\"NULL\""u8,
                    Kind.Boolean => "\"BOOLEAN\""u8,
                    Kind.Text => "\"VARCHAR\""u8,
                    Kind.Unsigned => "\"UBIGINT\""u8,
                    Kind.Negative => "\"BIGINT\""u8,
                    Kind.Whole => "\"HUGEINT\""u8,
                    Kind.Floating => "\"DOUBLE\""u8,
                    _ => "\"JSON\""u8, // values of two kinds, and an object without members
                });
                break;
        }
    }

    public void Dispose()
    {
        _shapes.Dispose();
        _names.Dispose();
    }
}
