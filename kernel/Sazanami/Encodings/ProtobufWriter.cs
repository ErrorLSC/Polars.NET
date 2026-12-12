using System.Buffers.Binary;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Encodings;

/// <summary>
/// Writes the Protocol Buffers wire format into native memory, field by field (the counterpart of
/// <see cref="ProtobufReader"/>): each method writes one field, its tag first. A nested message is written between
/// <see cref="Begin"/> and <see cref="End"/>: its length is unknown until it ends, so <see cref="Begin"/> leaves room for
/// the longest length a message may have and <see cref="End"/> writes the length there and moves the message's bytes
/// back over the room left (messages of metadata are small: the move costs little). Nothing is allocated on the
/// managed heap.
/// </summary>
/// <param name="output">Where the fields go (appended).</param>
internal readonly struct ProtobufWriter(NativeBufferWriter output)
{
    // The room a nested message's length is given at its start: a length of up to 2^35 - 1.
    private const int LengthRoom = 5;

    /// <summary>The bytes written so far.</summary>
    public int Written => output.WrittenCount;

    /// <summary>A varint field (uint32, uint64, int64, bool and enum fields; a negative int32 as its 64-bit two's complement).</summary>
    public void Varint(int field, ulong value)
    {
        Span<byte> span = output.GetSpan(2 * Encodings.Varint.MaxLength);
        int n = Encodings.Varint.Write(span, Tag(field, ProtobufWireType.Varint));
        output.Advance(n + Encodings.Varint.Write(span[n..], value));
    }

    /// <summary>An int32 or int64 field (a negative value written in 10 bytes, as the reference implementations write it).</summary>
    public void Int64(int field, long value) => Varint(field, (ulong)value);

    /// <summary>A sint32 or sint64 field (zigzag-encoded).</summary>
    public void SInt64(int field, long value) => Varint(field, Encodings.Varint.ToZigZag(value));

    /// <summary>A bool field.</summary>
    public void Bool(int field, bool value) => Varint(field, value ? 1UL : 0UL);

    /// <summary>A fixed64, sfixed64 or double field's bits.</summary>
    public void Fixed64(int field, ulong bits)
    {
        Span<byte> span = output.GetSpan(Encodings.Varint.MaxLength + 8);
        int n = Encodings.Varint.Write(span, Tag(field, ProtobufWireType.Fixed64));
        BinaryPrimitives.WriteUInt64LittleEndian(span[n..], bits);
        output.Advance(n + 8);
    }

    /// <summary>A fixed32, sfixed32 or float field's bits.</summary>
    public void Fixed32(int field, uint bits)
    {
        Span<byte> span = output.GetSpan(Encodings.Varint.MaxLength + 4);
        int n = Encodings.Varint.Write(span, Tag(field, ProtobufWireType.Fixed32));
        BinaryPrimitives.WriteUInt32LittleEndian(span[n..], bits);
        output.Advance(n + 4);
    }

    /// <summary>A double field.</summary>
    public void Double(int field, double value) => Fixed64(field, BitConverter.DoubleToUInt64Bits(value));

    /// <summary>A bytes field (or a string's UTF-8 bytes, or a message encoded before).</summary>
    public void Bytes(int field, ReadOnlySpan<byte> value)
    {
        Span<byte> span = output.GetSpan(2 * Encodings.Varint.MaxLength + value.Length);
        int n = Encodings.Varint.Write(span, Tag(field, ProtobufWireType.LengthDelimited));
        n += Encodings.Varint.Write(span[n..], (ulong)value.Length);
        value.CopyTo(span[n..]);
        output.Advance(n + value.Length);
    }

    /// <summary>A string field (UTF-8).</summary>
    public void String(int field, ReadOnlySpan<char> value)
    {
        int token = Begin(field);
        output.WriteUtf8(value);
        End(token);
    }

    /// <summary>A packed repeated varint field (uint32, uint64, int64, bool and enum values); nothing when <paramref name="values"/> is empty.</summary>
    public void Packed(int field, ReadOnlySpan<ulong> values)
    {
        if (values.IsEmpty) return;
        int token = Begin(field);
        foreach (ulong value in values) output.Advance(Encodings.Varint.Write(output.GetSpan(Encodings.Varint.MaxLength), value));
        End(token);
    }

    /// <summary>
    /// A packed repeated varint field of 32-bit values (uint32 and enum values; a negative int32 as its 64-bit two's
    /// complement, as <see cref="Varint"/> writes it); nothing when <paramref name="values"/> is empty.
    /// </summary>
    public void Packed(int field, ReadOnlySpan<int> values)
    {
        if (values.IsEmpty) return;
        int token = Begin(field);
        foreach (int value in values) output.Advance(Encodings.Varint.Write(output.GetSpan(Encodings.Varint.MaxLength), (ulong)(long)value));
        End(token);
    }

    /// <summary>
    /// Starts a nested message (or any length-delimited field written piece by piece) as field <paramref name="field"/>;
    /// returns the token to end it with. Messages nest: the inner one ends first.
    /// </summary>
    public int Begin(int field)
    {
        output.Advance(Encodings.Varint.Write(output.GetSpan(Encodings.Varint.MaxLength), Tag(field, ProtobufWireType.LengthDelimited)));
        int token = output.WrittenCount;
        output.GetSpan(LengthRoom);
        output.Advance(LengthRoom);
        return token;
    }

    /// <summary>Ends the message <see cref="Begin"/> started: its length written, its bytes moved up to it.</summary>
    public void End(int token)
    {
        Span<byte> written = output.Written;
        int start = token + LengthRoom, length = written.Length - start;
        if ((uint)token > (uint)written.Length - LengthRoom) throw new InvalidOperationException("The message ended was not begun here.");
        // Into the room alone: given 8 bytes, Write stores 8 at once, over the start of the message.
        int n = Encodings.Varint.Write(written.Slice(token, LengthRoom), (ulong)length);
        if (n == LengthRoom) return;
        written.Slice(start, length).CopyTo(written[(token + n)..]);
        output.Unwrite(LengthRoom - n);
    }

    private static ulong Tag(int field, ProtobufWireType wireType)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(field);
        return (ulong)field << 3 | (ulong)wireType;
    }
}
