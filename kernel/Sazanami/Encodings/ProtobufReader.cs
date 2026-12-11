using System.Buffers.Binary;
using System.Runtime.CompilerServices;

namespace Kaminari.Sazanami.Encodings;

/// <summary>The wire type of a Protocol Buffers field (the low 3 bits of its tag).</summary>
internal enum ProtobufWireType
{
    Varint = 0,
    Fixed64 = 1,
    LengthDelimited = 2,
    StartGroup = 3,
    EndGroup = 4,
    Fixed32 = 5,
}

/// <summary>
/// Reads the Protocol Buffers wire format from a span, field by field, without allocating: a message is walked with
/// <see cref="TryNext"/>, each field's value read by the method of its wire type, nested messages and packed repeated
/// fields as spans read by readers of their own. Fields the caller does not know are skipped with <see cref="Skip"/>.
/// Every read is bounds-checked; malformed input throws <see cref="InvalidDataException"/>. Groups (deprecated
/// since proto2) are skipped whole.
/// </summary>
internal ref struct ProtobufReader(ReadOnlySpan<byte> data)
{
    private readonly ReadOnlySpan<byte> _data = data;
    private int _position;

    /// <summary>Whether the message has been read to its end.</summary>
    public readonly bool End => _position >= _data.Length;

    /// <summary>The bytes of the message read so far (where a span <see cref="ReadBytes"/> gave ends, read just after it).</summary>
    public readonly int Position => _position;

    /// <summary>
    /// Reads the next field's tag: its number and wire type; false at the end of the message.
    /// </summary>
    public bool TryNext(out int field, out ProtobufWireType wireType)
    {
        if (End)
        {
            field = 0;
            wireType = 0;
            return false;
        }
        ulong tag = ReadVarint();
        field = (int)(tag >> 3);
        wireType = (ProtobufWireType)(tag & 7);
        if (field == 0 || tag >> 3 > int.MaxValue || (int)wireType > 5) throw Damaged($"field tag {tag}");
        return true;
    }

    /// <summary>A varint field's value (uint32, uint64, int64, bool and enum fields).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ulong ReadVarint()
    {
        (ulong value, int end) = Varint.Read(_data, _position);
        if (end < 0) throw Damaged("varint");
        _position = end;
        return value;
    }

    /// <summary>A sint32 or sint64 field's value (zigzag-encoded).</summary>
    public long ReadSInt64() => Varint.ZigZag(ReadVarint());

    /// <summary>An int32 field's value (negative values are written as 64-bit two's complement).</summary>
    public int ReadInt32() => (int)ReadVarint();

    /// <summary>A uint32 field's value: the varint's low 32 bits, as the reference implementations read it.</summary>
    public uint ReadUInt32() => (uint)ReadVarint();

    /// <summary>A fixed64, sfixed64 or double field's bits.</summary>
    public ulong ReadFixed64() => BinaryPrimitives.ReadUInt64LittleEndian(Take(8));

    /// <summary>A fixed32, sfixed32 or float field's bits.</summary>
    public uint ReadFixed32() => BinaryPrimitives.ReadUInt32LittleEndian(Take(4));

    /// <summary>A double field's value.</summary>
    public double ReadDouble() => BitConverter.UInt64BitsToDouble(ReadFixed64());

    /// <summary>A length-delimited field's bytes (a string, bytes, a nested message, a packed repeated field), as a view of the input.</summary>
    public ReadOnlySpan<byte> ReadBytes()
    {
        ulong length = ReadVarint();
        if (length > (ulong)(_data.Length - _position)) throw Damaged("length past the end of the message");
        return Take((int)length);
    }

    /// <summary>Skips the value of a field of <paramref name="wireType"/>.</summary>
    public void Skip(ProtobufWireType wireType)
    {
        switch (wireType)
        {
            case ProtobufWireType.Varint:
                ReadVarint();
                break;
            case ProtobufWireType.Fixed64:
                Take(8);
                break;
            case ProtobufWireType.LengthDelimited:
                ReadBytes();
                break;
            case ProtobufWireType.Fixed32:
                Take(4);
                break;
            case ProtobufWireType.StartGroup:
                SkipGroup();
                break;
            default:
                throw Damaged("end of a group without its start");
        }
    }

    private void SkipGroup()
    {
        for (int depth = 1; depth > 0;)
        {
            if (!TryNext(out _, out var wireType)) throw Damaged("group without its end");
            if (wireType == ProtobufWireType.StartGroup) depth++;
            else if (wireType == ProtobufWireType.EndGroup) depth--;
            else Skip(wireType);
        }
    }

    private ReadOnlySpan<byte> Take(int length)
    {
        if (length > _data.Length - _position) throw Damaged("value past the end of the message");
        ReadOnlySpan<byte> slice = _data.Slice(_position, length);
        _position += length;
        return slice;
    }

    private readonly InvalidDataException Damaged(string what) =>
        new($"Damaged Protocol Buffers message: {what} at byte {_position} of {_data.Length}.");
}
