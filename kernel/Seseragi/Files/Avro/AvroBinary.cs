using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Encodings;

namespace Kaminari.Seseragi.Files.Avro;

/// <summary>The input is not valid Avro (a corrupt or truncated file, or a value outside the schema).</summary>
public sealed class AvroFormatException(string message, Exception? inner = null) : FormatException(message, inner);

/// <summary>Reads the Avro binary encoding from a span. All reads are bounds-checked; malformed input throws
/// <see cref="AvroFormatException"/>.</summary>
internal ref struct AvroSpanReader(ReadOnlySpan<byte> data)
{
    private readonly ReadOnlySpan<byte> _data = data;

    public int Position { readonly get; private set; }
    public readonly int Remaining => _data.Length - Position;
    public readonly bool IsAtEnd => Position >= _data.Length;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long ReadLong()
    {
        (ulong value, int end) = Varint.Read(_data, Position);
        if (end < 0) throw BadVarint();
        Position = end;
        return Varint.ZigZag(value);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private readonly AvroFormatException BadVarint() => Varint.EndsInside(_data, Position) ? Truncated()
        : new AvroFormatException("An Avro varint is longer than 10 bytes, or holds more than 64 bits.");

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int ReadInt()
    {
        long v = ReadLong();
        if (v != (int)v) throw new AvroFormatException($"Avro int value {v} is out of the 32-bit range.");
        return (int)v;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool ReadBoolean()
    {
        if ((uint)Position >= (uint)_data.Length) throw Truncated();
        return _data[Position++] switch
        {
            0 => false,
            1 => true,
            var b => throw new AvroFormatException($"Invalid Avro boolean byte 0x{b:X2}."),
        };
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public float ReadFloat() => BinaryPrimitives.ReadSingleLittleEndian(ReadFixed(4));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public double ReadDouble() => BinaryPrimitives.ReadDoubleLittleEndian(ReadFixed(8));

    /// <summary>Reads a length-prefixed <c>bytes</c> or <c>string</c> value without copying.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ReadOnlySpan<byte> ReadBytes()
    {
        long length = ReadLong();
        if ((ulong)length > (ulong)Remaining)
            throw length < 0
                ? new AvroFormatException($"Negative Avro bytes length {length}.")
                : Truncated();
        var span = _data.Slice(Position, (int)length);
        Position += (int)length;
        return span;
    }

    /// <summary>Reads a <c>string</c> value and checks that it is well-formed UTF-8.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ReadOnlySpan<byte> ReadUtf8()
    {
        var bytes = ReadBytes();
        if (!System.Text.Unicode.Utf8.IsValid(bytes)) ThrowInvalidUtf8();
        return bytes;
    }

    private static void ThrowInvalidUtf8() => throw new AvroFormatException("An Avro string is not valid UTF-8.");

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ReadOnlySpan<byte> ReadFixed(int size)
    {
        if ((uint)size > (uint)Remaining) throw Truncated();
        var span = _data.Slice(Position, size);
        Position += size;
        return span;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Skip(long bytes)
    {
        if ((ulong)bytes > (ulong)Remaining)
            throw bytes < 0 ? new AvroFormatException($"Negative Avro skip length {bytes}.") : Truncated();
        Position += (int)bytes;
    }

    public void SkipBytes() => Skip(ReadLong());

    /// <summary>Reads an array or map block count. A negative count is followed by the block's byte size,
    /// which is consumed here; the absolute count is returned.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public long ReadBlockCount()
    {
        long count = ReadLong();
        if (count < 0)
        {
            if (count == long.MinValue) throw new AvroFormatException("Invalid Avro block count.");
            long size = ReadLong();
            if (size < 0) throw new AvroFormatException($"Negative Avro block size {size}.");
            count = -count;
        }
        return count;
    }

    /// <summary>Like <see cref="ReadBlockCount"/>, but when the writer recorded the block's byte size the
    /// whole block is skipped at once and 0 items are returned for it (<paramref name="skipped"/> is true).</summary>
    public long ReadBlockCountForSkip(out bool skipped)
    {
        long count = ReadLong();
        skipped = false;
        if (count < 0)
        {
            if (count == long.MinValue) throw new AvroFormatException("Invalid Avro block count.");
            Skip(ReadLong());
            skipped = true;
            return 0;
        }
        return count;
    }

    /// <summary>The message of <see cref="Truncated"/>.</summary>
    internal const string TruncatedMessage = "Unexpected end of Avro data.";

    internal static AvroFormatException Truncated() => new(TruncatedMessage);
}

/// <summary>Encodes Avro binary values into a growable native buffer.</summary>
internal sealed class AvroBufferWriter(int initialCapacity = 64 * 1024) : IDisposable
{
    private readonly NativeByteBuffer _buffer = new(initialCapacity);
    public int Length { get; private set; }
    public ReadOnlySpan<byte> WrittenSpan => _buffer.Span[..Length];
    public ReadOnlyMemory<byte> WrittenMemory => _buffer.Memory[..Length];

    public void Clear() => Length = 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Span<byte> GetSpan(int size)
    {
        if (_buffer.Capacity - Length < size) Grow(size);
        return _buffer.Span[Length..];
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Grow(int size)
    {
        if ((long)Length + size > Array.MaxLength) throw new InvalidOperationException("An Avro block exceeds 2 GB.");
        _buffer.EnsureCapacity((long)Length + size);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteLong(long value) => Length += Varint.Write(GetSpan(Varint.MaxLength), Varint.ToZigZag(value));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteBoolean(bool value)
    {
        GetSpan(1)[0] = value ? (byte)1 : (byte)0;
        Length++;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteFloat(float value)
    {
        BinaryPrimitives.WriteSingleLittleEndian(GetSpan(4), value);
        Length += 4;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteDouble(double value)
    {
        BinaryPrimitives.WriteDoubleLittleEndian(GetSpan(8), value);
        Length += 8;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteBytes(ReadOnlySpan<byte> value)
    {
        WriteLong(value.Length);
        WriteFixed(value);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteFixed(ReadOnlySpan<byte> value)
    {
        value.CopyTo(GetSpan(value.Length));
        Length += value.Length;
    }

    /// <summary>A fixed of <paramref name="length"/> bytes, written: the span to fill them in (before the next write).</summary>
    public Span<byte> WriteFixed(int length)
    {
        Span<byte> span = GetSpan(length)[..length];
        Length += length;
        return span;
    }

    public void Dispose()
    {
        _buffer.Release();
        Length = 0;
    }
}
