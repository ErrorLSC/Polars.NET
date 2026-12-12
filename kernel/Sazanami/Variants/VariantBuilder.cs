using System.Buffers;
using System.Buffers.Binary;
using System.Text;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// Writes values in the Parquet Variant binary encoding into native memory, against metadata the caller holds (field
/// names by id): primitives, encoded values copied as they are, and objects and arrays of them, depth first. An
/// object's fields come in any order; closing it lists them in the order of their names, as the encoding requires
/// (the values stay where they were written). <see cref="Written"/> holds the value; <see cref="Clear"/> starts the
/// next one. Not thread-safe; reused, it allocates nothing once its buffers have grown.
/// </summary>
/// <example>
/// <code>
/// using var builder = new VariantBuilder();
/// int obj = builder.BeginObject();
/// builder.Field(1); builder.Int64(42);
/// builder.Field(0); builder.String("Tokyo"u8);
/// builder.EndObject(obj, new VariantMetadata(metadata)); // {"city": "Tokyo", "count": 42} with names ["city", "count"]
/// </code>
/// </example>
public sealed class VariantBuilder : IDisposable
{
    private const int NoField = -1;

    private readonly NativeByteBuffer _buffer = new(256, pooled: true);
    private readonly NativeArray<Entry> _entries = new(16);
    private readonly NativeArray<Frame> _frames = new(8);
    private readonly NativeArray<int> _order = new(16);
    private int _length, _entryCount, _depth, _pendingField = NoField;

    private readonly record struct Entry(int Id, int Start);

    private readonly record struct Frame(bool IsObject, int ValuesStart, int FirstEntry);

    /// <summary>The bytes written since the last <see cref="Clear"/>.</summary>
    public ReadOnlySpan<byte> Written => _buffer.Span[.._length];

    /// <summary>Forgets what was written (and any container left open).</summary>
    public void Clear()
    {
        _length = _entryCount = _depth = 0;
        _pendingField = NoField;
    }

    /// <summary>Returns the buffers to the pool.</summary>
    public void Dispose()
    {
        _buffer.Release();
        _entries.Dispose();
        _frames.Dispose();
        _order.Dispose();
    }

    // ---- primitives -----------------------------------------------------------------------------------------------

    /// <summary>Writes null.</summary>
    public void Null() => Primitive(0, 0);

    /// <summary>Writes a boolean.</summary>
    public void Boolean(bool value) => Primitive(value ? 1 : 2, 0);

    /// <summary>Writes an 8-bit integer.</summary>
    public void Int8(sbyte value) => Primitive(3, 1)[0] = (byte)value;

    /// <summary>Writes a 16-bit integer.</summary>
    public void Int16(short value) => BinaryPrimitives.WriteInt16LittleEndian(Primitive(4, 2), value);

    /// <summary>Writes a 32-bit integer.</summary>
    public void Int32(int value) => BinaryPrimitives.WriteInt32LittleEndian(Primitive(5, 4), value);

    /// <summary>Writes a 64-bit integer.</summary>
    public void Int64(long value) => BinaryPrimitives.WriteInt64LittleEndian(Primitive(6, 8), value);

    /// <summary>Writes a double.</summary>
    public void Double(double value) => BinaryPrimitives.WriteDoubleLittleEndian(Primitive(7, 8), value);

    /// <summary>Writes a float.</summary>
    public void Float(float value) => BinaryPrimitives.WriteSingleLittleEndian(Primitive(14, 4), value);

    /// <summary>Writes a decimal of up to 9 digits (<paramref name="scale"/> 0 to 9).</summary>
    public void Decimal4(int unscaled, int scale)
    {
        Span<byte> data = Primitive(8, 5);
        data[0] = Scale(scale, 9);
        BinaryPrimitives.WriteInt32LittleEndian(data[1..], unscaled);
    }

    /// <summary>Writes a decimal of up to 18 digits (<paramref name="scale"/> 0 to 18).</summary>
    public void Decimal8(long unscaled, int scale)
    {
        Span<byte> data = Primitive(9, 9);
        data[0] = Scale(scale, 18);
        BinaryPrimitives.WriteInt64LittleEndian(data[1..], unscaled);
    }

    /// <summary>Writes a decimal of up to 38 digits (<paramref name="scale"/> 0 to 38).</summary>
    public void Decimal16(Int128 unscaled, int scale)
    {
        Span<byte> data = Primitive(10, 17);
        data[0] = Scale(scale, 38);
        BinaryPrimitives.WriteInt128LittleEndian(data[1..], unscaled);
    }

    /// <summary>Writes a date, as days since 1970-01-01.</summary>
    public void Date(int days) => BinaryPrimitives.WriteInt32LittleEndian(Primitive(11, 4), days);

    /// <summary>Writes an instant, as microseconds since the epoch.</summary>
    public void Timestamp(long micros) => BinaryPrimitives.WriteInt64LittleEndian(Primitive(12, 8), micros);

    /// <summary>Writes a local date and time, as microseconds since 1970-01-01 00:00.</summary>
    public void TimestampNtz(long micros) => BinaryPrimitives.WriteInt64LittleEndian(Primitive(13, 8), micros);

    /// <summary>Writes a time of day, as microseconds since midnight.</summary>
    /// <exception cref="ArgumentOutOfRangeException">The time lies outside a day.</exception>
    public void Time(long micros)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(micros);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(micros, 86_400_000_000);
        BinaryPrimitives.WriteInt64LittleEndian(Primitive(17, 8), micros);
    }

    /// <summary>Writes an instant, as nanoseconds since the epoch.</summary>
    public void TimestampNanos(long nanos) => BinaryPrimitives.WriteInt64LittleEndian(Primitive(18, 8), nanos);

    /// <summary>Writes a local date and time, as nanoseconds since 1970-01-01 00:00.</summary>
    public void TimestampNtzNanos(long nanos) => BinaryPrimitives.WriteInt64LittleEndian(Primitive(19, 8), nanos);

    /// <summary>Writes bytes.</summary>
    public void Binary(ReadOnlySpan<byte> value)
    {
        Span<byte> data = Primitive(15, 4 + value.Length);
        BinaryPrimitives.WriteInt32LittleEndian(data, value.Length);
        value.CopyTo(data[4..]);
    }

    /// <summary>Writes UTF-8 text (short strings, under 64 bytes, in one header byte).</summary>
    public void String(ReadOnlySpan<byte> utf8)
    {
        if (utf8.Length < 64)
        {
            Span<byte> data = Reserve(1 + utf8.Length);
            data[0] = (byte)(utf8.Length << 2 | 1);
            utf8.CopyTo(data[1..]);
            return;
        }
        Span<byte> text = Primitive(16, 4 + utf8.Length);
        BinaryPrimitives.WriteInt32LittleEndian(text, utf8.Length);
        utf8.CopyTo(text[4..]);
    }

    /// <summary>Writes text.</summary>
    public void String(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        int max = Encoding.UTF8.GetMaxByteCount(value.Length);
        if (max <= 256)
        {
            Span<byte> small = stackalloc byte[max];
            String(small[..Encoding.UTF8.GetBytes(value, small)]);
            return;
        }
        using var large = new NativeArray<byte>(max);
        String(large.Span[..Encoding.UTF8.GetBytes(value, large.Span)]);
    }

    /// <summary>Writes a UUID (big-endian, as RFC 4122 orders its bytes).</summary>
    public void Uuid(Guid value)
    {
        Span<byte> data = Primitive(20, 16);
        value.TryWriteBytes(data, bigEndian: true, out _);
    }

    /// <summary>Writes a value already encoded against the same metadata, as it is (it is not checked).</summary>
    public void Value(ReadOnlySpan<byte> encoded)
    {
        if (encoded.IsEmpty) throw new ArgumentException("An encoded value has at least its header.", nameof(encoded));
        encoded.CopyTo(Reserve(encoded.Length));
    }

    // ---- objects and arrays ---------------------------------------------------------------------------------------

    /// <summary>Opens an object: give each field with <see cref="Field"/>, then its value. Returns the mark <see cref="EndObject"/> takes.</summary>
    public int BeginObject() => Begin(isObject: true);

    /// <summary>Names the field whose value is written next (the id of its name in the metadata).</summary>
    /// <exception cref="InvalidOperationException">No object is open, or the previous field has no value yet.</exception>
    public void Field(int id)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(id);
        if (_depth == 0 || !_frames.Span[_depth - 1].IsObject) throw new InvalidOperationException("A field belongs to an open object.");
        if (_pendingField != NoField) throw new InvalidOperationException("The previous field has no value.");
        _pendingField = id;
    }

    /// <summary>
    /// Closes the object opened at <paramref name="mark"/>: its fields listed in the order of their names in
    /// <paramref name="metadata"/>.
    /// </summary>
    /// <exception cref="InvalidOperationException">The object is not the innermost one open, a field has no value, or two fields share a name.</exception>
    /// <exception cref="InvalidDataException">A field id names no name of the metadata.</exception>
    public void EndObject(int mark, in VariantMetadata metadata)
    {
        Frame frame = End(mark, isObject: true);
        int count = _entryCount - frame.FirstEntry;
        Span<Entry> entries = _entries.Span.Slice(frame.FirstEntry, count);
        _order.Reserve(2 * count);
        Span<int> order = _order.Span[..count], scratch = _order.Span[count..(2 * count)];
        for (int i = 0; i < count; i++) order[i] = i;
        bool sorted = metadata.IsSorted; // names in id order: fields order by id, and two of one id are two of one name
        if (!InOrder(entries, metadata, sorted)) SortByName(order, scratch, entries, metadata);
        int maxId = 0;
        for (int i = 0; i < count; i++)
        {
            int id = entries[order[i]].Id;
            maxId = Math.Max(maxId, id);
            if (i > 0 && (sorted ? id == entries[order[i - 1]].Id : metadata.Name(id).SequenceEqual(metadata.Name(entries[order[i - 1]].Id))))
                throw new InvalidOperationException($"The object has field '{Encoding.UTF8.GetString(metadata.Name(id))}' twice.");
        }
        if (count > 0) metadata.Name(maxId); // an id outside the dictionary fails here
        int idSize = Size(maxId), valuesLength = _length - frame.ValuesStart, offsetSize = Size(valuesLength);
        bool large = count > 255;
        int header = 1 + (large ? 4 : 1) + count * idSize + (count + 1) * offsetSize;
        Span<byte> head = Insert(frame.ValuesStart, header);
        head[0] = (byte)((offsetSize - 1 | (idSize - 1) << 2 | (large ? 1 : 0) << 4) << 2 | 2);
        WriteCount(head[1..], count, large);
        int ids = large ? 5 : 2, offsets = ids + count * idSize;
        for (int i = 0; i < count; i++)
        {
            Entry e = entries[order[i]];
            WriteUnsigned(head[(ids + i * idSize)..], e.Id, idSize);
            WriteUnsigned(head[(offsets + i * offsetSize)..], e.Start - frame.ValuesStart, offsetSize);
        }
        WriteUnsigned(head[(offsets + count * offsetSize)..], valuesLength, offsetSize);
        _entryCount = frame.FirstEntry;
    }

    /// <summary>Opens an array: write its elements in order. Returns the mark <see cref="EndArray"/> takes.</summary>
    public int BeginArray() => Begin(isObject: false);

    /// <summary>Closes the array opened at <paramref name="mark"/>.</summary>
    /// <exception cref="InvalidOperationException">The array is not the innermost container open.</exception>
    public void EndArray(int mark)
    {
        Frame frame = End(mark, isObject: false);
        int count = _entryCount - frame.FirstEntry;
        int valuesLength = _length - frame.ValuesStart, offsetSize = Size(valuesLength);
        bool large = count > 255;
        int header = 1 + (large ? 4 : 1) + (count + 1) * offsetSize;
        Span<byte> head = Insert(frame.ValuesStart, header);
        head[0] = (byte)((offsetSize - 1 | (large ? 1 : 0) << 2) << 2 | 3);
        WriteCount(head[1..], count, large);
        int offsets = large ? 5 : 2;
        Span<Entry> entries = _entries.Span.Slice(frame.FirstEntry, count);
        for (int i = 0; i < count; i++) WriteUnsigned(head[(offsets + i * offsetSize)..], entries[i].Start - frame.ValuesStart, offsetSize);
        WriteUnsigned(head[(offsets + count * offsetSize)..], valuesLength, offsetSize);
        _entryCount = frame.FirstEntry;
    }

    // ---- internals ------------------------------------------------------------------------------------------------

    private int Begin(bool isObject)
    {
        Enter();
        _frames.Grow(_depth + 1, keep: _depth);
        _frames.Span[_depth++] = new Frame(isObject, _length, _entryCount);
        return _depth;
    }

    private Frame End(int mark, bool isObject)
    {
        if (mark != _depth || _depth == 0 || _frames.Span[_depth - 1].IsObject != isObject)
            throw new InvalidOperationException($"The {(isObject ? "object" : "array")} to close is not the innermost container open.");
        if (_pendingField != NoField) throw new InvalidOperationException("The last field has no value.");
        return _frames.Span[--_depth];
    }

    /// <summary>Notes where a value starts inside the innermost container (a field's value under its id).</summary>
    private void Enter()
    {
        if (_depth == 0) return;
        bool isObject = _frames.Span[_depth - 1].IsObject;
        if (isObject && _pendingField == NoField) throw new InvalidOperationException("A value inside an object needs its field first.");
        _entries.Grow(_entryCount + 1, keep: _entryCount);
        _entries.Span[_entryCount++] = new Entry(isObject ? _pendingField : NoField, _length);
        _pendingField = NoField;
    }

    private Span<byte> Primitive(int type, int dataLength)
    {
        Span<byte> bytes = Reserve(1 + dataLength);
        bytes[0] = (byte)(type << 2);
        return bytes[1..];
    }

    private Span<byte> Reserve(int length)
    {
        Enter();
        return Grow(length);
    }

    private Span<byte> Grow(int length)
    {
        _buffer.EnsureCapacity((long)_length + length);
        Span<byte> span = _buffer.Span.Slice(_length, length);
        _length += length;
        return span;
    }

    /// <summary>Makes room for <paramref name="length"/> bytes at <paramref name="at"/>, moving what follows.</summary>
    private Span<byte> Insert(int at, int length)
    {
        int moved = _length - at;
        Grow(length);
        Span<byte> span = _buffer.Span;
        if (moved <= 512)
        {
            // Through a temporary on the stack: two copies that do not overlap stay in managed code (an overlapping
            // copy calls the C runtime's memmove, whose call costs more than a container's few bytes).
            Span<byte> moving = stackalloc byte[moved];
            span.Slice(at, moved).CopyTo(moving);
            moving.CopyTo(span[(at + length)..]);
        }
        else
        {
            span.Slice(at, moved).CopyTo(span[(at + length)..]); // overlapping: copied as through a temporary
        }
        return span.Slice(at, length);
    }

    private static byte Scale(int scale, int max)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(scale);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(scale, max);
        return (byte)scale;
    }

    private static int Size(int value) => value switch
    {
        <= 0xFF => 1,
        <= 0xFFFF => 2,
        <= 0xFF_FFFF => 3,
        _ => 4,
    };

    private static void WriteCount(Span<byte> at, int count, bool large)
    {
        if (large) BinaryPrimitives.WriteInt32LittleEndian(at, count);
        else at[0] = (byte)count;
    }

    private static void WriteUnsigned(Span<byte> at, int value, int size)
    {
        for (int i = 0; i < size; i++) at[i] = (byte)(value >> (8 * i));
    }

    /// <summary>
    /// Sorts entry positions by their names' UTF-8 bytes: by id when the metadata declares its names sorted, else by
    /// the names (a bottom-up merge sort: no delegate can hold the metadata).
    /// </summary>
    /// <summary>Whether the fields came in their names' order already (as a shredded object's are, mostly).</summary>
    private static bool InOrder(ReadOnlySpan<Entry> entries, in VariantMetadata metadata, bool sorted)
    {
        for (int i = 1; i < entries.Length; i++)
        {
            if (sorted ? entries[i].Id <= entries[i - 1].Id : metadata.Name(entries[i].Id).SequenceCompareTo(metadata.Name(entries[i - 1].Id)) <= 0) return false;
        }
        return true;
    }

    private static void SortByName(Span<int> order, Span<int> scratch, ReadOnlySpan<Entry> entries, in VariantMetadata metadata)
    {
        int n = order.Length;
        if (n <= 16)
        {
            // Few fields: insertion sort (stable), no passes through the scratch.
            for (int i = 1; i < n; i++)
            {
                int item = order[i], j = i - 1;
                while (j >= 0 && Before(entries[item].Id, entries[order[j]].Id, metadata))
                {
                    order[j + 1] = order[j];
                    j--;
                }
                order[j + 1] = item;
            }
            return;
        }
        for (int width = 1; width < n; width *= 2)
        {
            for (int lo = 0; lo < n; lo += 2 * width)
            {
                int mid = Math.Min(lo + width, n), hi = Math.Min(lo + 2 * width, n), a = lo, b = mid, k = lo;
                while (a < mid && b < hi) scratch[k++] = Before(entries[order[b]].Id, entries[order[a]].Id, metadata) ? order[b++] : order[a++];
                while (a < mid) scratch[k++] = order[a++];
                while (b < hi) scratch[k++] = order[b++];
            }
            scratch[..n].CopyTo(order);
        }

        static bool Before(int id, int other, in VariantMetadata metadata) =>
            metadata.IsSorted ? id < other : metadata.Name(id).SequenceCompareTo(metadata.Name(other)) < 0;
    }
}

/// <summary>Writes Variant metadata: a dictionary of field names.</summary>
public static class VariantMetadataWriter
{
    /// <summary>
    /// Writes metadata of <paramref name="names"/> (ids in their order), declared sorted when they are strictly
    /// increasing by their UTF-8 bytes (unless <paramref name="declareSorted"/> is false: Spark's parse_json never declares it).
    /// </summary>
    public static void Write(IReadOnlyList<string> names, IBufferWriter<byte> output, bool declareSorted = true)
    {
        ArgumentNullException.ThrowIfNull(names);
        ArgumentNullException.ThrowIfNull(output);
        int total = 0;
        for (int i = 0; i < names.Count; i++) total += Encoding.UTF8.GetByteCount(names[i]);
        int offsetSize = Math.Max(Size(names.Count), Size(total));
        int length = 1 + offsetSize * (names.Count + 2) + total;
        Span<byte> bytes = output.GetSpan(length)[..length];
        Write(bytes[1..], names.Count, offsetSize);
        int at = 1 + offsetSize * (names.Count + 2), offset = 0, previous = 0;
        bool sorted = declareSorted;
        for (int i = 0; i < names.Count; i++)
        {
            Write(bytes[(1 + offsetSize * (i + 1))..], offset, offsetSize);
            int written = Encoding.UTF8.GetBytes(names[i], bytes[(at + offset)..]);
            if (sorted && i > 0 && bytes.Slice(at + previous, offset - previous).SequenceCompareTo(bytes.Slice(at + offset, written)) >= 0) sorted = false;
            previous = offset;
            offset += written;
        }
        Write(bytes[(1 + offsetSize * (names.Count + 1))..], offset, offsetSize);
        bytes[0] = (byte)(1 | (sorted ? 0x10 : 0) | (offsetSize - 1) << 6);
        output.Advance(length);

        static void Write(Span<byte> at, int value, int size)
        {
            for (int i = 0; i < size; i++) at[i] = (byte)(value >> (8 * i));
        }

        static int Size(int value) => value switch
        {
            <= 0xFF => 1,
            <= 0xFFFF => 2,
            <= 0xFF_FFFF => 3,
            _ => 4,
        };
    }
}
