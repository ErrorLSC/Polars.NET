using System.Buffers.Binary;
using System.Globalization;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Variants;

/// <summary>The kinds of Variant values: the primitive types of the encoding (by their ids), objects and arrays.</summary>
public enum VariantKind : byte
{
    /// <summary>Null.</summary>
    Null,
    /// <summary>A boolean (true and false are types of their own in the encoding).</summary>
    Boolean,
    /// <summary>An 8-bit signed integer.</summary>
    Int8,
    /// <summary>A 16-bit signed integer.</summary>
    Int16,
    /// <summary>A 32-bit signed integer.</summary>
    Int32,
    /// <summary>A 64-bit signed integer.</summary>
    Int64,
    /// <summary>A 64-bit float.</summary>
    Double,
    /// <summary>A decimal of up to 9 digits.</summary>
    Decimal4,
    /// <summary>A decimal of up to 18 digits.</summary>
    Decimal8,
    /// <summary>A decimal of up to 38 digits.</summary>
    Decimal16,
    /// <summary>A date: days since 1970-01-01.</summary>
    Date,
    /// <summary>An instant: microseconds since the epoch, UTC.</summary>
    Timestamp,
    /// <summary>A local date and time: microseconds since 1970-01-01 00:00.</summary>
    TimestampNtz,
    /// <summary>A 32-bit float.</summary>
    Float,
    /// <summary>Bytes.</summary>
    Binary,
    /// <summary>UTF-8 text (a short string or a long one).</summary>
    String,
    /// <summary>A time of day without zone: microseconds since midnight.</summary>
    Time,
    /// <summary>An instant: nanoseconds since the epoch, UTC.</summary>
    TimestampNanos,
    /// <summary>A local date and time: nanoseconds since 1970-01-01 00:00.</summary>
    TimestampNtzNanos,
    /// <summary>A UUID.</summary>
    Uuid,
    /// <summary>Fields by name.</summary>
    Object,
    /// <summary>Elements by position.</summary>
    Array,
}

/// <summary>
/// One value in the Parquet Variant binary encoding, with the metadata whose names its objects use: a view of the
/// bytes, read as asked (nothing is copied or decoded beforehand). Every read checks the bounds it needs and throws
/// <see cref="InvalidDataException"/> for bytes that do not follow the encoding; <see cref="Validate"/> checks a whole
/// value at once.
/// </summary>
public readonly ref struct VariantValue
{
    /// <summary>Values nested deeper than this (objects and arrays inside each other) are refused, as parquet-java refuses them.</summary>
    public const int MaxDepth = 500;

    // Primitive type ids and basic types of the encoding.
    private const int PrimitiveBasic = 0, ShortStringBasic = 1, ObjectBasic = 2, ArrayBasic = 3;
    private const int NullId = 0, TrueId = 1, FalseId = 2, Int8Id = 3, Int16Id = 4, Int32Id = 5, Int64Id = 6, DoubleId = 7, Decimal4Id = 8,
        Decimal8Id = 9, Decimal16Id = 10, DateId = 11, TimestampId = 12, TimestampNtzId = 13, FloatId = 14, BinaryId = 15, StringId = 16,
        TimeId = 17, TimestampNanosId = 18, TimestampNtzNanosId = 19, UuidId = 20;

    private const long MicrosPerDay = 86_400_000_000;

    private readonly ReadOnlySpan<byte> _bytes; // from the header to the end of what the value may use

    /// <summary>The value at the start of <paramref name="value"/> (bytes after it are not part of it: see <see cref="Length"/>).</summary>
    /// <exception cref="InvalidDataException">The bytes are empty.</exception>
    public VariantValue(VariantMetadata metadata, ReadOnlySpan<byte> value)
    {
        if (value.IsEmpty) throw new InvalidDataException("The variant value is empty.");
        Metadata = metadata;
        _bytes = value;
    }

    /// <summary>The metadata whose names the value's objects use.</summary>
    public VariantMetadata Metadata { get; }

    private int Header => _bytes[0];

    private int Basic => Header & 0x3;

    private int Argument => Header >> 2;

    /// <summary>The kind of value.</summary>
    /// <exception cref="InvalidDataException">A primitive type the encoding does not define.</exception>
    public VariantKind Kind => Basic switch
    {
        ShortStringBasic => VariantKind.String,
        ObjectBasic => VariantKind.Object,
        ArrayBasic => VariantKind.Array,
        _ => Argument switch
        {
            NullId => VariantKind.Null,
            TrueId or FalseId => VariantKind.Boolean,
            Int8Id => VariantKind.Int8,
            Int16Id => VariantKind.Int16,
            Int32Id => VariantKind.Int32,
            Int64Id => VariantKind.Int64,
            DoubleId => VariantKind.Double,
            Decimal4Id => VariantKind.Decimal4,
            Decimal8Id => VariantKind.Decimal8,
            Decimal16Id => VariantKind.Decimal16,
            DateId => VariantKind.Date,
            TimestampId => VariantKind.Timestamp,
            TimestampNtzId => VariantKind.TimestampNtz,
            FloatId => VariantKind.Float,
            BinaryId => VariantKind.Binary,
            StringId => VariantKind.String,
            TimeId => VariantKind.Time,
            TimestampNanosId => VariantKind.TimestampNanos,
            TimestampNtzNanosId => VariantKind.TimestampNtzNanos,
            UuidId => VariantKind.Uuid,
            var id => throw new InvalidDataException($"The variant primitive type {id} is not supported."),
        },
    };

    /// <summary>The number of bytes the value takes.</summary>
    /// <exception cref="InvalidDataException">The value does not fit the bytes.</exception>
    public int Length
    {
        get
        {
            long length = Basic switch
            {
                ShortStringBasic => 1 + Argument,
                ObjectBasic or ArrayBasic => Container().End,
                _ => Argument switch
                {
                    NullId or TrueId or FalseId => 1,
                    Int8Id => 2,
                    Int16Id => 3,
                    Int32Id or DateId or FloatId => 5,
                    Int64Id or DoubleId or TimestampId or TimestampNtzId or TimeId or TimestampNanosId or TimestampNtzNanosId => 9,
                    Decimal4Id => 6,
                    Decimal8Id => 10,
                    Decimal16Id => 18,
                    UuidId => 17,
                    BinaryId or StringId => 5 + (long)BinaryPrimitives.ReadUInt32LittleEndian(Need(5)[1..]),
                    var id => throw new InvalidDataException($"The variant primitive type {id} is not supported."),
                },
            };
            if (length > _bytes.Length)
                throw Damaged(string.Create(CultureInfo.InvariantCulture, $"needs {length} bytes, {_bytes.Length} are there"));
            return (int)length;
        }
    }

    /// <summary>The bytes of the value.</summary>
    public ReadOnlySpan<byte> Bytes => _bytes[..Length];

    // ---- primitives ---------------------------------------------------------------------------------------------

    /// <summary>The boolean.</summary>
    public bool GetBoolean() => Primitive(VariantKind.Boolean) == TrueId;

    /// <summary>An integer of any width (Int8 to Int64), widened.</summary>
    public long GetInt64() => Kind switch
    {
        VariantKind.Int8 => (sbyte)Need(2)[1],
        VariantKind.Int16 => BinaryPrimitives.ReadInt16LittleEndian(Need(3)[1..]),
        VariantKind.Int32 => BinaryPrimitives.ReadInt32LittleEndian(Need(5)[1..]),
        VariantKind.Int64 => BinaryPrimitives.ReadInt64LittleEndian(Need(9)[1..]),
        var kind => throw NotA("an integer", kind),
    };

    /// <summary>The double.</summary>
    public double GetDouble()
    {
        Primitive(VariantKind.Double);
        return BinaryPrimitives.ReadDoubleLittleEndian(Need(9)[1..]);
    }

    /// <summary>The float.</summary>
    public float GetFloat()
    {
        Primitive(VariantKind.Float);
        return BinaryPrimitives.ReadSingleLittleEndian(Need(5)[1..]);
    }

    /// <summary>A decimal of any width: its unscaled value and its scale (digits after the point).</summary>
    public Int128 GetDecimal(out int scale)
    {
        switch (Kind)
        {
            case VariantKind.Decimal4:
                scale = Need(6)[1];
                return BinaryPrimitives.ReadInt32LittleEndian(_bytes[2..]);
            case VariantKind.Decimal8:
                scale = Need(10)[1];
                return BinaryPrimitives.ReadInt64LittleEndian(_bytes[2..]);
            case VariantKind.Decimal16:
                scale = Need(18)[1];
                return BinaryPrimitives.ReadInt128LittleEndian(_bytes[2..]);
            default:
                throw NotA("a decimal", Kind);
        }
    }

    /// <summary>The date, as days since 1970-01-01.</summary>
    public int GetDate()
    {
        Primitive(VariantKind.Date);
        return BinaryPrimitives.ReadInt32LittleEndian(Need(5)[1..]);
    }

    /// <summary>
    /// A timestamp or time of day, as its count of units: microseconds for <see cref="VariantKind.Timestamp"/>,
    /// <see cref="VariantKind.TimestampNtz"/> and <see cref="VariantKind.Time"/>, nanoseconds for the nanosecond kinds.
    /// </summary>
    public long GetTemporal() => Kind switch
    {
        VariantKind.Timestamp or VariantKind.TimestampNtz or VariantKind.Time or VariantKind.TimestampNanos or VariantKind.TimestampNtzNanos =>
            BinaryPrimitives.ReadInt64LittleEndian(Need(9)[1..]),
        var kind => throw NotA("a timestamp or time", kind),
    };

    /// <summary>The bytes of a binary, or the UTF-8 bytes of a string (short or long).</summary>
    public ReadOnlySpan<byte> GetBytes()
    {
        if (Basic == ShortStringBasic) return Need(1 + Argument)[1..];
        VariantKind kind = Kind;
        if (kind is not (VariantKind.Binary or VariantKind.String)) throw NotA("a binary or string", kind);
        return _bytes.Slice(5, Length - 5);
    }

    /// <summary>The UUID (stored big-endian, as RFC 4122 orders its bytes).</summary>
    public Guid GetUuid()
    {
        Primitive(VariantKind.Uuid);
        return new Guid(Need(17).Slice(1, 16), bigEndian: true);
    }

    private int Primitive(VariantKind kind)
    {
        VariantKind actual = Kind;
        if (actual != kind) throw NotA(kind.ToString(), actual);
        return Argument;
    }

    // ---- objects and arrays -------------------------------------------------------------------------------------

    /// <summary>The layout of an object or array: where its parts start, how wide its entries are.</summary>
    private readonly record struct Layout(int Count, int IdSize, int OffsetSize, int Ids, int Offsets, int Values, long End);

    private Layout Container()
    {
        int argument = Argument;
        bool isObject = Basic == ObjectBasic;
        int offsetSize = (argument & 0x3) + 1;
        int idSize = isObject ? ((argument >> 2) & 0x3) + 1 : 0;
        bool large = (argument & (isObject ? 0x10 : 0x4)) != 0;
        int countSize = large ? 4 : 1;
        long count = VariantBytes.Unsigned(Need(1 + countSize)[1..], countSize);
        long ids = 1 + countSize;
        long offsets = ids + count * idSize;
        long values = offsets + (count + 1) * offsetSize;
        if (values > _bytes.Length)
            throw Damaged(string.Create(CultureInfo.InvariantCulture, $"declares {count} {(isObject ? "fields" : "elements")}, more than its {_bytes.Length} bytes hold"));
        long end = values + VariantBytes.Unsigned(_bytes[(int)(offsets + count * offsetSize)..], offsetSize);
        return new Layout((int)count, idSize, offsetSize, (int)ids, (int)offsets, (int)values, end);
    }

    private Layout ContainerOf(int basic, string what)
    {
        if (Basic != basic) throw NotA(what, Kind);
        Layout layout = Container();
        if (layout.End > _bytes.Length)
            throw Damaged(string.Create(CultureInfo.InvariantCulture, $"needs {layout.End} bytes, {_bytes.Length} are there"));
        return layout;
    }

    /// <summary>The number of fields of an object or elements of an array.</summary>
    public int Count => Basic is ObjectBasic or ArrayBasic ? Container().Count : throw NotA("an object or array", Kind);

    /// <summary>Element <paramref name="index"/> of an array.</summary>
    public VariantValue this[int index]
    {
        get
        {
            Layout layout = ContainerOf(ArrayBasic, "an array");
            if ((uint)index >= (uint)layout.Count) throw new ArgumentOutOfRangeException(nameof(index));
            return Child(layout, index);
        }
    }

    /// <summary>The dictionary id of field <paramref name="index"/> of an object (fields are in the order of their names).</summary>
    public int FieldId(int index)
    {
        Layout layout = ContainerOf(ObjectBasic, "an object");
        if ((uint)index >= (uint)layout.Count) throw new ArgumentOutOfRangeException(nameof(index));
        return (int)VariantBytes.Unsigned(_bytes[(layout.Ids + index * layout.IdSize)..], layout.IdSize);
    }

    /// <summary>The UTF-8 name of field <paramref name="index"/> of an object.</summary>
    public ReadOnlySpan<byte> FieldName(int index) => Metadata.Name(FieldId(index));

    /// <summary>The value of field <paramref name="index"/> of an object.</summary>
    public VariantValue FieldValue(int index)
    {
        Layout layout = ContainerOf(ObjectBasic, "an object");
        if ((uint)index >= (uint)layout.Count) throw new ArgumentOutOfRangeException(nameof(index));
        return Child(layout, index);
    }

    /// <summary>The field of an object named <paramref name="utf8"/> (by binary search: fields are in the order of their names).</summary>
    public bool TryGetField(scoped ReadOnlySpan<byte> utf8, out VariantValue value)
    {
        Layout layout = ContainerOf(ObjectBasic, "an object");
        int lo = 0, hi = layout.Count - 1;
        while (lo <= hi)
        {
            int mid = (lo + hi) >>> 1;
            int id = (int)VariantBytes.Unsigned(_bytes[(layout.Ids + mid * layout.IdSize)..], layout.IdSize);
            int c = Metadata.Name(id).SequenceCompareTo(utf8);
            if (c == 0)
            {
                value = Child(layout, mid);
                return true;
            }
            if (c < 0) lo = mid + 1;
            else hi = mid - 1;
        }
        value = default;
        return false;
    }

    /// <summary>The field of an object named <paramref name="name"/>.</summary>
    public bool TryGetField(string name, out VariantValue value)
    {
        int max = System.Text.Encoding.UTF8.GetMaxByteCount(name.Length);
        if (max <= 256)
        {
            Span<byte> small = stackalloc byte[max];
            return TryGetField(small[..System.Text.Encoding.UTF8.GetBytes(name, small)], out value);
        }
        using var large = new NativeArray<byte>(max);
        return TryGetField(large.Span[..System.Text.Encoding.UTF8.GetBytes(name, large.Span)], out value);
    }

    /// <summary>The value of entry <paramref name="index"/>: from its offset to the end of the values (its own length tells where it ends).</summary>
    private VariantValue Child(Layout layout, int index)
    {
        long offset = VariantBytes.Unsigned(_bytes[(layout.Offsets + index * layout.OffsetSize)..], layout.OffsetSize);
        if (layout.Values + offset >= layout.End)
            throw Damaged(string.Create(CultureInfo.InvariantCulture, $"puts entry {index} at offset {offset}, outside its {layout.End - layout.Values} bytes of values"));
        return new VariantValue(Metadata, _bytes[(layout.Values + (int)offset)..(int)layout.End]);
    }

    // ---- validation ---------------------------------------------------------------------------------------------

    /// <summary>
    /// Checks a value and its metadata whole: each takes its bytes exactly; names are UTF-8, sorted names strictly
    /// increasing; every primitive type is known and fits, strings are UTF-8, decimal scales fit their width, times
    /// lie within a day; objects name known fields in strictly increasing name order; the entries of objects and
    /// arrays tile their values exactly (no gaps, no overlaps, none shared); nesting at most <see cref="MaxDepth"/>.
    /// </summary>
    /// <exception cref="InvalidDataException">The first rule broken, and where.</exception>
    public static void Validate(ReadOnlySpan<byte> metadata, ReadOnlySpan<byte> value)
    {
        var dictionary = new VariantMetadata(metadata);
        dictionary.Validate(exact: true);
        var root = new VariantValue(dictionary, value);
        root.Check(0);
        if (root.Length != value.Length)
            throw Damaged(string.Create(CultureInfo.InvariantCulture, $"takes {root.Length} bytes and is followed by {value.Length - root.Length} more"));
    }

    private void Check(int depth)
    {
        if (depth > MaxDepth) throw Damaged($"nests more than {MaxDepth} deep");
        int length = Length; // also checks a primitive's type and size
        switch (Basic)
        {
            case ShortStringBasic:
                Utf8(_bytes.Slice(1, length - 1));
                return;
            case ObjectBasic or ArrayBasic:
                CheckContainer(depth);
                return;
        }
        switch (Argument)
        {
            case StringId:
                Utf8(_bytes.Slice(5, length - 5));
                break;
            case Decimal4Id or Decimal8Id or Decimal16Id:
                int scale = _bytes[1], max = Argument switch { Decimal4Id => 9, Decimal8Id => 18, _ => 38 };
                if (scale > max) throw Damaged(string.Create(CultureInfo.InvariantCulture, $"has a decimal of scale {scale}, more than its {max} digits"));
                break;
            case TimeId:
                long micros = GetTemporal();
                if (micros is < 0 or >= MicrosPerDay) throw Damaged(string.Create(CultureInfo.InvariantCulture, $"has a time of {micros} µs, outside a day"));
                break;
        }

        static void Utf8(ReadOnlySpan<byte> text)
        {
            if (!System.Text.Unicode.Utf8.IsValid(text)) throw Damaged("has a string that is not UTF-8");
        }
    }

    private void CheckContainer(int depth)
    {
        Layout layout = Container();
        bool isObject = Basic == ObjectBasic;
        int count = layout.Count;
        long values = layout.End - layout.Values;
        using NativeArray<long>? scratch = count <= 32 ? null : new NativeArray<long>(2 * count);
        Span<long> both = scratch is null ? stackalloc long[2 * count] : scratch.Span[..(2 * count)];
        Span<long> starts = both[..count], sorted = both[count..];
        for (int i = 0; i < count; i++) starts[i] = VariantBytes.Unsigned(_bytes[(layout.Offsets + i * layout.OffsetSize)..], layout.OffsetSize);
        starts.CopyTo(sorted);
        sorted.Sort();
        for (int i = 1; i < count; i++)
        {
            if (sorted[i] == sorted[i - 1]) throw Damaged(string.Create(CultureInfo.InvariantCulture, $"shares the bytes at offset {sorted[i]} between two entries"));
        }
        if (count == 0 ? values != 0 : sorted[0] != 0) throw Damaged("leaves bytes before its first entry");
        ReadOnlySpan<byte> previousName = default;
        for (int i = 0; i < count; i++)
        {
            if (isObject)
            {
                ReadOnlySpan<byte> name = FieldName(i);
                if (i > 0 && previousName.SequenceCompareTo(name) >= 0)
                    throw Damaged(string.Create(CultureInfo.InvariantCulture, $"lists field {i} out of the order of names, or twice"));
                previousName = name;
            }
            VariantValue child = Child(layout, i);
            child.Check(depth + 1);
            int next = sorted.BinarySearch(starts[i]) + 1;
            long end = next < count ? sorted[next] : values;
            if (starts[i] + child.Length != end)
                throw Damaged(string.Create(CultureInfo.InvariantCulture, $"gives entry {i} {end - starts[i]} bytes, it takes {child.Length}"));
        }
    }

    private static InvalidOperationException NotA(string what, VariantKind kind) => new($"The variant value is {kind}, not {what}.");

    private ReadOnlySpan<byte> Need(int length) =>
        length <= _bytes.Length ? _bytes[..length] : throw Damaged(string.Create(CultureInfo.InvariantCulture, $"needs {length} bytes, {_bytes.Length} are there"));

    private static InvalidDataException Damaged(string what) => new($"The variant value {what}.");
}
