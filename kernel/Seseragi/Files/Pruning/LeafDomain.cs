using System.Buffers.Binary;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using TimeUnit = Apache.Arrow.Types.TimeUnit;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Seseragi.Files.Pruning;

/// <summary>How the stored values of a leaf compare.</summary>
internal enum DomainKind
{
    /// <summary>Exact integers (integers, decimals, dates, times, timestamps, booleans), compared as <see cref="Int128"/>.</summary>
    Integer,
    /// <summary>FLOAT, DOUBLE, FLOAT16: compared as doubles, NaN greater than every number and equal to itself.</summary>
    Floating,
    /// <summary>Strings: unsigned byte-wise (code point order, as the IR compares strings).</summary>
    Bytes,
}

/// <summary>Which literals a leaf takes, and how they map onto its stored values.</summary>
internal enum LiteralShape
{
    Integer,
    Decimal,
    Date,
    Time,
    Timestamp,
    TimestampUtc,
    Boolean,
    Floating,
    String,
}

/// <summary>
/// A literal in a leaf's stored representation. For <see cref="DomainKind.Integer"/>, the literal is
/// <see cref="Integer"/>, or lies strictly between it and the next integer when <see cref="Half"/> (a literal finer
/// than the stored unit, as 2.5 against integers).
/// </summary>
internal readonly record struct Bound(Int128 Integer = default, bool Half = false, double Float = 0, byte[]? Bytes = null);

/// <summary>How a leaf's bounds (and a Bloom filter's keys) are stored: the bytes <see cref="LeafStatistics"/> holds.</summary>
internal enum StoredBounds
{
    /// <summary>One byte, 0 or 1.</summary>
    Boolean,
    /// <summary>A 4-byte little-endian integer (narrower integers, dates, milliseconds of a day, small decimals too).</summary>
    Int32,
    /// <summary>An 8-byte little-endian integer (times, timestamps, decimals of up to 18 digits too).</summary>
    Int64,
    /// <summary>A 4-byte IEEE 754 float, little-endian.</summary>
    Float,
    /// <summary>An 8-byte IEEE 754 double, little-endian.</summary>
    Double,
    /// <summary>A 2-byte IEEE 754 half float, little-endian.</summary>
    Half,
    /// <summary>A decimal's unscaled value in big-endian two's complement bytes of a fixed length (<see cref="LeafColumn.TypeLength"/>).</summary>
    BigEndianFixed,
    /// <summary>A decimal's unscaled value in big-endian two's complement bytes of any length.</summary>
    BigEndianVariable,
    /// <summary>A string's UTF-8 bytes.</summary>
    Bytes,
}

/// <summary>
/// What a leaf a filter may test holds, as its statistics tell it: the Arrow type it is read as (what casts and
/// arithmetic in the filter see) and how its bounds are stored.
/// </summary>
/// <param name="Type">The type the leaf is read as.</param>
/// <param name="Stored">How its bounds are stored.</param>
/// <param name="TypeLength">The bytes of a fixed-length value (<see cref="StoredBounds.BigEndianFixed"/>); 0 for others.</param>
internal sealed record LeafColumn(IArrowType Type, StoredBounds Stored, int TypeLength = 0);

/// <summary>
/// The statistics rules of one leaf: how its stored bounds decode, and how IR literals convert into the stored
/// representation. A literal that does not convert exactly to a modelled kind is refused, which keeps every unit.
/// Which statistics of a unit may be used at all is the unit's business (a Parquet footer's column orders, say).
/// </summary>
internal sealed class LeafDomain
{
    private LeafDomain(int leaf, DomainKind kind, LiteralShape shape, LeafColumn column)
    {
        Leaf = leaf;
        Kind = kind;
        Shape = shape;
        Column = column;
    }

    public int Leaf { get; }
    public DomainKind Kind { get; }
    public LiteralShape Shape { get; }

    /// <summary>The leaf's type and how its bounds are stored.</summary>
    public LeafColumn Column { get; }

    /// <summary>How the leaf's bounds are stored.</summary>
    public StoredBounds Stored => Column.Stored;

    /// <summary>The type the leaf is read as.</summary>
    public IArrowType Type => Column.Type;

    /// <summary>Integers read as unsigned (UInt types over 32- or 64-bit storage).</summary>
    public bool Unsigned { get; private init; }

    /// <summary>The scale of a decimal.</summary>
    public int Scale { get; private init; }

    /// <summary>The stored unit of a time or timestamp.</summary>
    public TimeUnit Unit { get; private init; }

    /// <summary>A decimal in big-endian two's complement bytes.</summary>
    public bool BigEndianDecimal => Stored is StoredBounds.BigEndianFixed or StoredBounds.BigEndianVariable;

    /// <summary>
    /// The rules of leaf <paramref name="leaf"/> holding <paramref name="column"/>; null when its values cannot be
    /// compared by statistics (types not modelled, or bounds stored in a way that does not fit the type).
    /// </summary>
    public static LeafDomain? Create(int leaf, LeafColumn column)
    {
        StoredBounds stored = column.Stored;
        bool integers = stored is StoredBounds.Int32 or StoredBounds.Int64;
        return column.Type switch
        {
            BooleanType when stored == StoredBounds.Boolean => new(leaf, DomainKind.Integer, LiteralShape.Boolean, column),
            Int8Type or Int16Type or Int32Type or Int64Type when integers => new(leaf, DomainKind.Integer, LiteralShape.Integer, column),
            UInt8Type or UInt16Type or UInt32Type or UInt64Type when integers => new(leaf, DomainKind.Integer, LiteralShape.Integer, column) { Unsigned = true },
            Date32Type when integers => new(leaf, DomainKind.Integer, LiteralShape.Date, column),
            Time32Type t when integers => new(leaf, DomainKind.Integer, LiteralShape.Time, column) { Unit = t.Unit },
            Time64Type t when integers => new(leaf, DomainKind.Integer, LiteralShape.Time, column) { Unit = t.Unit },
            TimestampType t when integers => new(leaf, DomainKind.Integer,
                string.IsNullOrEmpty(t.Timezone) ? LiteralShape.Timestamp : LiteralShape.TimestampUtc, column) { Unit = t.Unit },
            Decimal128Type d when integers || stored is StoredBounds.BigEndianFixed or StoredBounds.BigEndianVariable =>
                new(leaf, DomainKind.Integer, LiteralShape.Decimal, column) { Scale = d.Scale },
            Decimal256Type d when integers || stored is StoredBounds.BigEndianFixed or StoredBounds.BigEndianVariable =>
                new(leaf, DomainKind.Integer, LiteralShape.Decimal, column) { Scale = d.Scale },
            FloatType or DoubleType when stored is StoredBounds.Float or StoredBounds.Double => new(leaf, DomainKind.Floating, LiteralShape.Floating, column),
            HalfFloatType when stored == StoredBounds.Half => new(leaf, DomainKind.Floating, LiteralShape.Floating, column),
            StringType or StringViewType or LargeStringType when stored == StoredBounds.Bytes => new(leaf, DomainKind.Bytes, LiteralShape.String, column),
            _ => null,
        };
    }

    // ------------------------------------------------------------------
    // Comparing a unit's values with a literal
    // ------------------------------------------------------------------

    /// <summary>Whether a value of the unit may be NaN.</summary>
    public bool NaNPossible(in LeafStatistics s) => Kind == DomainKind.Floating && (s.NanCount is not long n || n > 0);

    /// <summary>The signs <c>value - literal</c> may take over the (non-null) values of the unit.</summary>
    /// <param name="s">The unit's statistics of the leaf.</param>
    /// <param name="literal">The literal, in the stored representation.</param>
    /// <param name="excludeNaN">NaN rows need not be considered (a guard in the enclosing conjunction excludes them).</param>
    public Signs PossibleSigns(in LeafStatistics s, in Bound literal, bool excludeNaN)
    {
        int lo = -1, hi = 1; // without bounds: anything
        if (s.Min is { } min && TryCompare(min, literal, out int c)) lo = c;
        if (s.Max is { } max && TryCompare(max, literal, out int d)) hi = d;
        Signs signs = lo > hi
            ? Signs.Any // min above max: damaged statistics, so assume nothing
            : (lo <= -1 && hi >= -1 ? Signs.Less : 0) | (lo <= 0 && hi >= 0 ? Signs.Equal : 0) | (lo <= 1 && hi >= 1 ? Signs.Greater : 0);
        if (Kind == DomainKind.Integer && literal.Half) signs &= ~Signs.Equal;
        // NaN is not in the bounds; it is greater than every number and equal to NaN.
        if (!excludeNaN && NaNPossible(s)) signs |= double.IsNaN(literal.Float) ? Signs.Equal : Signs.Greater;
        return signs;
    }

    /// <summary>
    /// Whether a (non-null) value of the unit may start with <paramref name="prefix"/>, and whether one may not.
    /// Values starting with it lie in [prefix, successor) where the successor increments the last byte below 0xFF;
    /// when both bounds start with it, every value between them does.
    /// </summary>
    public (bool Some, bool Other) PrefixPossible(in LeafStatistics s, byte[] prefix)
    {
        byte[]? min = s.Min, max = s.Max;
        if (min is not null && max is not null && min.AsSpan().SequenceCompareTo(max) > 0) return (true, true); // damaged
        bool some = !(max is not null && max.AsSpan().SequenceCompareTo(prefix) < 0)
                    && !(min is not null && Successor(prefix) is { } upper && min.AsSpan().SequenceCompareTo(upper) >= 0);
        bool other = !(min is not null && max is not null && min.AsSpan().StartsWith(prefix) && max.AsSpan().StartsWith(prefix));
        return (some, other);

        static byte[]? Successor(byte[] prefix)
        {
            int end = prefix.Length;
            while (end > 0 && prefix[end - 1] == 0xFF) end--;
            if (end == 0) return null; // no string above all those with the prefix
            byte[] next = prefix[..end];
            next[end - 1]++;
            return next;
        }
    }

    /// <summary>
    /// The PLAIN bytes a value equal to <paramref name="literal"/> is stored as, the keys of a Bloom filter (both zeros
    /// for a floating zero: the IR's equality does not tell them apart, their bytes differ). Empty when this leaf's
    /// values are not looked up that way (booleans, half floats, decimals in variable-length bytes, NaN, a literal no
    /// stored value can equal exactly).
    /// </summary>
    public byte[][] BloomKeys(in Bound literal)
    {
        switch (Kind)
        {
            case DomainKind.Bytes:
                return [literal.Bytes!];
            case DomainKind.Floating when Stored != StoredBounds.Half && !double.IsNaN(literal.Float):
            {
                double v = literal.Float;
                if (Stored == StoredBounds.Double) return v == 0 ? [Bytes(0.0), Bytes(-0.0)] : [Bytes(v)];
                float f = (float)v;
                if ((double)f != v) return [];
                return f == 0 ? [Bytes(0f), Bytes(-0f)] : [Bytes(f)];
            }
            case DomainKind.Integer when !literal.Half:
            {
                Int128 v = literal.Integer;
                if (BigEndianDecimal)
                {
                    if (Stored != StoredBounds.BigEndianFixed || Column.TypeLength is <= 0 or > 16) return [];
                    Span<byte> little = stackalloc byte[16];
                    BinaryPrimitives.WriteInt128LittleEndian(little, v);
                    // The value must fit the width (the bytes dropped are sign extension).
                    byte[] bytes = new byte[Column.TypeLength];
                    return TwosComplement.TryWriteBigEndian(little, bytes) ? [bytes] : [];
                }
                bool fits = (Stored, Unsigned) switch
                {
                    (StoredBounds.Int32, false) => v >= int.MinValue && v <= int.MaxValue,
                    (StoredBounds.Int32, true) => v >= 0 && v <= uint.MaxValue,
                    (StoredBounds.Int64, false) => v >= long.MinValue && v <= long.MaxValue,
                    (StoredBounds.Int64, true) => v >= 0 && v <= ulong.MaxValue,
                    _ => false,
                };
                if (!fits) return [];
                // Unsigned values are stored as the same bits.
                return Stored == StoredBounds.Int32
                    ? [Little(Unsigned ? unchecked((int)(uint)v) : (int)v)]
                    : [Little(Unsigned ? unchecked((long)(ulong)v) : (long)v)];
            }
            default:
                return [];
        }

        static byte[] Bytes<T>(T value) where T : unmanaged
        {
            byte[] b = new byte[System.Runtime.CompilerServices.Unsafe.SizeOf<T>()];
            System.Runtime.InteropServices.MemoryMarshal.Write(b, in value);
            return b;
        }

        static byte[] Little<T>(T value) where T : unmanaged => BitConverter.IsLittleEndian ? Bytes(value) : throw new PlatformNotSupportedException();
    }

    /// <summary>The sign of <c>stored - literal</c>; false when the stored bound does not decode (then it is not used).</summary>
    private bool TryCompare(byte[] stored, in Bound literal, out int sign)
    {
        sign = 0;
        switch (Kind)
        {
            case DomainKind.Integer:
            {
                if (!TryDecodeInteger(stored, out Int128 v)) return false;
                sign = v < literal.Integer ? -1 : v > literal.Integer ? 1 : literal.Half ? -1 : 0;
                return true;
            }
            case DomainKind.Floating:
            {
                if (!TryDecodeFloat(stored, out double v) || double.IsNaN(v)) return false;
                sign = double.IsNaN(literal.Float) ? -1 : v < literal.Float ? -1 : v > literal.Float ? 1 : 0;
                return true;
            }
            default:
                sign = Math.Sign(stored.AsSpan().SequenceCompareTo(literal.Bytes));
                return true;
        }
    }

    /// <summary>The sign of <c>a - b</c> for two stored bounds; false when one does not decode or is NaN (then nothing is known).</summary>
    internal bool TryCompareBounds(byte[] a, byte[] b, out int sign)
    {
        sign = 0;
        switch (Kind)
        {
            case DomainKind.Integer:
                if (!TryDecodeInteger(a, out Int128 x) || !TryDecodeInteger(b, out Int128 y)) return false;
                sign = x.CompareTo(y);
                return true;
            case DomainKind.Floating:
                if (!TryDecodeFloat(a, out double u) || !TryDecodeFloat(b, out double v) || double.IsNaN(u) || double.IsNaN(v)) return false;
                sign = u < v ? -1 : u > v ? 1 : 0; // -0.0 equal to 0.0
                return true;
            default:
                sign = Math.Sign(a.AsSpan().SequenceCompareTo(b));
                return true;
        }
    }

    internal bool TryDecodeInteger(ReadOnlySpan<byte> b, out Int128 value)
    {
        value = default;
        // A decimal's bound in big-endian bytes (an empty one is no bound).
        if (BigEndianDecimal) return !b.IsEmpty && TwosComplement.TryReadInt128(b, out value);
        switch (Stored)
        {
            case StoredBounds.Boolean when b.Length == 1:
                if (b[0] > 1) return false;
                value = b[0];
                return true;
            case StoredBounds.Int32 when b.Length == 4:
                value = Unsigned ? BinaryPrimitives.ReadUInt32LittleEndian(b) : BinaryPrimitives.ReadInt32LittleEndian(b);
                return true;
            case StoredBounds.Int64 when b.Length == 8:
                value = Unsigned ? BinaryPrimitives.ReadUInt64LittleEndian(b) : BinaryPrimitives.ReadInt64LittleEndian(b);
                return true;
            default:
                return false;
        }
    }

    internal bool TryDecodeFloat(ReadOnlySpan<byte> b, out double value)
    {
        value = 0;
        switch (Stored)
        {
            case StoredBounds.Half when b.Length == 2:
                value = (double)BinaryPrimitives.ReadHalfLittleEndian(b);
                return true;
            case StoredBounds.Float when b.Length == 4:
                value = BinaryPrimitives.ReadSingleLittleEndian(b);
                return true;
            case StoredBounds.Double when b.Length == 8:
                value = BinaryPrimitives.ReadDoubleLittleEndian(b);
                return true;
            default:
                return false;
        }
    }

    // ------------------------------------------------------------------
    // Literals into the stored representation
    // ------------------------------------------------------------------

    /// <summary>
    /// The literal in this leaf's stored representation (Samidare's <see cref="LiteralConversion"/>, the rules every
    /// reader shares); false when it does not convert (the unit is then kept).
    /// </summary>
    public bool TryConvert(LiteralValue literal, out Bound bound)
    {
        bound = default;
        ValueDomain domain = Shape switch
        {
            // A double holds every 32-bit value; 64-bit ones compare with floating literals as doubles (rounded).
            LiteralShape.Integer => Stored == StoredBounds.Int64 ? ValueDomain.WideInteger : ValueDomain.Integer,
            LiteralShape.Decimal => ValueDomain.NewDecimal(Scale),
            LiteralShape.Boolean => ValueDomain.Boolean,
            LiteralShape.Date => ValueDomain.Date,
            LiteralShape.Time => ValueDomain.NewTime(Unit),
            LiteralShape.Timestamp => ValueDomain.NewTimestamp(Unit),
            LiteralShape.TimestampUtc => ValueDomain.NewTimestampUtc(Unit),
            LiteralShape.Floating => ValueDomain.Floating,
            _ => ValueDomain.String,
        };
        if (LiteralConversion.tryConvert(domain, literal) is not { } stored) return false;
        bound = stored.Value switch
        {
            StoredLiteral.Integer i => new Bound(Integer: i.value, Half: i.half),
            StoredLiteral.Floating f => new Bound(Float: f.value),
            StoredLiteral.Bytes b => new Bound(Bytes: b.value),
            _ => throw new InvalidOperationException("Unknown stored literal."),
        };
        return true;
    }
}
