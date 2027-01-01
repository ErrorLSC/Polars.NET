using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.TypeSystem;
using Kaminari.Sazanami.Kernels;
using Kaminari.Seseragi.Files.Parquet.Schema;

namespace Kaminari.Seseragi.Files.Parquet.Reading;

/// <summary>
/// Turns PLAIN-encoded fixed-width physical values into the values of an Arrow column. Values that do not fit the
/// Arrow type (a narrowed integer out of range, a decimal wider than its precision, a timestamp out of 64 bits) are
/// an error, never truncated.
/// </summary>
internal interface IValueConverter<T> where T : unmanaged
{
    /// <summary>The bytes of one PLAIN value.</summary>
    static abstract int Width(LeafType type);

    /// <summary>Converts <paramref name="destination"/>.Length values from <paramref name="plain"/>.</summary>
    static abstract void Convert(ReadOnlySpan<byte> plain, Span<T> destination, LeafType type);
}

/// <summary>Values whose Arrow storage is the physical value itself (INT32, INT64, FLOAT, DOUBLE, FLOAT16).</summary>
internal readonly struct SameBits<T> : IValueConverter<T> where T : unmanaged
{
    public static unsafe int Width(LeafType type) => sizeof(T);

    public static void Convert(ReadOnlySpan<byte> plain, Span<T> destination, LeafType type) =>
        MemoryMarshal.Cast<byte, T>(plain[..(destination.Length * Width(type))]).CopyTo(destination);
}

/// <summary>INT32 narrowed to a smaller integer (INT(8|16, signed|unsigned)), checked.</summary>
internal readonly struct NarrowInt32<T> : IValueConverter<T> where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
{
    public static int Width(LeafType type) => 4;

    public static void Convert(ReadOnlySpan<byte> plain, Span<T> destination, LeafType type)
    {
        ReadOnlySpan<int> values = MemoryMarshal.Cast<byte, int>(plain[..(destination.Length * 4)]);
        long min = long.CreateTruncating(T.MinValue), max = long.CreateTruncating(T.MaxValue);
        for (int i = 0; i < destination.Length; i++)
        {
            int v = values[i];
            if (v < min || v > max) throw new ParquetFormatException($"The value {v} does not fit the column's {type.ArrowType.Name} type.");
            destination[i] = T.CreateTruncating(v);
        }
    }
}

/// <summary>DECIMAL in INT32 or INT64, to Decimal128.</summary>
internal readonly struct IntegerDecimal : IValueConverter<Int128>
{
    public static int Width(LeafType type) => type.Kind == ValueKind.DecimalFromInt32 ? 4 : 8;

    // Not inlined: the JIT took the loop into its caller in some runs and not in others, and there it is slower (measured: 6 million values, 3 to 7 ms of 66).
    [MethodImpl(MethodImplOptions.NoInlining)]
    public static void Convert(ReadOnlySpan<byte> plain, Span<Int128> destination, LeafType type)
    {
        Decimals.LongBound bound = new(type);
        if (type.Kind == ValueKind.DecimalFromInt64)
        {
            ReadOnlySpan<long> values = MemoryMarshal.Cast<byte, long>(plain[..(destination.Length * 8)]);
            for (int i = 0; i < values.Length; i++) destination[i] = bound.Checked(values[i]);
        }
        else
        {
            ReadOnlySpan<int> values = MemoryMarshal.Cast<byte, int>(plain[..(destination.Length * 4)]);
            for (int i = 0; i < values.Length; i++) destination[i] = bound.Checked(values[i]);
        }
    }
}

/// <summary>DECIMAL of at most 18 digits in INT32 or INT64, to Decimal64.</summary>
internal readonly struct IntegerDecimal64 : IValueConverter<long>
{
    public static int Width(LeafType type) => IntegerDecimal.Width(type);

    [MethodImpl(MethodImplOptions.NoInlining)]
    public static void Convert(ReadOnlySpan<byte> plain, Span<long> destination, LeafType type)
    {
        // Written first and looked at together: of those beyond the digits, if any, the first is then looked for.
        long beyond = 0, offset = PowersOfTen.Longs[type.Precision] - 1;
        Vector256<long> offsets = Vector256.Create(offset), seen = default;
        Vector256<ulong> span = Vector256.Create(2 * (ulong)offset);
        ref long target = ref MemoryMarshal.GetReference(destination);
        int i = 0, n = destination.Length;
        if (type.Kind == ValueKind.DecimalFromInt64)
        {
            ReadOnlySpan<long> values = MemoryMarshal.Cast<byte, long>(plain[..(n * 8)]);
            ref long from = ref MemoryMarshal.GetReference(values);
            for (; i <= n - 4; i += 4)
            {
                Vector256<long> v = Vector256.LoadUnsafe(ref from, (nuint)i);
                seen |= Vector256.GreaterThan((v + offsets).AsUInt64(), span).AsInt64();
                v.StoreUnsafe(ref target, (nuint)i);
            }
            for (; i < n; i++) beyond |= Put(values[i], destination, i);
        }
        else
        {
            ReadOnlySpan<int> values = MemoryMarshal.Cast<byte, int>(plain[..(n * 4)]);
            ref int from = ref MemoryMarshal.GetReference(values);
            for (; i <= n - 4; i += 4)
            {
                Vector256<long> v = Vector256.WidenLower(Vector128.LoadUnsafe(ref from, (nuint)i).ToVector256Unsafe());
                seen |= Vector256.GreaterThan((v + offsets).AsUInt64(), span).AsInt64();
                v.StoreUnsafe(ref target, (nuint)i);
            }
            for (; i < n; i++) beyond |= Put(values[i], destination, i);
        }
        if (beyond == 0 && seen == default) return;
        Decimals.LongBound bound = new(type);
        foreach (long value in destination) bound.Checked(value);

        long Put(long value, Span<long> destination, int i)
        {
            destination[i] = value;
            return (ulong)(value + offset) > 2 * (ulong)offset ? 1 : 0;
        }
    }
}

/// <summary>DECIMAL of at most 18 digits in a FIXED_LEN_BYTE_ARRAY, to Decimal64: as <see cref="FixedBytesDecimal128"/> reads it.</summary>
internal readonly struct FixedBytesDecimal64 : IValueConverter<long>
{
    public static int Width(LeafType type) => type.TypeLength;

    public static void Convert(ReadOnlySpan<byte> plain, Span<long> destination, LeafType type)
    {
        int width = type.TypeLength, n = destination.Length;
        plain = plain[..(n * width)];
        int i = 0;
        if (width <= 8)
        {
            ref byte start = ref MemoryMarshal.GetReference(plain);
            Decimals.LongBound bound = new(type);
            int shift = 64 - 8 * width;
            // The values a load of 8 bytes stays inside the page for.
            int loads = plain.Length < 8 ? 0 : Math.Min(n, (plain.Length - 8) / width + 1);
            for (; i < loads; i++) destination[i] = bound.Checked((long)BinaryPrimitives.ReverseEndianness(Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref start, i * width))) >> shift);
        }
        for (; i < n; i++) destination[i] = Decimals.ToInt64(plain.Slice(i * width, width), type);
    }
}

/// <summary>
/// DECIMAL in a FIXED_LEN_BYTE_ARRAY (big-endian two's complement) to Decimal128: a value of up to 8 bytes is one
/// big-endian 64-bit load (shifted down, its sign kept) where 8 bytes follow its start, else read byte by byte; one of
/// 9 to 16 bytes is two loads; a wider one (sign bytes ahead) goes through <see cref="Decimals.ToInt128"/>.
/// </summary>
internal readonly struct FixedBytesDecimal128 : IValueConverter<Int128>
{
    public static int Width(LeafType type) => type.TypeLength;

    public static void Convert(ReadOnlySpan<byte> plain, Span<Int128> destination, LeafType type)
    {
        int width = type.TypeLength, n = destination.Length;
        plain = plain[..(n * width)];
        ref byte start = ref MemoryMarshal.GetReference(plain);
        if (width is >= 1 and <= 8)
        {
            Decimals.LongBound bound = new(type);
            int shift = 64 - 8 * width;
            // The values a load of 8 bytes stays inside the page for.
            int loads = plain.Length < 8 ? 0 : Math.Min(n, (plain.Length - 8) / width + 1);
            for (int i = 0; i < loads; i++)
            {
                long v = (long)BinaryPrimitives.ReverseEndianness(Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref start, i * width))) >> shift;
                destination[i] = bound.Checked(v);
            }
            for (int i = loads; i < n; i++) destination[i] = bound.Checked(TwosComplement.ReadLong(plain.Slice(i * width, width)));
        }
        else if (width is > 8 and <= 16)
        {
            Int128 bound = Decimals.Bound(type.Precision);
            int shift = 8 * (16 - width);
            for (int i = 0; i < n; i++)
            {
                ref byte at = ref Unsafe.Add(ref start, i * width);
                long high = (long)BinaryPrimitives.ReverseEndianness(Unsafe.ReadUnaligned<ulong>(ref at)) >> shift;
                ulong low = BinaryPrimitives.ReverseEndianness(Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref at, width - 8)));
                Int128 v = new((ulong)high, low);
                if (v >= bound || v <= -bound) throw Decimals.TooWide(v.ToString(System.Globalization.CultureInfo.InvariantCulture), type);
                destination[i] = v;
            }
        }
        else
        {
            for (int i = 0; i < n; i++) destination[i] = Decimals.ToInt128(plain.Slice(i * width, width), type);
        }
    }
}

/// <summary>DECIMAL in a FIXED_LEN_BYTE_ARRAY to Decimal256 (precision above 38).</summary>
internal readonly struct FixedBytesDecimal256 : IValueConverter<Int256Bits>
{
    public static int Width(LeafType type) => type.TypeLength;

    public static void Convert(ReadOnlySpan<byte> plain, Span<Int256Bits> destination, LeafType type)
    {
        int width = type.TypeLength;
        for (int i = 0; i < destination.Length; i++) destination[i] = Decimals.ToInt256(plain.Slice(i * width, width), type);
    }
}

/// <summary>
/// INT96 (8 bytes of nanoseconds in the day, 4 bytes of Julian day) to a timestamp. In microseconds this is Spark's
/// own conversion, 64-bit arithmetic that wraps as Spark's does: Spark writes timestamps beyond the nanosecond range
/// wrapped, and its reader gets them back this way (apache/parquet-testing int96_from_spark). In nanoseconds a
/// value outside the 64-bit range is an error.
/// </summary>
internal readonly struct Int96Timestamp : IValueConverter<long>
{
    private const long JulianEpoch = 2_440_588; // the Julian day of 1970-01-01
    private const long NanosPerDay = 86_400_000_000_000;
    private const long MicrosPerDay = 86_400_000_000;

    public static int Width(LeafType type) => 12;

    public static void Convert(ReadOnlySpan<byte> plain, Span<long> destination, LeafType type)
    {
        bool nanos = type.Unit == TimeUnit.Nanosecond, micros = type.Unit == TimeUnit.Microsecond;
        long factor = ArrowTypes.NanosPerUnit(type.Unit);
        for (int i = 0; i < destination.Length; i++)
        {
            ReadOnlySpan<byte> v = plain.Slice(i * 12, 12);
            long nanosOfDay = BinaryPrimitives.ReadInt64LittleEndian(v);
            long days = BinaryPrimitives.ReadInt32LittleEndian(v[8..]) - JulianEpoch;
            if (micros)
            {
                destination[i] = unchecked(days * MicrosPerDay + nanosOfDay / 1000);
                continue;
            }
            Int128 total = (Int128)days * NanosPerDay + nanosOfDay;
            if (total % factor != 0)
                throw new ParquetFormatException($"An INT96 timestamp (Julian day {days + JulianEpoch}) has a finer part than the column's {type.Unit} unit.");
            total /= factor;
            if (total < long.MinValue || total > long.MaxValue)
                throw new ParquetFormatException($"An INT96 timestamp (Julian day {days + JulianEpoch}) does not fit a 64-bit timestamp in {(nanos ? "nanoseconds" : type.Unit.ToString())}.");
            destination[i] = (long)total;
        }
    }
}

/// <summary>A TIMESTAMP in FIXED_LEN_BYTE_ARRAY(12): a signed 96-bit little-endian count of units, narrowed to 64 bits.</summary>
internal readonly struct WideTimestamp : IValueConverter<long>
{
    public static int Width(LeafType type) => 12;

    public static void Convert(ReadOnlySpan<byte> plain, Span<long> destination, LeafType type)
    {
        for (int i = 0; i < destination.Length; i++)
        {
            ReadOnlySpan<byte> v = plain.Slice(i * 12, 12);
            long low = BinaryPrimitives.ReadInt64LittleEndian(v);
            int high = BinaryPrimitives.ReadInt32LittleEndian(v[8..]);
            if (high != (low < 0 ? -1 : 0)) throw new ParquetFormatException("A 96-bit TIMESTAMP value does not fit a 64-bit timestamp.");
            destination[i] = low;
        }
    }
}

/// <summary>INTERVAL (unsigned months, days, milliseconds) to month-day-nanosecond.</summary>
internal readonly struct IntervalValue : IValueConverter<MonthDayNanos>
{
    public static int Width(LeafType type) => 12;

    public static void Convert(ReadOnlySpan<byte> plain, Span<MonthDayNanos> destination, LeafType type)
    {
        for (int i = 0; i < destination.Length; i++)
        {
            ReadOnlySpan<byte> v = plain.Slice(i * 12, 12);
            uint months = BinaryPrimitives.ReadUInt32LittleEndian(v), days = BinaryPrimitives.ReadUInt32LittleEndian(v[4..]);
            uint millis = BinaryPrimitives.ReadUInt32LittleEndian(v[8..]);
            if (months > int.MaxValue || days > int.MaxValue) throw new ParquetFormatException($"An INTERVAL of {months} months and {days} days does not fit Arrow's signed fields.");
            destination[i] = new MonthDayNanos((int)months, (int)days, millis * 1_000_000L);
        }
    }
}

/// <summary>Decimal helpers: precision bounds and big-endian two's complement bytes.</summary>
internal static class Decimals
{
    /// <summary>10^precision: values must lie strictly between its negation and it.</summary>
    public static Int128 Bound(int precision) => PowersOfTen.Int128s[precision];

    public static ParquetFormatException TooWide(string value, LeafType type) =>
        new($"The decimal value {value} (unscaled) has more digits than the column's precision {type.Precision}.");

    /// <summary>
    /// The precision of a column as a check on 64-bit values: one unsigned compare, none at a precision of 19 digits or
    /// more (that no 64-bit value exceeds).
    /// </summary>
    public readonly struct LongBound(LeafType type)
    {
        private readonly long _offset = type.Precision <= 18 ? PowersOfTen.Longs[type.Precision] - 1 : long.MaxValue;
        private readonly ulong _span = type.Precision <= 18 ? 2 * (ulong)(PowersOfTen.Longs[type.Precision] - 1) : ulong.MaxValue;
        private readonly LeafType _type = type;

        /// <summary><paramref name="value"/>, if it lies strictly between -10^precision and 10^precision.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long Checked(long value) => (ulong)(value + _offset) <= _span ? value : Refuse(value);

        [MethodImpl(MethodImplOptions.NoInlining)]
        private long Refuse(long value) => throw TooWide(value.ToString(System.Globalization.CultureInfo.InvariantCulture), _type);
    }

    /// <summary>Big-endian two's complement (any length) to Int128, checked against the precision.</summary>
    public static Int128 ToInt128(ReadOnlySpan<byte> bigEndian, LeafType type)
    {
        if (!TwosComplement.TryReadInt128(bigEndian, out Int128 value))
            throw TooWide(new BigInteger(bigEndian, isBigEndian: true).ToString(System.Globalization.CultureInfo.InvariantCulture), type);
        Int128 bound = Bound(type.Precision);
        if (value >= bound || value <= -bound) throw TooWide(value.ToString(System.Globalization.CultureInfo.InvariantCulture), type);
        return value;
    }

    /// <summary>The same of a column of at most 18 digits, whose values 64 bits hold.</summary>
    public static long ToInt64(ReadOnlySpan<byte> bigEndian, LeafType type) => (long)ToInt128(bigEndian, type);

    /// <summary>Big-endian two's complement to a 256-bit little-endian value, checked against the precision (nothing allocated but for an error).</summary>
    public static Int256Bits ToInt256(ReadOnlySpan<byte> bigEndian, LeafType type) =>
        TwosComplement.TryReadInt256(bigEndian, out Int256Bits value) && Int256Math.FitsDigits(value, type.Precision)
            ? value
            : throw TooWide(new BigInteger(bigEndian, isBigEndian: true).ToString(System.Globalization.CultureInfo.InvariantCulture), type);
}
