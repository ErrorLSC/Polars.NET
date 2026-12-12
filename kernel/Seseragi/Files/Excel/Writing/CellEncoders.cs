using System.Buffers.Text;
using System.Globalization;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Text;

namespace Kaminari.Seseragi.Files.Excel.Writing;

/// <summary>
/// Writes the values of one Arrow column as cells. <see cref="Bind"/> takes each batch's array;
/// <see cref="Encode"/> writes one value (nothing for null) and, when asked to measure, returns the width it shows at in
/// characters, for autofit (-1 for null; 0 when not measuring).
/// </summary>
internal abstract class CellEncoder
{
    protected IArrowArray Array = null!;

    public virtual void Bind(IArrowArray array) => Array = array;

    public abstract int Encode(int index, CellSink sink, bool measure);

    protected static ReadOnlySpan<T> Values<T>(IArrowArray a) where T : unmanaged =>
        MemoryMarshal.Cast<byte, T>(a.Data.Buffers[1].Span)[a.Offset..];

    /// <summary>The encoder for an Arrow type, or null when Excel cannot hold the type.</summary>
    public static CellEncoder? Create(IArrowType type, ExcelStyles styles) => type switch
    {
        NullType => new NullEncoder(),
        BooleanType => new BooleanEncoder(),
        Int8Type => new SmallIntegerEncoder<sbyte>(),
        Int16Type => new SmallIntegerEncoder<short>(),
        Int32Type => new SmallIntegerEncoder<int>(),
        UInt8Type => new SmallIntegerEncoder<byte>(),
        UInt16Type => new SmallIntegerEncoder<ushort>(),
        UInt32Type => new SmallIntegerEncoder<uint>(),
        Int64Type => new Int64Encoder(),
        UInt64Type => new UInt64Encoder(),
        HalfFloatType => new SingleEncoder<Half>(),
        FloatType => new SingleEncoder<float>(),
        DoubleType => new DoubleEncoder(),
        Decimal32Type d => new DecimalEncoder(4, d.Scale),
        Decimal64Type d => new DecimalEncoder(8, d.Scale),
        Decimal128Type d => new DecimalEncoder(16, d.Scale),
        Decimal256Type d => new DecimalEncoder(32, d.Scale),
        StringType => new StringEncoder(),
        LargeStringType => new LargeStringEncoder(),
        StringViewType => new StringViewEncoder(),
        DictionaryType { ValueType: StringType or LargeStringType or StringViewType } d when Create(d.ValueType, styles) is { } values
            => DictionaryEncoder.For(d.IndexType, values),
        Date32Type => new DateEncoder(styles.Date, 1),
        Date64Type => new DateEncoder(styles.Date, 86_400_000),
        TimestampType t => new TimestampEncoder(styles.DateTime, t),
        Time32Type t => new TimeEncoder(styles.Time, t.Unit, 4),
        Time64Type t => new TimeEncoder(styles.Time, t.Unit, 8),
        DurationType t => new DurationEncoder(styles.Duration, t.Unit),
        _ => null,
    };

    protected static int Digits(long v)
    {
        ulong u = v < 0 ? (ulong)(-(v + 1)) + 1 : (ulong)v;
        int n = v < 0 ? 2 : 1;
        while (u >= 10)
        {
            u /= 10;
            n++;
        }
        return n;
    }

    /// <summary>How wide a number shows: its integral digits, and a few for a fraction (12 at most).</summary>
    protected static int NumberWidth(double v) => Math.Abs(v) < 1e15 ? Math.Min(12, Digits((long)v) + (v == Math.Floor(v) ? 0 : 7)) : 12;

    /// <summary>How wide text shows: its UTF-16 characters.</summary>
    protected static int TextWidth(ReadOnlySpan<byte> utf8) => Encoding.UTF8.GetCharCount(utf8);
}

internal sealed class NullEncoder : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure) => -1;
}

internal sealed class BooleanEncoder : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        bool v = ((BooleanArray)Array).GetValue(index)!.Value;
        sink.Boolean(v);
        return v ? 4 : 5;
    }
}

internal sealed class SmallIntegerEncoder<T> : CellEncoder where T : unmanaged, IBinaryInteger<T>
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        long v = long.CreateTruncating(Values<T>(Array)[index]);
        sink.Integer(v);
        return measure ? Digits(v) : 0;
    }
}

/// <summary>Int64 by value: a number up to 2^53 in magnitude (exact as a double), text beyond.</summary>
internal sealed class Int64Encoder : CellEncoder
{
    private const long Exact = 1L << 53;

    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        long v = Values<long>(Array)[index];
        if (v is >= -Exact and <= Exact)
        {
            sink.Integer(v);
            return measure ? Digits(v) : 0;
        }
        Span<byte> text = stackalloc byte[20];
        Utf8Formatter.TryFormat(v, text, out int n);
        sink.String(text[..n]);
        return n;
    }
}

/// <summary>UInt64 by value: a number up to 2^53 (exact as a double), text beyond.</summary>
internal sealed class UInt64Encoder : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        ulong v = Values<ulong>(Array)[index];
        if (v <= 1UL << 53)
        {
            sink.UnsignedInteger(v);
            return measure ? Digits((long)v) : 0;
        }
        Span<byte> text = stackalloc byte[20];
        Utf8Formatter.TryFormat(v, text, out int n);
        sink.String(text[..n]);
        return n;
    }
}

/// <summary>Float16 and Float32: numbers in their shortest single-precision form; NaN and infinities #NUM!.</summary>
internal sealed class SingleEncoder<T> : CellEncoder where T : unmanaged, IBinaryFloatingPointIeee754<T>
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        float v = float.CreateTruncating(Values<T>(Array)[index]);
        if (!float.IsFinite(v))
        {
            sink.NumError();
            return 5;
        }
        sink.Single(v);
        return measure ? NumberWidth(v) : 0;
    }
}

internal sealed class DoubleEncoder : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        double v = Values<double>(Array)[index];
        if (!double.IsFinite(v))
        {
            sink.NumError();
            return 5;
        }
        sink.Number(v);
        return measure ? NumberWidth(v) : 0;
    }
}

/// <summary>
/// Decimals by value: a number when the shortest round-trip text of the nearest double is the same decimal value
/// (0.1, 123.45), text otherwise (more digits than a double holds).
/// </summary>
internal sealed class DecimalEncoder(int width, int scale) : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        var bytes = Array.Data.Buffers[1].Span.Slice((Array.Offset + index) * width, width);
        Span<byte> text = stackalloc byte[DecimalText.MaxFormatBytes];
        scoped ReadOnlySpan<byte> exact;
        if (width <= 16 && scale >= 0)
        {
            Int128 unscaled = width switch
            {
                4 => MemoryMarshal.Read<int>(bytes),
                8 => MemoryMarshal.Read<long>(bytes),
                _ => MemoryMarshal.Read<Int128>(bytes),
            };
            exact = text[..DecimalText.Format(unscaled, scale, strip: false, text)];
        }
        else
        {
            // Decimal256 (or a negative scale): through BigInteger.
            exact = Encoding.ASCII.GetBytes(DecimalText.Format(new BigInteger(bytes, isUnsigned: false, isBigEndian: false), scale, strip: false));
        }
        int n = exact.Length;
        if (FastDouble.TryParse(exact, out double d) && double.IsFinite(d))
        {
            Span<byte> shortest = stackalloc byte[32];
            d.TryFormat(shortest, out int m, default, CultureInfo.InvariantCulture);
            if (SameValue(exact, shortest[..m]))
            {
                sink.Number(d);
                return m;
            }
        }
        sink.String(exact);
        return n;
    }

    /// <summary>
    /// Whether two decimal texts (optionally with an exponent) denote the same value; false when either has more than
    /// 32 significant digits (a double's text has 17 at most).
    /// </summary>
    internal static bool SameValue(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b)
    {
        Span<byte> da = stackalloc byte[32], db = stackalloc byte[32];
        return Normalize(a, da, out var x) && Normalize(b, db, out var y)
               && x.Negative == y.Negative && x.Exponent == y.Exponent && da[..x.Length].SequenceEqual(db[..y.Length]);
    }

    // The sign, the significant digits (no zeros at either end) into digits, and the exponent of the last one; false when
    // they do not fit. Zeros after a significant digit wait until another follows (the text may end in any number).
    private static bool Normalize(ReadOnlySpan<byte> text, Span<byte> digits, out (bool Negative, int Length, int Exponent) value)
    {
        value = default;
        bool negative = false;
        int i = 0, n = 0, zeros = 0, exponent = 0;
        if (i < text.Length && text[i] is (byte)'-' or (byte)'+') negative = text[i++] == (byte)'-';
        bool afterPoint = false;
        for (; i < text.Length; i++)
        {
            byte c = text[i];
            if (c == (byte)'.') afterPoint = true;
            else if (c is (byte)'e' or (byte)'E')
            {
                exponent += int.Parse(text[(i + 1)..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
                break;
            }
            else
            {
                if (afterPoint) exponent--;
                if (c == (byte)'0')
                {
                    if (n > 0) zeros++;
                }
                else
                {
                    if (n + zeros >= digits.Length) return false;
                    digits.Slice(n, zeros).Fill((byte)'0');
                    n += zeros;
                    zeros = 0;
                    digits[n++] = c;
                }
            }
        }
        if (n > 0) value = (negative, n, exponent + zeros);
        return true;
    }
}

internal sealed class StringEncoder : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        var offsets = Values<int>(Array);
        int start = offsets[index];
        var bytes = Array.Data.Buffers[2].Span.Slice(start, offsets[index + 1] - start);
        sink.String(bytes);
        return measure ? TextWidth(bytes) : 0;
    }
}

internal sealed class LargeStringEncoder : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        var offsets = Values<long>(Array);
        long start = offsets[index];
        var bytes = Array.Data.Buffers[2].Span.Slice(checked((int)start), checked((int)(offsets[index + 1] - start)));
        sink.String(bytes);
        return measure ? TextWidth(bytes) : 0;
    }
}

internal sealed class StringViewEncoder : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        var bytes = ((BinaryViewArray)Array).GetBytes(index);
        sink.String(bytes);
        return measure ? TextWidth(bytes) : 0;
    }
}

internal sealed class DictionaryEncoder<TIndex>(CellEncoder values) : CellEncoder where TIndex : unmanaged, IBinaryInteger<TIndex>
{
    public override void Bind(IArrowArray array)
    {
        base.Bind(array);
        values.Bind(((DictionaryArray)array).Dictionary);
    }

    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        var indices = ((DictionaryArray)Array).Indices;
        int at = int.CreateChecked(MemoryMarshal.Cast<byte, TIndex>(indices.Data.Buffers[1].Span)[indices.Offset + index]);
        return values.Encode(at, sink, measure);
    }
}

internal static class DictionaryEncoder
{
    public static CellEncoder? For(IArrowType indexType, CellEncoder values) => indexType switch
    {
        Int8Type => new DictionaryEncoder<sbyte>(values),
        Int16Type => new DictionaryEncoder<short>(values),
        Int32Type => new DictionaryEncoder<int>(values),
        Int64Type => new DictionaryEncoder<long>(values),
        UInt8Type => new DictionaryEncoder<byte>(values),
        UInt16Type => new DictionaryEncoder<ushort>(values),
        UInt32Type => new DictionaryEncoder<uint>(values),
        UInt64Type => new DictionaryEncoder<ulong>(values),
        _ => null,
    };
}

/// <summary>Date32 (days) or Date64 (milliseconds, midnight only) as a serial number with the date format.</summary>
internal sealed class DateEncoder(ExcelStyle style, long perDay) : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        long days;
        if (perDay == 1)
        {
            days = Values<int>(Array)[index];
        }
        else
        {
            days = Math.DivRem(Values<long>(Array)[index], perDay, out long rem);
            if (rem != 0) throw sink.Refuse("a Date64 value is not at midnight");
        }
        if (!ExcelDates.TryToSerial(days, 0, out double serial))
        {
            Span<byte> date = stackalloc byte[IsoTemporal.MaxDateBytes];
            string text = Encoding.ASCII.GetString(date[..IsoTemporal.FormatDate(days, date)]);
            throw sink.Refuse($"the date {text} is outside Excel's dates (1900-01-01 to 9999-12-31)");
        }
        sink.Integer((long)serial, style.Index); // whole days: integer formatting is much cheaper than a double's
        return style.Width;
    }
}

/// <summary>Timestamps of any unit; a zoned value is written as the wall-clock time in its zone.</summary>
internal sealed class TimestampEncoder(ExcelStyle style, TimestampType type) : CellEncoder
{
    // Instants a day beyond Excel's dates on either side: past them nothing is written, and the arithmetic fits a long.
    private static readonly Int128 MinMicros = (Int128)(-25_568 - 1) * ExcelDates.MicrosPerDay;
    private static readonly Int128 MaxMicros = (Int128)(ExcelDates.MaxUnixDay + 2) * ExcelDates.MicrosPerDay;

    private readonly TimeZoneOffsets? _zone = string.IsNullOrEmpty(type.Timezone) ? null
        : TimeZoneOffsets.For(type.Timezone) ?? throw new ArgumentException($"Unknown time zone '{type.Timezone}'.");

    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        if (!ExcelDates.TryToMicros(Values<long>(Array)[index], type.Unit, out Int128 exact))
            throw sink.Refuse("a timestamp has a sub-microsecond part, which Excel cannot hold");
        if (exact < MinMicros || exact > MaxMicros) throw OutOfRange(sink);
        long micros = (long)exact;
        if (_zone is not null) micros += _zone.OffsetAt(IsoTemporal.FloorSeconds(micros, 1_000_000, out _)) * 1_000_000L;
        var (days, ofDay) = ExcelDates.SplitMicros(micros);
        if (!ExcelDates.TryToSerial(days, ofDay, out double serial)) throw OutOfRange(sink);
        if (ofDay == 0) sink.Integer((long)serial, style.Index);
        else sink.Number(serial, style.Index);
        return style.Width;

        static NotSupportedException OutOfRange(CellSink sink) => sink.Refuse("a timestamp is outside Excel's dates (1900-01-01 to 9999-12-31)");
    }
}

/// <summary>Times of day of any unit, in [00:00, 24:00).</summary>
internal sealed class TimeEncoder(ExcelStyle style, TimeUnit unit, int width) : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        long raw = width == 4 ? Values<int>(Array)[index] : Values<long>(Array)[index];
        if (!ExcelDates.TryToMicros(raw, unit, out Int128 micros))
            throw sink.Refuse("a time has a sub-microsecond part, which Excel cannot hold");
        if (micros < 0 || micros >= ExcelDates.MicrosPerDay)
            throw sink.Refuse("a time of day is outside 00:00 to 24:00");
        sink.Number((long)micros / (double)ExcelDates.MicrosPerDay, style.Index);
        return style.Width;
    }
}

/// <summary>Durations of any unit and sign, as days.</summary>
internal sealed class DurationEncoder(ExcelStyle style, TimeUnit unit) : CellEncoder
{
    public override int Encode(int index, CellSink sink, bool measure)
    {
        if (Array.IsNull(index)) return -1;
        if (!ExcelDates.TryToMicros(Values<long>(Array)[index], unit, out Int128 micros))
            throw sink.Refuse("a duration has a sub-microsecond part, which Excel cannot hold");
        var (days, rem) = Int128.DivRem(micros, ExcelDates.MicrosPerDay);
        sink.Number((long)days + (long)rem / (double)ExcelDates.MicrosPerDay, style.Index);
        return style.Width;
    }
}
