using System.Globalization;
using System.Numerics;
using System.Text;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Variants;

/// <summary>
/// Doubles and floats as Java's <c>Double.toString</c> / <c>Float.toString</c> print them (JDK 19 and later): the
/// shortest decimal of at least two digits that rounds to the value, the closest when several do (decimals as
/// <c>BigDecimal.toPlainString</c> prints them: <see cref="Text.DecimalText.Format(Int128, int, bool, Span{byte})"/>).
/// Written as UTF-8 into a span (nothing allocated).
/// </summary>
internal static class JavaNumbers
{
    /// <summary>The most bytes <see cref="Double(double, Span{byte})"/> and <see cref="Float(float, Span{byte})"/> write.</summary>
    public const int MaxBytes = 32;

    public static int Double(double d, Span<byte> destination) => Write(d, destination);

    public static int Float(float f, Span<byte> destination) => Write(f, destination);

    /// <inheritdoc cref="Double(double, Span{byte})"/>
    public static string Double(double d)
    {
        Span<byte> text = stackalloc byte[MaxBytes];
        return Encoding.UTF8.GetString(text[..Double(d, text)]);
    }

    /// <inheritdoc cref="Float(float, Span{byte})"/>
    public static string Float(float f)
    {
        Span<byte> text = stackalloc byte[MaxBytes];
        return Encoding.UTF8.GetString(text[..Float(f, text)]);
    }

    /// <summary>
    /// Java's layout of the shortest digits: plain with at least one fractional digit when 10^-3 &lt;= |x| &lt; 10^7,
    /// else one digit, a point, the rest (at least one digit) and <c>E</c> with the exponent.
    /// </summary>
    private static int Write<T>(T value, Span<byte> destination) where T : IFloatingPointIeee754<T>, IUtf8SpanFormattable
    {
        if (T.IsNaN(value)) return Copy("NaN"u8, destination);
        if (T.IsInfinity(value)) return Copy(T.IsNegative(value) ? "-Infinity"u8 : "Infinity"u8, destination);
        int at = 0;
        if (T.IsNegative(value)) destination[at++] = (byte)'-'; // -0.0 too
        if (T.IsZero(value)) return at + Copy("0.0"u8, destination[at..]);
        Span<byte> digits = stackalloc byte[MaxBytes];
        int count = FloatText.Digits(value, digits, out int exponent);
        if (count <= 1) count = TwoDigits(value, digits, out exponent);
        if (exponent is >= -3 and < 7)
        {
            if (exponent >= 0)
            {
                // The whole part (zeros past the digits), the point, the fraction (a zero when there is none).
                for (int i = 0; i <= exponent; i++) destination[at++] = i < count ? digits[i] : (byte)'0';
                destination[at++] = (byte)'.';
                if (count > exponent + 1)
                {
                    digits[(exponent + 1)..count].CopyTo(destination[at..]);
                    at += count - exponent - 1;
                }
                else
                {
                    destination[at++] = (byte)'0';
                }
            }
            else
            {
                destination[at++] = (byte)'0';
                destination[at++] = (byte)'.';
                for (int i = 0; i < -exponent - 1; i++) destination[at++] = (byte)'0';
                digits[..count].CopyTo(destination[at..]);
                at += count;
            }
            return at;
        }
        destination[at++] = digits[0];
        destination[at++] = (byte)'.';
        if (count > 1)
        {
            digits[1..count].CopyTo(destination[at..]);
            at += count - 1;
        }
        else
        {
            destination[at++] = (byte)'0';
        }
        destination[at++] = (byte)'E';
        exponent.TryFormat(destination[at..], out int written, default, CultureInfo.InvariantCulture);
        return at + written;
    }

    /// <summary>
    /// When the shortest digits are one, Java takes the closest two-digit decimal (4.9E-324, not 5.0E-324): the value
    /// rounded to two significant digits, a zero at the end left out.
    /// </summary>
    private static int TwoDigits<T>(T value, Span<byte> digits, out int exponent) where T : IFloatingPointIeee754<T>, IUtf8SpanFormattable
    {
        Span<byte> text = stackalloc byte[MaxBytes];
        T.Abs(value).TryFormat(text, out int length, "E1", CultureInfo.InvariantCulture); // d.dE±xxx
        text = text[..length];
        digits[0] = text[0];
        digits[1] = text[2];
        exponent = int.Parse(text[4..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
        return digits[1] == '0' ? 1 : 2;
    }

    private static int Copy(ReadOnlySpan<byte> text, Span<byte> destination)
    {
        text.CopyTo(destination);
        return text.Length;
    }
}

/// <summary>
/// Dates and times as Java's <c>LocalDate.toString</c> and ISO local date-time formats print them, any year, written
/// as UTF-8 into a span (nothing allocated).
/// </summary>
internal static class JavaTime
{
    private const long SecondsPerDay = 86_400;

    /// <summary>The most bytes a date, a time or a date and time take.</summary>
    public const int MaxBytes = 64;

    /// <summary>A date (days since 1970-01-01) as <c>yyyy-MM-dd</c>; years beyond 9999 with a plus sign.</summary>
    public static int Date(long days, Span<byte> destination)
    {
        var (year, month, day) = IsoTemporal.CivilFromDays(days);
        int at = 0;
        if (year > 9999) destination[at++] = (byte)'+';
        if (year < 0) destination[at++] = (byte)'-';
        long magnitude = Math.Abs(year);
        magnitude.TryFormat(destination[at..], out int written, magnitude > 9999 ? default : "D4", CultureInfo.InvariantCulture);
        at += written;
        destination[at++] = (byte)'-';
        at += TwoDigits(month, destination[at..]);
        destination[at++] = (byte)'-';
        return at + TwoDigits(day, destination[at..]);
    }

    /// <summary>
    /// Microseconds since the epoch as <c>yyyy-MM-dd HH:mm:ss</c> (or with <paramref name="separator"/> <c>T</c>, as
    /// Java's <c>ISO_LOCAL_DATE_TIME</c>) and, when not zero, the fraction of the second without trailing zeros.
    /// </summary>
    public static int DateTime(long micros, Span<byte> destination, byte separator = (byte)' ') => DateTime(micros, 1_000_000, 6, destination, separator);

    /// <summary>Nanoseconds since the epoch as <see cref="DateTime(long, Span{byte}, byte)"/> writes microseconds, up to nine fraction digits.</summary>
    public static int DateTimeNanos(long nanos, Span<byte> destination, byte separator = (byte)' ') => DateTime(nanos, 1_000_000_000, 9, destination, separator);

    /// <summary>
    /// Microseconds since midnight as <c>HH:mm:ss</c> and, when not zero, the fraction of the second without trailing
    /// zeros (Spark's text of a TIME value).
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">The value is not within a day.</exception>
    public static int Time(long micros, Span<byte> destination)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(micros);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(micros, SecondsPerDay * 1_000_000);
        return TimeOfDay(micros, 1_000_000, 6, destination);
    }

    /// <inheritdoc cref="Date(long, Span{byte})"/>
    public static string Date(long days) => Text(days, static (v, d) => Date(v, d));

    /// <inheritdoc cref="DateTime(long, Span{byte}, byte)"/>
    public static string DateTime(long micros, char separator = ' ')
    {
        Span<byte> text = stackalloc byte[MaxBytes];
        return Encoding.UTF8.GetString(text[..DateTime(micros, 1_000_000, 6, text, (byte)separator)]);
    }

    /// <inheritdoc cref="DateTimeNanos(long, Span{byte}, byte)"/>
    public static string DateTimeNanos(long nanos, char separator = ' ')
    {
        Span<byte> text = stackalloc byte[MaxBytes];
        return Encoding.UTF8.GetString(text[..DateTime(nanos, 1_000_000_000, 9, text, (byte)separator)]);
    }

    /// <inheritdoc cref="Time(long, Span{byte})"/>
    public static string Time(long micros) => Text(micros, static (v, d) => Time(v, d));

    private delegate int Writer(long value, Span<byte> destination);

    private static string Text(long value, Writer write)
    {
        Span<byte> text = stackalloc byte[MaxBytes];
        return Encoding.UTF8.GetString(text[..write(value, text)]);
    }

    // Units since the epoch (perSecond of them a second) as a date and a time of day.
    private static int DateTime(long units, long perSecond, int digits, Span<byte> destination, byte separator)
    {
        long perDay = SecondsPerDay * perSecond;
        long days = Math.DivRem(units, perDay, out long ofDay);
        if (ofDay < 0)
        {
            days--;
            ofDay += perDay;
        }
        int at = Date(days, destination);
        destination[at++] = separator;
        return at + TimeOfDay(ofDay, perSecond, digits, destination[at..]);
    }

    // Units since midnight as HH:mm:ss and the fraction without trailing zeros, when not zero.
    private static int TimeOfDay(long units, long perSecond, int digits, Span<byte> destination)
    {
        long seconds = Math.DivRem(units, perSecond, out long fraction);
        int at = TwoDigits((int)(seconds / 3600), destination);
        destination[at++] = (byte)':';
        at += TwoDigits((int)(seconds / 60 % 60), destination[at..]);
        destination[at++] = (byte)':';
        at += TwoDigits((int)(seconds % 60), destination[at..]);
        if (fraction == 0) return at;
        destination[at++] = (byte)'.';
        int last = at + digits;
        for (int i = last - 1; i >= at; i--)
        {
            destination[i] = (byte)('0' + fraction % 10);
            fraction /= 10;
        }
        while (destination[last - 1] == '0') last--;
        return last;
    }

    private static int TwoDigits(int value, Span<byte> destination)
    {
        destination[0] = (byte)('0' + value / 10);
        destination[1] = (byte)('0' + value % 10);
        return 2;
    }
}
