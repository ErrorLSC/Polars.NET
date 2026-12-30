using System.Buffers.Text;
using System.Globalization;
using Kaminari.Sazanami.Text;

namespace Kaminari.Seseragi.Files.Excel.Reading;

/// <summary>
/// Cells as text, for string columns and header names: whole numbers without a fraction (with the leading zeros their
/// format shows, <see cref="ExcelZeroPadding"/>), other numbers in their
/// shortest round-trip form, booleans as <c>true</c>/<c>false</c>, temporal values in ISO 8601 with a space between
/// date and time (<c>2024-05-06 07:08:09.123456</c>, fraction only when not zero), durations as <c>[-]h:mm:ss</c>.
/// Durations read back through <see cref="TryParseDuration"/>.
/// </summary>
internal static class CellText
{
    private const long MicrosPerHour = 3_600_000_000;
    private const long NanosPerSecond = 1_000_000_000;

    /// <summary>The longest text <see cref="TryFormat"/> writes for a non-string cell.</summary>
    public const int MaxLength = 64;

    /// <summary>Writes a non-string cell as UTF-8, numbers with the leading zeros they are shown with when <paramref name="zeros"/>; false for empty and error cells (no text).</summary>
    public static bool TryFormat(in Cell cell, bool date1904, bool zeros, Span<byte> destination, out int written)
    {
        written = 0;
        switch (cell.Type)
        {
            case CellType.Boolean:
                return (cell.Number != 0 ? "true"u8 : "false"u8).TryCopyTo(destination) && Set(cell.Number != 0 ? 4 : 5, out written);
            case CellType.Temporal:
                return cell.Kind == ExcelValueKind.Duration
                    ? FormatDuration(cell.Micros, destination, out written)
                    : FormatTemporal(cell.Kind, cell.Micros, destination, out written);
            case CellType.Number:
                if (zeros && cell.Zeros != 0) return ExcelZeroPadding.TryFormat(cell.Number, cell.Zeros, destination, out written);
                if (cell.Kind is ExcelValueKind.Date or ExcelValueKind.DateTime || (cell.Kind == ExcelValueKind.Time && cell.Number >= 1))
                {
                    if (ExcelDates.TrySplit(cell.Number, date1904, out long days, out long ofDay))
                        return FormatTemporal(ofDay == 0 && cell.Kind == ExcelValueKind.Date ? ExcelValueKind.Date : ExcelValueKind.DateTime,
                            days * ExcelDates.MicrosPerDay + ofDay, destination, out written);
                }
                else if (cell.Kind == ExcelValueKind.Time && cell.Number is >= 0 and < 1)
                {
                    return FormatTemporal(ExcelValueKind.Time, ExcelDates.TimeOfDayMicros(cell.Number), destination, out written);
                }
                else if (cell.Kind == ExcelValueKind.Duration && ExcelDates.TryToDurationMicros(cell.Number, out long d))
                {
                    return FormatDuration(d, destination, out written);
                }
                return FormatNumber(cell.Number, destination, out written);
            default:
                return false;
        }
    }

    /// <summary>A number: integral values below 10^15 as integers, others in shortest round-trip form.</summary>
    public static bool FormatNumber(double value, Span<byte> destination, out int written)
    {
        if (value == Math.Floor(value) && Math.Abs(value) < 1e15)
            return Utf8Formatter.TryFormat((long)value, destination, out written);
        return value.TryFormat(destination, out written, default, CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// A duration as this class writes it (<c>[-]h:mm:ss[.f]</c>, any number of hours), in ISO 8601 (<c>PT26H</c>) or
    /// as .NET writes a <see cref="TimeSpan"/> (<c>[-][d.]hh:mm:ss[.f]</c>), as nanoseconds.
    /// </summary>
    public static bool TryParseDuration(ReadOnlySpan<byte> text, out Int128 nanos) =>
        IsoTemporal.TryParseDuration(text, out nanos) || IsoTemporal.TryParseClockDuration(text, out nanos) || TryParseHours(text, out nanos);

    // [-]h:mm:ss[.f]: hours of any count, minutes and seconds below 60, up to nine fraction digits.
    private static bool TryParseHours(ReadOnlySpan<byte> text, out Int128 nanos)
    {
        nanos = 0;
        bool negative = !text.IsEmpty && text[0] == '-';
        if (negative) text = text[1..];
        int colon = text.IndexOf((byte)':');
        if (colon is < 1 or > 18 || text.Length < colon + 6 || text[colon + 3] != ':'
            || !Utf8Parser.TryParse(text[..colon], out long hours, out int used) || used != colon
            || !TwoDigits(text.Slice(colon + 1, 2), out int minutes) || !TwoDigits(text.Slice(colon + 4, 2), out int seconds)
            || minutes > 59 || seconds > 59)
            return false;
        var rest = text[(colon + 6)..];
        long fraction = 0;
        if (!rest.IsEmpty)
        {
            if (rest[0] != '.' || rest.Length is < 2 or > 10) return false;
            for (int i = 1; i < 10; i++)
            {
                int digit = i < rest.Length ? rest[i] - '0' : 0;
                if ((uint)digit > 9) return false;
                fraction = fraction * 10 + digit;
            }
        }
        Int128 value = ((Int128)hours * 3600 + minutes * 60 + seconds) * NanosPerSecond + fraction;
        nanos = negative ? -value : value;
        return true;

        static bool TwoDigits(ReadOnlySpan<byte> s, out int value)
        {
            value = (s[0] - '0') * 10 + (s[1] - '0');
            return (uint)(s[0] - '0') <= 9 && (uint)(s[1] - '0') <= 9;
        }
    }

    private static bool FormatTemporal(ExcelValueKind kind, long micros, Span<byte> destination, out int written)
    {
        if (kind == ExcelValueKind.Time)
        {
            written = WriteTime(micros, destination);
            return true;
        }
        var (days, ofDay) = ExcelDates.SplitMicros(micros);
        written = IsoTemporal.FormatDate(days, destination);
        if (kind == ExcelValueKind.Date && ofDay == 0) return true;
        destination[written++] = (byte)' ';
        written += WriteTime(ofDay, destination[written..]);
        return true;
    }

    private static bool FormatDuration(long micros, Span<byte> destination, out int written)
    {
        written = 0;
        if (micros < 0)
        {
            destination[written++] = (byte)'-';
            micros = -micros;
        }
        long hours = micros / MicrosPerHour;
        Utf8Formatter.TryFormat(hours, destination[written..], out int n);
        written += n;
        // ":mm:ss[.ffffff]" from the time-of-day writer (skip its hour digits).
        Span<byte> tmp = stackalloc byte[24];
        int t = WriteTime(micros - hours * MicrosPerHour, tmp);
        tmp[2..t].CopyTo(destination[written..]);
        written += t - 2;
        return true;
    }

    // hh:mm:ss[.ffffff] (trailing zeros of the fraction trimmed).
    private static int WriteTime(long micros, Span<byte> d)
    {
        IsoTemporal.FormatClock((int)(micros / 1_000_000), d);
        int fraction = (int)(micros % 1_000_000);
        if (fraction == 0) return 8;
        d[8] = (byte)'.';
        int len = 6;
        while (fraction % 10 == 0)
        {
            fraction /= 10;
            len--;
        }
        for (int i = len; i > 0; i--)
        {
            d[8 + i] = (byte)('0' + fraction % 10);
            fraction /= 10;
        }
        return 9 + len;
    }

    private static bool Set(int n, out int written)
    {
        written = n;
        return true;
    }
}
