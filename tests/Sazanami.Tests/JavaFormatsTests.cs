using System.Buffers;
using System.Globalization;
using System.Text;
using System.Numerics;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Variants;

namespace Sazanami.Tests;

/// <summary>
/// The span writers of <see cref="JavaNumbers"/> and <see cref="JavaTime"/> against the string formatters they
/// replaced (kept below as the reference, checked against Spark by the variant oracles before): random values and the
/// edges (layout bounds 10^-3 and 10^7, one-digit shortest values, subnormals, signed zeros, non-finite values, years
/// before 1 and after 9999, every decimal scale).
/// </summary>
public class JavaFormatsTests
{
    private static string Utf8(ReadOnlySpan<byte> bytes) => Encoding.UTF8.GetString(bytes);

    private static IEnumerable<double> Doubles()
    {
        var random = new Random(20261129);
        double[] edges = [0.0, -0.0, double.NaN, double.PositiveInfinity, double.NegativeInfinity, double.Epsilon, -double.Epsilon,
            double.MaxValue, double.MinValue, 1e7, 9999999.999999998, 1e-3, 0.0009999999999999998, 1, 10, 100, 0.1, 0.5, 1e22, 1e23, 5e-324,
            2.2250738585072014E-308, 123456789012345678, 1.0E-5, 9.999999999999999E22, 0.001, 1234567.0, 12345678.0, 4.35, 2.0E-3];
        foreach (double e in edges) yield return e;
        for (int i = 0; i < 20000; i++)
        {
            yield return BitConverter.Int64BitsToDouble(random.NextInt64());
            yield return Math.Round(random.NextDouble() * Math.Pow(10, random.Next(-8, 12)), random.Next(0, 10));
            yield return random.Next(-1000, 1000) * Math.Pow(10, random.Next(-10, 10));
        }
    }

    [Fact]
    public void Doubles_AreWrittenAsTheReferenceWrites()
    {
        Span<byte> room = stackalloc byte[JavaNumbers.MaxBytes];
        foreach (double d in Doubles())
        {
            if (double.IsNaN(d) && BitConverter.DoubleToInt64Bits(d) != BitConverter.DoubleToInt64Bits(double.NaN)) continue;
            Assert.Equal(ReferenceNumbers.Double(d), Utf8(room[..JavaNumbers.Double(d, room)]));
        }
    }

    [Fact]
    public void Floats_AreWrittenAsTheReferenceWrites()
    {
        Span<byte> room = stackalloc byte[JavaNumbers.MaxBytes];
        var random = new Random(7);
        float[] edges = [0f, -0f, float.NaN, float.PositiveInfinity, float.NegativeInfinity, float.Epsilon, float.MaxValue, float.MinValue, 1e7f, 1e-3f, 464749.125f, 1.1529216E18f, 0.1f];
        foreach (float f in edges.Concat(Enumerable.Range(0, 40000).Select(_ => BitConverter.Int32BitsToSingle(random.Next(int.MinValue, int.MaxValue)))))
        {
            if (float.IsNaN(f)) continue; // NaNs of other payloads print alike; the edge above covers NaN
            Assert.Equal(ReferenceNumbers.Float(f), Utf8(room[..JavaNumbers.Float(f, room)]));
        }
        Assert.Equal("NaN", Utf8(room[..JavaNumbers.Float(float.NaN, room)]));
    }

    [Fact]
    public void DatesAndTimes_AreWrittenAsTheReferenceWrites()
    {
        Span<byte> room = stackalloc byte[JavaTime.MaxBytes];
        var random = new Random(11);
        long[] days = [0, -1, 1, -719528, -719529, 2932896, 2932897, int.MaxValue, int.MinValue, 19723, -365, 10957];
        foreach (long d in days.Concat(Enumerable.Range(0, 20000).Select(_ => (long)random.Next(int.MinValue, int.MaxValue))))
            Assert.Equal(ReferenceTime.Date(d), Utf8(room[..JavaTime.Date(d, room)]));
        long[] micros = [0, -1, 1, 999_999, 1_000_000, -86_400_000_000, long.MaxValue / 2, long.MinValue / 2, 1_700_000_000_123_400];
        foreach (long m in micros.Concat(Enumerable.Range(0, 20000).Select(_ => random.NextInt64(-(1L << 60), 1L << 60))))
        {
            Assert.Equal(ReferenceTime.DateTime(m), Utf8(room[..JavaTime.DateTime(m, room)]));
            Assert.Equal(ReferenceTime.DateTimeNanos(m), Utf8(room[..JavaTime.DateTimeNanos(m, room)]));
        }
        foreach (long t in ((long[])[0, 1, 999_999, 1_000_000, 86_399_999_999]).Concat(Enumerable.Range(0, 5000).Select(_ => random.NextInt64(0, 86_400_000_000))))
            Assert.Equal(ReferenceTime.Time(t), Utf8(room[..JavaTime.Time(t, room)]));
        Assert.Throws<ArgumentOutOfRangeException>(() => JavaTime.Time(86_400_000_000, new byte[JavaTime.MaxBytes]));
        Assert.Throws<ArgumentOutOfRangeException>(() => JavaTime.Time(-1, new byte[JavaTime.MaxBytes]));
    }

    [Fact]
    public void Decimals_AreWrittenAsTheReferenceWrites()
    {
        // (DecimalText.Format, which the variant writers and the lakehouse statistics share; with its string overloads)
        Span<byte> room = stackalloc byte[DecimalText.MaxFormatBytes + 5];
        var random = new Random(13);
        Int128 max = Int128.Parse("99999999999999999999999999999999999999", CultureInfo.InvariantCulture);
        Int128[] edges = [0, 1, -1, 10, -10, 100, 1000, 120, -120, 5, max, -max];
        foreach (Int128 u in edges.Concat(Enumerable.Range(0, 20000).Select(_ => (Int128)random.NextInt64() * random.Next(1, 1000) / (Int128)Math.Pow(10, random.Next(0, 6)))))
        {
            for (int scale = 0; scale <= 38; scale += random.Next(1, 4))
            {
                foreach (bool strip in (bool[])[true, false])
                {
                    string expected = Reference(u, scale, strip);
                    Assert.Equal(expected, Utf8(room[..DecimalText.Format(u, scale, strip, room)]));
                    Assert.Equal(expected, DecimalText.Format(u, scale, strip));
                    Assert.Equal(expected, DecimalText.Format((BigInteger)u, scale, strip));
                }
            }
        }
        // The widest values (39 digits), every digit after the point at scale 38.
        Assert.Equal("-170141183460469231731687303715884105728", Utf8(room[..DecimalText.Format(Int128.MinValue, 0, strip: true, room)]));
        Assert.Equal("-1.70141183460469231731687303715884105728", Utf8(room[..DecimalText.Format(Int128.MinValue, 38, strip: false, room)]));
        Assert.Equal("1.70141183460469231731687303715884105727", Utf8(room[..DecimalText.Format(Int128.MaxValue, 38, strip: true, room)]));
        Assert.Equal("-0.00000000000000000000000000000000000001", Utf8(room[..DecimalText.Format(-1, 38, strip: false, room)]));
        Assert.Equal("0", Utf8(room[..DecimalText.Format(0, 38, strip: true, room)]));
        Assert.Equal("100", Utf8(room[..DecimalText.Format(10000, 2, strip: true, room)]));
        // Negative scales: zeros after the digits (none after a zero), as BigDecimal.toPlainString.
        Assert.Equal("-12300", Utf8(room[..DecimalText.Format(-123, -2, strip: true, room)]));
        Assert.Equal("0", Utf8(room[..DecimalText.Format(0, -3, strip: false, room)]));
        Assert.Equal("-12300", DecimalText.Format(-123, -2, strip: false));
        Assert.Equal("0", DecimalText.Format(BigInteger.Zero, -3, strip: false));
        // Beyond 128 bits.
        BigInteger wide = BigInteger.Parse("-123456789012345678901234567890123456789012345", CultureInfo.InvariantCulture);
        Assert.Equal("-1234567890123456789012345678901234567890.12345", DecimalText.Format(wide, 5, strip: false));
        Assert.Equal("-12345678901234567890123456789012345678901.2345", DecimalText.Format(wide * 10 / 10, 4, strip: true));
        Assert.Equal("-123456789012345678901234567890123456789012.345", DecimalText.Format(wide * 100, 5, strip: true));
    }

    // VariantCast.DecimalText before the span writers.
    private static string Reference(Int128 unscaled, int scale, bool strip)
    {
        string digits = Int128.Abs(unscaled).ToString(CultureInfo.InvariantCulture);
        if (scale > 0)
        {
            digits = digits.PadLeft(scale + 1, '0');
            string fraction = digits[^scale..];
            if (strip) fraction = fraction.TrimEnd('0');
            digits = fraction.Length == 0 ? digits[..^scale] : digits[..^scale] + "." + fraction;
        }
        return unscaled < 0 && digits.Any(static c => c is not ('0' or '.')) ? "-" + digits : digits;
    }
}

// ---- the string formatters the span writers replaced (unchanged but for their names) --------------------------------

file static class ReferenceNumbers
{
    private static readonly SearchValues<char> Exponent = SearchValues.Create("Ee");

    public static string Double(double d) => double.IsFinite(d)
        ? Format(TwoDigitsAtLeast(d.ToString("R", CultureInfo.InvariantCulture), d.ToString("E1", CultureInfo.InvariantCulture)), d == 0 && double.IsNegative(d))
        : NonFinite(double.IsNaN(d), double.IsPositiveInfinity(d));

    public static string Float(float f) => float.IsFinite(f)
        ? Format(TwoDigitsAtLeast(f.ToString("R", CultureInfo.InvariantCulture), f.ToString("E1", CultureInfo.InvariantCulture)), f == 0 && float.IsNegative(f))
        : NonFinite(float.IsNaN(f), float.IsPositiveInfinity(f));

    /// <summary>
    /// The shortest digits .NET found, or, when that is a single digit, the value rounded to two digits (Java takes the
    /// closest two-digit decimal then: 4.9E-324, not 5.0E-324; it rounds to the value as the one digit did).
    /// </summary>
    private static string TwoDigitsAtLeast(string shortest, string twoDigits) => SignificantDigits(shortest) <= 1 ? twoDigits : shortest;

    /// <summary>The significant digits of a number's text: those of the mantissa, zeros around them left out.</summary>
    private static int SignificantDigits(string text)
    {
        int e = text.AsSpan().IndexOfAny(Exponent);
        ReadOnlySpan<char> mantissa = e >= 0 ? text.AsSpan(0, e) : text;
        Span<char> digits = stackalloc char[mantissa.Length];
        int count = 0;
        foreach (char c in mantissa)
        {
            if (char.IsAsciiDigit(c)) digits[count++] = c;
        }
        return digits[..count].Trim('0').Length;
    }

    private static string NonFinite(bool nan, bool positive) => nan ? "NaN" : positive ? "Infinity" : "-Infinity";

    /// <summary>
    /// Java's layout of the shortest digits .NET found ("R"): plain with at least one fractional digit when
    /// 10^-3 &lt;= |x| &lt; 10^7, else one digit, a point, the rest (at least one digit) and <c>E</c> with the exponent.
    /// </summary>
    private static string Format(string shortest, bool negativeZero)
    {
        bool negative = shortest.StartsWith('-') || negativeZero;
        string text = shortest.TrimStart('-');
        int exponent = 0;
        int e = text.AsSpan().IndexOfAny(Exponent);
        if (e >= 0)
        {
            exponent = int.Parse(text[(e + 1)..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
            text = text[..e];
        }
        int point = text.IndexOf('.');
        string integer = point < 0 ? text : text[..point], fraction = point < 0 ? "" : text[(point + 1)..];
        // All digits, and where the point goes in them.
        string digits = (integer + fraction).TrimStart('0');
        if (digits.Length == 0) return negative ? "-0.0" : "0.0";
        int leadingZeros = (integer + fraction).Length - digits.Length;
        int scientific = integer.Length - leadingZeros - 1 + exponent; // the value is d.ddd × 10^scientific
        digits = digits.TrimEnd('0');

        var result = new StringBuilder(digits.Length + 8);
        if (negative) result.Append('-');
        if (scientific >= -3 && scientific < 7)
        {
            if (scientific >= 0)
            {
                string whole = digits.Length > scientific + 1 ? digits[..(scientific + 1)] : digits.PadRight(scientific + 1, '0');
                string rest = digits.Length > scientific + 1 ? digits[(scientific + 1)..] : "0";
                result.Append(whole).Append('.').Append(rest);
            }
            else
            {
                result.Append("0.").Append('0', -scientific - 1).Append(digits);
            }
        }
        else
        {
            result.Append(digits[0]).Append('.').Append(digits.Length > 1 ? digits[1..] : "0").Append('E').Append(scientific);
        }
        return result.ToString();
    }
}

/// <summary>Dates and times as Java's <c>LocalDate.toString</c> and ISO local date-time formats print them, any year.</summary>
file static class ReferenceTime
{
    private const long SecondsPerDay = 86_400;

    /// <summary>A date (days since 1970-01-01) as <c>yyyy-MM-dd</c>; years beyond 9999 with a plus sign.</summary>
    public static string Date(long days)
    {
        var (year, month, day) = Civil(days);
        string y = year switch
        {
            > 9999 => "+" + year.ToString(CultureInfo.InvariantCulture),
            < 0 => "-" + (-year).ToString("D4", CultureInfo.InvariantCulture),
            _ => year.ToString("D4", CultureInfo.InvariantCulture),
        };
        return $"{y}-{month:D2}-{day:D2}";
    }

    /// <summary>
    /// Microseconds since the epoch as <c>yyyy-MM-dd HH:mm:ss</c> and, when not zero, the fraction of the second
    /// without trailing zeros.
    /// </summary>
    public static string DateTime(long micros) => DateTime(micros, 1_000_000, 6);

    /// <summary>Nanoseconds since the epoch as <see cref="DateTime(long)"/> prints microseconds, up to nine fraction digits.</summary>
    public static string DateTimeNanos(long nanos) => DateTime(nanos, 1_000_000_000, 9);

    /// <summary>
    /// Microseconds since midnight as <c>HH:mm:ss</c> and, when not zero, the fraction of the second without trailing
    /// zeros (Spark's text of a TIME value).
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">The value is not within a day.</exception>
    public static string Time(long micros)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(micros);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(micros, SecondsPerDay * 1_000_000);
        return TimeOfDay(micros, 1_000_000, 6);
    }

    // Units since the epoch (perSecond of them a second) as a date and a time of day.
    private static string DateTime(long units, long perSecond, int digits)
    {
        long perDay = SecondsPerDay * perSecond;
        long days = Math.DivRem(units, perDay, out long ofDay);
        if (ofDay < 0)
        {
            days--;
            ofDay += perDay;
        }
        return Date(days) + " " + TimeOfDay(ofDay, perSecond, digits);
    }

    // Units since midnight as HH:mm:ss and the fraction without trailing zeros, when not zero.
    private static string TimeOfDay(long units, long perSecond, int digits)
    {
        long seconds = Math.DivRem(units, perSecond, out long fraction);
        string time = string.Create(CultureInfo.InvariantCulture, $"{seconds / 3600:D2}:{seconds / 60 % 60:D2}:{seconds % 60:D2}");
        return fraction == 0 ? time : time + "." + fraction.ToString("D" + digits, CultureInfo.InvariantCulture).TrimEnd('0');
    }

    /// <summary>The proleptic Gregorian date of a day number (days since 1970-01-01).</summary>
    private static (long Year, int Month, int Day) Civil(long days)
    {
        // Howard Hinnant's civil_from_days.
        long z = days + 719_468;
        long era = (z >= 0 ? z : z - 146_096) / 146_097;
        long doe = z - era * 146_097;
        long yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        long doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        long mp = (5 * doy + 2) / 153;
        int day = (int)(doy - (153 * mp + 2) / 5 + 1);
        int month = (int)(mp < 10 ? mp + 3 : mp - 9);
        long year = yoe + era * 400 + (month <= 2 ? 1 : 0);
        return (year, month, day);
    }
}
