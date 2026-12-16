using System.Buffers.Text;
using System.Globalization;
using System.Text;
using Kaminari.Sazanami.Text;

namespace Kaminari.Seseragi.Lakehouse.Storage.Http;

/// <summary>The values of the stores' answers written as text, in XML elements and JSON strings alike: sizes and times.</summary>
internal static class StoreText
{
    /// <summary>A whole number, surrounding ASCII whitespace allowed.</summary>
    /// <exception cref="FormatException">It is not one a long holds.</exception>
    public static long Long(ReadOnlySpan<byte> text)
    {
        text = text[Ascii.Trim(text)];
        return Utf8Parser.TryParse(text, out long value, out int used) && used == text.Length
            ? value
            : throw new FormatException($"'{Utf8Text.Shown(text)}' is not a whole number.");
    }

    /// <summary>
    /// A time: RFC 1123 (Azure's <c>Last-Modified</c>) or ISO 8601 (S3's, GCS's, AWS credentials'), a time without an
    /// offset in UTC; other forms as <see cref="DateTimeOffset.Parse(string, IFormatProvider, DateTimeStyles)"/> reads them.
    /// </summary>
    /// <exception cref="FormatException">It is not a time.</exception>
    public static DateTimeOffset Time(ReadOnlySpan<byte> text)
    {
        text = text[Ascii.Trim(text)];
        if (Utf8Parser.TryParse(text, out DateTimeOffset rfc, out int used, 'R') && used == text.Length) return rfc;
        if (IsoTemporal.TryParseDatetime(text, out Int128 nanos, out _))
        {
            Int128 ticks = EpochUnits.TicksOfNanos(nanos) + DateTimeOffset.UnixEpoch.UtcTicks;
            if (ticks >= DateTimeOffset.MinValue.UtcTicks && ticks <= DateTimeOffset.MaxValue.UtcTicks)
                return new DateTimeOffset((long)ticks, TimeSpan.Zero);
        }
        return DateTimeOffset.Parse(Encoding.UTF8.GetString(text), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal);
    }
}
