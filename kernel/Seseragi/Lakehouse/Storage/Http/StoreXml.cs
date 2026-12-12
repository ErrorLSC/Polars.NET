using System.Buffers.Text;
using System.Globalization;
using System.Text;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Text.Xml;

namespace Kaminari.Seseragi.Lakehouse.Storage.Http;

/// <summary>
/// The XML answers of the stores (listings, block lists, error documents, STS credentials), read in place from the
/// answer's body by Sazanami's span scanner: no stream, no string per element. An answer of another form is refused
/// with a <see cref="FormatException"/>, which the clients turn into a <see cref="StorageException"/> naming the
/// request. The scanner is lenient where a validating reader is not, so what a listing must hold is checked here: its
/// root element by name, and that the root ends (an answer cut between two elements would otherwise lose keys).
/// </summary>
internal static class StoreXml
{
    /// <summary>
    /// The scanner at the start tag of a document's root element, which must be <paramref name="root"/>: anything but
    /// whitespace, comments and declarations before it is not an XML answer.
    /// </summary>
    public static XmlSpanScanner<XmlFormatRefusal> Root(ReadOnlySpan<byte> document, ReadOnlySpan<byte> root)
    {
        var x = Scanner(document);
        while (x.Read())
        {
            if (x.Token == XmlToken.StartElement)
            {
                if (!x.Is(root))
                    throw new FormatException($"it is a <{Utf8Text.Shown(x.LocalName)}> document, not <{Encoding.UTF8.GetString(root)}>.");
                return x;
            }
            if (x.Token != XmlToken.Text || !XmlText.Trim(x.Text).IsEmpty) break;
        }
        throw new FormatException($"it is not an XML document (<{Encoding.UTF8.GetString(root)}> expected).");
    }

    /// <summary>
    /// Moves to the next child element of the current element (whose start tag was read, and which is not empty);
    /// false at its end tag. An answer that ends first was cut short.
    /// </summary>
    public static bool NextChild(ref XmlSpanScanner<XmlFormatRefusal> x)
    {
        while (x.Read())
        {
            if (x.Token == XmlToken.StartElement) return true;
            if (x.Token == XmlToken.EndElement) return false;
        }
        throw new FormatException("it ends before its elements do: the answer was cut short.");
    }

    /// <summary>
    /// The text of the current element (at its start tag), read to its end tag: its text and CDATA sections as one
    /// string, entities decoded; empty for an empty element. An element inside is refused.
    /// </summary>
    public static string Text(ref XmlSpanScanner<XmlFormatRefusal> x) => Leaf(ref x, out var raw) ?? Encoding.UTF8.GetString(raw);

    /// <summary>The whole number of the current element (a size), surrounding whitespace allowed.</summary>
    public static long Long(ref XmlSpanScanner<XmlFormatRefusal> x)
    {
        if (Leaf(ref x, out var raw) is { } text) return long.Parse(text, NumberStyles.Integer, CultureInfo.InvariantCulture);
        raw = XmlText.Trim(raw);
        return Utf8Parser.TryParse(raw, out long value, out int used) && used == raw.Length
            ? value
            : throw new FormatException($"'{Utf8Text.Shown(raw)}' is not a whole number.");
    }

    /// <summary>
    /// The time of the current element: RFC 1123 (Azure's <c>Last-Modified</c>) or ISO 8601 (S3's), a time without an
    /// offset in UTC; other forms as <see cref="DateTimeOffset.Parse(string, IFormatProvider, DateTimeStyles)"/> reads them.
    /// </summary>
    public static DateTimeOffset Time(ref XmlSpanScanner<XmlFormatRefusal> x)
    {
        string? text = Leaf(ref x, out var raw);
        if (text is null)
        {
            raw = XmlText.Trim(raw);
            if (Utf8Parser.TryParse(raw, out DateTimeOffset rfc, out int used, 'R') && used == raw.Length) return rfc;
            if (IsoTemporal.TryParseDatetime(raw, out Int128 nanos, out _))
            {
                Int128 ticks = nanos / 100 + DateTimeOffset.UnixEpoch.UtcTicks;
                if (ticks >= DateTimeOffset.MinValue.UtcTicks && ticks <= DateTimeOffset.MaxValue.UtcTicks)
                    return new DateTimeOffset((long)ticks, TimeSpan.Zero);
            }
            text = Encoding.UTF8.GetString(raw);
        }
        return DateTimeOffset.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal);
    }

    /// <summary>
    /// The text of the first element of each of <paramref name="names"/>, anywhere in an answer (null where there is
    /// none); what was found before the answer turned out malformed is kept, and the <see cref="FormatException"/>
    /// thrown.
    /// </summary>
    public static void FirstTexts(ReadOnlySpan<byte> document, ReadOnlySpan<string> names, Span<string?> texts)
    {
        var x = Scanner(document);
        int left = names.Length;
        while (left > 0 && x.Read())
        {
            if (x.Token != XmlToken.StartElement) continue;
            for (int i = 0; i < names.Length; i++)
            {
                if (texts[i] is null && Ascii.Equals(x.LocalName, names[i]))
                {
                    texts[i] = Text(ref x);
                    left--;
                    break;
                }
            }
        }
    }

    /// <summary>The text of the first element named <paramref name="name"/> anywhere in an answer, or null (also when it is not XML).</summary>
    public static string? FirstText(ReadOnlySpan<byte> document, string name)
    {
        Span<string?> text = [null];
        try
        {
            FirstTexts(document, [name], text);
        }
        catch (FormatException)
        {
            // Not XML: no such element.
        }
        return text[0];
    }

    /// <summary>
    /// The <c>Code</c> and <c>Message</c> of an error document (S3's, Azure's, GCS's XML API, STS); nulls when the
    /// answer holds none or is not XML (the status says enough then).
    /// </summary>
    public static (string? Code, string? Message) Error(ReadOnlySpan<byte> document)
    {
        Span<string?> found = [null, null];
        if (!document.IsEmpty)
        {
            try
            {
                FirstTexts(document, ["Code", "Message"], found);
            }
            catch (FormatException)
            {
                // Not XML, or cut short: what was read before is kept.
            }
        }
        return (found[0], found[1]);
    }

    /// <summary>Whether an answer is an error document (its root element is <c>Error</c>).</summary>
    public static bool IsError(ReadOnlySpan<byte> document)
    {
        if (document.IsEmpty) return false;
        try
        {
            Root(document, "Error"u8);
            return true;
        }
        catch (FormatException)
        {
            return false;
        }
    }

    private static XmlSpanScanner<XmlFormatRefusal> Scanner(ReadOnlySpan<byte> document)
    {
        int start = XmlText.Utf8Start(document);
        return start >= 0 ? new(document[start..]) : throw new FormatException("it is UTF-16 text: stores answer in UTF-8.");
    }

    // The content of a leaf element, the scanner left at its end tag: null with the raw bytes when they are the text as
    // it is (one text without entities, or one CDATA section; empty for an empty element), else the decoded string.
    private static string? Leaf(ref XmlSpanScanner<XmlFormatRefusal> x, out ReadOnlySpan<byte> raw)
    {
        raw = default;
        if (x.IsEmptyElement) return null;
        string? text = null;
        bool any = false;
        while (x.Read())
        {
            switch (x.Token)
            {
                case XmlToken.Text when !any && (x.IsCData || x.Text.IndexOf((byte)'&') < 0):
                    raw = x.Text;
                    any = true;
                    break;
                case XmlToken.Text:
                    text = (text ?? Encoding.UTF8.GetString(raw))
                           + (x.IsCData ? Encoding.UTF8.GetString(x.Text) : XmlText.DecodeString<XmlFormatRefusal>(x.Text));
                    any = true;
                    break;
                case XmlToken.EndElement:
                    return text;
                default:
                    throw new FormatException($"an element <{Utf8Text.Shown(x.LocalName)}> stands where text is read.");
            }
        }
        throw new FormatException("it ends inside an element: the answer was cut short.");
    }
}
