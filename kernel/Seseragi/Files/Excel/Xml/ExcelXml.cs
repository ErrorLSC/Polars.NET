using System.Buffers.Text;
using System.Runtime.CompilerServices;
using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Text.Xml;

namespace Kaminari.Seseragi.Files.Excel.Xml;

/// <summary>
/// The workbook side of the XML the readers parse: malformed XML is refused as an <see cref="ExcelFormatException"/>
/// (the type argument of <see cref="XmlSpanScanner{TRefusal}"/> and of <see cref="XmlText"/>'s decoders), OOXML's
/// <c>_xHHHH_</c> escapes, and the values of cells and attributes.
/// </summary>
internal readonly struct ExcelXml : IXmlRefusal
{
    public static Exception Malformed(string message) => new ExcelFormatException(message);

    /// <summary>The refusal of a part that is not UTF-8.</summary>
    public static ExcelFormatException Utf16Part() => new("UTF-16 encoded workbook parts are not supported.");

    /// <summary>
    /// Decodes OOXML's <c>_xHHHH_</c> escapes (UTF-16 code units, for characters XML cannot carry) in place.
    /// Returns the new length. Unpaired surrogates become U+FFFD.
    /// </summary>
    public static int DecodeEscapes(Span<byte> text)
    {
        int at = text.IndexOf("_x"u8);
        if (at < 0) return text.Length;
        int read = at, written = at;
        while (read < text.Length)
        {
            if (TryEscape(text[read..], out char unit))
            {
                read += 7;
                int scalar = unit;
                if (char.IsHighSurrogate(unit) && TryEscape(text[read..], out char low) && char.IsLowSurrogate(low))
                {
                    read += 7;
                    scalar = char.ConvertToUtf32(unit, low);
                }
                else if (char.IsSurrogate(unit))
                {
                    scalar = 0xFFFD;
                }
                written += new Rune(scalar).EncodeToUtf8(text[written..]);
                continue;
            }
            text[written++] = text[read++];
        }
        return written;

        static bool TryEscape(ReadOnlySpan<byte> s, out char unit)
        {
            unit = '\0';
            if (s.Length < 7 || s[0] != (byte)'_' || s[1] != (byte)'x' || s[6] != (byte)'_') return false;
            if (!Utf8Parser.TryParse(s.Slice(2, 4), out ushort v, out int used, 'X') || used != 4) return false;
            unit = (char)v;
            return true;
        }
    }

    /// <summary>
    /// Decodes text (entities, then <c>_xHHHH_</c> escapes) into a new string. For small values (names); text without
    /// escapes decodes through <see cref="XmlText.DecodeString{TRefusal}"/>.
    /// </summary>
    [SkipLocalsInit] // written before it is read
    public static string DecodeString(ReadOnlySpan<byte> raw)
    {
        if (raw.IsEmpty) return "";
        if (raw.Length <= 512) return Decoded(raw, stackalloc byte[512]);
        using var buffer = new NativeByteBuffer(raw.Length);
        return Decoded(raw, buffer.Span);

        static string Decoded(ReadOnlySpan<byte> raw, Span<byte> buffer)
        {
            int n = DecodeEscapes(buffer[..XmlText.DecodeEntities<ExcelXml>(raw, buffer)]);
            return Encoding.UTF8.GetString(buffer[..n]);
        }
    }

    /// <summary>An xsd:boolean attribute (<c>1</c>, <c>true</c>, <c>on</c> in some writers, anything else false).</summary>
    public static bool ParseBoolean(ReadOnlySpan<byte> raw)
    {
        var v = XmlText.Trim(raw);
        return v.SequenceEqual("1"u8) || v.SequenceEqual("true"u8) || v.SequenceEqual("on"u8);
    }

    /// <summary>An xsd:boolean value (<c>1</c>, <c>true</c>, <c>0</c>, <c>false</c>); false when it is none of them.</summary>
    public static bool TryParseBoolean(ReadOnlySpan<byte> raw, out bool value)
    {
        var v = XmlText.Trim(raw);
        value = v.SequenceEqual("1"u8) || v.SequenceEqual("true"u8);
        return value || v.SequenceEqual("0"u8) || v.SequenceEqual("false"u8);
    }

    /// <summary>A non-negative integer attribute; false when absent or malformed.</summary>
    public static bool TryParseInt(ReadOnlySpan<byte> raw, out int value) =>
        Utf8Parser.TryParse(XmlText.Trim(raw), out value, out int used) && used == XmlText.Trim(raw).Length;

    /// <summary>
    /// A cell's number: plain integers of up to 15 digits (most cell values) converted directly, which is exact;
    /// anything else as an xsd:double.
    /// </summary>
    public static bool TryParseNumber(ReadOnlySpan<byte> raw, out double value)
    {
        int i = raw.Length > 0 && raw[0] == (byte)'-' ? 1 : 0;
        int digits = raw.Length - i;
        if (digits is > 0 and <= 15)
        {
            long n = 0;
            for (; i < raw.Length; i++)
            {
                uint d = (uint)(raw[i] - '0');
                if (d > 9) return TryParseDouble(raw, out value);
                n = n * 10 + d;
            }
            value = raw[0] == (byte)'-' ? -n : n;
            return true;
        }
        return TryParseDouble(raw, out value);
    }

    /// <summary>
    /// An xsd:double (also <c>INF</c>, <c>-INF</c>, <c>NaN</c>, which FastDouble reads as it reads <c>inf</c> and <c>nan</c> in
    /// any case). FastDouble rounds as double.Parse does, faster than Utf8Parser (a read of 500k rows of numbers and
    /// strings: 6 %).
    /// </summary>
    public static bool TryParseDouble(ReadOnlySpan<byte> raw, out double value) => FastDouble.TryParse(XmlText.Trim(raw), out value);
}
