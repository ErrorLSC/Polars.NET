using System.Buffers.Text;
using System.Runtime.CompilerServices;
using System.Text;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Text.Xml;

/// <summary>Attribute lookup and text decoding for <see cref="XmlSpanScanner{TRefusal}"/>.</summary>
internal static class XmlText
{
    /// <summary>
    /// Where the UTF-8 text of an XML document starts: after a UTF-8 byte order mark (3), else at 0; -1 when it starts
    /// with a UTF-16 byte order mark.
    /// </summary>
    public static int Utf8Start(ReadOnlySpan<byte> head) =>
        head.StartsWith(Utf8Text.ByteOrderMark) ? Utf8Text.ByteOrderMark.Length
        : head.StartsWith((ReadOnlySpan<byte>)[0xFF, 0xFE]) || head.StartsWith((ReadOnlySpan<byte>)[0xFE, 0xFF]) ? -1
        : 0;

    /// <summary>
    /// Raw character data into <paramref name="destination"/> (at least as long): copied as it is from CDATA, else with
    /// its entities decoded. Returns the bytes written.
    /// </summary>
    public static int Decode<TRefusal>(ReadOnlySpan<byte> raw, bool cdata, Span<byte> destination) where TRefusal : struct, IXmlRefusal
    {
        if (!cdata) return DecodeEntities<TRefusal>(raw, destination);
        raw.CopyTo(destination);
        return raw.Length;
    }

    /// <summary>Finds an attribute by local name in raw attribute text; the value is raw (entities not decoded).</summary>
    public static bool TryGetAttribute(ReadOnlySpan<byte> attributes, ReadOnlySpan<byte> localName, out ReadOnlySpan<byte> value)
    {
        foreach (var a in new XmlAttributeEnumerator(attributes))
        {
            if (a.LocalName.SequenceEqual(localName))
            {
                value = a.Value;
                return true;
            }
        }
        value = default;
        return false;
    }

    /// <summary>
    /// Decodes XML entities and character references from <paramref name="raw"/> into <paramref name="destination"/>
    /// (which must be at least as long: decoding never grows text). Returns the decoded length.
    /// </summary>
    public static int DecodeEntities<TRefusal>(ReadOnlySpan<byte> raw, Span<byte> destination) where TRefusal : struct, IXmlRefusal
    {
        int amp = raw.IndexOf((byte)'&');
        if (amp < 0)
        {
            raw.CopyTo(destination);
            return raw.Length;
        }
        int written = 0;
        while (true)
        {
            raw[..amp].CopyTo(destination[written..]);
            written += amp;
            raw = raw[amp..];
            int semi = raw.IndexOf((byte)';');
            if (semi < 0) throw TRefusal.Malformed("Malformed XML: an unterminated entity reference.");
            var entity = raw[1..semi];
            if (entity.SequenceEqual("lt"u8)) destination[written++] = (byte)'<';
            else if (entity.SequenceEqual("gt"u8)) destination[written++] = (byte)'>';
            else if (entity.SequenceEqual("amp"u8)) destination[written++] = (byte)'&';
            else if (entity.SequenceEqual("quot"u8)) destination[written++] = (byte)'"';
            else if (entity.SequenceEqual("apos"u8)) destination[written++] = (byte)'\'';
            else if (entity.Length > 1 && entity[0] == (byte)'#')
            {
                bool hex = entity[1] is (byte)'x' or (byte)'X';
                var digits = hex ? entity[2..] : entity[1..];
                if (!Utf8Parser.TryParse(digits, out uint cp, out int used, hex ? 'X' : default) || used != digits.Length
                    || !Rune.TryCreate(cp, out var rune))
                    throw TRefusal.Malformed("Malformed XML: an invalid character reference.");
                written += rune.EncodeToUtf8(destination[written..]);
            }
            else throw TRefusal.Malformed($"Malformed XML: unknown entity '&{Utf8Text.Shown(entity)};'.");
            raw = raw[(semi + 1)..];
            amp = raw.IndexOf((byte)'&');
            if (amp < 0)
            {
                raw.CopyTo(destination[written..]);
                return written + raw.Length;
            }
        }
    }

    /// <summary>Raw text with its entities decoded, as a new string. For small values (names, keys).</summary>
    [SkipLocalsInit] // written before it is read
    public static string DecodeString<TRefusal>(ReadOnlySpan<byte> raw) where TRefusal : struct, IXmlRefusal
    {
        if (raw.IndexOf((byte)'&') < 0) return Encoding.UTF8.GetString(raw);
        if (raw.Length <= 512) return Decoded(raw, stackalloc byte[512]);
        using var buffer = new NativeByteBuffer(raw.Length);
        return Decoded(raw, buffer.Span);

        static string Decoded(ReadOnlySpan<byte> raw, Span<byte> buffer) =>
            Encoding.UTF8.GetString(buffer[..DecodeEntities<TRefusal>(raw, buffer)]);
    }

    /// <summary>Text without leading and trailing ASCII whitespace.</summary>
    public static ReadOnlySpan<byte> Trim(ReadOnlySpan<byte> text) => text[Ascii.Trim(text)];
}
