using System.Buffers;
using System.Text.Unicode;

namespace Kaminari.Sazanami.Text;

/// <summary>Percent-encoding (RFC 3986) over UTF-8: letters and digits of ASCII and <c>-_.~</c> as they are, every other byte as <c>%</c> and two hexadecimal digits.</summary>
internal static class UrlText
{
    private static readonly SearchValues<byte> s_plain = SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~"u8);

    /// <summary>The bytes <paramref name="text"/> takes encoded.</summary>
    public static int EncodedLength(ReadOnlySpan<byte> text)
    {
        int length = text.Length;
        for (int at; (at = text.IndexOfAnyExcept(s_plain)) >= 0; text = text[(at + 1)..]) length = checked(length + 2);
        return length;
    }

    /// <summary>Writes <paramref name="text"/> encoded to the start of <paramref name="to"/>: the bytes written.</summary>
    public static int Encode(ReadOnlySpan<byte> text, Span<byte> to)
    {
        int written = 0;
        while (true)
        {
            int plain = text.IndexOfAnyExcept(s_plain);
            ReadOnlySpan<byte> run = plain < 0 ? text : text[..plain];
            run.CopyTo(to[written..]);
            written += run.Length;
            if (plain < 0) return written;
            to[written++] = (byte)'%';
            written += HexText.Write(text.Slice(plain, 1), to[written..], upper: true);
            text = text[(plain + 1)..];
        }
    }

    /// <summary>Writes the text that <paramref name="text"/> encodes to the start of <paramref name="to"/>, never longer: the bytes written, or -1 where they are no UTF-8. A <c>%</c> without two digits behind it, and a <c>+</c>, stand for themselves.</summary>
    public static int Decode(ReadOnlySpan<byte> text, Span<byte> to)
    {
        int written = 0;
        while (true)
        {
            int at = text.IndexOf((byte)'%');
            ReadOnlySpan<byte> run = at < 0 ? text : text[..at];
            run.CopyTo(to[written..]);
            written += run.Length;
            if (at < 0) return Utf8.IsValid(to[..written]) ? written : -1;
            text = text[at..];
            bool isByte = text.Length > 2 && (HexText.Value(text[1]) | HexText.Value(text[2])) >= 0;
            to[written++] = isByte ? (byte)(HexText.Value(text[1]) << 4 | HexText.Value(text[2])) : (byte)'%';
            text = text[(isByte ? 3 : 1)..];
        }
    }
}
