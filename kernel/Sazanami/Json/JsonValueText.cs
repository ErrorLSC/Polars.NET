using System.Buffers;
using System.Numerics;
using System.Text;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Text;

namespace Kaminari.Sazanami.Json;

/// <summary>JSON text of numbers and strings: as the reference dataframe engine writes them (<see cref="Float{T}"/>), and the one form of a value that is written in several (<see cref="Number"/>, <see cref="Canonical"/>).</summary>
internal static class JsonValueText
{
    // What a string must escape: quotes, backslashes, control characters.
    private static readonly SearchValues<byte> Escaped = SearchValues.Create([.. Enumerable.Range(0, 0x20).Select(b => (byte)b), (byte)'"', (byte)'\\']);

    /// <summary>
    /// A floating-point number (finite): its shortest round-trip digits, in decimal notation when its exponent is
    /// from −5 to 15 (a whole number ends <c>.0</c>), else as <c>d.ddde±x</c> (<see cref="FloatText.Shortest{T}"/>).
    /// </summary>
    public static void Float<T>(ref TextOut o, T value) where T : IFloatingPointIeee754<T>, IUtf8SpanFormattable =>
        o.Advance(FloatText.Shortest(value, o.Room(FloatText.MaxShortestBytes)));

    /// <summary>
    /// A string in quotes: quotes, backslashes and control characters escaped (<c>\b \t \n \f \r</c> by name, the
    /// others as <c>\u00xx</c>, <paramref name="upperHex"/>: <c>\u00XX</c>), everything else as it is. Its bytes are UTF-8 (Arrow's rule for strings; not checked, as
    /// the reference engine does not).
    /// </summary>
    public static void String(ref TextOut o, scoped ReadOnlySpan<byte> utf8, bool upperHex = false)
    {
        o.Byte((byte)'"');
        Content(ref o, utf8, upperHex);
        o.Byte((byte)'"');
    }

    private static void Content(ref TextOut o, scoped ReadOnlySpan<byte> utf8, bool upperHex)
    {
        while (true)
        {
            int i = utf8.IndexOfAny(Escaped);
            if (i < 0)
            {
                o.Bytes(utf8);
                return;
            }
            o.Bytes(utf8[..i]);
            o.Advance(JsonStrings.Escape(utf8[i], o.Room(JsonStrings.MaxEscapeBytes), upperHex));
            utf8 = utf8[(i + 1)..];
        }
    }

    /// <summary>
    /// The string whose <paramref name="content"/> stands between the quotes of a JSON text, its escapes valid, with no escapes but those it needs (as
    /// <see cref="String"/> writes them, in upper case): two strings written so are equal where their bytes are.
    /// </summary>
    public static void Canonical(ref TextOut o, scoped ReadOnlySpan<byte> content)
    {
        Span<byte> one = stackalloc byte[12];
        o.Byte((byte)'"');
        while (content.IndexOf((byte)'\\') is >= 0 and var backslash)
        {
            o.Bytes(content[..backslash]);
            content = content[backslash..];
            int length = JsonStrings.EscapeLength(content);
            Content(ref o, one[..JsonStrings.Unescape(content[..length], one, 0)], upperHex: true);
            content = content[length..];
        }
        o.Bytes(content);
        o.Byte((byte)'"');
    }

    /// <summary>
    /// The number <paramref name="written"/> in a JSON text: a whole one as it is, one with a point or an exponent as the shortest text of its value (<see cref="FloatText.Json"/>),
    /// but for one that a double does not hold, of more than 15 digits or beyond its range: that stays as it is, no digit is lost.
    /// </summary>
    public static void Number(ref TextOut o, scoped ReadOnlySpan<byte> written)
    {
        if (written.IndexOfAny((byte)'.', (byte)'e', (byte)'E') < 0) o.Bytes(written is [(byte)'-', (byte)'0'] ? "0"u8 : written);
        else if (IsHeld(written, out double value)) o.Advance(FloatText.Json(value, o.Room(FloatText.MaxShortestBytes)));
        else o.Bytes(written);

        static bool IsHeld(ReadOnlySpan<byte> written, out double value)
        {
            int digits = 0;
            foreach (byte b in written)
            {
                if (b is (byte)'e' or (byte)'E') break;
                if (b is > (byte)'0' and <= (byte)'9' || b == '0' && digits > 0) digits++;
            }
            value = 0;
            return digits <= 15 && FastDouble.TryParse(written, out value) && double.IsFinite(value)
                && (digits == 0 || Math.Abs(value) >= 1e-300); // (smaller ones have fewer digits than 15)
        }
    }

    /// <summary>A name as its quoted JSON string followed by a colon (<c>"name":</c>).</summary>
    public static byte[] Name(string name) => [.. Quoted(Encoding.UTF8.GetBytes(name), upperHex: false), (byte)':'];

    /// <summary>The bytes of a name as its quoted JSON string, for one that is known before the rows.</summary>
    public static byte[] Quoted(ReadOnlySpan<byte> utf8, bool upperHex = true)
    {
        using NativeBufferWriter buffer = new(64);
        TextOut o = new(buffer);
        String(ref o, utf8, upperHex);
        o.Commit();
        return [.. buffer.WrittenSpan];
    }
}
