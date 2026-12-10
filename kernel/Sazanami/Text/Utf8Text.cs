using System.Buffers;
using System.Text;
using System.Text.Unicode;

namespace Kaminari.Sazanami.Text;

/// <summary>Where UTF-8 stops being valid, its byte order mark, and text shortened for messages.</summary>
internal static class Utf8Text
{
    /// <summary>The UTF-8 byte order mark (U+FEFF encoded): EF BB BF.</summary>
    public static ReadOnlySpan<byte> ByteOrderMark => [0xEF, 0xBB, 0xBF];

    /// <summary>The longest value <see cref="Shown(ReadOnlySpan{byte})"/> shows whole, in UTF-8 bytes.</summary>
    public const int ShownBytes = 60;

    /// <summary>Where the first byte that is not UTF-8 is (one of an invalid or cut sequence), or -1 when all of it is.</summary>
    public static int FirstInvalid(ReadOnlySpan<byte> bytes) => Ascii.IsValid(bytes) || Utf8.IsValid(bytes) ? -1 : ValidPrefix(bytes);

    /// <summary>
    /// The length of the valid UTF-8 at the start of <paramref name="bytes"/> (all of it when valid): ASCII runs skipped
    /// vectorized, other sequences decoded one by one.
    /// </summary>
    public static int ValidPrefix(ReadOnlySpan<byte> bytes)
    {
        int at = 0;
        while (at < bytes.Length)
        {
            int ascii = bytes[at..].IndexOfAnyExceptInRange((byte)0, (byte)0x7F);
            if (ascii < 0) return bytes.Length;
            at += ascii;
            if (Rune.DecodeFromUtf8(bytes[at..], out _, out int length) != OperationStatus.Done) return at;
            at += length;
        }
        return at;
    }

    /// <summary>
    /// A value as messages show it: its first <see cref="ShownBytes"/> bytes and "…" when it is longer, cut between whole
    /// UTF-8 sequences (bytes that are not UTF-8 show as U+FFFD).
    /// </summary>
    public static string Shown(ReadOnlySpan<byte> text)
    {
        if (text.Length <= ShownBytes) return Encoding.UTF8.GetString(text);
        int cut = ShownBytes;
        // Back to the start of the sequence the cut falls in: a continuation byte (10xxxxxx) is never one.
        while (cut > 0 && (text[cut] & 0xC0) == 0x80) cut--;
        return Encoding.UTF8.GetString(text[..cut]) + "…";
    }

    /// <summary>
    /// A value as messages show it: its first <see cref="ShownBytes"/> UTF-8 bytes and "…" when it is longer, cut between
    /// whole characters.
    /// </summary>
    public static string Shown(string text)
    {
        if (text.Length <= ShownBytes / 3 || Encoding.UTF8.GetByteCount(text) <= ShownBytes) return text;
        int bytes = 0, at = 0;
        while (at < text.Length)
        {
            Rune.DecodeFromUtf16(text.AsSpan(at), out Rune rune, out int units);
            if (bytes + rune.Utf8SequenceLength > ShownBytes) break;
            bytes += rune.Utf8SequenceLength;
            at += units;
        }
        return text[..at] + "…";
    }
}
