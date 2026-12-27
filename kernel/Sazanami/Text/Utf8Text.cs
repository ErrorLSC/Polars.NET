using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Text;
using System.Text.Unicode;

namespace Kaminari.Sazanami.Text;

/// <summary>
/// Where UTF-8 stops being valid, its byte order mark, text shortened for messages, and cut for statistics: a prefix that
/// ends on a character, and an upper bound shorter than the text.
/// </summary>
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
        return Encoding.UTF8.GetString(text[..CharacterEnd(text, ShownBytes)]) + "…";
    }

    /// <summary>
    /// The largest end at or before <paramref name="limit"/> that does not cut a UTF-8 sequence (the text's length when
    /// it is not longer): back from the limit over continuation bytes (10xxxxxx), which never start one. Bytes that are
    /// not UTF-8 are taken as they come.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int CharacterEnd(ReadOnlySpan<byte> text, int limit)
    {
        if (limit >= text.Length) return text.Length;
        int end = limit;
        while (end > 0 && (text[end] & 0xC0) == 0x80) end--;
        return end;
    }

    /// <summary>The characters (code points) of <paramref name="text"/>: its bytes that continue no sequence (10xxxxxx). A byte that is not UTF-8 counts as one.</summary>
    public static int CodePoints(ReadOnlySpan<byte> text)
    {
        int count = text.Length, at = 0;
        ref byte first = ref MemoryMarshal.GetReference(text);
        if (Vector128.IsHardwareAccelerated)
        {
            var mask = Vector128.Create((byte)0xC0);
            var continues = Vector128.Create((byte)0x80);
            for (; at <= text.Length - 16; at += 16)
            {
                var bytes = Vector128.LoadUnsafe(ref first, (nuint)at);
                count -= BitOperations.PopCount(Vector128.Equals(bytes & mask, continues).ExtractMostSignificantBits());
            }
        }
        // What is left, eight bytes at a time, the last eight again where fewer are: shifted until those counted are gone.
        for (; at <= text.Length - 8; at += 8) count -= Continuing(Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref first, at)));
        if (at < text.Length && BitConverter.IsLittleEndian && text.Length >= 8) count -= Continuing(Unsafe.ReadUnaligned<ulong>(ref Unsafe.Add(ref first, text.Length - 8)) >> 8 * (8 - (text.Length - at)));
        else for (; at < text.Length; at++) count -= (text[at] & 0xC0) == 0x80 ? 1 : 0;
        return count;
    }

    /// <summary>How many of eight bytes continue a character (10xxxxxx).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int Continuing(ulong bytes) => BitOperations.PopCount(bytes & ~bytes << 1 & 0x8080_8080_8080_8080);

    /// <summary>
    /// The end of the first <paramref name="count"/> characters (code points) of <paramref name="text"/>: the text's
    /// length when it holds no more. A byte that is not UTF-8 counts as a character, continuation bytes after it with
    /// it. For bounds cut by characters, as Iceberg cuts them (pass the end to <see cref="UpperBound"/> as its limit).
    /// </summary>
    public static int CodePointEnd(ReadOnlySpan<byte> text, int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        if (count >= text.Length) return text.Length; // never more characters than bytes
        int at = 0;
        // ASCII runs a vector at a time: a byte below 0x80 is one character.
        while (count > 0 && at < text.Length)
        {
            int ascii = text.Slice(at, Math.Min(count, text.Length - at)).IndexOfAnyExceptInRange((byte)0, (byte)0x7F);
            if (ascii < 0)
            {
                ascii = Math.Min(count, text.Length - at);
                at += ascii;
                count -= ascii;
                continue;
            }
            at += ascii;
            count -= ascii;
            if (count == 0) break;
            // One character that is not ASCII: its lead byte and the continuation bytes after it.
            at++;
            while (at < text.Length && (text[at] & 0xC0) == 0x80) at++;
            count--;
        }
        return at;
    }

    /// <summary>
    /// The end of the first <paramref name="count"/> UTF-16 code units of UTF-8 <paramref name="text"/> (the text's
    /// length when it holds no more), never inside a surrogate pair: a character beyond the Basic Multilingual Plane (a
    /// 4-byte sequence) is two units, taken whole or not at all. For strings cut as Java and Spark cut them (a cut
    /// minimum is still a lower bound). The text is taken as valid UTF-8: a sequence's length comes from its lead byte.
    /// </summary>
    public static int Utf16UnitEnd(ReadOnlySpan<byte> text, int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        if (count >= text.Length) return text.Length; // never more units than bytes
        int at = 0;
        while (count > 0 && at < text.Length)
        {
            // ASCII runs a vector at a time: a byte below 0x80 is one unit.
            int run = Math.Min(count, text.Length - at);
            int ascii = text.Slice(at, run).IndexOfAnyExceptInRange((byte)0, (byte)0x7F);
            if (ascii < 0)
            {
                at += run;
                count -= run;
                continue;
            }
            at += ascii;
            count -= ascii;
            if (count == 0) break;
            (int length, int units) = text[at] switch
            {
                < 0xE0 => (2, 1),
                < 0xF0 => (3, 1),
                _ => (4, 2),
            };
            if (units > count) break;
            at += length;
            count -= units;
        }
        return Math.Min(at, text.Length);
    }

    /// <summary>
    /// An upper bound of <paramref name="text"/> in at most <paramref name="limit"/> + 1 bytes, written into
    /// <paramref name="into"/> (<see cref="CharacterEnd"/> + 4 bytes or more): its prefix up to <see cref="CharacterEnd"/>
    /// with the last character replaced by the next code point (past the surrogates), a last character that has none
    /// (U+10FFFF) or is not UTF-8 dropped and the one before it tried, as Parquet's and ORC's writers bound strings.
    /// Returns the bound's length, or -1 when no character of the prefix has a successor (the caller's fallback).
    /// </summary>
    public static int UpperBound(ReadOnlySpan<byte> text, int limit, Span<byte> into)
    {
        ReadOnlySpan<byte> prefix = text[..CharacterEnd(text, limit)];
        while (!prefix.IsEmpty)
        {
            int last = CharacterEnd(prefix, prefix.Length - 1);
            if (Rune.DecodeFromUtf8(prefix[last..], out Rune rune, out _) == OperationStatus.Done && rune.Value < 0x10FFFF)
            {
                int next = rune.Value == 0xD7FF ? 0xE000 : rune.Value + 1;
                prefix[..last].CopyTo(into);
                return last + new Rune(next).EncodeToUtf8(into[last..]);
            }
            prefix = prefix[..last];
        }
        return -1;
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
