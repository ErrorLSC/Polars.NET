using System.Runtime.CompilerServices;
using Kaminari.Sazanami.Buffers;

namespace Kaminari.Sazanami.Encodings;

/// <summary>
/// The Z85 text encoding of binary data (ZeroMQ RFC 32): every 4 bytes become 5 characters of an 85-letter alphabet.
/// Delta Lake writes inline deletion vectors and the UUIDs of deletion-vector files in it.
/// </summary>
internal static class Z85
{
    private const string Alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

    /// <summary>The value of each ASCII character in the alphabet; -1 for the others.</summary>
    private static readonly sbyte[] s_decode = BuildDecode();

    private static sbyte[] BuildDecode()
    {
        var table = new sbyte[128];
        Array.Fill(table, (sbyte)-1);
        for (int i = 0; i < Alphabet.Length; i++) table[Alphabet[i]] = (sbyte)i;
        return table;
    }

    /// <summary>The bytes <paramref name="textLength"/> characters decode into.</summary>
    /// <exception cref="FormatException">The length is not a multiple of 5.</exception>
    public static int DecodedLength(int textLength) =>
        textLength % 5 == 0 ? textLength / 5 * 4 : throw new FormatException($"Z85 text of {textLength} characters: its length is not a multiple of 5.");

    /// <summary>Decodes <paramref name="text"/> into the start of <paramref name="bytes"/>; returns the bytes written.</summary>
    /// <exception cref="FormatException">The length is not a multiple of 5, or a character is not in the alphabet.</exception>
    /// <exception cref="ArgumentException"><paramref name="bytes"/> is shorter than <see cref="DecodedLength"/>.</exception>
    public static int Decode(ReadOnlySpan<char> text, Span<byte> bytes)
    {
        int length = DecodedLength(text.Length);
        if (bytes.Length < length) throw new ArgumentException($"Z85 text of {text.Length} characters needs {length} bytes.", nameof(bytes));
        for (int i = 0, o = 0; i < text.Length; i += 5, o += 4)
        {
            ulong value = 0;
            for (int j = 0; j < 5; j++)
            {
                char c = text[i + j];
                int digit = c < 128 ? s_decode[c] : -1;
                if (digit < 0) throw new FormatException($"'{c}' (at {i + j}) is not a Z85 character.");
                value = value * 85 + (uint)digit;
            }
            // A group above 2^32 - 1 is not valid Z85, but Delta's reference decoder (Java Base85Codec) computes the
            // group as a long and keeps the low 32 bits, and tables in the wild rely on it: the shifts below keep
            // only the low 32 bits.
            bytes[o] = (byte)(value >> 24);
            bytes[o + 1] = (byte)(value >> 16);
            bytes[o + 2] = (byte)(value >> 8);
            bytes[o + 3] = (byte)value;
        }
        return length;
    }

    /// <summary>The Z85 text of <paramref name="bytes"/>.</summary>
    /// <exception cref="FormatException">The length is not a multiple of 4.</exception>
    [SkipLocalsInit] // every character is written before the string is made
    public static string Encode(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length % 4 != 0) throw new FormatException($"Z85 encodes groups of 4 bytes, not {bytes.Length} bytes.");
        int length = bytes.Length / 4 * 5;
        // The string is the only managed allocation: the characters are built on the stack or in native memory.
        using NativeArray<char>? native = length > StackChars ? new NativeArray<char>(length) : null;
        Span<char> chars = native is null ? stackalloc char[StackChars] : native.AsSpan(0, length);
        chars = chars[..length];
        for (int i = 0, o = 0; i < bytes.Length; i += 4, o += 5)
        {
            uint value = (uint)(bytes[i] << 24 | bytes[i + 1] << 16 | bytes[i + 2] << 8 | bytes[i + 3]);
            for (int j = 4; j >= 0; j--)
            {
                chars[o + j] = Alphabet[(int)(value % 85)];
                value /= 85;
            }
        }
        return new string(chars);
    }

    private const int StackChars = 1024;
}
