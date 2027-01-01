using System.Runtime.Intrinsics;

namespace Kaminari.Sazanami.Text;

/// <summary>Bytes as hexadecimal digits in UTF-8, two a byte.</summary>
internal static class HexText
{
    /// <summary>Writes the digits of <paramref name="bytes"/> to the start of <paramref name="to"/>, which has room for two a byte: the digits written.</summary>
    public static int Write(ReadOnlySpan<byte> bytes, Span<byte> to, bool upper)
    {
        ReadOnlySpan<byte> digits = upper ? "0123456789ABCDEF"u8 : "0123456789abcdef"u8;
        to = to[..(2 * bytes.Length)];
        int at = 0;
        if (Vector128.IsHardwareAccelerated)
        {
            Vector128<byte> table = Vector128.Create(digits);
            for (; at <= bytes.Length - Vector64<byte>.Count; at += Vector64<byte>.Count)
            {
                // A byte in 16 bits: its high four go to the first byte, its low four to the second.
                Vector128<ushort> wide = Vector128.WidenLower(Vector128.CreateScalarUnsafe(BitConverter.ToUInt64(bytes[at..])).AsByte());
                Vector128<byte> nibbles = (wide >> 4 | wide << 8).AsByte() & Vector128.Create((byte)0x0F);
                Vector128.Shuffle(table, nibbles).CopyTo(to[(2 * at)..]);
            }
        }
        for (; at < bytes.Length; at++)
        {
            to[2 * at] = digits[bytes[at] >> 4];
            to[2 * at + 1] = digits[bytes[at] & 0xF];
        }
        return to.Length;
    }

    /// <summary>Reads the bytes that <paramref name="digits"/> of either case say into the start of <paramref name="to"/>; false where one is no digit, or their number is odd.</summary>
    public static bool TryRead(ReadOnlySpan<byte> digits, Span<byte> to)
    {
        if (digits.Length % 2 != 0) return false;
        for (int at = 0; at < digits.Length; at += 2)
        {
            int high = Value(digits[at]), low = Value(digits[at + 1]);
            if ((high | low) < 0) return false;
            to[at / 2] = (byte)(high << 4 | low);
        }
        return true;
    }

    /// <summary>What a hexadecimal digit of either case stands for; -1 for another byte.</summary>
    public static int Value(byte digit) => digit switch
    {
        >= (byte)'0' and <= (byte)'9' => digit - '0',
        >= (byte)'a' and <= (byte)'f' => digit - 'a' + 10,
        >= (byte)'A' and <= (byte)'F' => digit - 'A' + 10,
        _ => -1,
    };
}
