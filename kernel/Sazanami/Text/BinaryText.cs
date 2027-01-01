namespace Kaminari.Sazanami.Text;

/// <summary>Bytes as binary digits in UTF-8, eight a byte, the highest bit first.</summary>
internal static class BinaryText
{
    /// <summary>The bytes so many digits say.</summary>
    public static int Bytes(int digits) => (int)((digits + 7L) / 8);

    /// <summary>Reads the bytes <paramref name="digits"/> say into the start of <paramref name="to"/>, the first of fewer bits where they are no multiple of eight; false where one is no 0 or 1.</summary>
    public static bool TryRead(ReadOnlySpan<byte> digits, Span<byte> to)
    {
        if (digits.ContainsAnyExceptInRange((byte)'0', (byte)'1')) return false;
        int bits = (8 - digits.Length % 8) % 8, value = 0, written = 0;
        foreach (byte digit in digits)
        {
            value = value << 1 | digit - '0';
            if (++bits < 8) continue;
            to[written++] = (byte)value;
            (bits, value) = (0, 0);
        }
        return true;
    }
}
