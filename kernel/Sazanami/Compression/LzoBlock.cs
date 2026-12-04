namespace Kaminari.Sazanami.Compression;

/// <summary>
/// Decompression of an LZO1X block (the format of liblzo2's <c>lzo1x_*_compress</c>, as ORC's LZO codec and Hadoop's
/// LZO streams store it): instructions that copy literals from the input or a match from the output already written,
/// ending with the end-of-stream marker (<c>0x11 0x00 0x00</c>). Every read and write is checked against its buffer and
/// every match against the output written so far; matches may overlap the bytes they produce (runs), so they copy
/// forward.
/// </summary>
internal static class LzoBlock
{
    // The longest count of zero bytes extending a length (as liblzo2 bounds it): longer is damage.
    private const int MaxZeroBytes = int.MaxValue / 255 - 2;

    /// <summary>Decompresses <paramref name="source"/> into <paramref name="destination"/>; returns the bytes written.</summary>
    /// <exception cref="InvalidDataException">The block is damaged, does not end where the input ends, or does not fit.</exception>
    public static int Decompress(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        int ip = 0, op = 0;
        if (source.Length < 3) throw Damaged("shorter than its end marker");
        int t;
        // After a match, the 0–3 literals that follow it (its low two bits); after a literal run, 4.
        int state = 0;
        if (source[0] > 17)
        {
            t = source[ip++] - 17;
            if (t < 4)
            {
                CopyLiterals(source, ref ip, destination, ref op, t);
                state = t;
            }
            else
            {
                CopyLiterals(source, ref ip, destination, ref op, t);
                state = 4;
            }
        }
        while (true)
        {
            t = Byte(source, ref ip);
            int matchFrom, length, next;
            if (t < 16)
            {
                if (state == 0)
                {
                    // A literal run.
                    if (t == 0) t = 15 + ExtendedLength(source, ref ip);
                    CopyLiterals(source, ref ip, destination, ref op, t + 3);
                    state = 4;
                    continue;
                }
                next = t & 3;
                if (state != 4)
                {
                    // A 2-byte match within 1 KiB, right after a match's literals.
                    matchFrom = op - 1 - (t >> 2) - (Byte(source, ref ip) << 2);
                    length = 2;
                }
                else
                {
                    // A 3-byte match 2 KiB further back, right after a literal run.
                    matchFrom = op - 1 - 0x800 - (t >> 2) - (Byte(source, ref ip) << 2);
                    length = 3;
                }
            }
            else if (t >= 64)
            {
                // A 3–8-byte match within 2 KiB.
                next = t & 3;
                matchFrom = op - 1 - ((t >> 2) & 7) - (Byte(source, ref ip) << 3);
                length = (t >> 5) + 1;
            }
            else if (t >= 32)
            {
                // A match within 16 KiB.
                length = (t & 31) + 2;
                if (length == 2) length = 33 + ExtendedLength(source, ref ip);
                int word = Word(source, ref ip);
                matchFrom = op - 1 - (word >> 2);
                next = word & 3;
            }
            else
            {
                // A match 16–48 KiB back, or the end of the stream.
                int far = (t & 8) << 11;
                length = (t & 7) + 2;
                if (length == 2) length = 9 + ExtendedLength(source, ref ip);
                int word = Word(source, ref ip);
                next = word & 3;
                if (far == 0 && word >> 2 == 0)
                {
                    if (length != 3) throw Damaged("end marker of the wrong length");
                    if (ip != source.Length) throw Damaged($"{source.Length - ip} bytes after its end marker");
                    return op;
                }
                matchFrom = op - far - (word >> 2) - 0x4000;
            }
            if (matchFrom < 0) throw Damaged($"a match {op - matchFrom} bytes back, before the start of the output");
            if (length > destination.Length - op) throw TooSmall(destination.Length);
            // Forward, byte by byte where the match overlaps what it writes.
            if (op - matchFrom >= length) destination.Slice(matchFrom, length).CopyTo(destination[op..]);
            else for (int i = 0; i < length; i++) destination[op + i] = destination[matchFrom + i];
            op += length;
            CopyLiterals(source, ref ip, destination, ref op, next);
            state = next;
        }
    }

    /// <summary>A length beyond its instruction's bits: zero bytes adding 255 each, then a byte added.</summary>
    private static int ExtendedLength(ReadOnlySpan<byte> source, ref int ip)
    {
        int zeros = 0;
        while (Byte(source, ref ip) == 0)
        {
            if (++zeros > MaxZeroBytes) throw Damaged("length too long");
        }
        return zeros * 255 + source[ip - 1];
    }

    private static void CopyLiterals(ReadOnlySpan<byte> source, ref int ip, Span<byte> destination, ref int op, int count)
    {
        if (count == 0) return;
        if (count > source.Length - ip) throw Damaged("literals past the end of the input");
        if (count > destination.Length - op) throw TooSmall(destination.Length);
        source.Slice(ip, count).CopyTo(destination[op..]);
        ip += count;
        op += count;
    }

    private static int Byte(ReadOnlySpan<byte> source, ref int ip) =>
        ip < source.Length ? source[ip++] : throw Damaged("ends without its end marker");

    private static int Word(ReadOnlySpan<byte> source, ref int ip)
    {
        if (source.Length - ip < 2) throw Damaged("ends without its end marker");
        int word = source[ip] | source[ip + 1] << 8;
        ip += 2;
        return word;
    }

    private static InvalidDataException Damaged(string what) => new($"Damaged LZO block: {what}.");

    private static InvalidDataException TooSmall(int length) => new($"An LZO block decompresses to more than the {length} bytes expected.");
}
