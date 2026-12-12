// Ported from aircompressor's LzoRawDecompressor (io.airlift.compress.lzo, https://github.com/airlift/aircompressor),
// the LZO decoder ORC Java reads ORC's LZO chunks with. Licensed under the Apache License, Version 2.0
// (http://www.apache.org/licenses/LICENSE-2.0); see THIRD_PARTY_LICENSES.html. Changes: spans in place of Unsafe
// addresses (every read and write checked against its buffer), plain copies in place of the 8-byte over-copying, a
// first literal run only from first bytes above 17 (an empty input's block, 0x11 0x00 0x00, is its end marker), and
// InvalidDataException in place of MalformedInputException.

namespace Kaminari.Sazanami.Compression;

/// <summary>
/// Decompression of LZO1X data (as ORC's LZO codec and Hadoop's LZO streams store it): one block or several end to
/// end, each made of commands that copy literals from the input or a match from the output already written, and
/// ending with the end-of-block marker (a far match at distance 0). Every read and write is checked against its buffer
/// and every match against the output written so far; matches may overlap the bytes they produce (runs), so they copy
/// forward.
/// </summary>
internal static class LzoBlock
{
    /// <summary>Decompresses <paramref name="source"/> into <paramref name="destination"/>; returns the bytes written.</summary>
    /// <exception cref="InvalidDataException">The data is damaged, ends inside a block, or does not fit.</exception>
    public static int Decompress(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        int input = 0, output = 0;
        // Blocks may follow one another: decode until the input is used up.
        while (input < source.Length)
        {
            bool firstCommand = true;
            int lastLiteralLength = 0;
            while (true)
            {
                int command = Byte(source, ref input);
                int matchLength, matchOffset, literalLength;
                if (firstCommand && command > 17)
                {
                    // A first command above 17: command - 17 literals only.
                    matchLength = 0;
                    matchOffset = 0;
                    literalLength = command - 17;
                }
                else if ((command & 0b1111_0000) == 0)
                {
                    if (lastLiteralLength == 0)
                    {
                        // 0b0000_LLLL (0b0000_0000)* 0bLLLL_LLLL: 4 or more literals only.
                        matchLength = 0;
                        matchOffset = 0;
                        literalLength = command & 0b1111;
                        if (literalLength == 0) literalLength = 0b1111 + VariableLength(source, ref input);
                        literalLength += 3;
                    }
                    else if (lastLiteralLength <= 3)
                    {
                        // 0b0000_DDLL 0bHHHH_HHHH after 1–3 literals: 2 bytes from at most 1 KiB back.
                        matchLength = 2;
                        matchOffset = (command & 0b1100) >> 2 | Byte(source, ref input) << 2;
                        literalLength = command & 0b11;
                    }
                    else
                    {
                        // 0b0000_DDLL 0bHHHH_HHHH after 4 or more literals: 3 bytes from 2–3 KiB back.
                        matchLength = 3;
                        matchOffset = ((command & 0b1100) >> 2 | Byte(source, ref input) << 2) | 0b1000_0000_0000;
                        literalLength = command & 0b11;
                    }
                }
                else if ((command & 0b1111_0000) == 0b0001_0000)
                {
                    // 0b0001_HMMM (0b0000_0000)* 0bMMMM_MMMM 0bDDDD_DDDD_DDDD_DDLL: 16–48 KiB back, or the end marker.
                    matchLength = command & 0b111;
                    if (matchLength == 0) matchLength = 0b111 + VariableLength(source, ref input);
                    matchLength += 2;
                    int trailer = Short(source, ref input);
                    matchOffset = (command & 0b1000) << 11;
                    matchOffset += trailer >> 2;
                    // Distance 0: the end of the block.
                    if (matchOffset == 0) break;
                    matchOffset += 0b11_1111_1111_1111;
                    literalLength = trailer & 0b11;
                }
                else if ((command & 0b1110_0000) == 0b0010_0000)
                {
                    // 0b001M_MMMM (0b0000_0000)* 0bMMMM_MMMM 0bDDDD_DDDD_DDDD_DDLL: within 16 KiB.
                    matchLength = command & 0b1_1111;
                    if (matchLength == 0) matchLength = 0b1_1111 + VariableLength(source, ref input);
                    matchLength += 2;
                    int trailer = Short(source, ref input);
                    matchOffset = trailer >> 2;
                    literalLength = trailer & 0b11;
                }
                else
                {
                    // 0bMMMD_DDLL 0bHHHH_HHHH (commands 64 and up): 3–8 bytes within 2 KiB.
                    matchLength = ((command & 0b1110_0000) >> 5) + 1;
                    matchOffset = (command & 0b0001_1100) >> 2 | Byte(source, ref input) << 3;
                    literalLength = command & 0b11;
                }
                firstCommand = false;

                if (matchLength != 0)
                {
                    // Offsets are stored minus one.
                    int distance = matchOffset + 1;
                    if (distance > output) throw Damaged($"a match {distance} bytes back, before the start of the output");
                    if (matchLength > destination.Length - output) throw TooSmall(destination.Length);
                    int from = output - distance;
                    // Forward, byte by byte where the match overlaps what it writes (a run).
                    if (distance >= matchLength) destination.Slice(from, matchLength).CopyTo(destination[output..]);
                    else for (int i = 0; i < matchLength; i++) destination[output + i] = destination[from + i];
                    output += matchLength;
                }

                if (literalLength != 0)
                {
                    if (literalLength > source.Length - input) throw Damaged("literals past the end of the input");
                    if (literalLength > destination.Length - output) throw TooSmall(destination.Length);
                    source.Slice(input, literalLength).CopyTo(destination[output..]);
                    input += literalLength;
                    output += literalLength;
                }
                lastLiteralLength = literalLength;
            }
        }
        return output;
    }

    /// <summary>A length beyond its command's bits: zero bytes adding 255 each, then a byte added.</summary>
    private static int VariableLength(ReadOnlySpan<byte> source, ref int input)
    {
        int length = 0, next;
        while ((next = Byte(source, ref input)) == 0)
        {
            length += 0b1111_1111;
            if (length > int.MaxValue / 2) throw Damaged("a length too long");
        }
        return length + next;
    }

    private static int Byte(ReadOnlySpan<byte> source, ref int input) =>
        input < source.Length ? source[input++] : throw Damaged("ends inside a block (no end marker)");

    private static int Short(ReadOnlySpan<byte> source, ref int input)
    {
        if (source.Length - input < 2) throw Damaged("ends inside a block (no end marker)");
        int value = source[input] | source[input + 1] << 8;
        input += 2;
        return value;
    }

    private static InvalidDataException Damaged(string what) => new($"Damaged LZO data: {what}.");

    private static InvalidDataException TooSmall(int length) => new($"LZO data decompresses to more than the {length} bytes expected.");
}
