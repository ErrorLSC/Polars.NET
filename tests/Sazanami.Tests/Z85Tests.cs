using Kaminari.Sazanami.Encodings;

namespace Sazanami.Tests;

/// <summary>Z85 against ZeroMQ's reference vector, and Delta's reference decoder for groups above 32 bits.</summary>
public class Z85Tests
{
    private static byte[] Decoded(string text)
    {
        var bytes = new byte[Z85.DecodedLength(text.Length)];
        Assert.Equal(bytes.Length, Z85.Decode(text, bytes));
        return bytes;
    }

    [Fact]
    public void Round_trips_and_matches_the_reference_vector()
    {
        byte[] reference = [0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B];
        Assert.Equal("HelloWorld", Z85.Encode(reference));
        Assert.Equal(reference, Decoded("HelloWorld"));
        Assert.Throws<FormatException>(() => Decoded("abc"));
        Assert.Throws<FormatException>(() => Decoded("ab\"cd"));
        Assert.Throws<FormatException>(() => Z85.Encode([1, 2, 3]));
        Assert.Throws<ArgumentException>(() => Z85.Decode("HelloWorld", new byte[7]));
    }

    [Fact]
    public void Long_input_is_encoded_in_native_memory_the_same()
    {
        byte[] bytes = [.. Enumerable.Range(0, 4096).Select(static i => (byte)(i * 37))];
        string text = Z85.Encode(bytes);
        Assert.Equal(5120, text.Length);
        Assert.Equal(bytes, Decoded(text));
    }

    [Fact]
    public void A_group_above_32_bits_keeps_the_low_bits_like_Deltas_reference_decoder()
    {
        // "#####" is 85^5 - 1, above 2^32 - 1. Delta's Base85Codec keeps the low 32 bits.
        uint low = unchecked((uint)(85L * 85 * 85 * 85 * 85 - 1));
        byte[] expected = [(byte)(low >> 24), (byte)(low >> 16), (byte)(low >> 8), (byte)low];
        Assert.Equal(expected, Decoded("#####"));
    }
}
