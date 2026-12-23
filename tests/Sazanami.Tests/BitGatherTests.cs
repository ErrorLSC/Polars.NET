using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;

namespace Sazanami.Tests;

/// <summary>Bits gathered word by word and many at once, and strings' first bytes, against loops over single bits and bytes.</summary>
public sealed class BitGatherTests
{
    [Fact]
    public void TheMasksBits_ComeTogetherInTheirOrder()
    {
        Random random = new(3);
        ulong[] masks = [0, 1, ulong.MaxValue, 1UL << 63, 0x0F0F_0F0F_0F0F_0F0F, 0x5555_5555_5555_5555, .. Enumerable.Range(0, 300).Select(_ => (ulong)random.NextInt64() << 1 & (ulong)random.NextInt64())];
        foreach (ulong mask in masks)
        {
            BitGather gather = new(mask);
            ulong[] words = [.. Enumerable.Range(0, random.Next(20)).Select(_ => (ulong)random.NextInt64(long.MinValue, long.MaxValue))], expected = [.. words.Select(w => OneByOne(w, mask))];
            Assert.Equal(expected, words.Select(gather.Of));
            gather.InPlace(words);
            Assert.Equal(expected, words);
        }

        static ulong OneByOne(ulong word, ulong mask)
        {
            ulong all = 0;
            for (int bit = 0, to = 0; bit < 64; bit++)
            {
                if ((mask >> bit & 1) != 0) all |= (word >> bit & 1) << to++;
            }
            return all;
        }
    }

    [Fact]
    public void FirstBytes_AreANumberThatSortsAsTheyDo()
    {
        Random random = new(4);
        byte[] bytes = new byte[12];
        for (int length = 0; length <= bytes.Length; length++)
        {
            for (int round = 0; round < 50; round++)
            {
                random.NextBytes(bytes);
                ulong expected = 0;
                for (int i = 0; i < 8; i++) expected = expected << 8 | (i < length ? bytes[i] : 0UL);
                Assert.Equal(expected, OrderedPrefix.OfBytes(bytes.AsSpan(0, length)));
            }
        }
    }
}
