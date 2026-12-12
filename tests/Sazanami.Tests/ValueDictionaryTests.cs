using System.Text;
using Kaminari.Sazanami.Encodings;

namespace Sazanami.Tests;

/// <summary>
/// The dictionaries of dictionary encoding against a model (first appearance order, an index per distinct value, by
/// bytes): enough distinct strings that 32-bit hashes collide; NaN payloads and signed zeros distinct; reuse after
/// Clear, and after Dispose then Clear. And <see cref="BitPacker"/> against <see cref="BitUnpacking"/> at every width (against a bit-by-bit model up
/// to 64 bits), and <see cref="ByteStreamSplit"/>'s split against its join.
/// </summary>
public class ValueDictionaryTests
{
    [Fact]
    public void ByteStrings_GetOneIndexEach_InFirstAppearanceOrder()
    {
        var random = new Random(7);
        using var dictionary = new ByteArrayDictionary();
        for (int round = 0; round < 2; round++)
        {
            Dictionary<string, int> model = new(StringComparer.Ordinal);
            for (int i = 0; i < 300_000; i++)
            {
                // Mostly new values (hash collisions are likely among 300 000), some repeats, the empty string.
                string value = random.Next(10) == 0 && model.Count > 0 ? $"v{random.Next(model.Count)}" : i == 5 ? "" : $"v{model.Count}";
                int expected = model.TryGetValue(value, out int known) ? known : model[value] = model.Count;
                Assert.Equal(expected, dictionary.GetOrAdd(Encoding.UTF8.GetBytes(value)));
            }
            Assert.Equal(model.Count, dictionary.Count);
            Assert.Equal(model.Keys.Sum(k => (long)Encoding.UTF8.GetByteCount(k)), dictionary.ByteSize);
            foreach (var (value, index) in model) Assert.Equal(value, Encoding.UTF8.GetString(dictionary[index]));
            dictionary.Clear();
            Assert.Equal(0, dictionary.Count);
        }
    }

    [Fact]
    public void IndexOf_FindsWhatWasAdded_AndAddsNothing()
    {
        using var dictionary = new ByteArrayDictionary();
        for (int i = 0; i < 1000; i++) dictionary.GetOrAdd(Encoding.UTF8.GetBytes($"name{i}"));
        for (int i = 0; i < 1000; i++) Assert.Equal(i, dictionary.IndexOf(Encoding.UTF8.GetBytes($"name{i}")));
        Assert.Equal(-1, dictionary.IndexOf("name1000"u8));
        Assert.Equal(-1, dictionary.IndexOf(""u8));
        Assert.Equal(1000, dictionary.Count);
    }

    [Fact]
    public void ByteStrings_OfEveryShortLength_DifferingInAnyOneByte_AreDistinct()
    {
        // Short values are compared as two words that may overlap (up to 16 bytes, 4 to 7 as two halves, under 4 byte
        // by byte), longer ones in full: a value and each one-byte change of it at every position, every length.
        using var dictionary = new ByteArrayDictionary();
        Dictionary<string, int> model = new(StringComparer.Ordinal);
        var random = new Random(9);
        for (int length = 0; length <= 40; length++)
        {
            byte[] value = new byte[length];
            random.NextBytes(value);
            Add(value);
            for (int at = 0; at < length; at++)
            {
                byte[] changed = (byte[])value.Clone();
                changed[at] ^= (byte)(1 << random.Next(8));
                Add(changed);
                Add(value[..at]); // and its prefixes
            }
        }
        Assert.Equal(model.Count, dictionary.Count);
        foreach (var (key, index) in model) Assert.Equal(index, dictionary.IndexOf(Convert.FromHexString(key)));

        void Add(byte[] value)
        {
            string key = Convert.ToHexString(value);
            int expected = model.TryGetValue(key, out int known) ? known : model[key] = model.Count;
            Assert.Equal(expected, dictionary.GetOrAdd(value));
        }
    }

    [Fact]
    public void ShortByteStrings_AreComparedAsSequenceEqualCompares()
    {
        // The comparison behind equal hashes (rarely met in the dictionary): every length to 40, the same bytes, one
        // byte changed at each position, and lengths apart.
        var random = new Random(13);
        for (int length = 0; length <= 40; length++)
        {
            byte[] a = new byte[length + 3];
            random.NextBytes(a);
            byte[] b = (byte[])a.Clone();
            Assert.True(ByteArrayDictionary.Same(a.AsSpan(1, length), b.AsSpan(1, length)), $"{length} bytes, equal");
            for (int at = 0; at < length; at++)
            {
                b[1 + at] ^= 0x10;
                Assert.False(ByteArrayDictionary.Same(a.AsSpan(1, length), b.AsSpan(1, length)), $"{length} bytes, byte {at} changed");
                b[1 + at] ^= 0x10;
            }
            if (length > 0) Assert.False(ByteArrayDictionary.Same(a.AsSpan(1, length), b.AsSpan(1, length - 1)), $"{length} against {length - 1} bytes");
        }
    }

    [Fact]
    public void FixedValues_InPatterns_KeepTheirOrder()
    {
        // Values alike in their low bits (multiples of large powers of two, a stride) or their high bits: the slot is
        // taken from a product's top bits; whatever the clustering, one index each in first-appearance order.
        foreach (int shift in (int[])[0, 7, 16, 18, 31])
        {
            using var ints = new FixedValueDictionary<int>();
            using var longs = new FixedValueDictionary<long>();
            for (int round = 0; round < 2; round++)
            {
                for (int i = 0; i < 5000; i++)
                {
                    Assert.Equal(i, ints.GetOrAdd(unchecked(i << shift) ^ (shift == 31 ? i : 0)));
                    Assert.Equal(i, longs.GetOrAdd((long)i << (shift == 31 ? 50 : 2 * shift)));
                }
            }
            Assert.Equal(5000, ints.Count);
            Assert.Equal(5000, longs.Count);
        }
    }

    [Fact]
    public void FixedValues_AreEqualByTheirBytes()
    {
        using var doubles = new FixedValueDictionary<double>();
        double otherNaN = BitConverter.Int64BitsToDouble(0x7FF8_0000_0000_0001);
        double[] values = [1.5, double.NaN, otherNaN, 0d, -0d, 1.5, double.NaN, -0d];
        Assert.Equal([0, 1, 2, 3, 4, 0, 1, 4], values.Select(doubles.GetOrAdd));
        Assert.Equal(5, doubles.Count);

        var random = new Random(3);
        using var longs = new FixedValueDictionary<long>();
        // Twelve bytes without padding: values are compared by their bytes, and padding bytes are whatever was there.
        using var twelve = new FixedValueDictionary<Twelve>();
        Dictionary<long, int> model = [];
        for (int i = 0; i < 200_000; i++)
        {
            long value = random.Next(4) == 0 ? random.Next(100) : random.NextInt64();
            int expected = model.TryGetValue(value, out int known) ? known : model[value] = model.Count;
            Assert.Equal(expected, longs.GetOrAdd(value));
            Assert.Equal(expected, twelve.GetOrAdd(new Twelve(value, (int)(value >> 7))));
        }
        Assert.Equal(model.Keys.OrderBy(k => model[k]), longs.Values.ToArray());
    }

    [Fact]
    public void PackedValues_UnpackToTheSame_AtEveryWidth()
    {
        var random = new Random(32);
        for (int width = 0; width <= 32; width++)
        {
            uint max = width == 32 ? uint.MaxValue : (1u << width) - 1;
            uint[] values = [.. Enumerable.Range(0, random.Next(1, 300)).Select(_ => (uint)random.NextInt64(0, (long)max + 1))];
            byte[] packed = new byte[BitPacker.Bytes(values.Length, width) + 8];
            BitPacker.Pack(values, width, packed);
            uint[] unpacked = new uint[values.Length];
            BitUnpacking.Unpack<uint>(packed, 0, width, unpacked);
            Assert.Equal(values, unpacked);
        }
    }

    [Fact]
    public void BytesPacked_AsTheirUintsAre_AtEveryWidthUpTo8()
    {
        var random = new Random(8);
        for (int width = 0; width <= 8; width++)
        {
            byte[] values = [.. Enumerable.Range(0, random.Next(1, 300)).Select(_ => (byte)random.Next(0, 1 << width))];
            byte[] packed = new byte[BitPacker.Bytes(values.Length, width) + 8], expected = new byte[packed.Length];
            BitPacker.Pack(values, width, packed);
            BitPacker.Pack([.. values.Select(v => (uint)v)], width, expected);
            Assert.Equal(expected, packed);
        }
    }

    [Fact]
    public void WidePackedValues_AreTheirBits_LeastSignificantFirst()
    {
        var random = new Random(64);
        for (int width = 0; width <= 64; width++)
        {
            ulong max = width == 64 ? ulong.MaxValue : (1UL << width) - 1;
            ulong[] values = [.. Enumerable.Range(0, random.Next(1, 200)).Select(_ => (ulong)random.NextInt64() & max), max];
            byte[] packed = new byte[BitPacker.Bytes(values.Length, width) + 8];
            BitPacker.Pack(values, width, packed);
            for (int i = 0; i < values.Length; i++)
            {
                ulong value = 0;
                for (int b = 0; b < width; b++)
                {
                    long bit = (long)i * width + b;
                    if ((packed[bit >> 3] >> (int)(bit & 7) & 1) != 0) value |= 1UL << b;
                }
                Assert.True(values[i] == value, $"width {width}, value {i}: {values[i]:X} packed as {value:X}");
            }
            Assert.All(packed.AsSpan((int)BitPacker.Bytes(values.Length, width)).ToArray(), b => Assert.Equal(0, b));
        }
    }

    [Fact]
    public void ByteStreamSplit_SplitsByBytePosition_AndJoinsBack()
    {
        byte[] split = new byte[6];
        ByteStreamSplit.Encode([0x11, 0x12, 0x13, 0x21, 0x22, 0x23], 3, split);
        Assert.Equal([0x11, 0x21, 0x12, 0x22, 0x13, 0x23], split);
        var random = new Random(9);
        foreach (int width in (int[])[1, 2, 3, 4, 8, 12, 16])
        {
            foreach (int count in (int[])[0, 1, 15, 16, 17, 100])
            {
                byte[] values = new byte[width * count];
                random.NextBytes(values);
                byte[] streams = new byte[values.Length], joined = new byte[values.Length];
                ByteStreamSplit.Encode(values, width, streams);
                if (count > 0) ByteStreamSplit.Decode(streams, width, count, joined);
                Assert.Equal(values, joined);
            }
        }
    }

    [Fact]
    public void Disposed_dictionaries_cleared_serve_again_and_hold_no_memory_meanwhile()
    {
        // An object reused: disposed (every block given back), then cleared and filled again as a new one would be.
        using var bytes = new ByteArrayDictionary();
        using var fixedWidth = new FixedValueDictionary<long>();
        for (int round = 0; round < 3; round++)
        {
            for (int i = 0; i < 1000; i++)
            {
                Assert.Equal(i, bytes.GetOrAdd(Encoding.UTF8.GetBytes($"value {i}")));
                Assert.Equal(i, fixedWidth.GetOrAdd(i * 7L));
            }
            Assert.Equal(1, bytes.GetOrAdd("value 1"u8));
            Assert.Equal("value 999", Encoding.UTF8.GetString(bytes[999]));
            Assert.Equal(999 * 7L, fixedWidth.Values[999]);
            bytes.Dispose();
            fixedWidth.Dispose();
            Assert.Equal(0, bytes.ScratchBytes);
            Assert.Equal(0, fixedWidth.ScratchBytes);
            bytes.Clear();
            fixedWidth.Clear();
            Assert.Equal(0, bytes.Count);
            Assert.Equal(0, fixedWidth.Count);
        }
    }

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Sequential, Pack = 4)]
    private readonly record struct Twelve(long A, int B);
}
