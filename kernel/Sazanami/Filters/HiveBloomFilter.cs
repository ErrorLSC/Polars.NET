using System.Buffers.Binary;
using System.Runtime.InteropServices;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Hashing;

namespace Kaminari.Sazanami.Filters;

/// <summary>
/// The Bloom filter of Hive and ORC (ORC's row group filters, <c>BloomFilter</c> / <c>BloomFilterUtf8</c>): a bitset
/// of 64-bit words sized for an expected count of entries and a false positive probability; a value's 64-bit hash
/// sets <see cref="HashFunctions"/> bits, the i-th at <c>(low + i * high) mod bits</c> of its 32-bit halves (negative
/// sums complemented). Longs hash by Thomas Wang's 64-bit mix (<see cref="LongHash"/>), doubles by their bits (NaN
/// as Java's one NaN), bytes by Hive's 64-bit Murmur3 (<see cref="Murmur3.Hash64"/>). The bits are in native memory.
/// </summary>
public sealed class HiveBloomFilter : IDisposable
{
    private readonly NativeArray<ulong> _words;

    // ulong.MaxValue / BitCount + 1: positions taken modulo the bits by multiplications (Lemire's fastmod, exact for
    // every 32-bit value and divisor), not by divisions.
    private readonly ulong _modulus;

    /// <summary>A filter for <paramref name="entries"/> (at least 1) at false positive probability <paramref name="fpp"/>, every bit clear.</summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="fpp"/> is not above 0 and below 1.</exception>
    public HiveBloomFilter(long entries, double fpp)
    {
        (BitCount, HashFunctions) = Size(entries, fpp);
        _modulus = ulong.MaxValue / (uint)BitCount + 1;
        _words = new NativeArray<ulong>(BitCount / 64);
        Clear();
    }

    private HiveBloomFilter(int bits, int functions)
    {
        (BitCount, HashFunctions) = (bits, functions);
        _modulus = ulong.MaxValue / (uint)bits + 1;
        _words = new NativeArray<ulong>(bits / 64);
    }

    /// <summary>A filter of the words <paramref name="bitset"/> holds (little-endian, as ORC stores them) and <paramref name="hashFunctions"/> functions.</summary>
    /// <exception cref="ArgumentException">The bitset is not whole, nonempty words, or no functions are given.</exception>
    public static HiveBloomFilter FromBytes(ReadOnlySpan<byte> bitset, int hashFunctions)
    {
        if (bitset.IsEmpty || bitset.Length % 8 != 0 || hashFunctions < 1)
            throw new ArgumentException($"A Bloom filter of {bitset.Length} bytes and {hashFunctions} hash functions is not one: whole 64-bit words and one function at least.", nameof(bitset));
        var filter = new HiveBloomFilter(bitset.Length * 8, hashFunctions);
        Span<ulong> words = filter._words.AsSpan(0, bitset.Length / 8);
        for (int i = 0; i < words.Length; i++) words[i] = BinaryPrimitives.ReadUInt64LittleEndian(bitset[(i * 8)..]);
        return filter;
    }

    /// <summary>The bits of the filter (a multiple of 64).</summary>
    public int BitCount { get; }

    /// <summary>The bits a value sets.</summary>
    public int HashFunctions { get; }

    /// <summary>The filter's words (bit <c>i</c> is bit <c>i % 64</c> of word <c>i / 64</c>).</summary>
    public ReadOnlySpan<ulong> Words => _words.AsSpan(0, BitCount / 64);

    /// <summary>The bytes of <see cref="Words"/> as ORC stores them (little-endian words).</summary>
    public int ByteCount => BitCount / 8;

    /// <summary>
    /// The bits and hash functions of a filter for <paramref name="entries"/> at <paramref name="fpp"/>, as Java computes
    /// them: <c>-n ln p / (ln 2)²</c> bits cut to an integer, then 64 added less the remainder by 64 (a whole 64 when there
    /// is none); <c>bits / n · ln 2</c> functions, rounded, at least 1.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="fpp"/> is not above 0 and below 1.</exception>
    public static (int Bits, int HashFunctions) Size(long entries, double fpp)
    {
        if (!(fpp > 0 && fpp < 1))
            throw new ArgumentOutOfRangeException(nameof(fpp), fpp, "A Bloom filter's false positive probability lies above 0 and below 1.");
        long n = Math.Max(entries, 1);
        int bits = (int)(-n * Math.Log(fpp) / (Math.Log(2) * Math.Log(2)));
        bits += 64 - bits % 64;
        int functions = Math.Max(1, (int)(long)Math.Floor((double)bits / n * Math.Log(2) + 0.5));
        return (bits, functions);
    }

    /// <summary>Thomas Wang's 64-bit integer hash, as Hive's and ORC's filters take a long's.</summary>
    public static long LongHash(long key)
    {
        key = ~key + (key << 21);
        key ^= key >> 24;
        key = key + (key << 3) + (key << 8);
        key ^= key >> 14;
        key = key + (key << 2) + (key << 4);
        key ^= key >> 28;
        key += key << 31;
        return key;
    }

    /// <summary>A double's bits as Java's <c>doubleToLongBits</c> gives them: every NaN as the one NaN.</summary>
    public static long DoubleBits(double value) => double.IsNaN(value) ? 0x7ff8000000000000 : BitConverter.DoubleToInt64Bits(value);

    /// <summary>Records a long.</summary>
    public void AddLong(long value) => AddHash(LongHash(value));

    /// <summary>Records a double (by its bits; a float widened first).</summary>
    public void AddDouble(double value) => AddHash(LongHash(DoubleBits(value)));

    /// <summary>Records bytes (text by its UTF-8 bytes).</summary>
    public void AddBytes(ReadOnlySpan<byte> value) => AddHash(Murmur3.Hash64(value));

    /// <summary>Records a value by its 64-bit hash.</summary>
    public void AddHash(long hash)
    {
        Span<ulong> words = _words.Span;
        int low = (int)hash, high = (int)(hash >>> 32), bits = BitCount;
        for (int i = 1; i <= HashFunctions; i++)
        {
            int combined = low + i * high;
            combined ^= combined >> 31; // a negative sum complemented, without a branch (the signs are random)
            int position = Mod((uint)combined, (uint)bits, _modulus);
            words[position >> 6] |= 1UL << position;
        }
    }

    /// <summary>False only when no long equal to <paramref name="value"/> was recorded.</summary>
    public bool TestLong(long value) => TestHash(LongHash(value));

    /// <summary>False only when no double with <paramref name="value"/>'s bits was recorded.</summary>
    public bool TestDouble(double value) => TestHash(LongHash(DoubleBits(value)));

    /// <summary>False only when no bytes equal to <paramref name="value"/> were recorded.</summary>
    public bool TestBytes(ReadOnlySpan<byte> value) => TestHash(Murmur3.Hash64(value));

    /// <summary>False only when no value of hash <paramref name="hash"/> was recorded.</summary>
    public bool TestHash(long hash)
    {
        ReadOnlySpan<ulong> words = Words;
        int low = (int)hash, high = (int)(hash >>> 32), bits = BitCount;
        for (int i = 1; i <= HashFunctions; i++)
        {
            int combined = low + i * high;
            combined ^= combined >> 31; // a negative sum complemented, without a branch (the signs are random)
            int position = Mod((uint)combined, (uint)bits, _modulus);
            if ((words[position >> 6] & 1UL << position) == 0) return false;
        }
        return true;
    }

    /// <summary>
    /// False only when no value of hash <paramref name="hash"/> was recorded in the filter whose words
    /// <paramref name="bitset"/> holds (little-endian, as ORC stores them) with <paramref name="hashFunctions"/>
    /// functions: read where it lies, nothing copied.
    /// </summary>
    /// <exception cref="ArgumentException">The bitset is not whole, nonempty words, or no functions are given.</exception>
    public static bool TestHash(ReadOnlySpan<byte> bitset, int hashFunctions, long hash)
    {
        if (bitset.IsEmpty || bitset.Length % 8 != 0 || bitset.Length > int.MaxValue / 8 || hashFunctions < 1)
            throw new ArgumentException($"A Bloom filter of {bitset.Length} bytes and {hashFunctions} hash functions is not one: whole 64-bit words (fewer than 2^31 bits) and one function at least.", nameof(bitset));
        uint bits = (uint)bitset.Length * 8;
        ulong modulus = ulong.MaxValue / bits + 1;
        int low = (int)hash, high = (int)(hash >>> 32);
        for (int i = 1; i <= hashFunctions; i++)
        {
            int combined = low + i * high;
            combined ^= combined >> 31; // a negative sum complemented, without a branch (the signs are random)
            int position = Mod((uint)combined, bits, modulus);
            if ((BinaryPrimitives.ReadUInt64LittleEndian(bitset[((position >> 6) * 8)..]) & 1UL << position) == 0) return false;
        }
        return true;
    }

    /// <summary><paramref name="value"/> modulo <paramref name="divisor"/>, by Lemire's fastmod (<paramref name="modulus"/> = <c>ulong.MaxValue / divisor + 1</c>).</summary>
    internal static int Mod(uint value, uint divisor, ulong modulus) => (int)Math.BigMul(modulus * value, divisor, out _);

    /// <summary>Writes the words into <paramref name="destination"/> (<see cref="ByteCount"/> bytes) as little-endian words.</summary>
    public void CopyTo(Span<byte> destination)
    {
        ReadOnlySpan<ulong> words = Words;
        if (BitConverter.IsLittleEndian)
        {
            MemoryMarshal.AsBytes(words).CopyTo(destination);
            return;
        }
        for (int i = 0; i < words.Length; i++) BinaryPrimitives.WriteUInt64LittleEndian(destination[(i * 8)..], words[i]);
    }

    /// <summary>Clears every bit.</summary>
    public void Clear() => _words.AsSpan(0, BitCount / 64).Clear();

    public void Dispose() => _words.Dispose();
}
