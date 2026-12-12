using System.Buffers.Binary;
using System.Numerics;

namespace Kaminari.Sazanami.Hashing;

/// <summary>
/// MurmurHash3, x86 32-bit variant (Austin Appleby's <c>MurmurHash3_x86_32</c>): the hash Iceberg's bucket transform,
/// Hive and Spark buckets and Guava's <c>murmur3_32</c> use; and Hive's 64-bit hash (<see cref="Hash64"/>).
/// </summary>
public static class Murmur3
{
    private const uint C1 = 0xcc9e2d51, C2 = 0x1b873593;

    /// <summary>The hash of <paramref name="data"/> with <paramref name="seed"/>.</summary>
    public static int Hash32(ReadOnlySpan<byte> data, uint seed = 0)
    {
        uint h = seed;
        int blocks = data.Length / 4;
        for (int i = 0; i < blocks; i++)
        {
            uint k = BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(i * 4, 4));
            h ^= Mix(k);
            h = BitOperations.RotateLeft(h, 13);
            h = h * 5 + 0xe6546b64;
        }
        ReadOnlySpan<byte> tail = data[(blocks * 4)..];
        uint t = 0;
        switch (tail.Length)
        {
            case 3:
                t ^= (uint)tail[2] << 16;
                goto case 2;
            case 2:
                t ^= (uint)tail[1] << 8;
                goto case 1;
            case 1:
                t ^= tail[0];
                h ^= Mix(t);
                break;
        }
        h ^= (uint)data.Length;
        h ^= h >> 16;
        h *= 0x85ebca6b;
        h ^= h >> 13;
        h *= 0xc2b2ae35;
        h ^= h >> 16;
        return (int)h;
    }

    /// <summary>The hash of a long's 8 little-endian bytes.</summary>
    public static int Hash32(long value, uint seed = 0)
    {
        Span<byte> bytes = stackalloc byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(bytes, value);
        return Hash32(bytes, seed);
    }

    private static uint Mix(uint k)
    {
        k *= C1;
        k = BitOperations.RotateLeft(k, 15);
        return k * C2;
    }

    /// <summary>The seed Hive's and ORC's 64-bit hash takes by default.</summary>
    public const int HiveSeed = 104729;

    private const ulong K1 = 0x87c37b91114253d5, K2 = 0x4cf5ad432745937f; // the x64 variant's constants

    /// <summary>
    /// The 64-bit MurmurHash3 of Hive and ORC (<c>Murmur3.hash64</c>; ORC's bloom filters hash bytes with it): the x64
    /// variant's mixing of 8-byte little-endian blocks into one 64-bit state, not half of <c>MurmurHash3_x64_128</c>.
    /// </summary>
    public static long Hash64(ReadOnlySpan<byte> data, int seed = HiveSeed)
    {
        ulong h = (ulong)(long)seed;
        int blocks = data.Length >> 3;
        for (int i = 0; i < blocks; i++)
        {
            h ^= Mix64(BinaryPrimitives.ReadUInt64LittleEndian(data.Slice(i << 3, 8)));
            h = BitOperations.RotateLeft(h, 27) * 5 + 0x52dce729;
        }
        ReadOnlySpan<byte> tail = data[(blocks << 3)..];
        if (!tail.IsEmpty)
        {
            ulong k = 0;
            for (int i = tail.Length - 1; i >= 0; i--) k = k << 8 | tail[i];
            h ^= Mix64(k);
        }
        h ^= (ulong)data.Length;
        h ^= h >> 33;
        h *= 0xff51afd7ed558ccd;
        h ^= h >> 33;
        h *= 0xc4ceb9fe1a85ec53;
        h ^= h >> 33;
        return (long)h;
    }

    private static ulong Mix64(ulong k)
    {
        k *= K1;
        k = BitOperations.RotateLeft(k, 31);
        return k * K2;
    }
}
