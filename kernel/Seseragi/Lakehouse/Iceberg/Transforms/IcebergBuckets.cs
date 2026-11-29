using Kaminari.Sazanami.Hashing;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;

/// <summary>
/// Iceberg's bucket transform (the spec's "Bucket Transform Details" and Appendix B): the 32-bit Murmur3 hash, x86
/// variant, seed 0, of a value's bytes by its type, its sign bit dropped, modulo the number of buckets. Integers, longs
/// and dates hash as the long's 8 little-endian bytes (an int promoted to long keeps its buckets); times and timestamps
/// as microseconds (nanoseconds floored to microseconds first); decimals as the unscaled value's fewest big-endian
/// two's-complement bytes (not depending on the scale); strings as their UTF-8; uuids, fixed and binary values as
/// their bytes.
/// </summary>
internal static class IcebergBuckets
{
    /// <summary>The bucket of a hash among <paramref name="buckets"/>.</summary>
    public static int Of(int hash, int buckets) => (hash & int.MaxValue) % buckets;

    /// <summary>The hash of an int, long or date (days), or of a time or timestamp in microseconds.</summary>
    public static int Hash(long value) => Murmur3.Hash32(value);

    /// <summary>The hash of a timestamp in nanoseconds (as its microseconds, floored).</summary>
    public static int HashNanos(long nanos) => Hash(Math.DivRem(nanos, 1000, out long rest) - (rest < 0 ? 1 : 0));

    /// <summary>The hash of a string's UTF-8, or of a uuid's, fixed's or binary's bytes.</summary>
    public static int Hash(ReadOnlySpan<byte> bytes) => Murmur3.Hash32(bytes);

    /// <summary>The hash of a decimal by its unscaled value.</summary>
    public static int HashDecimal(Int128 unscaled)
    {
        Span<byte> full = stackalloc byte[16];
        System.Buffers.Binary.BinaryPrimitives.WriteInt128BigEndian(full, unscaled);
        // The fewest bytes that keep the sign: drop leading bytes that only extend it.
        int start = 0;
        while (start < 15 && (full[start] == 0x00 && (full[start + 1] & 0x80) == 0 || full[start] == 0xFF && (full[start + 1] & 0x80) != 0)) start++;
        return Hash(full[start..]);
    }
}
