using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Builders;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Hashing;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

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

    /// <summary>
    /// The bucket of every value of <paramref name="values"/> (a column of type <paramref name="type"/>, as
    /// <see cref="HashAt"/> takes it) among <paramref name="buckets"/>; nulls stay null. Built in native memory.
    /// </summary>
    /// <exception cref="IcebergException">A value is not one of the type (<see cref="HashAt"/>).</exception>
    public static Int32Array Of(IArrowArray values, IcebergPrimitive type, int buckets)
    {
        ArgumentNullException.ThrowIfNull(values);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(buckets);
        using var builder = new NativeFixedWidthBuilder<int>(Int32Type.Default);
        builder.Reserve(values.Length);
        bool nulls = values.NullCount > 0;
        for (int i = 0; i < values.Length; i++)
        {
            if (nulls && values.IsNull(i)) builder.AppendNull();
            else builder.Append(Of(HashAt(type, values, i), buckets));
        }
        return (Int32Array)builder.ExportArray();
    }

    /// <summary>
    /// The bucket hash of value <paramref name="i"/> (not null) of a column of type <paramref name="type"/>: integers,
    /// dates, times and timestamps by their count (in the table's unit), decimals by their unscaled value (at the
    /// table's scale), strings by their UTF-8, fixed and binary values by their bytes, uuids by their 16 bytes, also when
    /// given as text (8-4-4-4-12 hexadecimal digits), as the spec defines a uuid's hash.
    /// </summary>
    /// <exception cref="IcebergException">The type has no bucket, or a uuid's text is not one.</exception>
    public static int HashAt(IcebergPrimitive type, IArrowArray values, int i) => type.Kind switch
    {
        PrimitiveKind.Int or PrimitiveKind.Long or PrimitiveKind.Date or PrimitiveKind.Time or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz =>
            Hash(PartitionKeys.Integer(values, i)),
        // Nanoseconds hash as the microseconds they fall in (floored), so that both units bucket a value alike.
        PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs => HashNanos(PartitionKeys.Integer(values, i)),
        PrimitiveKind.Uuid when values.Data.DataType is StringType or LargeStringType or StringViewType => HashUuidText(ArrowBytes.Of(values, i)),
        PrimitiveKind.String or PrimitiveKind.Binary or PrimitiveKind.Fixed or PrimitiveKind.Uuid => Hash(ArrowBytes.Of(values, i)),
        PrimitiveKind.Decimal => HashDecimal(PartitionKeys.Unscaled((Decimal128Array)values, i)),
        _ => throw new IcebergException($"No bucket is computed for values of type {type}."),
    };

    // A uuid given as text hashes as its 16 bytes (big-endian, as the spec stores a uuid).
    private static int HashUuidText(ReadOnlySpan<byte> utf8)
    {
        Span<char> text = stackalloc char[36];
        Span<byte> bytes = stackalloc byte[16];
        if (utf8.Length != 36 || System.Text.Encoding.ASCII.GetChars(utf8, text) != 36 || !Guid.TryParseExact(text, "D", out Guid uuid))
            throw new IcebergException($"'{System.Text.Encoding.UTF8.GetString(utf8)}' is not a uuid: a uuid column takes 16 bytes or text of 8-4-4-4-12 hexadecimal digits.");
        uuid.TryWriteBytes(bytes, bigEndian: true, out _);
        return Hash(bytes);
    }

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
