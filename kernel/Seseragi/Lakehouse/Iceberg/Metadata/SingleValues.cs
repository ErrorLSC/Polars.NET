using System.Buffers.Binary;
using System.Text;
using Kaminari.Sazanami.Kernels;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

/// <summary>A decimal partition value: the unscaled value and its scale.</summary>
internal readonly record struct IcebergDecimal(Int128 Unscaled, int Scale);

/// <summary>Partition values and bounds in Iceberg's single-value serialization (the spec's Appendix D, binary).</summary>
internal static class SingleValues
{
    /// <summary>A partition value in Iceberg's single-value serialization.</summary>
    public static byte[] Of(object value)
    {
        switch (value)
        {
            case int i:
                return LittleEndianBytes.Int32(i);
            case long l:
                return LittleEndianBytes.Int64(l);
            case float f:
                return LittleEndianBytes.Single(f);
            case double d:
                return LittleEndianBytes.Double(d);
            case bool bo:
                return [(byte)(bo ? 1 : 0)];
            case string s:
                return Encoding.UTF8.GetBytes(s);
            case byte[] bytes:
                return bytes;
            case IcebergDecimal dec:
                return TwosComplement.MinimalBigEndian(dec.Unscaled);
            default:
                throw new IcebergException($"A partition value {value} ({value.GetType().Name}) has no single-value serialization.");
        }
    }

    /// <summary>A partition value in the single-value serialization, as the manifests read one; null when it does not decode.</summary>
    public static object? Decode(byte[] bytes, Transform transform, IcebergPrimitive source)
    {
        if (transform.Kind is TransformKind.Year or TransformKind.Month or TransformKind.Day or TransformKind.Hour or TransformKind.Bucket)
            return bytes.Length == 4 ? BinaryPrimitives.ReadInt32LittleEndian(bytes) : null;
        return (source.Kind, bytes.Length) switch
        {
            (PrimitiveKind.Boolean, 1) => bytes[0] != 0,
            (PrimitiveKind.Int or PrimitiveKind.Date, 4) => BinaryPrimitives.ReadInt32LittleEndian(bytes),
            (PrimitiveKind.Long or PrimitiveKind.Time or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz
                or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs, 8) => BinaryPrimitives.ReadInt64LittleEndian(bytes),
            (PrimitiveKind.Long or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs, 4)
                => BinaryPrimitives.ReadInt32LittleEndian(bytes), // written as an int or a date
            (PrimitiveKind.Float, 4) or (PrimitiveKind.Double, 4) => BinaryPrimitives.ReadSingleLittleEndian(bytes),
            (PrimitiveKind.Double, 8) => BinaryPrimitives.ReadDoubleLittleEndian(bytes),
            (PrimitiveKind.String, _) => Encoding.UTF8.GetString(bytes),
            (PrimitiveKind.Binary or PrimitiveKind.Fixed or PrimitiveKind.Uuid, _) => bytes,
            (PrimitiveKind.Decimal, > 0 and <= 16) => new IcebergDecimal(Unscaled(bytes), source.Scale),
            _ => null,
        };
    }

    /// <summary>
    /// Two values of a type in the order Java's library summarizes partition values by: numbers by value (-0.0 below 0.0),
    /// strings and binaries by their bytes, uuids as <c>java.util.UUID.compareTo</c> orders them (each 8-byte half as a
    /// signed number, as Spark's manifest lists hold them: their pruning compares so too; a data file's own bounds come from
    /// Parquet, unsigned).
    /// </summary>
    public static int Compare(byte[] a, byte[] b, PrimitiveKind kind) => kind switch
    {
        PrimitiveKind.Boolean => a[0].CompareTo(b[0]),
        PrimitiveKind.Int or PrimitiveKind.Date => BinaryPrimitives.ReadInt32LittleEndian(a).CompareTo(BinaryPrimitives.ReadInt32LittleEndian(b)),
        PrimitiveKind.Long or PrimitiveKind.Time or PrimitiveKind.Timestamp or PrimitiveKind.TimestampTz or PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs =>
            BinaryPrimitives.ReadInt64LittleEndian(a).CompareTo(BinaryPrimitives.ReadInt64LittleEndian(b)),
        PrimitiveKind.Float => BinaryPrimitives.ReadSingleLittleEndian(a).CompareTo(BinaryPrimitives.ReadSingleLittleEndian(b)) is int c and not 0 ? c
            : BitSign(BinaryPrimitives.ReadInt32LittleEndian(a)).CompareTo(BitSign(BinaryPrimitives.ReadInt32LittleEndian(b))),
        PrimitiveKind.Double => BinaryPrimitives.ReadDoubleLittleEndian(a).CompareTo(BinaryPrimitives.ReadDoubleLittleEndian(b)) is int c and not 0 ? c
            : BitSign(BinaryPrimitives.ReadInt64LittleEndian(a)).CompareTo(BitSign(BinaryPrimitives.ReadInt64LittleEndian(b))),
        PrimitiveKind.Uuid => BinaryPrimitives.ReadInt64BigEndian(a).CompareTo(BinaryPrimitives.ReadInt64BigEndian(b)) is int c and not 0 ? c
            : BinaryPrimitives.ReadInt64BigEndian(a.AsSpan(8)).CompareTo(BinaryPrimitives.ReadInt64BigEndian(b.AsSpan(8))),
        PrimitiveKind.Decimal => Unscaled(a).CompareTo(Unscaled(b)),
        _ => a.AsSpan().SequenceCompareTo(b),
    };

    // -0.0 (sign bit set) sorts below 0.0, as Java's Float.compare and Double.compare order them.
    private static int BitSign(long bits) => bits < 0 ? -1 : 1;

    /// <summary>
    /// A decimal's unscaled value: big-endian two's complement of 1 to 16 bytes (checked by the caller, or made by
    /// <see cref="TwosComplement.MinimalBigEndian"/>), which always fits.
    /// </summary>
    public static Int128 Unscaled(ReadOnlySpan<byte> bytes)
    {
        TwosComplement.TryReadInt128(bytes, out Int128 value);
        return value;
    }
}
