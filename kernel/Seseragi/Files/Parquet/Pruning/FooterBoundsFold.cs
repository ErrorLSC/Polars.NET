using System.Buffers.Binary;
using Kaminari.Sazanami.Kernels;
using Kaminari.Seseragi.Files.Parquet.Metadata;
using Kaminari.Seseragi.Files.Pruning;

namespace Kaminari.Seseragi.Files.Parquet.Pruning;

/// <summary>
/// The bytes of a footer bound: a whole array (a parsed footer's) or a range of a footer's Thrift bytes (read in
/// place, nothing copied); none by default.
/// </summary>
internal readonly record struct BoundBytes(byte[]? Array, int Start, int Length, bool Present)
{
    /// <summary>A parsed footer's bound; none for null.</summary>
    public static BoundBytes Of(byte[]? array) => array is null ? default : new(array, 0, array.Length, true);

    /// <summary>A bound at <paramref name="start"/> in a footer's bytes.</summary>
    public static BoundBytes At(int start, int length) => new(null, start, length, true);

    /// <summary>The bytes, out of <paramref name="footer"/> when they are a range of it.</summary>
    public ReadOnlySpan<byte> In(ReadOnlySpan<byte> footer) => Array is { } array ? array : footer.Slice(Start, Length);
}

/// <summary>
/// How a leaf's footer bounds are stored and ordered, from its physical type and annotation (Parquet's type-defined
/// order): booleans false first, integers signed or unsigned, floats by value with -0 below +0 (as Java's
/// <c>Float.compare</c> orders them; NaN is no bound), decimals in bytes as big-endian two's complement of any length,
/// other byte arrays (strings, binaries, fixed, UUIDs) unsigned byte by byte. INT96 and INTERVAL have no order.
/// </summary>
/// <param name="Stored">How a bound is stored.</param>
/// <param name="Unsigned">An unsigned integer.</param>
internal readonly record struct BoundOrder(StoredBounds Stored, bool Unsigned = false)
{
    /// <summary>The order of a leaf's bounds; null when its type has none.</summary>
    public static BoundOrder? Of(ParquetSchemaElement leaf) => leaf.PhysicalType switch
    {
        0 => new BoundOrder(StoredBounds.Boolean),
        1 => new BoundOrder(StoredBounds.Int32, leaf.IsUnsigned),
        2 => new BoundOrder(StoredBounds.Int64, leaf.IsUnsigned),
        4 => new BoundOrder(StoredBounds.Float),
        5 => new BoundOrder(StoredBounds.Double),
        6 or 7 when leaf.DecimalScale is not null => new BoundOrder(StoredBounds.BigEndianVariable),
        7 when leaf.Annotation == "FLOAT16" => new BoundOrder(StoredBounds.Half),
        7 when leaf.Annotation == "INTERVAL" => null,
        6 or 7 => new BoundOrder(StoredBounds.Bytes),
        _ => null, // INT96, unknown types
    };

    /// <inheritdoc cref="Of(ParquetSchemaElement)"/>
    public static BoundOrder? Of(SchemaElement leaf) => Of(ParquetMetadata.SchemaElement(leaf));

    /// <summary>Whether a bound is one of this order: of the stored width, not NaN.</summary>
    public bool Usable(ReadOnlySpan<byte> bound) => Stored switch
    {
        StoredBounds.Boolean => bound.Length == 1,
        StoredBounds.Int32 => bound.Length == 4,
        StoredBounds.Int64 => bound.Length == 8,
        StoredBounds.Half => bound.Length == 2 && !Half.IsNaN(BinaryPrimitives.ReadHalfLittleEndian(bound)),
        StoredBounds.Float => bound.Length == 4 && !float.IsNaN(BinaryPrimitives.ReadSingleLittleEndian(bound)),
        StoredBounds.Double => bound.Length == 8 && !double.IsNaN(BinaryPrimitives.ReadDoubleLittleEndian(bound)),
        StoredBounds.BigEndianFixed or StoredBounds.BigEndianVariable => !bound.IsEmpty,
        _ => true,
    };

    /// <summary>Orders two usable bounds.</summary>
    public int Compare(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b) => Stored switch
    {
        StoredBounds.Boolean => (a[0] != 0).CompareTo(b[0] != 0),
        StoredBounds.Int32 => Unsigned
            ? BinaryPrimitives.ReadUInt32LittleEndian(a).CompareTo(BinaryPrimitives.ReadUInt32LittleEndian(b))
            : BinaryPrimitives.ReadInt32LittleEndian(a).CompareTo(BinaryPrimitives.ReadInt32LittleEndian(b)),
        StoredBounds.Int64 => Unsigned
            ? BinaryPrimitives.ReadUInt64LittleEndian(a).CompareTo(BinaryPrimitives.ReadUInt64LittleEndian(b))
            : BinaryPrimitives.ReadInt64LittleEndian(a).CompareTo(BinaryPrimitives.ReadInt64LittleEndian(b)),
        StoredBounds.Half => Real((double)BinaryPrimitives.ReadHalfLittleEndian(a), (double)BinaryPrimitives.ReadHalfLittleEndian(b)),
        StoredBounds.Float => Real(BinaryPrimitives.ReadSingleLittleEndian(a), BinaryPrimitives.ReadSingleLittleEndian(b)),
        StoredBounds.Double => Real(BinaryPrimitives.ReadDoubleLittleEndian(a), BinaryPrimitives.ReadDoubleLittleEndian(b)),
        StoredBounds.BigEndianFixed or StoredBounds.BigEndianVariable => TwosComplement.CompareBigEndian(a, b),
        _ => a.SequenceCompareTo(b),
    };

    // By value, -0 below +0.
    private static int Real(double x, double y) => x.CompareTo(y) is int c and not 0 ? c : double.IsNegative(y).CompareTo(double.IsNegative(x));
}

/// <summary>
/// One leaf's statistics in a file, folded from its column chunks row group by row group: the null count (unknown once
/// a chunk does not give one), and the bounds (unknown once a chunk that holds values gives none, or one that is not
/// <see cref="BoundOrder.Usable"/>). A chunk of nulls only (and of NaN, when its NaN count is given) has no bounds and
/// changes none; so does one of no values.
/// </summary>
internal struct LeafBoundsFold
{
    public BoundBytes Min, Max;
    public long NullCount;
    public bool NullsUnknown, MinUnknown, MaxUnknown;

    /// <summary>Whether the file's bounds are known: every chunk with values gave usable ones, and one did.</summary>
    public readonly bool HasMin => !MinUnknown && Min.Present;

    /// <inheritdoc cref="HasMin"/>
    public readonly bool HasMax => !MaxUnknown && Max.Present;

    /// <summary>
    /// Folds one chunk: its bounds (none when the leaf's type has no <paramref name="order"/>, or when the footer's
    /// may not be trusted), null and NaN counts, and its values (nulls included).
    /// </summary>
    public void Add(BoundBytes min, BoundBytes max, long? nulls, long? nans, long values, BoundOrder? order, ReadOnlySpan<byte> footer)
    {
        if (nulls is long n) NullCount += n;
        else NullsUnknown = true;
        if (values == 0 || nulls is long known && values - known - (nans ?? 0) <= 0) return;
        if (order is not { } o)
        {
            MinUnknown = MaxUnknown = true;
            return;
        }
        if (!min.Present || !o.Usable(min.In(footer))) MinUnknown = true;
        else if (!Min.Present || o.Compare(min.In(footer), Min.In(footer)) < 0) Min = min;
        if (!max.Present || !o.Usable(max.In(footer))) MaxUnknown = true;
        else if (!Max.Present || o.Compare(max.In(footer), Max.In(footer)) > 0) Max = max;
    }
}
