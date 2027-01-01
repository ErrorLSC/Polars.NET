using Kaminari.Seseragi.Files.Parquet;

namespace Kaminari.Seseragi.Lakehouse.Delta.Schema;

/// <summary>The Delta types of a Parquet file's columns, as Spark reads them.</summary>
internal static class ParquetTypes
{
    /// <summary>The type a leaf of a file's schema is read as: unsigned integers one size up, INT96 as an instant, fixed-length binaries as binary.</summary>
    /// <param name="leaf">The leaf.</param>
    /// <param name="refused">What it is, where Delta has no type for it.</param>
    /// <returns>Its type; null for none.</returns>
    public static DeltaType? Of(ParquetSchemaElement leaf, out string? refused)
    {
        refused = leaf switch
        {
            { IsTime: true } => "TIME",
            { Annotation: { } annotation and not "UUID" } => annotation,
            { DecimalScale: not null, DecimalPrecision: null } => "DECIMAL without a precision",
            { DecimalScale: not null } => null,
            { PhysicalType: 2, TimeUnit: ParquetTimeUnit.Nanos } => "TIMESTAMP(NANOS)",
            // Spark reads UINT64 as DECIMAL(20,0); the engine cannot read such a file as that type, so the table would
            // be one the engine cannot read.
            { PhysicalType: 2, TimeUnit: null, IsUnsigned: true } => "UINT64, which Spark reads as DECIMAL(20,0) and this engine cannot",
            { PhysicalType: >= 0 and <= 7 } => null,
            _ => $"physical type {leaf.PhysicalType}",
        };
        if (refused is not null) return null;
        if (leaf is { DecimalScale: int scale, DecimalPrecision: int precision }) return new DecimalType(precision, scale);
        return new PrimitiveType(leaf.PhysicalType switch
        {
            0 => PrimitiveType.Boolean,
            1 when leaf.IsDate => PrimitiveType.Date,
            1 => (leaf.IntBitWidth, leaf.IsUnsigned) switch
            {
                (8, false) => PrimitiveType.Byte,
                (8, true) or (16, false) => PrimitiveType.Short,
                (_, true) and not (16, _) => PrimitiveType.Long,
                _ => PrimitiveType.Integer,
            },
            2 when leaf.TimeUnit is not null => leaf.IsAdjustedToUtc ? PrimitiveType.Timestamp : PrimitiveType.TimestampNtz,
            2 => PrimitiveType.Long,
            3 => PrimitiveType.Timestamp, // INT96
            4 => PrimitiveType.Float,
            5 => PrimitiveType.Double,
            6 when leaf.IsString => PrimitiveType.String,
            _ => PrimitiveType.Binary,
        });
    }
}
