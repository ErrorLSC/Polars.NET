using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;

namespace Kaminari.Seseragi.Lakehouse.Iceberg.Writing;

/// <summary>
/// The types a table's format version allows: nanosecond timestamps, variants, geometries, geographies and the unknown
/// type came with format version 3 (Java's <c>Schema.checkCompatibility</c> refuses them in a version 2 schema: "Invalid
/// schema for v2"). Checked wherever a schema is made or changed: a new table, a schema change, a write that evolves it.
/// </summary>
internal static class FormatVersionTypes
{
    /// <summary>The format version a type needs (at any depth).</summary>
    public static int Needs(IcebergType type) => type switch
    {
        IcebergPrimitive { Kind: PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs or PrimitiveKind.Variant or PrimitiveKind.Geometry
            or PrimitiveKind.Geography or PrimitiveKind.Unknown } => 3,
        IcebergStruct s => s.Fields.Select(static f => Needs(f.Type)).DefaultIfEmpty(1).Max(),
        IcebergList l => Needs(l.Element),
        IcebergMap m => Math.Max(Needs(m.Key), Needs(m.Value)),
        _ => 1,
    };

    /// <summary>Refuses a schema holding a type <paramref name="formatVersion"/> does not allow.</summary>
    /// <param name="schema">The schema's columns.</param>
    /// <param name="formatVersion">The table's format version (after the change).</param>
    /// <param name="table">The table, as messages name it.</param>
    /// <exception cref="IcebergException">A column of a type of a later format version.</exception>
    public static void Check(IcebergStruct schema, int formatVersion, string table)
    {
        if (formatVersion >= 3) return;
        // The first column (depth first) whose own type needs version 3.
        var (field, column) = schema.Descend().FirstOrDefault(static f => f.Field.Type is IcebergPrimitive && Needs(f.Field.Type) >= 3);
        if (field?.Type is not { } type) return;
        string hint = type is IcebergPrimitive { Kind: PrimitiveKind.TimestampNs or PrimitiveKind.TimestampTzNs }
            ? " (or cast the column to microseconds, Datetime(Microseconds), to keep version 2)"
            : "";
        throw new IcebergException($"The column '{column}' is of type {type}, which tables of format version 3 have; the table {table} is of version "
                                   + $"{formatVersion}: create it with the property format-version 3, or upgrade it with IcebergChange.UpgradeFormatVersion(3) first{hint}.");
    }

    /// <summary>
    /// Refuses a schema with a field of a non-null initial default (rows written before it read it) below format version
    /// 3, as Java's library does ("non-null default is not supported until v3"); write defaults alone it allows.
    /// </summary>
    /// <exception cref="IcebergException">A field with an initial default in a table of version 1 or 2.</exception>
    public static void CheckInitialDefaults(IcebergStruct schema, int formatVersion, string table)
    {
        if (formatVersion >= 3) return;
        var (field, column) = schema.Descend().FirstOrDefault(static f => f.Field.InitialDefault is not (null or "null"));
        if (field?.InitialDefault is not { } value) return;
        throw new IcebergException($"The column '{column}' has an initial default ({value}), which tables of format version 3 have; the table {table} is of "
                                   + $"version {formatVersion}: upgrade it with IcebergChange.UpgradeFormatVersion(3) first, or add the column without a default "
                                   + "and set its write default (IcebergChange.SetColumnDefault), which version 2 allows.");
    }
}
