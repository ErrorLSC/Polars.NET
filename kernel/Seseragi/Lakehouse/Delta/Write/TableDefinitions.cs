using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>The definition of a table that is created or replaced: the protocol its columns and properties need, its metadata, and what a replaced table keeps.</summary>
internal static class TableDefinitions
{
    /// <summary>
    /// The lowest protocol for the schema and table properties: reader 1 / writer 2, writer 4 for the change data
    /// feed, reader 3 / writer 7 with features listed once a type or property needs a table feature. The protocol
    /// properties (<c>delta.feature.*</c>, <c>delta.minReaderVersion</c>, <c>delta.minWriterVersion</c>) raise it, as
    /// Spark's CREATE TABLE takes them, and are left out of <paramref name="kept"/>, the properties the table keeps.
    /// </summary>
    public static ProtocolAction ProtocolFor(StructType schema, IReadOnlyDictionary<string, string> configuration, out Dictionary<string, string> kept) =>
        AlterTable.WithProtocolProperties(TypesAndProperties(schema, configuration), configuration, out kept);

    private static ProtocolAction TypesAndProperties(StructType schema, IReadOnlyDictionary<string, string> configuration)
    {
        string[] brought = [.. DeltaProperties.FeaturesOf(configuration).Union(IcebergCompat.RequiredFeatures(configuration), StringComparer.Ordinal)];
        bool ntz = SchemaEvolution.HasNtz(schema), changeFeed = brought.Contains(TableFeatures.ChangeDataFeed);
        if (!ntz && brought.All(static f => f is TableFeatures.AppendOnly or TableFeatures.ChangeDataFeed or TableFeatures.ColumnMapping))
            return brought.Contains(TableFeatures.ColumnMapping)
                ? new ProtocolAction { MinReaderVersion = 2, MinWriterVersion = 5 } // column mapping implies the change data feed's writer 4
                : new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = changeFeed ? 4 : 2 };

        // A feature no legacy version implies: table features, listed from 1/2 up as an ALTER would list them
        // (writer-only features keep reader 1, column mapping alone reader 2); timestampNtz behind the change data feed.
        IEnumerable<string> features = [.. changeFeed ? (string[])[TableFeatures.ChangeDataFeed] : [], .. ntz ? (string[])[TableFeatures.TimestampNtz] : [], .. brought];
        return TableFeatures.WithFeatures(new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 }, features);
    }

    /// <summary>
    /// The metadata of a new table, its schema as the table keeps it and its protocol (<see cref="ProtocolFor"/>):
    /// partition columns checked, row tracking columns named when it is on, ids and physical names given under
    /// column mapping.
    /// </summary>
    /// <param name="schema">The columns.</param>
    /// <param name="partitions">The partition columns.</param>
    /// <param name="given">The table properties as they were given: checked here (<see cref="DeltaProperties"/>).</param>
    /// <param name="refuseUnknown">Whether a <c>delta.</c> property Delta does not define is refused, as the engine's ALTER does, or stored as given.</param>
    /// <param name="replaced">The metadata of the table this one replaces: what it keeps (<see cref="Carried"/>) is not checked anew, and its column ids go on (and are kept for unchanged
    /// columns); null for a new table.</param>
    /// <param name="catalogOwned">Whether a catalog manages the table that is replaced, which then keeps its id too.</param>
    /// <exception cref="DeltaException">A property is refused, or no table can be so.</exception>
    public static (MetadataAction Metadata, StructType Schema, ProtocolAction Protocol) MetadataOf(
        StructType schema, string[] partitions, IReadOnlyDictionary<string, string>? given, bool refuseUnknown,
        MetadataAction? replaced = null, bool catalogOwned = false)
    {
        IReadOnlyDictionary<string, string> configuration = DeltaProperties.Checked(given, refuseUnknown);
        if (replaced is not null) configuration = Carried(replaced.Configuration, configuration, catalogOwned);
        // IcebergCompat brings what it needs and was not given (column mapping by name, row tracking for version 3).
        configuration = IcebergCompat.ForNewTable(configuration, replaced?.Configuration);
        ProtocolAction protocol = ProtocolFor(schema, configuration, out Dictionary<string, string> kept);
        CheckPartitionColumns(schema, partitions);
        var metadata = new MetadataAction
        {
            Id = catalogOwned ? replaced!.Id : Guid.NewGuid().ToString(),
            SchemaString = schema.ToJson(),
            PartitionColumns = partitions,
            Configuration = WithRowTrackingNames(kept),
            CreatedTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        };
        if (TableFeatures.ColumnMappingModeOf(metadata) != ColumnMappingMode.None)
        {
            // Column mapping from the start: every column gets an id and a physical name.
            metadata = replaced is null
                ? SchemaEvolution.Replace(metadata, schema, partitions)
                : SchemaEvolution.Redefine(metadata, schema, partitions, replaced);
            schema = StructType.Parse(metadata.SchemaString);
        }
        return (metadata, schema, protocol);
    }

    /// <summary>A new table's properties: with row tracking on, the names of its materialized columns too (as Spark).</summary>
    private static IReadOnlyDictionary<string, string> WithRowTrackingNames(IReadOnlyDictionary<string, string> configuration) =>
        TableFeatures.IsTrue(configuration, RowTracking.EnableKey)
            ? RowTracking.WithMaterializedColumnNames(configuration)
            : configuration;

    /// <summary>Refuses partition columns the data lacks or whose type cannot partition a table.</summary>
    public static void CheckPartitionColumns(StructType schema, string[] partitions)
    {
        foreach (string column in partitions)
        {
            StructField field = schema.Field(column) ?? throw new DeltaException($"The partition column '{column}' is not in the data.");
            if (!IsPartitionable(field.Type))
                throw new DeltaException($"The column '{column}' of type {field.Type} cannot be a partition column.");
        }
    }

    private static bool IsPartitionable(DeltaType type) =>
        type is DecimalType || type is PrimitiveType { Name: not (PrimitiveType.Binary or PrimitiveType.Variant) };

    /// <summary>The key of the catalog's table id, which a catalog-managed table keeps when replaced.</summary>
    private const string CatalogTableIdKey = "io.unitycatalog.tableId";

    /// <summary>
    /// The properties a replaced table keeps, as Spark keeps them, under the given ones: deletion vectors and row
    /// tracking turned on (and the row tracking column names, so that the ids go on); a catalog-managed table keeps
    /// every <c>delta.*</c> property and its catalog's table id.
    /// </summary>
    private static Dictionary<string, string> Carried(IReadOnlyDictionary<string, string> old, IReadOnlyDictionary<string, string> given, bool catalogOwned)
    {
        string[] keptKeys = [TableFeatures.EnableDeletionVectorsKey, RowTracking.EnableKey, RowTracking.MaterializedRowIdKey, RowTracking.MaterializedRowCommitVersionKey];
        var configuration = old
            .Where(p => catalogOwned
                ? p.Key.StartsWith("delta.", StringComparison.Ordinal) || p.Key == CatalogTableIdKey
                : keptKeys.Contains(p.Key, StringComparer.Ordinal))
            .ToDictionary(StringComparer.Ordinal);
        foreach (var (key, value) in given) configuration[key] = value;
        return configuration;
    }

    /// <summary>
    /// Refuses a CHECK constraint the replaced table keeps that does not hold over the new schema (a column it reads is
    /// gone, say). Spark keeps it, and every write then fails on it.
    /// </summary>
    public static void RefuseUnboundConstraints(StructType schema, IReadOnlyDictionary<string, string> configuration)
    {
        foreach (var (key, expression) in configuration.Where(p => p.Key.StartsWith(Constraints.ConfigurationPrefix, StringComparison.Ordinal)))
        {
            if (TableExpressions.Unenforceable(schema, expression) is { } reason)
                throw new DeltaException(
                    $"The table keeps its CHECK constraint '{key[Constraints.ConfigurationPrefix.Length..]}' ({expression}), which does not hold " +
                    $"over the new schema: {reason}. Drop it first (DropConstraint), then replace the table.");
        }
    }

    /// <summary>
    /// Refuses, as Spark does, a replacement that drops or renames a column of a table with rows, column mapping before
    /// and after, and the change data feed on in the new definition (a catalog-managed table keeps it; a table
    /// replaced by path keeps it only when given again): a column counts as dropped when the new schema does not keep
    /// its physical name (a column whose name or type changes gets a new one).
    /// </summary>
    public static void RefuseDroppedChangeFeedColumns(Snapshot existing, MetadataAction replacement, StructType schema, string operation)
    {
        if (existing.Files.Count == 0
            || TableFeatures.ColumnMappingModeOf(existing.Metadata) == ColumnMappingMode.None
            || TableFeatures.ColumnMappingModeOf(replacement) == ColumnMappingMode.None
            || !TableFeatures.IsTrue(replacement.Configuration, ChangeFeed.EnableKey))
            return;
        var kept = schema.AllFields().Select(static f => f.Field.PhysicalName).ToHashSet(StringComparer.Ordinal);
        string[] dropped = [.. existing.Schema.AllFields().Where(f => !kept.Contains(f.Field.PhysicalName)).Select(static f => string.Join('.', f.Path))];
        if (dropped.Length == 0) return;
        throw new DeltaException(
            $"Operation \"{operation}\" is not allowed when the table has enabled change data feed (CDF) and has undergone schema changes " +
            $"using DROP COLUMN or RENAME COLUMN: the new schema drops or renames {string.Join(", ", dropped.Select(p => $"'{p}'"))} " +
            "(a column whose name or type changes counts as dropped). Keep those columns as they are, or delete the table's rows first.");
    }

    /// <summary>The table's protocol raised to support what <paramref name="needed"/> supports; never lowered.</summary>
    public static ProtocolAction AtLeast(ProtocolAction current, ProtocolAction needed)
    {
        if (current.MinWriterVersion < 7 && needed.MinWriterVersion < 7)
            return needed.MinReaderVersion <= current.MinReaderVersion && needed.MinWriterVersion <= current.MinWriterVersion
                ? current
                : new ProtocolAction
                {
                    MinReaderVersion = Math.Max(current.MinReaderVersion, needed.MinReaderVersion),
                    MinWriterVersion = Math.Max(current.MinWriterVersion, needed.MinWriterVersion),
                };
        return TableFeatures.WithFeatures(current, [.. TableFeatures.WriterFeaturesOf(needed), .. TableFeatures.ReaderFeaturesOf(needed)]);
    }
}
