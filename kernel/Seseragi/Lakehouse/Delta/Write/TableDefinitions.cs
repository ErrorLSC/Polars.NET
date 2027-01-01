using System.Collections.Frozen;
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
        bool On(string key) => TableFeatures.IsTrue(configuration, key);
        bool ntz = AnyType(schema, t => t is PrimitiveType { Name: PrimitiveType.TimestampNtz });
        bool vectors = On(TableFeatures.EnableDeletionVectorsKey);
        bool changeFeed = On(ChangeFeed.EnableKey);
        bool mapping = TableFeatures.ColumnMappingModeOf(configuration) != ColumnMappingMode.None;
        bool widening = On(SchemaEvolution.EnableTypeWideningKey);
        bool inCommitTimestamps = On(Log.CommitTimeline.InCommitTimestampsKey);
        bool v2Checkpoint = configuration.TryGetValue(Checkpoints.PolicyKey, out string? policy) && policy == "v2";
        bool rowTracking = On(RowTracking.EnableKey);
        string[] compat = [.. IcebergCompat.RequiredFeatures(configuration)];

        if (!ntz && !vectors && !widening && !inCommitTimestamps && !v2Checkpoint && !rowTracking && compat.Length == 0)
            return mapping
                ? new ProtocolAction { MinReaderVersion = 2, MinWriterVersion = 5 } // column mapping implies the change data feed's writer 4
                : new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = changeFeed ? 4 : 2 };

        // A feature no legacy version implies: table features, listed from 1/2 up as an ALTER would list them
        // (writer-only features keep reader 1, column mapping alone reader 2).
        List<string> features = [];
        if (changeFeed) features.Add(TableFeatures.ChangeDataFeed);
        if (ntz) features.Add(TableFeatures.TimestampNtz);
        if (vectors) features.Add(TableFeatures.DeletionVectors);
        if (mapping) features.Add(TableFeatures.ColumnMapping);
        if (widening) features.Add(TableFeatures.TypeWidening);
        if (inCommitTimestamps) features.Add(TableFeatures.InCommitTimestamp);
        if (v2Checkpoint) features.Add(TableFeatures.V2Checkpoint);
        if (rowTracking) features.Add(RowTracking.Feature);
        foreach (string feature in compat)
        {
            if (!features.Contains(feature)) features.Add(feature);
        }
        return TableFeatures.WithFeatures(new ProtocolAction { MinReaderVersion = 1, MinWriterVersion = 2 }, features);
    }

    /// <summary>
    /// The metadata of a new table, its schema as the table keeps it and its protocol (<see cref="ProtocolFor"/>):
    /// partition columns checked, row tracking columns named when it is on, ids and physical names given under
    /// column mapping.
    /// </summary>
    /// <param name="schema">The columns.</param>
    /// <param name="partitions">The partition columns.</param>
    /// <param name="configuration">The table properties.</param>
    /// <param name="replaced">The metadata of the table this one replaces: its column ids go on (and are kept for
    /// unchanged columns), and its constraints, carried in <paramref name="configuration"/>, are allowed; null for a
    /// new table, whose properties hold no constraint.</param>
    /// <param name="id">The table id; null for a new one.</param>
    public static (MetadataAction Metadata, StructType Schema, ProtocolAction Protocol) MetadataOf(
        StructType schema, string[] partitions, IReadOnlyDictionary<string, string>? configuration,
        MetadataAction? replaced = null, string? id = null)
    {
        if (replaced is null) RefuseConstraintProperties(configuration);
        // IcebergCompat brings what it needs and was not given (column mapping by name, row tracking for version 3).
        configuration = IcebergCompat.ForNewTable(configuration ?? FrozenDictionary<string, string>.Empty, replaced?.Configuration);
        ProtocolAction protocol = ProtocolFor(schema, configuration, out Dictionary<string, string> kept);
        CheckPartitionColumns(schema, partitions);
        var metadata = new MetadataAction
        {
            Id = id ?? Guid.NewGuid().ToString(),
            SchemaString = schema.ToJson(),
            PartitionColumns = partitions,
            Configuration = WithRowTrackingNames(kept),
            CreatedTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        };
        FilePrefixes.Validate(metadata.Configuration);
        Intervals.ValidateSet(metadata.Configuration);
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

    /// <summary>
    /// Refuses a constraint given as a table property: it would not be checked (Spark stores it so); AddConstraint
    /// checks it.
    /// </summary>
    public static void RefuseConstraintProperties(IReadOnlyDictionary<string, string>? configuration)
    {
        if (configuration?.Keys.FirstOrDefault(k => k.StartsWith(Constraints.ConfigurationPrefix, StringComparison.OrdinalIgnoreCase)) is { } constraint)
            throw new DeltaException(AlterTable.ConstraintPropertyRefused(constraint));
    }

    /// <summary>A new table's properties: with row tracking on, the names of its materialized columns too (as Spark).</summary>
    private static IReadOnlyDictionary<string, string> WithRowTrackingNames(IReadOnlyDictionary<string, string> configuration) =>
        configuration.TryGetValue(RowTracking.EnableKey, out string? on) && string.Equals(on, "true", StringComparison.OrdinalIgnoreCase)
            ? RowTracking.WithMaterializedColumnNames(configuration)
            : configuration;

    private static bool AnyType(DeltaType type, Func<DeltaType, bool> test) => test(type) || type switch
    {
        StructType s => s.Fields.Any(f => AnyType(f.Type, test)),
        ArrayType a => AnyType(a.ElementType, test),
        MapType m => AnyType(m.KeyType, test) || AnyType(m.ValueType, test),
        _ => false,
    };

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
    public static Dictionary<string, string> Carried(IReadOnlyDictionary<string, string> old, IReadOnlyDictionary<string, string>? given, bool catalogOwned)
    {
        string[] keptKeys = [TableFeatures.EnableDeletionVectorsKey, RowTracking.EnableKey, RowTracking.MaterializedRowIdKey, RowTracking.MaterializedRowCommitVersionKey];
        var configuration = old
            .Where(p => catalogOwned
                ? p.Key.StartsWith("delta.", StringComparison.Ordinal) || p.Key == CatalogTableIdKey
                : keptKeys.Contains(p.Key, StringComparer.Ordinal))
            .ToDictionary(StringComparer.Ordinal);
        foreach (var (key, value) in given ?? FrozenDictionary<string, string>.Empty) configuration[key] = value;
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
            || !(replacement.Configuration.TryGetValue(ChangeFeed.EnableKey, out string? on) && string.Equals(on, "true", StringComparison.OrdinalIgnoreCase)))
            return;
        var kept = new HashSet<string>(StringComparer.Ordinal);
        Walk(schema, "", (field, _) => kept.Add(field.PhysicalName));
        List<string> dropped = [];
        Walk(existing.Schema, "", (field, path) => { if (!kept.Contains(field.PhysicalName)) dropped.Add(path); });
        if (dropped.Count == 0) return;
        throw new DeltaException(
            $"Operation \"{operation}\" is not allowed when the table has enabled change data feed (CDF) and has undergone schema changes " +
            $"using DROP COLUMN or RENAME COLUMN: the new schema drops or renames {string.Join(", ", dropped.Select(p => $"'{p}'"))} " +
            "(a column whose name or type changes counts as dropped). Keep those columns as they are, or delete the table's rows first.");

        static void Walk(DeltaType type, string path, Action<StructField, string> visit)
        {
            switch (type)
            {
                case StructType s:
                    foreach (StructField field in s.Fields)
                    {
                        string at = path.Length == 0 ? field.Name : $"{path}.{field.Name}";
                        visit(field, at);
                        Walk(field.Type, at, visit);
                    }
                    break;
                case ArrayType a:
                    Walk(a.ElementType, path + ".element", visit);
                    break;
                case MapType m:
                    Walk(m.KeyType, path + ".key", visit);
                    Walk(m.ValueType, path + ".value", visit);
                    break;
            }
        }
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
