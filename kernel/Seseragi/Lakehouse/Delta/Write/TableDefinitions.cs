using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>A table that is made, or put in the place of another: what the version says of it, and the transaction that does it.</summary>
internal sealed class TableDefinition
{
    private readonly ProtocolAction _protocol;
    private readonly List<StructField[]> _clustered;
    private readonly string _operation;
    private readonly Snapshot? _replaced;
    private readonly bool _isManaged;

    private TableDefinition(MetadataAction metadata, StructType schema, ProtocolAction protocol, List<StructField[]> clustered, string operation, Snapshot? replaced, bool isManaged)
    {
        Metadata = metadata;
        Schema = schema;
        _protocol = protocol;
        _clustered = clustered;
        _operation = operation;
        _replaced = replaced;
        _isManaged = isManaged;
    }

    public MetadataAction Metadata { get; }

    /// <summary>The columns, with the ids and names in files that column mapping gives them.</summary>
    public StructType Schema { get; }

    public string[] Partitions => [.. Metadata.PartitionColumns];

    /// <param name="declared">The columns, what is declared of them (identity, generation, default, comment) in their metadata: it brings its table features.</param>
    /// <param name="partitions">The names of those the files are split by, as the schema spells them.</param>
    /// <param name="clusterBy">Those by which its rows are to lie close to one another (<see cref="Clustering.Resolve"/>).</param>
    /// <param name="properties">The table's properties as they were given.</param>
    /// <param name="refuseUnknown">Whether a <c>delta.</c> property Delta does not define is refused, or stored as given.</param>
    /// <param name="operation">What the log calls the operation.</param>
    /// <param name="replaced">The table there is, whose place this one takes; null for none.</param>
    /// <param name="catalogFeatures">The features a catalog asks for of a new table it manages; null for a table of none.</param>
    /// <exception cref="DeltaException">No table can be so.</exception>
    public static TableDefinition Of(
        StructType declared, string[] partitions, string[] clusterBy, IReadOnlyDictionary<string, string>? properties, bool refuseUnknown,
        string operation, Snapshot? replaced = null, IReadOnlyList<string>? catalogFeatures = null)
    {
        var (metadata, schema, protocol) = TableDefinitions.MetadataOf(
            declared, partitions, properties, refuseUnknown, replaced?.Metadata, catalogOwned: replaced is not null && CatalogManaged.IsCatalogManaged(replaced.Protocol));
        List<StructField[]> clustered = Clustering.Resolve(schema, clusterBy, partitions, metadata.Configuration);
        string[] features =
        [
            .. IdentityColumns.Of(schema).Count > 0 ? (string[])[TableFeatures.IdentityColumns] : [],
            .. schema.Fields.Any(static f => f.Metadata.ContainsKey(Constraints.GenerationExpressionKey)) ? (string[])[TableFeatures.GeneratedColumns] : [],
            .. Constraints.ColumnDefaults(schema).Length > 0 ? (string[])[TableFeatures.AllowColumnDefaults] : [],
            .. clustered.Count > 0 ? (string[])[Clustering.Feature] : [],
            .. catalogFeatures ?? [],
        ];
        if (features.Length > 0) protocol = TableFeatures.WithFeatures(protocol, features);
        if (replaced is not null)
        {
            TableDefinitions.RefuseUnboundConstraints(schema, metadata.Configuration);
            TableDefinitions.RefuseDroppedChangeFeedColumns(replaced, metadata, schema, operation);
        }
        return new(metadata, schema, protocol, clustered, operation, replaced, catalogFeatures is not null);
    }

    /// <summary>The transaction that makes the table, or puts it in the place of the one there is, whose files it takes away. It says nothing of how the table was asked for (<see cref="BeginDescribed"/>).</summary>
    public Transaction Begin(IWritableFileSystem fileSystem)
    {
        Transaction transaction;
        if (_replaced is null)
        {
            transaction = _isManaged
                ? Transaction.CreateCatalogManaged(fileSystem, _protocol, Metadata, _operation).WithParameter("isManaged", "true")
                : Transaction.Create(fileSystem, _protocol, Metadata, _operation);
        }
        else
        {
            transaction = Transaction.Start(fileSystem, _replaced, _operation).ReadPredicate(null).ReadFiles(_replaced.Files).SetMetadata(Metadata);
            ProtocolAction kept = TableDefinitions.AtLeast(_replaced.Protocol, _protocol);
            if (!ReferenceEquals(kept, _replaced.Protocol)) transaction.SetProtocol(kept);
            long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            foreach (AddAction file in _replaced.Files) transaction.Add(file.ToRemove(now));
            // (A clustered table keeps an empty domain once it is clustered no more, as Spark writes it.)
            if (_clustered.Count == 0 && _replaced.DomainMetadata.ContainsKey(Clustering.Domain)) transaction.Add(Clustering.DomainFor([]));
        }
        if (_clustered.Count > 0) transaction.Add(Clustering.DomainFor(_clustered.Select(Clustering.PhysicalPath)));
        return transaction;
    }

    /// <summary>The same with the parameters Spark records for CREATE and REPLACE TABLE: of the properties those the table keeps, what was worked out for it among them.</summary>
    public Transaction BeginDescribed(IWritableFileSystem fileSystem) => Begin(fileSystem)
        .WithParameter("partitionBy", JsonText.StringArray(Partitions))
        .WithParameter("clusterBy", Cubes.NamesOf(_clustered))
        .WithParameter("properties", JsonText.Object(Metadata.Configuration));
}

/// <summary>The parts of the definition of a table that is created or replaced: the protocol its columns and properties need, its metadata, and what a replaced table keeps.</summary>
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
    /// columns checked, row tracking columns named when it is on, ids and physical names given under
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
        CheckColumns(schema, partitions);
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

    /// <summary>
    /// Refuses columns no table can have: two whose names differ only in case, fields of one struct too, partition columns the data lacks or whose type
    /// cannot partition a table, and partition columns alone.
    /// </summary>
    /// <exception cref="DeltaException">The columns are so.</exception>
    public static void CheckColumns(StructType schema, string[] partitions)
    {
        // (A struct's fields come behind it: of two structs that are twins themselves their own names are told.)
        if (schema.AllFields().Select(static f => f.Path).GroupBy(static path => string.Join('\0', path), StringComparer.OrdinalIgnoreCase).FirstOrDefault(static g => g.Count() > 1) is { } twins)
            throw new DeltaException($"Two {(twins.First().Length == 1 ? "columns" : "fields")} are named {string.Join(" and ", twins.Select(static path => $"'{string.Join('.', path)}'"))} (case does not tell names apart): give one of them another name.");
        foreach (string column in partitions)
        {
            StructField field = schema.Field(column) ?? throw new DeltaException($"The partition column '{column}' is not in the data.");
            if (!IsPartitionable(field.Type))
                throw new DeltaException($"The column '{column}' of type {field.Type} cannot be a partition column.");
        }
        if (partitions.Length > 0 && schema.Fields.All(f => partitions.Contains(f.Name)))
            throw new DeltaException($"A table needs a column beside those it is partitioned by ({string.Join(", ", partitions)}), which its files do not hold: leave one of them out of the partition columns.");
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
