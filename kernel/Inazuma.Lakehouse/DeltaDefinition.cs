using Apache.Arrow.Types;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using StructType = Kaminari.Seseragi.Lakehouse.Delta.Schema.StructType;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>A table that <c>CREATE TABLE</c> makes: what its first version says of it, or the version that puts it in the place of another.</summary>
internal sealed class DeltaDefinition
{
    private readonly ProtocolAction _protocol;
    private readonly bool _replaces;
    private readonly List<StructField[]> _clustered;

    private DeltaDefinition(MetadataAction metadata, StructType schema, ProtocolAction protocol, List<StructField[]> clustered, bool replaces)
    {
        _clustered = clustered;
        Metadata = metadata;
        Schema = schema;
        _protocol = protocol;
        _replaces = replaces;
    }

    public MetadataAction Metadata { get; }

    /// <summary>The columns, with the ids and names in files that column mapping gives them.</summary>
    public StructType Schema { get; }

    public string[] Partitions => [.. Metadata.PartitionColumns];

    /// <param name="columns">The columns: each name, its type in queries, whether it may hold a null, and its default as the log keeps it.</param>
    /// <param name="partitions">The names of those the files are split by.</param>
    /// <param name="clustered">Those by which its rows are to lie close to one another, as <see cref="ColumnNames.Quoted"/> writes them.</param>
    /// <param name="properties">The table's properties.</param>
    /// <param name="replaced">The table there is; null for none.</param>
    /// <param name="replaces">Whether the statement says that it may take the place of another.</param>
    /// <param name="compile">Makes a query of a plan.</param>
    /// <exception cref="DeltaException">No table can be so.</exception>
    public static DeltaDefinition Of(IEnumerable<SqlTableColumn> columns, string[] partitions, string[] clustered, Dictionary<string, string> properties, Snapshot? replaced, bool replaces, Func<PlannedTable, CompiledQuery> compile)
    {
        StructField[] fields = [.. columns.Select(c => new StructField
        {
            Name = c.Name,
            Type = DeltaArrow.Of(c.Type, c.Name),
            Nullable = !c.NotNull,
            Metadata = MetadataOf(c),
        })];
        bool isMapped = TableFeatures.ColumnMappingModeOf(properties) != ColumnMappingMode.None;
        if (!isMapped && fields.FirstOrDefault(static f => IsOdd(f.Name)) is { } odd)
            throw new DeltaException($"The column '{odd.Name}' has a character in its name that Parquet files of other engines do not take (a space, or one of ,;{{}}()=). Give it another: SELECT ... AS total. Or let the files name the columns otherwise: TBLPROPERTIES ('delta.columnMapping.mode' = 'name').");
        if (fields.GroupBy(static f => f.Name, StringComparer.OrdinalIgnoreCase).FirstOrDefault(static g => g.Count() > 1) is { } twice)
            throw new DeltaException($"Two columns are named '{twice.Key}' (case does not tell names apart): give one of them another name.");
        // (As the schema spells them.)
        partitions = [.. partitions.Select(p => fields.FirstOrDefault(f => f.Name.Equals(p, StringComparison.OrdinalIgnoreCase))?.Name ?? p)];
        if (fields.All(f => partitions.Contains(f.Name))) throw new DeltaException("A table needs a column beside those it is partitioned by.");
        StructType declared = new(fields);
        foreach (var (column, text) in Constraints.ColumnDefaults(declared)) DeltaDefaults.EnsureFits(declared, column, text, compile);
        if (replaced is not null)
        {
            TableDefinitions.RefuseConstraintProperties(properties);
            properties = TableDefinitions.Carried(replaced.Metadata.Configuration, properties, catalogOwned: false);
        }
        var (metadata, schema, protocol) = TableDefinitions.MetadataOf(declared, partitions, properties, replaced?.Metadata);
        if (Constraints.ColumnDefaults(schema).Length > 0) protocol = TableFeatures.WithFeatures(protocol, [TableFeatures.AllowColumnDefaults]);
        List<StructField[]> clusteredBy = Clustering.Resolve(schema, clustered, partitions, metadata.Configuration);
        if (clusteredBy.Count > 0) protocol = TableFeatures.WithFeatures(protocol, [Clustering.Feature]);
        if (replaced is not null)
        {
            TableDefinitions.RefuseUnboundConstraints(schema, metadata.Configuration);
            TableDefinitions.RefuseDroppedChangeFeedColumns(replaced, metadata, schema, "CREATE OR REPLACE TABLE");
        }
        return new(metadata, schema, protocol, clusteredBy, replaces);
    }

    private static IReadOnlyDictionary<string, string> MetadataOf(SqlTableColumn column)
    {
        if (column.DefaultText is null && column.Comment is null) return EmptyMap.Instance;
        Dictionary<string, string> metadata = [];
        if (column.DefaultText?.Value is { } text) metadata.Add(Constraints.CurrentDefaultKey, text);
        if (column.Comment?.Value is { } comment) metadata.Add(AlterTable.CommentKey, comment);
        return metadata;
    }

    /// <summary>Whether a name has a character that not all engines take in a Parquet file.</summary>
    public static bool IsOdd(string column) => column.AsSpan().ContainsAny(" ,;{}()\n\t=");

    /// <summary>The transaction that makes the table, or puts it in the place of the one there is, whose files it takes away.</summary>
    public Transaction Begin(IWritableFileSystem fileSystem, Snapshot? replaced, bool hasRows)
    {
        string operation = (_replaces ? "CREATE OR REPLACE TABLE" : "CREATE TABLE") + (hasRows ? " AS SELECT" : "");
        Transaction transaction;
        if (replaced is null) transaction = Transaction.Create(fileSystem, _protocol, Metadata, operation);
        else
        {
            transaction = Transaction.Start(fileSystem, replaced, operation).ReadPredicate(null).ReadFiles(replaced.Files).SetMetadata(Metadata);
            ProtocolAction kept = TableDefinitions.AtLeast(replaced.Protocol, _protocol);
            if (!ReferenceEquals(kept, replaced.Protocol)) transaction.SetProtocol(kept);
            long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            foreach (AddAction file in replaced.Files) transaction.Add(file.ToRemove(now));
            // (A clustered table keeps an empty domain once it is clustered no more, as Spark writes it.)
            if (_clustered.Count == 0 && replaced.DomainMetadata.ContainsKey(Clustering.Domain)) transaction.Add(Clustering.DomainFor([]));
        }
        if (_clustered.Count > 0) transaction.Add(Clustering.DomainFor(_clustered.Select(Clustering.PhysicalPath)));
        return transaction
            .WithParameter("partitionBy", JsonText.StringArray(Partitions))
            .WithParameter("clusterBy", Cubes.NamesOf(_clustered))
            .WithParameter("properties", JsonText.Object(Metadata.Configuration));
    }
}
