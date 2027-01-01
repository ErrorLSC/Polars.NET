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

/// <summary>A table that <c>CREATE TABLE</c> makes, as SQL declares it.</summary>
internal sealed class DeltaDefinition
{
    private DeltaDefinition(TableDefinition table) => Table = table;

    /// <summary>What the version that makes the table says of it.</summary>
    public TableDefinition Table { get; }

    /// <param name="columns">The columns: each name, its type in queries, whether it may hold a null, and its default as the log keeps it.</param>
    /// <param name="partitions">The names of those the files are split by.</param>
    /// <param name="clustered">Those by which its rows are to lie close to one another, as <see cref="ColumnNames.Quoted"/> writes them.</param>
    /// <param name="properties">The table's properties.</param>
    /// <param name="replaced">The table there is; null for none.</param>
    /// <param name="replaces">Whether the statement says that it may take the place of another.</param>
    /// <param name="hasRows">Whether a query gives its rows.</param>
    /// <param name="compile">Makes a query of a plan.</param>
    /// <exception cref="DeltaException">No table can be so.</exception>
    public static DeltaDefinition Of(IEnumerable<SqlTableColumn> columns, string[] partitions, string[] clustered, Dictionary<string, string> properties, Snapshot? replaced, bool replaces, bool hasRows, Func<PlannedTable, CompiledQuery> compile)
    {
        StructField[] fields = [.. columns.Select(c => new StructField
        {
            Name = c.Name,
            Type = DeltaArrow.Of(c.Type, c.Name),
            Nullable = !c.NotNull,
            Metadata = MetadataOf(c),
        })];
        // (As the schema spells them.)
        partitions = [.. partitions.Select(p => fields.FirstOrDefault(f => f.Name.Equals(p, StringComparison.OrdinalIgnoreCase))?.Name ?? p)];
        StructType declared = new(fields);
        TableDefinitions.CheckColumns(declared, partitions);
        foreach (var (column, text) in Constraints.ColumnDefaults(declared)) DeltaDefaults.EnsureFits(declared, column, text, compile);
        TableDefinition definition = TableDefinition.Of(declared, partitions, clustered, properties, refuseUnknown: true, (replaces ? "CREATE OR REPLACE TABLE" : "CREATE TABLE") + (hasRows ? " AS SELECT" : ""), replaced);
        bool isMapped = TableFeatures.ColumnMappingModeOf(definition.Metadata) != ColumnMappingMode.None;
        if (!isMapped && fields.FirstOrDefault(static f => ColumnNames.IsOdd(f.Name)) is { } odd)
            throw new DeltaException($"The column '{odd.Name}' has a character in its name that Parquet files of other engines do not take (a space, or one of ,;{{}}()=). Give it another: SELECT ... AS total. Or let the files name the columns otherwise: TBLPROPERTIES ('delta.columnMapping.mode' = 'name').");
        return new(definition);
    }

    private static IReadOnlyDictionary<string, string> MetadataOf(SqlTableColumn column)
    {
        if (column.DefaultText is null && column.Comment is null) return EmptyMap.Instance;
        Dictionary<string, string> metadata = [];
        if (column.DefaultText?.Value is { } text) metadata.Add(Constraints.CurrentDefaultKey, text);
        if (column.Comment?.Value is { } comment) metadata.Add(AlterTable.CommentKey, comment);
        return metadata;
    }
}
