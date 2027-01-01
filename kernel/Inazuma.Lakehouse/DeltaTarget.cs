using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Scan;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>A table that a statement makes or changes: its directory, and the version the statement reads; null where there is no table.</summary>
internal sealed record DeltaTarget(string Directory, Snapshot? Snapshot)
{
    /// <summary>Its columns as statements see them, with the defaults that rows written now have.</summary>
    public SqlTableColumn[] Columns()
    {
        StructType schema = Snapshot!.Schema;
        Dictionary<string, (ScalarExpr Value, string Text)> defaults = TableExpressions.Defaults(schema, DateTimeOffset.UtcNow)
            .Zip(Constraints.ColumnDefaults(schema)).ToDictionary(static d => d.First.Column, static d => (d.First.Value, d.Second.Expression), StringComparer.Ordinal);
        HashSet<string> generated = [.. Constraints.GeneratedColumns(schema).Select(static g => g.Column), .. IdentityColumns.Of(schema).Select(static c => c.Name)];
        return [.. schema.Fields.Select(field =>
        {
            LogicalType type = TableExpressions.LogicalTypeOf(field.Type);
            bool isGiven = defaults.TryGetValue(field.Name, out var given);
            return new SqlTableColumn(field.Name, type, !field.Nullable, isGiven ? FSharpOption<SqlFunction>.Some(SqlFrontend.Constant(given.Value, type)) : null,
                isGiven ? FSharpOption<string>.Some(given.Text) : null, field.Metadata.TryGetValue(AlterTable.CommentKey, out string? comment) ? FSharpOption<string>.Some(comment) : null, generated.Contains(field.Name));
        })];
    }

    /// <summary>The version the statement reads, each row with its place.</summary>
    public DeltaScan Scan => field ??= Scanned();

    private DeltaScan Scanned()
    {
        LocalFileSystem files = new(Directory);
        return DeltaScan.Of(files, new LocalFileStore(), files.Root, Snapshot!, places: (SqlChanges.File, SqlChanges.Row));
    }

    /// <summary>Its rows as a table of the engine: behind the columns the file each is in, and its number there.</summary>
    public ILogicalTableSource Rows(string name) => new DeltaBatchSource(name, Scan, [.. ((string[])[.. Scan.Columns.FieldsList.Select(static f => f.Name), SqlChanges.File, SqlChanges.Row]).Select(static c => new TableColumn(c, c))]);

    /// <summary>Whether rows are read of the version the statement began with.</summary>
    public bool IsReadBy(PlannedTable rows) => Snapshot is not null && rows.Sources.Any(source => source is SourceBinding.Table { source: DeltaBatchSource own } && ReferenceEquals(own.Snapshot, Snapshot));
}
