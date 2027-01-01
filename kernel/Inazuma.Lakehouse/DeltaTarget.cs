using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>A table that a statement makes or changes: its directory, and the version the statement reads; null where there is no table.</summary>
internal sealed record DeltaTarget(string Directory, Snapshot? Snapshot)
{
    /// <summary>Its columns as statements see them, with the defaults that rows written now have.</summary>
    /// <exception cref="NotSupportedException">Its rows are not written here.</exception>
    public SqlTableColumn[] Columns()
    {
        StructType schema = Snapshot!.Schema;
        if (IdentityColumns.Of(schema) is [var identity, ..])
            throw new NotSupportedException($"The column '{identity.Name}' of the Delta table at '{Directory}' is an identity column, whose values the table gives: such tables are not written by SQL yet.");
        Dictionary<string, (ScalarExpr Value, string Text)> defaults = TableExpressions.Defaults(schema, DateTimeOffset.UtcNow)
            .Zip(Constraints.ColumnDefaults(schema)).ToDictionary(static d => d.First.Column, static d => (d.First.Value, d.Second.Expression), StringComparer.Ordinal);
        HashSet<string> generated = [.. Constraints.GeneratedColumns(schema).Select(static g => g.Column)];
        return [.. schema.Fields.Select(field =>
        {
            LogicalType type = TableExpressions.LogicalTypeOf(field.Type);
            bool isGiven = defaults.TryGetValue(field.Name, out var given);
            return new SqlTableColumn(field.Name, type, !field.Nullable, isGiven ? FSharpOption<SqlFunction>.Some(SqlFrontend.Constant(given.Value, type)) : null,
                isGiven ? FSharpOption<string>.Some(given.Text) : null, generated.Contains(field.Name));
        })];
    }

    /// <summary>Whether rows are read of the version the statement began with.</summary>
    public bool IsReadBy(PlannedTable rows) => Snapshot is not null && rows.Sources.Any(source => source is SourceBinding.Table { source: DeltaBatchSource own } && ReferenceEquals(own.Snapshot, Snapshot));
}
