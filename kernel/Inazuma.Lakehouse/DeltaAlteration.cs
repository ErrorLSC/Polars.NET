using Kaminari.Samidare.Sql;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Engine;
using Microsoft.FSharp.Core;

namespace Kaminari.Inazuma.Lakehouse;

/// <summary>Changes of a table's columns and properties, each a version of its own that has the same files: what those lack is null as it is read, and what they have too much is not read.</summary>
internal static class DeltaAlteration
{
    /// <summary>Makes a change, where it changes anything.</summary>
    /// <param name="target">The table.</param>
    /// <param name="name">Its name in statements, for those that a refusal tells.</param>
    /// <param name="alteration">The change.</param>
    /// <param name="async">Whether the log is waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it, until its commit is sent.</param>
    /// <exception cref="SqlTableUnreadable">The table does not let it be made, or not before another.</exception>
    /// <exception cref="DeltaException">The table cannot be so.</exception>
    /// <exception cref="DeltaCommitConflictException">Another writer changed the table.</exception>
    public static async ValueTask RunAsync(DeltaTarget target, string name, SqlOutsideAlteration alteration, bool async, CancellationToken cancellationToken)
    {
        Snapshot table = target.Snapshot!;
        LocalFileSystem files = new(target.Directory);
        long? version = await (alteration switch
        {
            SqlOutsideAlteration.AddColumn added => Made(AlterTable.AddColumnsAsync(files, table, [new(Path(Named(added.name)), DeltaArrow.Of(added.Item2, added.name))], null, async, cancellationToken)),
            SqlOutsideAlteration.DropColumn dropped => AlterTable.DropColumnsAsync(files, table, [Mapped(dropped.name, "dropped")], false, null, async, cancellationToken, Refuse),
            SqlOutsideAlteration.RenameColumn renamed => Made(AlterTable.RenameColumnAsync(files, table, Mapped(renamed.name, "renamed"), renamed.after, null, async, cancellationToken, Refuse)),
            SqlOutsideAlteration.ColumnType widened => AlterTable.ChangeColumnTypeAsync(files, table, Path(widened.name), Wider(widened.name, DeltaArrow.Of(widened.Item2, widened.name)), null, async, cancellationToken, Refuse),
            SqlOutsideAlteration.DropNotNull free => Made(AlterTable.DropNotNullAsync(files, table, Path(free.name), null, async, cancellationToken)),
            SqlOutsideAlteration.Default { text.Value: var text } given => Made(AlterTable.SetColumnDefaultAsync(files, table, given.name, Fitting(given.name, text), null, async, cancellationToken)),
            SqlOutsideAlteration.Default none => AlterTable.DropColumnDefaultAsync(files, table, none.name, null, async, cancellationToken),
            SqlOutsideAlteration.SetProperties set => AlterTable.SetPropertiesAsync(files, table, Once(set.Item), true, null, async, cancellationToken),
            SqlOutsideAlteration.UnsetProperties unset => AlterTable.UnsetPropertiesAsync(files, table, [.. unset.Item1.Select(k => There(k.Text, unset.ifExists))], true, null, async, cancellationToken),
            _ => throw new InvalidOperationException("The change is not known."),
        }).ConfigureAwait(false);
        if (version is { } made) await TableCommits.TryCheckpointAsync(files, target.Directory, made, async).ConfigureAwait(false);

        static async ValueTask<long?> Made(ValueTask<long> version) => await version.ConfigureAwait(false);

        static string Path(string column) => ColumnNames.Quoted([column]);

        void Refuse(IReadOnlyList<string> path) => TableExpressions.RefuseDependents(table, path);

        string Named(string column) => table.ColumnMappingMode != ColumnMappingMode.None || !DeltaDefinition.IsOdd(column) ? column
            : throw Refused($"The name '{column}' has a character that Parquet files of other engines do not take (a space, or one of ,;{{}}()=)", $"Give it another, or let the files name the columns otherwise: {Mapping()}");

        // (The files keep the names they have.)
        string Mapped(string column, string what) => table.ColumnMappingMode != ColumnMappingMode.None ? Path(column)
            : throw Refused($"A column is {what} only where the files of {name} may name their columns otherwise than the table does",
                $"{Mapping()} No file is written again; engines without column mapping cannot read the table then, which is why it is for you to say.");

        string Mapping() => $"ALTER TABLE {name} SET TBLPROPERTIES ('{TableFeatures.ColumnMappingModeKey}' = 'name').";

        DeltaType Wider(string column, DeltaType type)
        {
            DeltaType own = table.Schema.Field(column)!.Type;
            if (own.ToString() == type.ToString()) return type;
            if (!SchemaEvolution.CanWiden(own, type))
                throw Refused($"The column {column} of {name} is {own}, and not all of its values need be {type}: a type is only made wider", $"Make the table anew: CREATE OR REPLACE TABLE {name} AS SELECT * REPLACE (CAST({column} AS ...) AS {column}) FROM {name}.");
            if (!SchemaEvolution.WideningEnabled(table.Metadata, table.Protocol))
                throw Refused($"The type of a column is made wider only where {name} lets files of the old type stay",
                    $"ALTER TABLE {name} SET TBLPROPERTIES ('{SchemaEvolution.EnableTypeWideningKey}' = 'true'). No file is written again; engines without type widening cannot read the table then, which is why it is for you to say.");
            return type;
        }

        // (As CREATE TABLE asks it.)
        string Fitting(string column, string text)
        {
            StructField own = AlterTable.DefaultableColumn(table.Schema, column);
            try
            {
                _ = TableExpressions.Defaults(new StructType([own.With(metadata: new Dictionary<string, string> { [Constraints.CurrentDefaultKey] = text })]), DateTimeOffset.UtcNow);
                return text;
            }
            catch (DeltaException e)
            {
                throw Refused($"The DEFAULT {text} is no value of the column {column} ({own.Type}) of {name}", e.Message);
            }
        }

        static Dictionary<string, string> Once(IEnumerable<Tuple<SqlIdentifier, string>> properties)
        {
            Dictionary<string, string> once = [];
            foreach (var (key, value) in properties)
            {
                if (!once.TryAdd(key.Text, value)) throw Refused($"The property {key.Text} is given twice", "Keep one.");
            }
            return once;
        }

        string There(string key, bool ifExists) => ifExists || table.Metadata.Configuration.Keys.Contains(key, StringComparer.OrdinalIgnoreCase) ? key
            : throw Refused($"{name} has no property {key}", "UNSET TBLPROPERTIES IF EXISTS passes over it.");
    }

    private static SqlTableUnreadable Refused(string reason, string hint) => new(reason, FSharpOption<string>.Some(hint));
}
