using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Iceberg;

namespace Polars.CSharp;

/// <summary>A column <see cref="Iceberg.AddColumns"/> adds.</summary>
/// <param name="Column">Its name; dotted to add it to a struct column (<c>address.zip</c>), through a list's element as
/// <c>element</c> and a map's value as <c>value</c> (<c>items.element.price</c>, <c>prices.value.currency</c>).</param>
/// <param name="Type">Its type (nested fields inside it are optional too).</param>
/// <param name="Comment">Its comment, or null.</param>
/// <param name="After">The column of the same struct it comes after (its name only), or null for the end.</param>
/// <param name="First">Whether it comes first in its struct.</param>
/// <param name="Default">Its default value, or null (see <see cref="IcebergChange.AddColumn"/>).</param>
/// <param name="Required">Whether it is required (only with a default).</param>
public sealed record IcebergNewColumn(string Column, DataType Type, string? Comment = null, string? After = null, bool First = false, object? Default = null,
    bool Required = false);

/// <summary>
/// A change to an Iceberg table's schema, partitioning, sort order, properties or branches and tags, for
/// <see cref="Iceberg.AlterTable"/>: made by the static members, each as Spark's <c>ALTER TABLE</c> statement (or snapshot
/// procedure) of its name makes it. A column is named by its dotted
/// path (<c>address.zip</c>; a list's element as <c>element</c>, a map's key and value as <c>key</c> and <c>value</c>),
/// exactly: names compare with regard to case.
/// </summary>
public sealed partial class IcebergChange
{
    private readonly string _text;

    private IcebergChange(IcebergAlteration alteration, string text)
    {
        Alteration = alteration;
        _text = text;
    }

    internal IcebergAlteration Alteration { get; }

    /// <summary>What the change does, as Spark's statement would say it.</summary>
    public override string ToString() => _text;

    /// <summary>
    /// Adds a column (<c>ADD COLUMN</c>): the rows already written read null for it, or its default. Refused when its
    /// struct has a column of the name, or one differing only by case.
    /// </summary>
    /// <param name="column">The new column's dotted path (see <see cref="IcebergNewColumn.Column"/>).</param>
    /// <param name="type">Its type.</param>
    /// <param name="comment">Its comment, or null.</param>
    /// <param name="after">The column of the same struct it comes after (its name only), or null for the end.</param>
    /// <param name="first">Whether it comes first in its struct.</param>
    /// <param name="defaultValue">
    /// Its default value (format version 3), or null for none: the rows already written read it (its initial default), and
    /// writes of rows without the column write it (its write default; <see cref="SetColumnDefault"/> changes that one), as
    /// Iceberg's Java library adds a column with a default. Of a primitive column only, as a value of its type:
    /// <see cref="bool"/>; an integer; <see cref="float"/> or <see cref="double"/> (finite); <see cref="decimal"/> (of the
    /// column's scale or fewer digits after the point); <see cref="string"/>; <see cref="DateOnly"/>;
    /// <see cref="TimeOnly"/>; <see cref="DateTime"/> for a timestamp without a time zone, <see cref="DateTimeOffset"/>
    /// for one with; <see cref="byte"/>[] for binaries and fixed values; <see cref="Guid"/> for uuids.
    /// </param>
    /// <param name="required">
    /// Whether it is required (<c>NOT NULL</c>); only with a default, which every row already written then holds.
    /// </param>
    public static IcebergChange AddColumn(string column, DataType type, string? comment = null, string? after = null, bool first = false,
        object? defaultValue = null, bool required = false)
    {
        ArgumentNullException.ThrowIfNull(type);
        return new(IcebergAlter.AddColumn(column, type.Handle, comment, after, first, defaultValue, required),
            $"ADD COLUMN {column} {type}{(required ? " NOT NULL" : "")}{(defaultValue is null ? "" : $" DEFAULT {Shown(defaultValue)}")}");
    }

    /// <summary>
    /// Sets a column's write default (format version 3; Spark's <c>ALTER COLUMN … SET DEFAULT</c>, which Spark itself
    /// does not run on Iceberg tables): the value writes of rows without the column write (inserts, appends, merges'
    /// inserts; a column of nulls given stays null); null removes it (then those rows write null, or are refused for a
    /// required column). The rows already written keep reading what they did (the column's initial default stays), as
    /// Java's <c>updateColumnDefault</c> leaves it. A table of format version 2 takes write defaults too.
    /// </summary>
    /// <param name="column">The column's dotted path (a struct's field; not a list's element nor a map's key or value).</param>
    /// <param name="value">The value, of the column's type (see <see cref="AddColumn"/>), or null to remove it.</param>
    public static IcebergChange SetColumnDefault(string column, object? value) =>
        new(IcebergAlter.SetColumnDefault(column, value), value is null ? $"ALTER COLUMN {column} DROP DEFAULT" : $"ALTER COLUMN {column} SET DEFAULT {Shown(value)}");

    private static string Shown(object value) => value switch
    {
        string s => $"'{s}'",
        byte[] b => $"X'{Convert.ToHexString(b)}'",
        IFormattable f => f.ToString(null, System.Globalization.CultureInfo.InvariantCulture),
        _ => value.ToString() ?? "",
    };

    /// <summary>Renames a column (<c>RENAME COLUMN</c>); the data keeps its field id, so nothing is rewritten.</summary>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="newName">Its new name (of the last part, for a nested column).</param>
    public static IcebergChange RenameColumn(string column, string newName) =>
        new(IcebergAlter.RenameColumn(column, newName), $"RENAME COLUMN {column} TO {newName}");

    /// <summary>
    /// Drops a column (<c>DROP COLUMN</c>); its data stays in the files written but is no longer read. Refused for a source
    /// of the current partition spec (drop the partition field first) and for identifier fields.
    /// </summary>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="ifExists">Pass over a column the table does not have instead of failing.</param>
    public static IcebergChange DropColumn(string column, bool ifExists = false) =>
        new(IcebergAlter.DropColumn(column, ifExists), $"DROP COLUMN {(ifExists ? "IF EXISTS " : "")}{column}");

    /// <summary>
    /// Widens a column's type (<c>ALTER COLUMN … TYPE</c>): int to long, float to double, a decimal's precision (its scale
    /// kept), the files as they are. Other changes are refused.
    /// </summary>
    /// <param name="column">The column's dotted path (a list's element <c>l.element</c>, a map's value <c>m.value</c> too).</param>
    /// <param name="type">The wider type.</param>
    public static IcebergChange ChangeColumnType(string column, DataType type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return new(IcebergAlter.ChangeColumnType(column, type.Handle), $"ALTER COLUMN {column} TYPE {type}");
    }

    /// <summary>Makes a required column optional (<c>ALTER COLUMN … DROP NOT NULL</c>); the other way is refused, as Spark refuses it.</summary>
    /// <param name="column">The column's dotted path (a list's element, a map's value too).</param>
    public static IcebergChange DropColumnNotNull(string column) =>
        new(IcebergAlter.DropColumnNotNull(column), $"ALTER COLUMN {column} DROP NOT NULL");

    /// <summary>Sets a column's comment (<c>ALTER COLUMN … COMMENT</c>).</summary>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="comment">The comment.</param>
    public static IcebergChange SetColumnComment(string column, string comment) =>
        new(IcebergAlter.SetColumnComment(column, comment), $"ALTER COLUMN {column} COMMENT '{comment}'");

    /// <summary>Moves a column within its struct (<c>ALTER COLUMN … FIRST / AFTER</c>).</summary>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="after">The column of the same struct it comes after (its name only); null to place it first.</param>
    public static IcebergChange MoveColumn(string column, string? after = null) =>
        new(IcebergAlter.MoveColumn(column, after), $"ALTER COLUMN {column} {(after is null ? "FIRST" : $"AFTER {after}")}");

    /// <summary>
    /// Partitions the table by a transform of a column too (<c>ADD PARTITION FIELD</c>): a new partition spec, for the
    /// data written from then on; the files written before keep theirs. Named as the field is named, or, when it has the
    /// name <see cref="IcebergPartitionField"/>'s factories give by default, as Spark names an added field
    /// (<c>id_bucket_16</c>, <c>name_trunc_4</c>, <c>ts_day</c>).
    /// </summary>
    /// <param name="field">The partition field (<see cref="IcebergPartitionField.Bucket"/>, <see cref="IcebergPartitionField.Day"/>, ...).</param>
    public static IcebergChange AddPartitionField(IcebergPartitionField field)
    {
        ArgumentNullException.ThrowIfNull(field);
        return new(IcebergAlter.AddPartitionField(field.Column, Iceberg.TransformText(field), IcebergAlter.FieldName(field.Name, Iceberg.DefaultName(field))),
            $"ADD PARTITION FIELD {field}");
    }

    /// <summary>Stops partitioning by a partition field (<c>DROP PARTITION FIELD</c>): a new partition spec without it.</summary>
    /// <param name="name">The partition field's name (<see cref="IcebergTableDetail.PartitionBy"/> lists them).</param>
    public static IcebergChange DropPartitionField(string name) =>
        new(IcebergAlter.DropPartitionField(name), $"DROP PARTITION FIELD {name}");

    /// <summary>Replaces a partition field by another (<c>REPLACE PARTITION FIELD … WITH</c>), named as <see cref="AddPartitionField"/> names it.</summary>
    /// <param name="name">The partition field replaced.</param>
    /// <param name="field">The one in its place.</param>
    public static IcebergChange ReplacePartitionField(string name, IcebergPartitionField field)
    {
        ArgumentNullException.ThrowIfNull(field);
        return new(IcebergAlter.ReplacePartitionField(name, field.Column, Iceberg.TransformText(field), IcebergAlter.FieldName(field.Name, Iceberg.DefaultName(field))),
            $"REPLACE PARTITION FIELD {name} WITH {field}");
    }

    /// <summary>
    /// Sorts the table by <paramref name="fields"/> (<c>WRITE ORDERED BY</c>): every data file written from then on is
    /// sorted by them (writes, row-level changes and <see cref="Iceberg.RewriteDataFiles"/>, which rewrites the files
    /// written in another order). An order the table had before is made its order again (its id kept), else a new one is
    /// added. Refused when a column is not the table's (or not primitive) or a transform does not apply to it.
    /// </summary>
    /// <param name="fields">The sort fields, in order (<see cref="IcebergSortField.Asc"/>, <see cref="IcebergSortField.Desc"/>); at least one.</param>
    public static IcebergChange SetSortOrder(IEnumerable<IcebergSortField> fields)
    {
        ArgumentNullException.ThrowIfNull(fields);
        IcebergSortField[] all = [.. fields];
        if (all.Length == 0) throw new ArgumentException("A sort order needs a field; to leave the table unsorted, use RemoveSortOrder.", nameof(fields));
        return new(IcebergAlter.SetSortOrder(IcebergSortField.Kernel(all)), $"WRITE ORDERED BY {string.Join(", ", all.Select(static f => f.ToString()))}");
    }

    /// <summary>Leaves the table unsorted (<c>WRITE UNORDERED</c>): data files written from then on keep the rows' order.</summary>
    public static IcebergChange RemoveSortOrder() => new(IcebergAlter.SetSortOrder([]), "WRITE UNORDERED");

    /// <summary>
    /// Upgrades the table's format version (Spark's <c>SET TBLPROPERTIES ('format-version'='3')</c>): no data is
    /// rewritten. From format version 3 on, the table keeps row lineage (each row's <c>_row_id</c> and
    /// <c>_last_updated_sequence_number</c>, read with <c>includeRowLineage</c>; rows of the snapshots before have none)
    /// and its merge-on-read deletes are deletion vectors. A format version is never lowered; the table's own changes nothing.
    /// </summary>
    /// <param name="formatVersion">The format version: 2 or 3.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="formatVersion"/> is neither 2 nor 3.</exception>
    public static IcebergChange UpgradeFormatVersion(int formatVersion) =>
        new(IcebergAlter.UpgradeFormatVersion(formatVersion), $"SET TBLPROPERTIES ('format-version'='{formatVersion}')");

    /// <summary>Sets table properties (<c>SET TBLPROPERTIES</c>); <c>format-version</c> (<see cref="UpgradeFormatVersion"/>) and the properties Iceberg keeps itself are refused.</summary>
    /// <param name="properties">The properties and their values.</param>
    public static IcebergChange SetTableProperties(IReadOnlyDictionary<string, string> properties) =>
        new(IcebergAlter.SetProperties(properties), $"SET TBLPROPERTIES ({string.Join(", ", properties.Select(static p => $"'{p.Key}'='{p.Value}'"))})");

    /// <summary>Removes table properties (<c>UNSET TBLPROPERTIES</c>).</summary>
    /// <param name="keys">The properties.</param>
    /// <param name="ifExists">Pass over properties the table does not have instead of failing.</param>
    public static IcebergChange UnsetTableProperties(IEnumerable<string> keys, bool ifExists = false)
    {
        ArgumentNullException.ThrowIfNull(keys);
        string[] all = [.. keys];
        return new(IcebergAlter.UnsetProperties(all, ifExists), $"UNSET TBLPROPERTIES {(ifExists ? "IF EXISTS " : "")}({string.Join(", ", all.Select(static k => $"'{k}'"))})");
    }
}

public static partial class Iceberg
{
    /// <summary>
    /// Changes an Apache Iceberg table's schema, partitioning, sort order or properties at a path, as Spark's <c>ALTER TABLE</c>
    /// statements do, all in one commit: the changes apply one after another (each sees what the ones before it made: to
    /// swap two column names, rename one through a third name), and either all take or none does. Nothing is committed
    /// when they change nothing.
    /// <para>
    /// A changed schema gets the next schema id and its new columns new field ids (an id is never reused, so a column
    /// dropped and added again under its name is a new column); a schema equal to one the table had is made current again.
    /// A changed partition spec likewise: the data written from then on is partitioned by it, the files written before
    /// keep theirs. Readers find the columns by field id, so no data is rewritten. Tables of format version 2 and 3.
    /// </para>
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="changes">The changes (<see cref="IcebergChange"/>), in order.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">A change is not one the table takes (the
    /// message names it and why; nothing is committed), the table is of format version 1, or the commit failed.</exception>
    /// <example>
    /// <code>
    /// Iceberg.AlterTable(location, [
    ///     IcebergChange.RenameColumn("qty", "quantity"),
    ///     IcebergChange.AddColumn("discount", DataType.Float64, after: "price"),
    ///     IcebergChange.AddPartitionField(IcebergPartitionField.Day("ordered_at")),
    /// ]);
    /// </code>
    /// </example>
    public static void AlterTable(string location, IEnumerable<IcebergChange> changes, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(AlterCore(location, changes, cloudOptions, async: false, default));

    /// <inheritdoc cref="AlterTable(string, IEnumerable{IcebergChange}, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="changes">The changes (<see cref="IcebergChange"/>), in order.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task AlterTableAsync(string location, IEnumerable<IcebergChange> changes, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterCore(location, changes, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask AlterCore(string location, IEnumerable<IcebergChange> changes, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(changes);
        await IcebergAlter.AlterTableAsync(location, Alterations(changes), CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken).ConfigureAwait(false);
    }

    internal static IcebergAlteration[] Alterations(IEnumerable<IcebergChange> changes) =>
        [.. changes.Select(static c => c?.Alteration ?? throw new ArgumentException("A change is null.", nameof(changes)))];

    /// <summary>The name <see cref="IcebergPartitionField"/>'s factories give a field by default (the column, then its transform's suffix).</summary>
    internal static string DefaultName(IcebergPartitionField field) => field.Column + field.Transform switch
    {
        IcebergTransform.Bucket => "_bucket",
        IcebergTransform.Truncate => "_trunc",
        IcebergTransform.Year => "_year",
        IcebergTransform.Month => "_month",
        IcebergTransform.Day => "_day",
        IcebergTransform.Hour => "_hour",
        _ => "",
    };

    /// <summary>Adds columns (<see cref="IcebergChange.AddColumn"/>, each), in one commit; see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="columns">The columns, added in order (a later one may come after an earlier one).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void AddColumns(string location, IEnumerable<IcebergNewColumn> columns, CloudOptions? cloudOptions = null) =>
        AlterTable(location, NewColumns(columns), cloudOptions);

    /// <inheritdoc cref="AddColumns(string, IEnumerable{IcebergNewColumn}, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="columns">The columns, added in order.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task AddColumnsAsync(string location, IEnumerable<IcebergNewColumn> columns, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, NewColumns(columns), cloudOptions, cancellationToken);

    internal static IcebergChange[] NewColumns(IEnumerable<IcebergNewColumn> columns)
    {
        ArgumentNullException.ThrowIfNull(columns);
        return [.. columns.Select(static c => IcebergChange.AddColumn(c.Column, c.Type, c.Comment, c.After, c.First, c.Default, c.Required))];
    }

    /// <summary>Renames a column (<see cref="IcebergChange.RenameColumn"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="newName">Its new name.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void RenameColumn(string location, string column, string newName, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.RenameColumn(column, newName)], cloudOptions);

    /// <inheritdoc cref="RenameColumn(string, string, string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="newName">Its new name.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task RenameColumnAsync(string location, string column, string newName, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.RenameColumn(column, newName)], cloudOptions, cancellationToken);

    /// <summary>Drops columns (<see cref="IcebergChange.DropColumn"/>, each), in one commit; see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="columns">The columns' dotted paths.</param>
    /// <param name="ifExists">Pass over columns the table does not have instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void DropColumns(string location, IEnumerable<string> columns, bool ifExists = false, CloudOptions? cloudOptions = null) =>
        AlterTable(location, Drops(columns, ifExists), cloudOptions);

    /// <inheritdoc cref="DropColumns(string, IEnumerable{string}, bool, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="columns">The columns' dotted paths.</param>
    /// <param name="ifExists">Pass over columns the table does not have instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DropColumnsAsync(string location, IEnumerable<string> columns, bool ifExists = false, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, Drops(columns, ifExists), cloudOptions, cancellationToken);

    internal static IcebergChange[] Drops(IEnumerable<string> columns, bool ifExists)
    {
        ArgumentNullException.ThrowIfNull(columns);
        return [.. columns.Select(c => IcebergChange.DropColumn(c, ifExists))];
    }

    /// <summary>Widens a column's type (<see cref="IcebergChange.ChangeColumnType"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="type">The wider type.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void ChangeColumnType(string location, string column, DataType type, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.ChangeColumnType(column, type)], cloudOptions);

    /// <inheritdoc cref="ChangeColumnType(string, string, DataType, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="type">The wider type.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task ChangeColumnTypeAsync(string location, string column, DataType type, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.ChangeColumnType(column, type)], cloudOptions, cancellationToken);

    /// <summary>Makes a required column optional (<see cref="IcebergChange.DropColumnNotNull"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void DropColumnNotNull(string location, string column, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.DropColumnNotNull(column)], cloudOptions);

    /// <inheritdoc cref="DropColumnNotNull(string, string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DropColumnNotNullAsync(string location, string column, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.DropColumnNotNull(column)], cloudOptions, cancellationToken);

    /// <summary>Sets a column's comment (<see cref="IcebergChange.SetColumnComment"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="comment">The comment.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void SetColumnComment(string location, string column, string comment, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.SetColumnComment(column, comment)], cloudOptions);

    /// <inheritdoc cref="SetColumnComment(string, string, string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="comment">The comment.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task SetColumnCommentAsync(string location, string column, string comment, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.SetColumnComment(column, comment)], cloudOptions, cancellationToken);

    /// <summary>Sets a column's write default (<see cref="IcebergChange.SetColumnDefault"/>; null removes it); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="value">The value, or null to remove it.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void SetColumnDefault(string location, string column, object? value, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.SetColumnDefault(column, value)], cloudOptions);

    /// <inheritdoc cref="SetColumnDefault(string, string, object?, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="value">The value, or null to remove it.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task SetColumnDefaultAsync(string location, string column, object? value, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.SetColumnDefault(column, value)], cloudOptions, cancellationToken);

    /// <summary>Moves a column within its struct (<see cref="IcebergChange.MoveColumn"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="after">The column of the same struct it comes after (its name only); null to place it first.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void MoveColumn(string location, string column, string? after = null, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.MoveColumn(column, after)], cloudOptions);

    /// <inheritdoc cref="MoveColumn(string, string, string?, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="column">The column's dotted path.</param>
    /// <param name="after">The column of the same struct it comes after (its name only); null to place it first.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task MoveColumnAsync(string location, string column, string? after = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.MoveColumn(column, after)], cloudOptions, cancellationToken);

    /// <summary>Partitions the table by a transform of a column too (<see cref="IcebergChange.AddPartitionField"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="field">The partition field.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void AddPartitionField(string location, IcebergPartitionField field, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.AddPartitionField(field)], cloudOptions);

    /// <inheritdoc cref="AddPartitionField(string, IcebergPartitionField, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="field">The partition field.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task AddPartitionFieldAsync(string location, IcebergPartitionField field, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.AddPartitionField(field)], cloudOptions, cancellationToken);

    /// <summary>Stops partitioning by a partition field (<see cref="IcebergChange.DropPartitionField"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The partition field's name.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void DropPartitionField(string location, string name, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.DropPartitionField(name)], cloudOptions);

    /// <inheritdoc cref="DropPartitionField(string, string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The partition field's name.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DropPartitionFieldAsync(string location, string name, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.DropPartitionField(name)], cloudOptions, cancellationToken);

    /// <summary>Replaces a partition field by another (<see cref="IcebergChange.ReplacePartitionField"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The partition field replaced.</param>
    /// <param name="field">The one in its place.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void ReplacePartitionField(string location, string name, IcebergPartitionField field, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.ReplacePartitionField(name, field)], cloudOptions);

    /// <inheritdoc cref="ReplacePartitionField(string, string, IcebergPartitionField, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="name">The partition field replaced.</param>
    /// <param name="field">The one in its place.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task ReplacePartitionFieldAsync(string location, string name, IcebergPartitionField field, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.ReplacePartitionField(name, field)], cloudOptions, cancellationToken);

    /// <summary>Sorts the table by <paramref name="fields"/> (<see cref="IcebergChange.SetSortOrder"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="fields">The sort fields, in order; at least one.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <example>
    /// <code>
    /// Iceberg.SetSortOrder(location, [IcebergSortField.Asc("ordered_at", IcebergTransform.Day), IcebergSortField.Desc("amount")]);
    /// Iceberg.RewriteDataFiles(location); // the files written before, sorted too
    /// </code>
    /// </example>
    public static void SetSortOrder(string location, IEnumerable<IcebergSortField> fields, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.SetSortOrder(fields)], cloudOptions);

    /// <inheritdoc cref="SetSortOrder(string, IEnumerable{IcebergSortField}, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="fields">The sort fields, in order; at least one.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task SetSortOrderAsync(string location, IEnumerable<IcebergSortField> fields, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.SetSortOrder(fields)], cloudOptions, cancellationToken);

    /// <summary>Leaves the table unsorted (<see cref="IcebergChange.RemoveSortOrder"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void RemoveSortOrder(string location, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.RemoveSortOrder()], cloudOptions);

    /// <inheritdoc cref="RemoveSortOrder(string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task RemoveSortOrderAsync(string location, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.RemoveSortOrder()], cloudOptions, cancellationToken);

    /// <summary>Sets table properties (<see cref="IcebergChange.SetTableProperties"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="properties">The properties and their values.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void SetTableProperties(string location, IReadOnlyDictionary<string, string> properties, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.SetTableProperties(properties)], cloudOptions);

    /// <inheritdoc cref="SetTableProperties(string, IReadOnlyDictionary{string, string}, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="properties">The properties and their values.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task SetTablePropertiesAsync(string location, IReadOnlyDictionary<string, string> properties, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.SetTableProperties(properties)], cloudOptions, cancellationToken);

    /// <summary>Removes table properties (<see cref="IcebergChange.UnsetTableProperties"/>); see <see cref="AlterTable"/>.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="keys">The properties.</param>
    /// <param name="ifExists">Pass over properties the table does not have instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static void UnsetTableProperties(string location, IEnumerable<string> keys, bool ifExists = false, CloudOptions? cloudOptions = null) =>
        AlterTable(location, [IcebergChange.UnsetTableProperties(keys, ifExists)], cloudOptions);

    /// <inheritdoc cref="UnsetTableProperties(string, IEnumerable{string}, bool, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="keys">The properties.</param>
    /// <param name="ifExists">Pass over properties the table does not have instead of failing.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task UnsetTablePropertiesAsync(string location, IEnumerable<string> keys, bool ifExists = false, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AlterTableAsync(location, [IcebergChange.UnsetTableProperties(keys, ifExists)], cloudOptions, cancellationToken);
}
