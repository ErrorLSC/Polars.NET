using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Wrappers;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// A field of an Iceberg sort order: a column (dotted for a struct's field), a transform as the spec writes it
/// (<c>identity</c>, <c>truncate[4]</c>, <c>day</c>), the direction and where nulls go.
/// </summary>
public readonly record struct IcebergKernelSortField(string Column, string Transform, bool Descending, bool NullsFirst)
{
    internal NewSortField ToNew()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(Column);
        ArgumentException.ThrowIfNullOrWhiteSpace(Transform);
        return new NewSortField(Column, Transform, Descending, NullsFirst);
    }
}

/// <summary>A change to an Iceberg table's schema, partitioning, sort order, properties or refs, made by <see cref="IcebergAlter"/>'s factories.</summary>
internal sealed class IcebergAlteration
{
    internal IcebergAlteration(TableEdit edit) => Edit = edit;

    internal TableEdit Edit { get; }
}

/// <summary>
/// Changes to Iceberg tables' schemas, partition specs and properties, as Spark's <c>ALTER TABLE</c> statements make
/// them (<see cref="TableEditor"/>): any number in one commit, each seeing what the ones before it made; nothing
/// committed when they change nothing. Format version 2 and 3 tables.
/// </summary>
internal static class IcebergAlter
{
    /// <summary>Adds a column (its parent a struct: <c>s.f</c>, <c>l.element.f</c>, <c>m.value.f</c>).</summary>
    /// <param name="column">The new column's dotted path.</param>
    /// <param name="type">Its type (not consumed).</param>
    /// <param name="comment">Its comment, or null.</param>
    /// <param name="after">The sibling it comes after, or null (the end of its struct, or first).</param>
    /// <param name="first">Whether it comes first.</param>
    /// <param name="defaultValue">Its default value (initial and write default, format version 3), or null.</param>
    /// <param name="required">Whether it is required (only with a default).</param>
    public static IcebergAlteration AddColumn(string column, DataTypeHandle type, string? comment, string? after, bool first, object? defaultValue = null,
        bool required = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        ArgumentNullException.ThrowIfNull(type);
        return new(new TableEdit.AddColumn(column, IcebergWriteColumns.IcebergTypeOf(type, column), comment, after, first, defaultValue, required));
    }

    /// <summary>Sets a column's write default (null removes it); its initial default stays.</summary>
    public static IcebergAlteration SetColumnDefault(string column, object? value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        return new(new TableEdit.SetColumnDefault(column, value));
    }

    public static IcebergAlteration RenameColumn(string column, string newName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        ArgumentException.ThrowIfNullOrWhiteSpace(newName);
        return new(new TableEdit.RenameColumn(column, newName));
    }

    public static IcebergAlteration DropColumn(string column, bool ifExists)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        return new(new TableEdit.DropColumn(column, ifExists));
    }

    /// <summary>Widens a column's type (int to long, float to double, a decimal's precision).</summary>
    /// <param name="type">The new type, a primitive (not consumed).</param>
    /// <exception cref="ArgumentException"><paramref name="type"/> is not a primitive type.</exception>
    public static IcebergAlteration ChangeColumnType(string column, DataTypeHandle type)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        ArgumentNullException.ThrowIfNull(type);
        return IcebergWriteColumns.IcebergTypeOf(type, column) is IcebergPrimitive primitive
            ? new(new TableEdit.ChangeColumnType(column, primitive))
            : throw new ArgumentException($"A column's type changes to a primitive type (long, double, a wider decimal), not to {PolarsWrapper.GetDataTypeString(type)}.", nameof(type));
    }

    public static IcebergAlteration DropColumnNotNull(string column)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        return new(new TableEdit.DropNotNull(column));
    }

    public static IcebergAlteration SetColumnComment(string column, string comment)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        ArgumentNullException.ThrowIfNull(comment);
        return new(new TableEdit.SetComment(column, comment));
    }

    /// <summary>Moves a column within its struct: after <paramref name="after"/>, or first when null.</summary>
    public static IcebergAlteration MoveColumn(string column, string? after)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        return new(new TableEdit.MoveColumn(column, after));
    }

    /// <summary>Partitions by a transform of a column too.</summary>
    /// <param name="column">The source column, dotted for a struct's field.</param>
    /// <param name="transform">The transform as the spec writes it (<c>bucket[16]</c>, <c>day</c>).</param>
    /// <param name="name">The partition field's name; null for Spark's (<c>id_bucket_16</c>, <c>ts_day</c>).</param>
    public static IcebergAlteration AddPartitionField(string column, string transform, string? name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        return new(new TableEdit.AddPartitionField(column, MetadataParser.ParseTransform(transform), name));
    }

    public static IcebergAlteration DropPartitionField(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return new(new TableEdit.DropPartitionField(name));
    }

    /// <summary>Replaces a partition field by a transform of a column (named <paramref name="newName"/>, else as Spark names it).</summary>
    public static IcebergAlteration ReplacePartitionField(string name, string column, string transform, string? newName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        return new(new TableEdit.ReplacePartitionField(name, column, MetadataParser.ParseTransform(transform), newName));
    }

    /// <summary>Makes the table's sort order one of <paramref name="fields"/> (none: unsorted).</summary>
    public static IcebergAlteration SetSortOrder(IEnumerable<IcebergKernelSortField> fields)
    {
        ArgumentNullException.ThrowIfNull(fields);
        return new(new TableEdit.SetSortOrder([.. fields.Select(static f => f.ToNew())]));
    }

    public static IcebergAlteration SetProperties(IReadOnlyDictionary<string, string> properties)
    {
        ArgumentNullException.ThrowIfNull(properties);
        return new(new TableEdit.SetProperties(new Dictionary<string, string>(properties, StringComparer.Ordinal)));
    }

    public static IcebergAlteration UnsetProperties(IEnumerable<string> keys, bool ifExists)
    {
        ArgumentNullException.ThrowIfNull(keys);
        return new(new TableEdit.UnsetProperties([.. keys], ifExists));
    }

    /// <summary>Raises the table's format version (2 or 3; never lowered).</summary>
    public static IcebergAlteration UpgradeFormatVersion(int formatVersion) =>
        formatVersion is 2 or 3
            ? new(new TableEdit.UpgradeFormatVersion(formatVersion))
            : throw new ArgumentOutOfRangeException(nameof(formatVersion), formatVersion, "A table is upgraded to format version 2 or 3.");

    // ------------------------------------------------------------------ branches and tags

    /// <summary>Makes a branch at a snapshot (null: the current one; a table of none gets an empty snapshot for it).</summary>
    /// <param name="maxRefAge">How long the branch is kept (null: the table's <c>history.expire.max-ref-age-ms</c>).</param>
    /// <param name="minSnapshotsToKeep">The fewest snapshots expiry keeps on it (null: the table's).</param>
    /// <param name="maxSnapshotAge">How long expiry keeps its snapshots (null: the table's).</param>
    public static IcebergAlteration CreateBranch(string name, long? snapshotId, TimeSpan? maxRefAge, int? minSnapshotsToKeep, TimeSpan? maxSnapshotAge, bool ifNotExists) =>
        new(new TableEdit.CreateBranch(RefName(name), snapshotId, Retention(minSnapshotsToKeep, maxSnapshotAge, maxRefAge), ifNotExists));

    public static IcebergAlteration CreateTag(string name, long? snapshotId, TimeSpan? maxRefAge, bool ifNotExists) =>
        new(new TableEdit.CreateTag(RefName(name), snapshotId, Ms(maxRefAge, nameof(maxRefAge)), ifNotExists));

    public static IcebergAlteration ReplaceBranch(string name, long? snapshotId, TimeSpan? maxRefAge, int? minSnapshotsToKeep, TimeSpan? maxSnapshotAge, bool orCreate) =>
        new(new TableEdit.ReplaceBranch(RefName(name), snapshotId, Retention(minSnapshotsToKeep, maxSnapshotAge, maxRefAge), orCreate));

    public static IcebergAlteration ReplaceTag(string name, long? snapshotId, TimeSpan? maxRefAge, bool orCreate) =>
        new(new TableEdit.ReplaceTag(RefName(name), snapshotId, Ms(maxRefAge, nameof(maxRefAge)), orCreate));

    public static IcebergAlteration DropBranch(string name, bool ifExists) => new(new TableEdit.DropBranch(RefName(name), ifExists));

    public static IcebergAlteration DropTag(string name, bool ifExists) => new(new TableEdit.DropTag(RefName(name), ifExists));

    public static IcebergAlteration RenameBranch(string name, string newName) => new(new TableEdit.RenameBranch(RefName(name), RefName(newName, nameof(newName))));

    /// <summary>Sets a branch's or tag's retention (a tag's only <paramref name="maxRefAge"/>); members not given kept.</summary>
    /// <exception cref="ArgumentException">None is given.</exception>
    public static IcebergAlteration SetRetention(string name, TimeSpan? maxRefAge, int? minSnapshotsToKeep, TimeSpan? maxSnapshotAge)
    {
        if (maxRefAge is null && minSnapshotsToKeep is null && maxSnapshotAge is null)
            throw new ArgumentException("Give maxRefAge, minSnapshotsToKeep or maxSnapshotAge: a retention to set.");
        return new(new TableEdit.SetRetention(RefName(name), Retention(minSnapshotsToKeep, maxSnapshotAge, maxRefAge)));
    }

    public static IcebergAlteration FastForward(string branch, string to) => new(new TableEdit.FastForward(RefName(branch, nameof(branch)), RefName(to, nameof(to))));

    public static IcebergAlteration RollbackTo(long snapshotId) => new(new TableEdit.RollbackTo(snapshotId));

    public static IcebergAlteration RollbackTo(DateTimeOffset asOf) => new(new TableEdit.RollbackToTime(asOf.ToUnixTimeMilliseconds()));

    public static IcebergAlteration SetCurrentSnapshot(long snapshotId) => new(new TableEdit.SetCurrentSnapshot(snapshotId, null));

    public static IcebergAlteration SetCurrentSnapshot(string reference) => new(new TableEdit.SetCurrentSnapshot(null, RefName(reference, nameof(reference))));

    private static string RefName(string name, string parameter = "name")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name, parameter);
        return name;
    }

    private static RefRetention Retention(int? minSnapshotsToKeep, TimeSpan? maxSnapshotAge, TimeSpan? maxRefAge)
    {
        if (minSnapshotsToKeep is <= 0)
            throw new ArgumentOutOfRangeException(nameof(minSnapshotsToKeep), minSnapshotsToKeep, "A branch keeps at least its newest snapshot: minSnapshotsToKeep is 1 or more.");
        return new(minSnapshotsToKeep, Ms(maxSnapshotAge, nameof(maxSnapshotAge)), Ms(maxRefAge, nameof(maxRefAge)));
    }

    /// <summary>An age in whole milliseconds (more than 0).</summary>
    private static long? Ms(TimeSpan? age, string parameter)
    {
        if (age is not { } given) return null;
        long ms = (long)given.TotalMilliseconds;
        return ms > 0 ? ms : throw new ArgumentOutOfRangeException(parameter, age, $"{parameter} is an age of at least one millisecond.");
    }

    /// <summary>
    /// The name a partition field made by the public factories gets: the name given, but <c>null</c> (Spark's
    /// <c>ADD PARTITION FIELD</c> name) for the one the factory gave by default (<paramref name="defaultName"/>).
    /// </summary>
    public static string? FieldName(string name, string defaultName) => name == defaultName ? null : name;

    /// <summary>Applies <paramref name="changes"/> to the table at a path in one commit.</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="changes">The changes, in order.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">A change is not one the table takes (the message names it), the table is not of
    /// format version 2 or 3, or the commit failed.</exception>
    public static void AlterTable(string location, IReadOnlyList<IcebergAlteration> changes, CloudArgs? cloud) =>
        DualMode.Sync(AlterTableAsync(location, changes, cloud, async: false, default));

    /// <inheritdoc cref="AlterTable(string, IReadOnlyList{IcebergAlteration}, CloudArgs?)"/>
    /// <param name="async">Whether to run asynchronously.</param>
    /// <param name="cancellationToken">Cancels until the commit is sent.</param>
    public static async ValueTask AlterTableAsync(string location, IReadOnlyList<IcebergAlteration> changes, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken) =>
        await AlteredAsync(location, changes, cloud, async, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="AlterTableAsync(string, IReadOnlyList{IcebergAlteration}, CloudArgs?, bool, CancellationToken)"/>
    /// <returns>The change committed, or null (for tests).</returns>
    internal static async ValueTask<TableChange?> AlteredAsync(string location, IReadOnlyList<IcebergAlteration> changes, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        ArgumentNullException.ThrowIfNull(changes);
        using IcebergTableFiles t = await IcebergKernelWrite.OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
        using PathTable table = await PathTables.LoadAsync(t.Store, t.Root, anyFormatVersion: true, async, cancellationToken).ConfigureAwait(false)
                                ?? throw new IcebergTableNotFoundException($"No Iceberg table is at {location}.");
        using var target = new PathTarget(t.Store, table, t.Root) { AnyFormatVersion = true };
        return await AlterAsync(target, changes, t.FilesAsync, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Applies <paramref name="changes"/> to the table <paramref name="target"/> holds in one commit.</summary>
    /// <param name="files">The storage of the table's files (for the empty snapshot of a branch made on a table without one).</param>
    internal static ValueTask<TableChange?> AlterAsync(ICommitTarget target, IReadOnlyList<IcebergAlteration> changes, Func<TableLocations, bool, CancellationToken, ValueTask<IWritableFileSystem>>? files,
        bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(changes);
        if (changes.Count == 0) throw new ArgumentException("No change is given.", nameof(changes));
        return Kaminari.Seseragi.Lakehouse.Iceberg.Evolution.AlterTable.RunAsync(target,
            [.. changes.Select(static c => c ?? throw new ArgumentException("A change is null.", nameof(changes))).Select(static c => c.Edit)], files, async, cancellationToken);
    }
}
