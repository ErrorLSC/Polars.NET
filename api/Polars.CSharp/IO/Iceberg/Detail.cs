using Polars.NET.Core.Iceberg;
using Kaminari.Sazanami.Concurrency;

namespace Polars.CSharp;

/// <summary>The partition transforms of Iceberg.</summary>
public enum IcebergTransform
{
    /// <summary>The value itself.</summary>
    Identity,
    /// <summary>A hash bucket of the value, of N buckets.</summary>
    Bucket,
    /// <summary>The value truncated to a width W (numbers to a multiple of W, strings and binaries to W characters or bytes).</summary>
    Truncate,
    /// <summary>The years since 1970 of a date or timestamp.</summary>
    Year,
    /// <summary>The months since 1970 of a date or timestamp.</summary>
    Month,
    /// <summary>The days since 1970 of a date or timestamp.</summary>
    Day,
    /// <summary>The hours since 1970 of a timestamp.</summary>
    Hour,
    /// <summary>Always null (a dropped partition field of a v1 table).</summary>
    Void,
    /// <summary>A transform this library does not know (a table may name one a newer writer added).</summary>
    Unknown,
}

/// <summary>
/// A field of an Iceberg partition spec: a source column, a transform of it, and the partition field's name. Made with
/// <see cref="Identity"/>, <see cref="Bucket"/>, <see cref="Truncate"/>, <see cref="Year"/>, <see cref="Month"/>,
/// <see cref="Day"/> or <see cref="Hour"/>, which name the field as Iceberg does when no name is given.
/// </summary>
/// <param name="Column">The source column, dotted for a nested one (<c>a.b</c>).</param>
/// <param name="Transform">The transform.</param>
/// <param name="Parameter">The bucket count of <see cref="IcebergTransform.Bucket"/>, the width of
/// <see cref="IcebergTransform.Truncate"/>; null for the others.</param>
/// <param name="Name">The partition field's name.</param>
public sealed record IcebergPartitionField(string Column, IcebergTransform Transform, int? Parameter, string Name)
{
    /// <summary>The column's value itself, named after the column.</summary>
    public static IcebergPartitionField Identity(string column, string? name = null) => Make(column, IcebergTransform.Identity, null, name, "");

    /// <summary>A hash bucket of the column's value, of <paramref name="buckets"/> buckets, named <c>column_bucket</c>.</summary>
    public static IcebergPartitionField Bucket(string column, int buckets, string? name = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(buckets);
        return Make(column, IcebergTransform.Bucket, buckets, name, "_bucket");
    }

    /// <summary>The column's value truncated to <paramref name="width"/>, named <c>column_trunc</c>.</summary>
    public static IcebergPartitionField Truncate(string column, int width, string? name = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(width);
        return Make(column, IcebergTransform.Truncate, width, name, "_trunc");
    }

    /// <summary>The years of a date or timestamp column, named <c>column_year</c>.</summary>
    public static IcebergPartitionField Year(string column, string? name = null) => Make(column, IcebergTransform.Year, null, name, "_year");

    /// <summary>The months of a date or timestamp column, named <c>column_month</c>.</summary>
    public static IcebergPartitionField Month(string column, string? name = null) => Make(column, IcebergTransform.Month, null, name, "_month");

    /// <summary>The days of a date or timestamp column, named <c>column_day</c>.</summary>
    public static IcebergPartitionField Day(string column, string? name = null) => Make(column, IcebergTransform.Day, null, name, "_day");

    /// <summary>The hours of a timestamp column, named <c>column_hour</c>.</summary>
    public static IcebergPartitionField Hour(string column, string? name = null) => Make(column, IcebergTransform.Hour, null, name, "_hour");

    /// <summary>The field as Iceberg writes its transform: <c>bucket[16](id)</c>, <c>day(ts)</c>, <c>identity(region)</c>.</summary>
    public override string ToString() => Transform switch
    {
        IcebergTransform.Bucket or IcebergTransform.Truncate => $"{Transform.ToString().ToLowerInvariant()}[{Parameter}]({Column})",
        _ => $"{Transform.ToString().ToLowerInvariant()}({Column})",
    };

    private static IcebergPartitionField Make(string column, IcebergTransform transform, int? parameter, string? name, string suffix)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        if (name is not null) ArgumentException.ThrowIfNullOrWhiteSpace(name);
        // Iceberg's default names (Java 1.12's PartitionSpec.Builder): the source's full (dotted) name, with the
        // transform's suffix (_bucket, _trunc, _year, _month, _day, _hour; none for identity).
        return new IcebergPartitionField(column, transform, parameter, name ?? column + suffix);
    }

    internal static IcebergPartitionField Of(IcebergPartitionInfo info) => new(info.Column, info.Transform switch
    {
        "identity" => IcebergTransform.Identity,
        "bucket" => IcebergTransform.Bucket,
        "truncate" => IcebergTransform.Truncate,
        "year" => IcebergTransform.Year,
        "month" => IcebergTransform.Month,
        "day" => IcebergTransform.Day,
        "hour" => IcebergTransform.Hour,
        "void" => IcebergTransform.Void,
        _ => IcebergTransform.Unknown,
    }, info.Parameter, info.Name);
}

/// <summary>
/// A field of an Iceberg sort order: a source column, a transform of it, the direction and where nulls go. Made with
/// <see cref="Asc"/> or <see cref="Desc"/>; nulls come first in ascending order and last in descending order unless
/// told otherwise (Iceberg's defaults). Rows are sorted by the transform's value (<c>day</c>: the day of a timestamp),
/// then by the next field.
/// </summary>
/// <param name="Column">The source column, dotted for a struct's field (<c>a.b</c>).</param>
/// <param name="Transform">The transform: <see cref="IcebergTransform.Identity"/> (the value itself),
/// <see cref="IcebergTransform.Bucket"/> (rows sorted by bucket number), <see cref="IcebergTransform.Truncate"/>,
/// <see cref="IcebergTransform.Year"/>, <see cref="IcebergTransform.Month"/>, <see cref="IcebergTransform.Day"/> or
/// <see cref="IcebergTransform.Hour"/>.</param>
/// <param name="Parameter">The number of buckets of <see cref="IcebergTransform.Bucket"/>, the width of
/// <see cref="IcebergTransform.Truncate"/>; null for the others.</param>
/// <param name="Descending">Whether the values sort in descending order.</param>
/// <param name="NullsFirst">Whether nulls come before the values.</param>
public sealed record IcebergSortField(string Column, IcebergTransform Transform, int? Parameter, bool Descending, bool NullsFirst)
{
    /// <summary>Sorts by a column (or a transform of it) in ascending order, nulls first unless <paramref name="nullsFirst"/> is false.</summary>
    /// <param name="column">The source column, dotted for a struct's field.</param>
    /// <param name="transform">The transform of the column sorted by; the value itself by default.</param>
    /// <param name="parameter">The number of buckets of <see cref="IcebergTransform.Bucket"/>, or the width of
    /// <see cref="IcebergTransform.Truncate"/> (numbers to a multiple of it, strings to as many characters, binaries to
    /// as many bytes); null for the other transforms.</param>
    /// <param name="nullsFirst">Whether nulls come before the values.</param>
    public static IcebergSortField Asc(string column, IcebergTransform transform = IcebergTransform.Identity, int? parameter = null, bool nullsFirst = true) =>
        Make(column, transform, parameter, descending: false, nullsFirst);

    /// <summary>Sorts by a column (or a transform of it) in descending order, nulls last unless <paramref name="nullsFirst"/> is true.</summary>
    /// <param name="column">The source column, dotted for a struct's field.</param>
    /// <param name="transform">The transform of the column sorted by; the value itself by default.</param>
    /// <param name="parameter">The number of buckets of <see cref="IcebergTransform.Bucket"/>, or the width of
    /// <see cref="IcebergTransform.Truncate"/>; null for the other transforms.</param>
    /// <param name="nullsFirst">Whether nulls come before the values.</param>
    public static IcebergSortField Desc(string column, IcebergTransform transform = IcebergTransform.Identity, int? parameter = null, bool nullsFirst = false) =>
        Make(column, transform, parameter, descending: true, nullsFirst);

    /// <summary>The field as Spark's <c>WRITE ORDERED BY</c> writes it: <c>days(ts) DESC NULLS LAST</c>, <c>truncate(4, name) ASC NULLS FIRST</c>.</summary>
    public override string ToString() => (Transform switch
    {
        IcebergTransform.Identity => Column,
        IcebergTransform.Bucket => $"bucket({Parameter}, {Column})",
        IcebergTransform.Truncate => $"truncate({Parameter}, {Column})",
        IcebergTransform.Year => $"years({Column})",
        IcebergTransform.Month => $"months({Column})",
        IcebergTransform.Day => $"days({Column})",
        IcebergTransform.Hour => $"hours({Column})",
        _ => $"{Transform.ToString().ToLowerInvariant()}({Column})",
    }) + (Descending ? " DESC" : " ASC") + (NullsFirst ? " NULLS FIRST" : " NULLS LAST");

    private static IcebergSortField Make(string column, IcebergTransform transform, int? parameter, bool descending, bool nullsFirst)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(column);
        switch (transform)
        {
            case IcebergTransform.Bucket or IcebergTransform.Truncate:
                string what = transform == IcebergTransform.Bucket ? "its number of buckets" : "its width";
                if (parameter is not int p) throw new ArgumentException($"Sorting by {transform.ToString().ToLowerInvariant()} of '{column}' needs {what} as the parameter.", nameof(parameter));
                ArgumentOutOfRangeException.ThrowIfNegativeOrZero(p, nameof(parameter));
                break;
            case IcebergTransform.Identity or IcebergTransform.Year or IcebergTransform.Month or IcebergTransform.Day or IcebergTransform.Hour:
                if (parameter is not null)
                    throw new ArgumentException($"Only bucket and truncate take a parameter; {transform} of '{column}' does not.", nameof(parameter));
                break;
            default:
                throw new ArgumentException($"{transform} is not a sort transform: use Identity, Bucket, Truncate, Year, Month, Day or Hour.", nameof(transform));
        }
        return new IcebergSortField(column, transform, parameter, descending, nullsFirst);
    }

    internal IcebergKernelSortField ToKernel() => new(Column, Transform switch
    {
        IcebergTransform.Identity => "identity",
        IcebergTransform.Bucket => $"bucket[{Parameter}]",
        IcebergTransform.Truncate => $"truncate[{Parameter}]",
        IcebergTransform.Year => "year",
        IcebergTransform.Month => "month",
        IcebergTransform.Day => "day",
        IcebergTransform.Hour => "hour",
        _ => throw new ArgumentException($"{Transform} is not a sort transform: use Identity, Truncate, Year, Month, Day or Hour."),
    }, Descending, NullsFirst);

    internal static IcebergKernelSortField[] Kernel(IEnumerable<IcebergSortField>? fields) =>
        [.. (fields ?? []).Select(static f => f?.ToKernel() ?? throw new ArgumentException("A sort field is null.", nameof(fields)))];

    internal static IcebergSortField Of(IcebergSortInfo info) =>
        new(info.Column, IcebergPartitionField.Of(new IcebergPartitionInfo(info.Column, info.Transform, info.Parameter, "")).Transform, info.Parameter,
            info.Descending, info.NullsFirst);
}

/// <summary>What an Iceberg table's current metadata tells about it.</summary>
/// <param name="Format">Always <c>iceberg</c>.</param>
/// <param name="Id">The table's UUID (<c>table-uuid</c>), if its metadata has one.</param>
/// <param name="Location">The table's location, as its metadata names it.</param>
/// <param name="MetadataLocation">Its current metadata file, if known.</param>
/// <param name="FormatVersion">Its format version (1 to 3).</param>
/// <param name="LastModified">When its metadata last changed (<c>last-updated-ms</c>).</param>
/// <param name="CurrentSnapshotId">Its current snapshot; null for a table without one (no rows yet).</param>
/// <param name="SnapshotCount">The snapshots its metadata keeps.</param>
/// <param name="PartitionBy">Its current (default) partition spec; none for an unpartitioned table.</param>
/// <param name="SortOrder">Its current (default) sort order; none for an unsorted table.</param>
/// <param name="NumFiles">The data files of the current snapshot, as its summary tells (<c>total-data-files</c>); null when it does not.</param>
/// <param name="SizeInBytes">The total size of the current snapshot's files, delete files included, as its summary tells
/// (<c>total-files-size</c>); null when it does not.</param>
/// <param name="NumRecords">The rows of the current snapshot before deletes are applied (<c>total-records</c>); null when the summary does not tell.</param>
/// <param name="Properties">Its table properties.</param>
/// <param name="Branches">Its branches (<c>main</c> among them when it has a current snapshot), sorted.</param>
/// <param name="Tags">Its tags, sorted.</param>
public sealed record IcebergTableDetail(
    string Format, string? Id, string Location, string? MetadataLocation, int FormatVersion, DateTimeOffset LastModified, long? CurrentSnapshotId,
    int SnapshotCount, IReadOnlyList<IcebergPartitionField> PartitionBy, IReadOnlyList<IcebergSortField> SortOrder, long? NumFiles, long? SizeInBytes, long? NumRecords,
    IReadOnlyDictionary<string, string> Properties, IReadOnlyList<string> Branches, IReadOnlyList<string> Tags)
{
    internal static IcebergTableDetail Of(IcebergDetailInfo d) => new(
        "iceberg", d.Id, d.Location, d.MetadataLocation, d.FormatVersion, d.LastModified, d.CurrentSnapshotId, d.SnapshotCount,
        [.. d.PartitionBy.Select(IcebergPartitionField.Of)], [.. d.SortOrder.Select(IcebergSortField.Of)], d.NumFiles, d.SizeInBytes, d.NumRecords, d.Properties, d.Branches, d.Tags);
}

/// <summary>Operations on Apache Iceberg tables at a path.</summary>
public static partial class Iceberg
{
    /// <summary>
    /// The Apache Iceberg table at <paramref name="location"/>, its rows as <typeparamref name="TRow"/>s, for typed
    /// operations (<see cref="IcebergTable{TRow}.Merge"/>). Nothing is read until one runs.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="branch">The branch whose rows are merged into (null: <c>main</c>): its snapshot read and the new one committed to
    /// it, the table's current snapshot left as it is. Refused for a missing branch and for a tag.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under instead of being committed to the branch
    /// (null: committed), as <see cref="LazyFrame.SinkIceberg"/>'s.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    public static IcebergTable<TRow> Table<TRow>(string location, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null)
    {
        ArgumentNullException.ThrowIfNull(location);
        return new(new TypedTableTarget(() => LazyFrame.ScanIceberg(location, reference: branch, cloudOptions: cloudOptions), global::Polars.NET.Core.Merging.MergeJoin.SourceSuffix,
            (source, keys, clauses, async, cancellationToken) =>
                IcebergKernelWrite.MergeAsync(location, source.CloneHandle(), keys, clauses, false, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken,
                    branch, wapId)));
    }

    /// <summary>What the table's current metadata tells about it (no data file is read).</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">Its metadata cannot be read.</exception>
    public static IcebergTableDetail Detail(string location, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DetailCore(location, cloudOptions, async: false, default));

    /// <inheritdoc cref="Detail(string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public static Task<IcebergTableDetail> DetailAsync(string location, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        DetailCore(location, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask<IcebergTableDetail> DetailCore(string location, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken) =>
        IcebergTableDetail.Of(await IcebergKernelDetail.DetailAsync(location, CloudOptions.ToCloudArgs(cloudOptions), async,
            cancellationToken).ConfigureAwait(false));

    /// <summary>
    /// Creates an empty table of format version 2 (3 with the property <c>format-version</c> 3) at a path, as Iceberg's Hadoop catalog keeps one
    /// (<c>metadata/v1.metadata.json</c> and <c>version-hint.text</c>): Spark, pyiceberg and other Iceberg readers read
    /// it by its directory. Every column is optional. Types are taken without loss: integers of 8 to 32 bits (and
    /// unsigned ones of 8 and 16) as <c>int</c>, 64-bit and unsigned 32-bit as <c>long</c>, categorical and enum columns
    /// as <c>string</c>, datetimes as <c>timestamp</c> (with a time zone: <c>timestamptz</c>), times as <c>time</c>
    /// (written in microseconds: a time with nanoseconds is refused when written); unsigned 64-bit integers are refused
    /// (no type holds them; cast them first). Format version 3's types (a version 2 table refuses them): nanosecond
    /// datetimes as <c>timestamp_ns</c> (<c>timestamptz_ns</c>), <c>arrow.parquet.variant</c> columns as <c>variant</c>,
    /// <c>geoarrow.wkb</c> columns as <c>geometry</c> (<c>geography</c> when their metadata names edges; their CRS, else
    /// <c>OGC:CRS84</c>), the null type as <c>unknown</c>.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order (see the factories of <see cref="IcebergPartitionField"/>); none when null.</param>
    /// <param name="sortOrder">The sort order's fields, in order (<see cref="IcebergSortField.Asc"/>, <see cref="IcebergSortField.Desc"/>);
    /// unsorted when null or empty. The rows written into a sorted table are sorted by it (see <see cref="SetSortOrder"/>).</param>
    /// <param name="properties">Table properties; <c>write.parquet.compression-codec</c> is <c>zstd</c> unless given, as
    /// Iceberg's Java library sets it.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">A table exists there, a column's type has no
    /// Iceberg type, the partitioning is not valid (a column it lacks, a transform that does not apply to the column's type,
    /// a name repeated or a column's), the sort order is not (a column it lacks or that is not primitive, a transform that
    /// does not apply to the column's type), a property is reserved (<c>format-version</c> may be 2 or 3), or a column is of a type of format version 3 in a version 2 table.</exception>
    public static void CreateTable(string location, IntoSchema schema, IEnumerable<IcebergPartitionField>? partitionBy = null,
        IEnumerable<IcebergSortField>? sortOrder = null, IReadOnlyDictionary<string, string>? properties = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(CreateTableCore(location, schema, partitionBy, sortOrder, properties, cloudOptions, async: false, default));

    /// <inheritdoc cref="CreateTable(string, IntoSchema, IEnumerable{IcebergPartitionField}, IEnumerable{IcebergSortField}, IReadOnlyDictionary{string, string}, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">The partition fields, in order (see the factories of <see cref="IcebergPartitionField"/>); none when null.</param>
    /// <param name="sortOrder">The sort order's fields, in order (<see cref="IcebergSortField.Asc"/>, <see cref="IcebergSortField.Desc"/>);
    /// unsorted when null or empty. The rows written into a sorted table are sorted by it (see <see cref="SetSortOrder"/>).</param>
    /// <param name="properties">Table properties; <c>write.parquet.compression-codec</c> is <c>zstd</c> unless given, as
    /// Iceberg's Java library sets it.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public static Task CreateTableAsync(string location, IntoSchema schema, IEnumerable<IcebergPartitionField>? partitionBy = null,
        IEnumerable<IcebergSortField>? sortOrder = null, IReadOnlyDictionary<string, string>? properties = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        CreateTableCore(location, schema, partitionBy, sortOrder, properties, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask CreateTableCore(string location, IntoSchema schema, IEnumerable<IcebergPartitionField>? partitionBy,
        IEnumerable<IcebergSortField>? sortOrder, IReadOnlyDictionary<string, string>? properties, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(schema);
        IcebergPartitionField[] fields = [.. partitionBy ?? []];
        try
        {
            await IcebergKernelWrite.CreateTableAsync(location, schema.Consume().Handle, [.. fields.Select(static f => f.Column)],
                [.. fields.Select(TransformText)], [.. fields.Select(static f => f.Name)], IcebergSortField.Kernel(sortOrder), properties,
                CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            schema.DisposeTempSchema();
        }
    }

    /// <summary>
    /// Deletes the rows of an Apache Iceberg table at a path that <paramref name="predicate"/> matches (a row for which
    /// it is null is kept), as one snapshot, the way the table's <c>write.delete.mode</c> says: copy-on-write (the
    /// default), a data file whose every row matches removed (by its partition values and metrics alone where they tell
    /// it, as a partition's), one holding some written again without them; merge-on-read, the rows written to position
    /// delete files, as Spark does. When no row matches, nothing is committed. A delete that read files the table no longer has after
    /// another writer's commit (or, with serializable isolation, <c>write.delete.isolation-level</c>'s default, that
    /// another writer added files that may hold rows it matches) is made again on the table as it is then.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="predicate">The rows to delete, over the table's columns.</param>
    /// <param name="branch">The branch whose rows are deleted (null: <c>main</c>): its snapshot read and the new one committed to
    /// it, the table's current snapshot left as it is. Refused for a missing branch and for a tag.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under instead of being committed to the branch
    /// (null: committed), as <see cref="LazyFrame.SinkIceberg"/>'s.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table is not one this writer writes
    /// (format version 1, a catalog's table), or the commit failed.</exception>
    public static void Delete(string location, Expr predicate, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DeleteCore(location, predicate, branch, wapId, cloudOptions, async: false, default));

    /// <inheritdoc cref="Delete(string, Expr, string?, string?, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="predicate">The rows to delete, over the table's columns.</param>
    /// <param name="branch">The branch whose rows are deleted (null: <c>main</c>): its snapshot read and the new one committed to
    /// it, the table's current snapshot left as it is. Refused for a missing branch and for a tag.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under instead of being committed to the branch
    /// (null: committed), as <see cref="LazyFrame.SinkIceberg"/>'s.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public static Task DeleteAsync(string location, Expr predicate, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        DeleteCore(location, predicate, branch, wapId, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask DeleteCore(string location, Expr predicate, string? branch, string? wapId, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        await IcebergKernelWrite.DeleteAsync(location, predicate.CloneHandle(), CloudOptions.ToCloudArgs(cloudOptions), async,
            cancellationToken, branch, wapId).ConfigureAwait(false);
    }

    /// <summary>
    /// Updates the columns of the rows of an Apache Iceberg table at a path that a predicate matches, as SQL
    /// <c>UPDATE table SET col = value WHERE predicate</c>, in one snapshot.
    /// <para>
    /// Each value is evaluated over the row before the update and cast to the column's type; a value that does not fit
    /// fails the update. Columns not set keep their values; a row for which the predicate is null is kept; with no
    /// predicate every row is updated. When no row matches, nothing is committed. The table's <c>write.update.mode</c>
    /// says how: copy-on-write (the default) writes the data files holding matching rows again; merge-on-read writes the
    /// updated rows to new data files and the old ones to position delete files, as Spark does.
    /// </para>
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="predicate">The rows to update, over the table's columns; null for every row.</param>
    /// <param name="set">Column names mapped to the expressions of their new values.</param>
    /// <param name="branch">The branch whose rows are updated (null: <c>main</c>): its snapshot read and the new one committed to
    /// it, the table's current snapshot left as it is. Refused for a missing branch and for a tag.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under instead of being committed to the branch
    /// (null: committed), as <see cref="LazyFrame.SinkIceberg"/>'s.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table is not one this writer writes, a
    /// column set is not one of its columns, or the commit failed.</exception>
    /// <example>
    /// <code>
    /// Iceberg.Update(location, Polars.Col("Id") == 3, new Dictionary&lt;string, Expr&gt; { ["Price"] = Polars.Col("Price") * 2 });
    /// </code>
    /// </example>
    public static void Update(string location, Expr? predicate, IReadOnlyDictionary<string, Expr> set, string? branch = null, string? wapId = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(UpdateCore(location, predicate, set, branch, wapId, cloudOptions, async: false, default));

    /// <inheritdoc cref="Update(string, Expr?, IReadOnlyDictionary{string, Expr}, string?, string?, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="predicate">The rows to update, over the table's columns; null for every row.</param>
    /// <param name="set">Column names mapped to the expressions of their new values.</param>
    /// <param name="branch">The branch whose rows are updated (null: <c>main</c>): its snapshot read and the new one committed to
    /// it, the table's current snapshot left as it is. Refused for a missing branch and for a tag.</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under instead of being committed to the branch
    /// (null: committed), as <see cref="LazyFrame.SinkIceberg"/>'s.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public static Task UpdateAsync(string location, Expr? predicate, IReadOnlyDictionary<string, Expr> set, string? branch = null, string? wapId = null,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        UpdateCore(location, predicate, set, branch, wapId, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask UpdateCore(string location, Expr? predicate, IReadOnlyDictionary<string, Expr> set, string? branch, string? wapId, CloudOptions? cloudOptions,
        bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(set);
        if (set.Count == 0) throw new ArgumentException("An update sets at least one column.", nameof(set));
        await IcebergKernelWrite.UpdateAsync(location, predicate?.CloneHandle(), [.. set.Keys], [.. set.Values.Select(static v => v.CloneHandle())],
            CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken, branch, wapId).ConfigureAwait(false);
    }

    /// <summary>
    /// The snapshots of an Apache Iceberg table, as Spark's <c>snapshots</c> metadata table lists them: one row each,
    /// in the order of the metadata, with <c>committed_at</c> (UTC), <c>snapshot_id</c>, <c>parent_id</c> (null for the
    /// first), <c>operation</c> (<c>append</c>, <c>overwrite</c>, <c>delete</c>, <c>replace</c>), <c>manifest_list</c>
    /// and <c>summary</c> (a map of the rest of the snapshot's summary: files and records added and removed, totals).
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    public static DataFrame Snapshots(string location, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(SnapshotsCore(location, cloudOptions, async: false, default));

    /// <inheritdoc cref="Snapshots(string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL), or one of its metadata files.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public static Task<DataFrame> SnapshotsAsync(string location, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        SnapshotsCore(location, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask<DataFrame> SnapshotsCore(string location, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken) =>
        new(await IcebergKernelDetail.SnapshotsAsync(location, CloudOptions.ToCloudArgs(cloudOptions), async,
            cancellationToken).ConfigureAwait(false));

    /// <summary>
    /// Expires the old snapshots of an Apache Iceberg table at a path and deletes the files only they reached, as Spark's
    /// <c>expire_snapshots</c> procedure does: the snapshots no branch or tag keeps go in one commit, then their manifest
    /// lists, the manifests and data and delete files no kept snapshot reaches, and their statistics files are deleted.
    /// <para>
    /// Each branch keeps its newest snapshot, its newest <paramref name="retainLast"/> ones, and those younger than
    /// <paramref name="olderThan"/>; a branch's own retention settings win over these (as Spark's). With neither given,
    /// the table's say: <c>history.expire.max-snapshot-age-ms</c> (five days) and
    /// <c>history.expire.min-snapshots-to-keep</c> (one). Tags keep their snapshots; branches and tags older than their
    /// <c>max-ref-age-ms</c> (else <c>history.expire.max-ref-age-ms</c>) are removed, never <c>main</c>; snapshots no
    /// branch or tag reaches go once older than <paramref name="olderThan"/>. Time travel to an expired snapshot is no
    /// longer possible. When nothing expires, nothing is committed. Tables of format versions 1 to 3.
    /// </para>
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age past which snapshots expire; null for the table's setting (five days by default).</param>
    /// <param name="retainLast">The fewest snapshots each branch keeps (1 or more); null for the table's setting (one by default).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="retainLast"/> is less than 1, or <paramref name="olderThan"/> is negative.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table's <c>gc.enabled</c> is not true (its
    /// files may be other tables' too), the commit failed, or files of the expired snapshots could not be deleted (the
    /// snapshots are expired; those files are orphan files then).</exception>
    /// <example>
    /// <code>
    /// Iceberg.ExpireSnapshots(location, olderThan: TimeSpan.FromDays(7), retainLast: 10);
    /// </code>
    /// </example>
    public static void ExpireSnapshots(string location, TimeSpan? olderThan = null, int? retainLast = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(ExpireSnapshotsCore(location, olderThan, retainLast, cloudOptions, async: false, default));

    /// <inheritdoc cref="ExpireSnapshots(string, TimeSpan?, int?, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age past which snapshots expire; null for the table's setting (five days by default).</param>
    /// <param name="retainLast">The fewest snapshots each branch keeps (1 or more); null for the table's setting (one by default).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled (the files are then deleted).</param>
    public static Task ExpireSnapshotsAsync(string location, TimeSpan? olderThan = null, int? retainLast = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        ExpireSnapshotsCore(location, olderThan, retainLast, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask ExpireSnapshotsCore(string location, TimeSpan? olderThan, int? retainLast, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken) =>
        await IcebergMaintenance.ExpireSnapshotsAsync(location, olderThan, retainLast, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken)
            .ConfigureAwait(false);

    /// <summary>
    /// The orphan files of an Apache Iceberg table at a path, as Spark's <c>remove_orphan_files</c> procedure finds them
    /// (its dry run): the files under the table's location that no metadata of the table reaches (left by failed or
    /// cancelled writes, or by other tools) and that are older than <paramref name="olderThan"/>, by their full locations.
    /// <para>
    /// Only the table's location is searched (a <c>write.data.path</c> elsewhere may hold other tables' files too); hidden
    /// files and directories (names starting with <c>_</c> or <c>.</c>) are passed over. Nothing is deleted.
    /// </para>
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least (a younger file may be a write's still
    /// running); null for three days.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="olderThan"/> is less than 24 hours.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table's <c>gc.enabled</c> is not true, or a
    /// file its metadata reaches lies in another bucket or account at the same path.</exception>
    public static List<string> FindOrphanFiles(string location, TimeSpan? olderThan = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(OrphanFilesCore(location, olderThan, remove: false, cloudOptions, async: false, default));

    /// <inheritdoc cref="FindOrphanFiles(string, TimeSpan?, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least; null for three days.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the search.</param>
    public static Task<List<string>> FindOrphanFilesAsync(string location, TimeSpan? olderThan = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        OrphanFilesCore(location, olderThan, remove: false, cloudOptions, async: true, cancellationToken).AsTask();

    /// <summary>
    /// Removes the orphan files of an Apache Iceberg table at a path (those <see cref="FindOrphanFiles"/> finds), as
    /// Spark's <c>remove_orphan_files</c> procedure does.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least (a younger file may be a write's still
    /// running); null for three days.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="olderThan"/> is less than 24 hours.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table's <c>gc.enabled</c> is not true, a
    /// file its metadata reaches lies in another bucket or account at the same path, or orphan files could not be deleted.</exception>
    public static void RemoveOrphanFiles(string location, TimeSpan? olderThan = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(OrphanFilesCore(location, olderThan, remove: true, cloudOptions, async: false, default));

    /// <inheritdoc cref="RemoveOrphanFiles(string, TimeSpan?, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="olderThan">The age a file must pass, 24 hours at least; null for three days.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the removal (the files removed so far stay removed: each was an orphan).</param>
    public static Task RemoveOrphanFilesAsync(string location, TimeSpan? olderThan = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        OrphanFilesCore(location, olderThan, remove: true, cloudOptions, async: true, cancellationToken).AsTask();

    internal static ValueTask<List<string>> OrphanFilesCore(string location, TimeSpan? olderThan, bool remove, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken) => remove
        ? IcebergMaintenance.RemoveOrphanFilesAsync(location, olderThan, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken)
        : IcebergMaintenance.FindOrphanFilesAsync(location, olderThan, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken);

    /// <summary>
    /// Compacts the data files of an Apache Iceberg table at a path, as Spark's <c>rewrite_data_files</c> procedure does
    /// by default (bin-packing): small files (and too large ones, and those deletes removed many rows of) are read with
    /// their deletes applied and written again as files of about the table's target size
    /// (<c>write.target-file-size-bytes</c>, 512 MiB), in one commit; the rows do not change.
    /// <para>
    /// A file is rewritten when its size is under 75% or over 180% of the target size, or when its position deletes
    /// remove 30% of its rows or more; such files are taken partition by partition (those of older partition specs
    /// together, written into the current spec), and a partition's only when it has 5 of them or more, more than the
    /// target size of them, or a file deletes made heavy. With <paramref name="where"/>, only the files whose partition
    /// values and column statistics show they may hold a row it matches are looked at (each rewritten whole). Delete files
    /// that apply to no row any more go in the same commit. When nothing is to be rewritten, nothing is committed.
    /// Another writer's commit meanwhile that removes a file being rewritten, or deletes rows of one by position, makes
    /// the rewrite run again on the table as it is then; appends and equality deletes do not. Version 2 and 3 tables.
    /// </para>
    /// <para>
    /// With <paramref name="zOrderColumns"/>, every data file (those <paramref name="where"/> may match, when given) is
    /// rewritten, partition by partition, its rows sorted along a Z-order curve over the columns, as Spark's
    /// <c>rewrite_data_files(strategy =&gt; 'sort', sort_order =&gt; 'zorder(...)', options =&gt; map('rewrite-all', 'true'))</c>
    /// does: rows close in all of them end up in the same files, so that filters on any of them skip files. The curve is
    /// Iceberg's (the same bytes per value as Spark's, so both lay rows out alike): top-level columns of types int, long,
    /// float, double, boolean, string (its first 8 bytes), binary, fixed, uuid, date, timestamp and timestamptz (by whole
    /// seconds, as Spark); identity partition columns are passed over. The files record no sort order: in a sorted table, a
    /// later compaction without Z-order sorts them by the table's order again.
    /// </para>
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="where">The rows whose data files may be rewritten, over the table's columns (a filter on partition
    /// values and statistics: comparisons, <c>IsIn</c>, <c>IsNull</c>, <c>And</c>, <c>Or</c>); null for every file.</param>
    /// <param name="zOrderColumns">The columns to Z-order the rows by (names exact, the first one's bits first); null to compact.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table is not one this writer writes
    /// (format version 1), <paramref name="where"/> cannot choose files by their metadata, a column cannot be Z-ordered by,
    /// or the commit failed.</exception>
    /// <example>
    /// <code>
    /// Iceberg.RewriteDataFiles(location, where: Col("day") &lt; new DateOnly(2026, 12, 1));
    /// Iceberg.RewriteDataFiles(location, zOrderColumns: ["x", "y"]);
    /// </code>
    /// </example>
    public static void RewriteDataFiles(string location, Expr? where = null, IEnumerable<string>? zOrderColumns = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(RewriteDataFilesCore(location, where, zOrderColumns, cloudOptions, async: false, default));

    /// <inheritdoc cref="RewriteDataFiles(string, Expr?, IEnumerable{string}?, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="where">The rows whose data files may be rewritten, over the table's columns; null for every file.</param>
    /// <param name="zOrderColumns">The columns to Z-order the rows by; null to compact.</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the files written are then deleted); a commit sent is not cancelled.</param>
    public static Task RewriteDataFilesAsync(string location, Expr? where = null, IEnumerable<string>? zOrderColumns = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        RewriteDataFilesCore(location, where, zOrderColumns, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask RewriteDataFilesCore(string location, Expr? where, IEnumerable<string>? zOrderColumns, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken) =>
        await IcebergMaintenance.RewriteDataFilesAsync(location, where?.CloneHandle(), zOrderColumns is null ? null : [.. zOrderColumns],
                CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken)
            .ConfigureAwait(false);

    /// <summary>
    /// Rewrites the manifests of an Apache Iceberg table at a path, as Spark's <c>rewrite_manifests</c> procedure does:
    /// the current snapshot's manifests of the current partition spec (data and delete manifests apart) are written again
    /// as few manifests of about <c>commit.manifest.target-size-bytes</c> (8 MiB) each, the files of a partition
    /// together, in one commit, so that scans read fewer manifests and skip more by partition. The files and rows do not
    /// change. When the manifests are one already, nothing is committed. Version 2 and 3 tables.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Iceberg.IcebergException">The table is not one this writer writes
    /// (format version 1), or the commit failed.</exception>
    public static void RewriteManifests(string location, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(RewriteManifestsCore(location, cloudOptions, async: false, default));

    /// <inheritdoc cref="RewriteManifests(string, CloudOptions?)"/>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="cloudOptions">Options for cloud storage authentication.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent (the manifests written are then deleted); a commit sent is not cancelled.</param>
    public static Task RewriteManifestsAsync(string location, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        RewriteManifestsCore(location, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask RewriteManifestsCore(string location, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken) =>
        await IcebergMaintenance.RewriteManifestsAsync(location, CloudOptions.ToCloudArgs(cloudOptions), async, cancellationToken).ConfigureAwait(false);

    /// <summary>A partition field's transform as the spec writes it (<c>bucket[16]</c>).</summary>
    internal static string TransformText(IcebergPartitionField field) => field.Transform switch
    {
        IcebergTransform.Identity => "identity",
        IcebergTransform.Bucket => $"bucket[{Parameter(field)}]",
        IcebergTransform.Truncate => $"truncate[{Parameter(field)}]",
        IcebergTransform.Year => "year",
        IcebergTransform.Month => "month",
        IcebergTransform.Day => "day",
        IcebergTransform.Hour => "hour",
        IcebergTransform.Void => "void",
        _ => throw new ArgumentException($"The partition field '{field.Name}' has a transform no table is partitioned by.", nameof(field)),
    };

    private static int Parameter(IcebergPartitionField field) =>
        field.Parameter is int p and > 0 ? p : throw new ArgumentException($"The partition field '{field.Name}' needs a positive {field.Transform} parameter.", nameof(field));
}
