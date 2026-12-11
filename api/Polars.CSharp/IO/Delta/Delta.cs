using System.ComponentModel;
using System.Text;
using Polars.NET.Core;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Wrappers;
using Polars.NET.Core.Merging;
using Kaminari.Sazanami.Json;
using Kaminari.Sazanami.Concurrency;

namespace Polars.CSharp;

/// <summary>
/// Common Delta Lake Table Features.
/// </summary>
public static class DeltaTableFeatures
{
    /// <summary>
    /// Enables Deletion Vectors for efficient deletes/updates (Merge-on-Read).
    /// Requires Reader v3, Writer v7.
    /// </summary>
    public const string DeletionVectors = "deletionVectors";

    /// <summary>
    /// Enables Change Data Feed (CDF) to track row-level changes.
    /// </summary>
    public const string ChangeDataFeed = "changeDataFeed";

    /// <summary>
    /// Enables Column Mapping (allows renaming columns and special characters).
    /// </summary>
    public const string ColumnMapping = "columnMapping";

    /// <summary>
    /// Enforces Append-Only retention (prevents deletes/updates).
    /// </summary>
    public const string AppendOnly = "appendOnly";

    /// <summary>
    /// Supports row tracking: every row gets a stable row id. Adding the feature gives new files row ids; set
    /// <see cref="DeltaTableProperties.EnableRowTracking"/> to make the ids of all rows stable.
    /// </summary>
    public const string RowTracking = "rowTracking";

    /// <summary>
    /// Enables Check Constraints on columns.
    /// </summary>
    public const string CheckConstraints = "checkConstraints";

    /// <summary>
    /// Enables TimestampWithoutTimezone.
    /// </summary>
    public const string TimestampWithoutTimezone = "TimestampWithoutTimezone";

    // /// <summary>
    // /// Enables V2 Checkpointing (JSON + Parquet sidecars).
    // /// </summary>
    // public const string V2Checkpoint = "v2Checkpoint";
}

/// <summary>
/// Common configuration keys for Delta Tables.
/// </summary>
public static class DeltaTableProperties
{
    /// <summary>
    /// The shortest duration that deleted files are kept before Vacuum deletes them.
    /// Default: 7 days (e.g., "interval 7 days").
    /// </summary>
    public const string DeletedFileRetentionDuration = "delta.deletedFileRetentionDuration";

    /// <summary>
    /// How long the history of the Delta Log is kept.
    /// Default: 30 days (e.g., "interval 30 days").
    /// </summary>
    public const string LogRetentionDuration = "delta.logRetentionDuration";

    /// <summary>
    /// The target file size in bytes for Optimize/Bin-packing.
    /// Default: 134217728 (128 MB).
    /// </summary>
    public const string TargetFileSize = "delta.targetFileSize";

    /// <summary>
    /// Whether to collect stats for columns (min/max/nulls).
    /// Default: true.
    /// </summary>
    public const string DataSkippingNumIndexedCols = "delta.dataSkippingNumIndexedCols";

    /// <summary>
    /// If true, enables the Change Data Feed (CDF).
    /// </summary>
    public const string EnableChangeDataFeed = "delta.enableChangeDataFeed";

    /// <summary>
    /// If true, turns row tracking on: every row keeps a stable row id through updates, merges and optimize, read
    /// with the <c>rowIdColumn</c> and <c>rowCommitVersionColumn</c> options of ScanDelta. Set on an existing table,
    /// it gives the rows already there their ids.
    /// </summary>
    public const string EnableRowTracking = "delta.enableRowTracking";

    /// <summary>
    /// If true, new files get no row ids although the table supports row tracking (the first step of turning it
    /// off). Cannot be true together with <see cref="EnableRowTracking"/>: set that to false in the same change.
    /// Set back to false, new files get ids again, after the highest id given so far.
    /// </summary>
    public const string RowTrackingSuspended = "delta.rowTrackingSuspended";

    /// <summary>
    /// If true, new data, change data and deletion vector files go into directories of random letters and digits
    /// (<c>Ab/part-…</c>) instead of the partition directories, as Spark places them; the partition values are in
    /// the log. Spreading files over many prefixes avoids an object store's request limit per prefix. Tables with
    /// column mapping put their data and change data files under such prefixes without it, as Spark does.
    /// </summary>
    public const string RandomizeFilePrefixes = "delta.randomizeFilePrefixes";

    /// <summary>
    /// The length of the random prefixes of <see cref="RandomizeFilePrefixes"/>, greater than 0. Default: 2.
    /// </summary>
    public const string RandomPrefixLength = "delta.randomPrefixLength";
}

/// <summary>
/// An identity column to declare in <see cref="Delta.CreateTable"/>: a long (Int64) column whose values writes
/// generate, <paramref name="Start"/>, <paramref name="Start"/> + <paramref name="Step"/>, … (Spark's
/// <c>GENERATED ALWAYS | BY DEFAULT AS IDENTITY (START WITH … INCREMENT BY …)</c>).
/// </summary>
/// <param name="Column">The column: an Int64 column of the schema, not a partition column.</param>
/// <param name="Start">The first value.</param>
/// <param name="Step">The distance between values; not 0 (negative counts down).</param>
/// <param name="GeneratedAlways">True (GENERATED ALWAYS): writes may not bring values for the column. False
/// (GENERATED BY DEFAULT): rows that bring a value keep it, nulls included; values are generated only when the
/// written frame lacks the column.</param>
public sealed record DeltaIdentityColumn(string Column, long Start = 1, long Step = 1, bool GeneratedAlways = true);

/// <summary>
/// A generated column to declare in <see cref="Delta.CreateTable"/>: its value is a Spark SQL expression over the
/// row's other columns (Spark's <c>GENERATED ALWAYS AS (…)</c>). Writes compute it where the rows lack the column and
/// check a value given for it; updates compute it again from the new values.
/// </summary>
/// <param name="Column">The column: a top-level column of the schema, not an identity column; it may be a partition column.</param>
/// <param name="Expression">The expression, as Spark writes it (<c>CAST(ts AS DATE)</c>, <c>upper(s)</c>): deterministic,
/// reading neither the column itself nor another generated column, of the column's type exactly.</param>
public sealed record DeltaGeneratedColumn(string Column, string Expression);

/// <summary>
/// A column default to declare in <see cref="Delta.CreateTable"/> or set with <see cref="Delta.SetColumnDefault"/>: the
/// value a write gives the column where its rows lack it (Spark's <c>DEFAULT …</c>). A value given, null included, is kept.
/// </summary>
/// <param name="Column">The column: a top-level column of the schema, not a generated or an identity column.</param>
/// <param name="Expression">A constant Spark SQL expression (<c>42</c>, <c>'n/a'</c>, <c>current_timestamp()</c>) of a type
/// Spark stores in the column, whose value fits it.</param>
public sealed record DeltaColumnDefault(string Column, string Expression);

/// <summary>A column to add with <see cref="Delta.AddColumns"/>; it is nullable (Delta adds no NOT NULL column).</summary>
/// <param name="Column">The column, or dotted for a field of a struct (<c>address.zip</c>; <c>element</c> / <c>key</c> /
/// <c>value</c> through arrays and maps: <c>items.element.price</c>; a part holding a dot in backticks). Every part but
/// the last names what exists.</param>
/// <param name="Type">Its type, as data of this type would be written (Int64 is Delta's long, and so on).</param>
/// <param name="Comment">Its comment; null for none.</param>
/// <param name="After">The field of the same struct to place it after, by its name only; null to place it last (or first,
/// with <paramref name="First"/>).</param>
/// <param name="First">Place it first in its struct.</param>
public sealed record DeltaNewColumn(string Column, DataType Type, string? Comment = null, string? After = null, bool First = false);

/// <summary>What <see cref="Delta.Detail"/> tells about a table, as Spark's <c>DESCRIBE DETAIL</c>, at its latest version.</summary>
/// <param name="Format">Always <c>delta</c>.</param>
/// <param name="Id">The table's id.</param>
/// <param name="Name">The name its metadata holds; null when none.</param>
/// <param name="Description">The description its metadata holds; null when none.</param>
/// <param name="Location">Where it is: the URL given, or the local directory made absolute.</param>
/// <param name="CreatedAt">When it was created; null when not recorded.</param>
/// <param name="LastModified">When its latest version was committed.</param>
/// <param name="Version">Its latest version.</param>
/// <param name="PartitionColumns">Its partition columns.</param>
/// <param name="ClusteringColumns">Its liquid clustering columns, dotted for nested fields.</param>
/// <param name="NumFiles">The data files of the latest version.</param>
/// <param name="SizeInBytes">Their total size.</param>
/// <param name="Properties">Its table properties.</param>
/// <param name="MinReaderVersion">The protocol's reader version.</param>
/// <param name="MinWriterVersion">The protocol's writer version.</param>
/// <param name="TableFeatures">The table features its protocol supports (those a legacy version implies too), sorted.</param>
public sealed record DeltaTableDetail(
    string Format, string Id, string? Name, string? Description, string Location, DateTimeOffset? CreatedAt, DateTimeOffset LastModified,
    long Version, IReadOnlyList<string> PartitionColumns, IReadOnlyList<string> ClusteringColumns, long NumFiles, long SizeInBytes,
    IReadOnlyDictionary<string, string> Properties, int MinReaderVersion, int MinWriterVersion, IReadOnlyList<string> TableFeatures)
{
    internal static DeltaTableDetail Of(Kaminari.Seseragi.Lakehouse.Delta.TableDetail d) => new(
        "delta", d.Id, d.Name, d.Description, d.Location, d.CreatedAt, d.LastModified, d.Version, d.PartitionColumns, d.ClusteringColumns,
        d.NumFiles, d.SizeInBytes, d.Properties, d.MinReaderVersion, d.MinWriterVersion, d.TableFeatures);
}

/// <summary>
/// Methods for DeltaLake 
/// </summary>
public static class Delta
{
    /// <summary>
    /// The Delta table at <paramref name="path"/>, its rows as <typeparamref name="TRow"/>s, for typed operations
    /// (<see cref="DeltaTable{TRow}.Merge"/>). Nothing is read until one runs.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static DeltaTable<TRow> Table<TRow>(string path, CloudOptions? cloudOptions = null)
    {
        ArgumentNullException.ThrowIfNull(path);
        return new(new TypedTableTarget(() => LazyFrame.ScanDelta(path, cloudOptions: cloudOptions), global::Polars.NET.Core.Delta.DeltaKernelMerge.SourceSuffix,
            (source, keys, clauses, async, cancellationToken) =>
            {
                var (provider, retries, timeout, initBackoff, maxBackoff, cacheTtl, cloudKeys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
                return PolarsWrapper.DeltaMergeOrderedAsync(source.CloneHandle(), path, keys, clauses, false, provider.ToNative(),
                    retries, timeout, initBackoff, maxBackoff, cacheTtl, cloudKeys, values, async, cancellationToken);
            }));
    }

    /// <summary>
    /// The session time zone (Spark's <c>spark.sql.session.timeZone</c>): the zone the SQL expressions of check
    /// constraints, column invariants, generated columns and column defaults read instants in, as Spark reads them in
    /// its session's zone (<c>CAST(ts AS DATE)</c>, <c>hour(ts)</c>, <c>current_date()</c>); and the zone timestamp
    /// partition values and statistics written without one are read in (delta-spark before 3.3 and Spark's
    /// <c>CONVERT TO DELTA</c> write them in the writer's session time zone, which the log does not record; scans, file
    /// skipping, checkpoints, <c>ConvertToDelta</c> and UniForm read them as Spark reads them in its session's zone).
    /// An IANA name such as <c>America/Los_Angeles</c>; <c>UTC</c> by default. Set it to the zone of the Spark sessions
    /// that write the same tables, so both compute and read the same values.
    /// </summary>
    /// <remarks>Process-wide: each write reads it once, when it starts. Setting it while writes run on other threads
    /// changes the zone of the writes that start afterwards only. Before 1973 a region zone's offsets (local mean time)
    /// are known here to the minute only: file skipping keeps such files, a scan reads them with that offset, and
    /// <c>ConvertToDelta</c> and UniForm refuse such a value.</remarks>
    /// <exception cref="ArgumentException">The name is not an IANA time zone this machine knows.</exception>
    public static string SessionTimeZone
    {
        get => PolarsWrapper.DeltaSessionTimeZone;
        set => PolarsWrapper.DeltaSessionTimeZone = value;
    }

    /// <summary>
    /// Creates an empty Delta table (version 0), as Spark's <c>CREATE TABLE</c>: the schema, partition columns,
    /// table properties, identity columns, generated columns and column defaults given. Writes then append to it;
    /// identity columns get their values generated (identity columns can only be declared when a table is created),
    /// generated columns are computed, columns with a default get it where the rows lack them. The features the
    /// declarations need (identityColumns, generatedColumns, allowColumnDefaults) come into the protocol.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">Partition columns; none when null.</param>
    /// <param name="clusterBy">Liquid clustering columns (dotted for nested fields, at most four), as Spark's
    /// <c>CLUSTER BY</c>: <see cref="Optimize"/> clusters the table's data by them. Cannot be combined with
    /// <paramref name="partitionBy"/>; the columns must be of a type with statistics and among the columns that get them.</param>
    /// <param name="properties">Table properties, such as <see cref="DeltaTableProperties.EnableRowTracking"/>; the
    /// features they turn on come into the protocol.</param>
    /// <param name="identityColumns">Identity columns.</param>
    /// <param name="generatedColumns">Generated columns, checked as Spark checks them (see <see cref="DeltaGeneratedColumn"/>).</param>
    /// <param name="columnDefaults">Column defaults, checked as Spark checks them (see <see cref="DeltaColumnDefault"/>).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <remarks>Fails when a table exists at the path, or when a declaration is not valid. CHECK constraints are added
    /// afterwards with <see cref="AddConstraint"/> (a <c>delta.constraints.*</c> property is refused).</remarks>
    public static void CreateTable(string path, IntoSchema schema, string[]? partitionBy = null, IEnumerable<string>? clusterBy = null,
        Dictionary<string, string>? properties = null, IEnumerable<DeltaIdentityColumn>? identityColumns = null,
        IEnumerable<DeltaGeneratedColumn>? generatedColumns = null, IEnumerable<DeltaColumnDefault>? columnDefaults = null,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(CreateTableCore(path, schema, partitionBy, clusterBy, properties, identityColumns, generatedColumns, columnDefaults,
            cloudOptions, async: false, default));

    /// <inheritdoc cref="CreateTable(string, IntoSchema, string[], IEnumerable{string}, Dictionary{string, string}, IEnumerable{DeltaIdentityColumn}, IEnumerable{DeltaGeneratedColumn}, IEnumerable{DeltaColumnDefault}, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">Partition columns; none when null.</param>
    /// <param name="clusterBy">Liquid clustering columns (dotted for nested fields, at most four), as Spark's
    /// <c>CLUSTER BY</c>: <see cref="Optimize"/> clusters the table's data by them. Cannot be combined with
    /// <paramref name="partitionBy"/>; the columns must be of a type with statistics and among the columns that get them.</param>
    /// <param name="properties">Table properties, such as <see cref="DeltaTableProperties.EnableRowTracking"/>; the
    /// features they turn on come into the protocol.</param>
    /// <param name="identityColumns">Identity columns.</param>
    /// <param name="generatedColumns">Generated columns, checked as Spark checks them (see <see cref="DeltaGeneratedColumn"/>).</param>
    /// <param name="columnDefaults">Column defaults, checked as Spark checks them (see <see cref="DeltaColumnDefault"/>).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task CreateTableAsync(string path, IntoSchema schema, string[]? partitionBy = null, IEnumerable<string>? clusterBy = null,
        Dictionary<string, string>? properties = null, IEnumerable<DeltaIdentityColumn>? identityColumns = null,
        IEnumerable<DeltaGeneratedColumn>? generatedColumns = null, IEnumerable<DeltaColumnDefault>? columnDefaults = null,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        CreateTableCore(path, schema, partitionBy, clusterBy, properties, identityColumns, generatedColumns, columnDefaults, cloudOptions,
            async: true, cancellationToken).AsTask();

    internal static async ValueTask CreateTableCore(string path, IntoSchema schema, string[]? partitionBy, IEnumerable<string>? clusterBy,
        Dictionary<string, string>? properties, IEnumerable<DeltaIdentityColumn>? identityColumns,
        IEnumerable<DeltaGeneratedColumn>? generatedColumns, IEnumerable<DeltaColumnDefault>? columnDefaults, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken) =>
        await DefineCore(path, schema, partitionBy, clusterBy, properties, identityColumns, generatedColumns, columnDefaults, cloudOptions,
            replace: false, orCreate: false, async, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Replaces a table's definition, as Spark's <c>REPLACE TABLE</c> (with <paramref name="orCreate"/>, <c>CREATE OR
    /// REPLACE TABLE</c>): one commit with the new schema, partitioning, clustering, properties and declarations (as
    /// <see cref="CreateTable"/> takes them), removing every row. The history stays: time travel reads the old
    /// definition and its data, until <see cref="Vacuum"/> removes the files. The protocol is never lowered. Of the old
    /// properties, the table keeps what Spark keeps: deletion vectors and row tracking turned on (row ids go on after
    /// the old ones); give the others again.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">Partition columns; none when null.</param>
    /// <param name="clusterBy">Liquid clustering columns (see <see cref="CreateTable"/>).</param>
    /// <param name="properties">Table properties.</param>
    /// <param name="identityColumns">Identity columns.</param>
    /// <param name="generatedColumns">Generated columns.</param>
    /// <param name="columnDefaults">Column defaults.</param>
    /// <param name="orCreate">Create the table when there is none; otherwise that is refused.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <remarks>Unlike Spark's <c>CREATE OR REPLACE TABLE delta.`path`</c>, which refuses a schema or partitioning that
    /// differs from the table's, any definition replaces the old one.</remarks>
    public static void ReplaceTable(string path, IntoSchema schema, string[]? partitionBy = null, IEnumerable<string>? clusterBy = null,
        Dictionary<string, string>? properties = null, IEnumerable<DeltaIdentityColumn>? identityColumns = null,
        IEnumerable<DeltaGeneratedColumn>? generatedColumns = null, IEnumerable<DeltaColumnDefault>? columnDefaults = null, bool orCreate = false,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(ReplaceTableCore(path, schema, partitionBy, clusterBy, properties, identityColumns, generatedColumns, columnDefaults, orCreate,
            cloudOptions, async: false, default));

    /// <inheritdoc cref="ReplaceTable(string, IntoSchema, string[], IEnumerable{string}, Dictionary{string, string}, IEnumerable{DeltaIdentityColumn}, IEnumerable{DeltaGeneratedColumn}, IEnumerable{DeltaColumnDefault}, bool, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="schema">The columns of the table.</param>
    /// <param name="partitionBy">Partition columns; none when null.</param>
    /// <param name="clusterBy">Liquid clustering columns (see <see cref="CreateTable"/>).</param>
    /// <param name="properties">Table properties.</param>
    /// <param name="identityColumns">Identity columns.</param>
    /// <param name="generatedColumns">Generated columns.</param>
    /// <param name="columnDefaults">Column defaults.</param>
    /// <param name="orCreate">Create the table when there is none; otherwise that is refused.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task ReplaceTableAsync(string path, IntoSchema schema, string[]? partitionBy = null, IEnumerable<string>? clusterBy = null,
        Dictionary<string, string>? properties = null, IEnumerable<DeltaIdentityColumn>? identityColumns = null,
        IEnumerable<DeltaGeneratedColumn>? generatedColumns = null, IEnumerable<DeltaColumnDefault>? columnDefaults = null, bool orCreate = false,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        ReplaceTableCore(path, schema, partitionBy, clusterBy, properties, identityColumns, generatedColumns, columnDefaults, orCreate, cloudOptions,
            async: true, cancellationToken).AsTask();

    internal static async ValueTask ReplaceTableCore(string path, IntoSchema schema, string[]? partitionBy, IEnumerable<string>? clusterBy,
        Dictionary<string, string>? properties, IEnumerable<DeltaIdentityColumn>? identityColumns,
        IEnumerable<DeltaGeneratedColumn>? generatedColumns, IEnumerable<DeltaColumnDefault>? columnDefaults, bool orCreate,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken) =>
        await DefineCore(path, schema, partitionBy, clusterBy, properties, identityColumns, generatedColumns, columnDefaults, cloudOptions,
            replace: true, orCreate, async, cancellationToken).ConfigureAwait(false);

    private static async ValueTask DefineCore(string path, IntoSchema schema, string[]? partitionBy, IEnumerable<string>? clusterBy,
        Dictionary<string, string>? properties, IEnumerable<DeltaIdentityColumn>? identityColumns,
        IEnumerable<DeltaGeneratedColumn>? generatedColumns, IEnumerable<DeltaColumnDefault>? columnDefaults, CloudOptions? cloudOptions,
        bool replace, bool orCreate, bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(schema);
        DeltaIdentityColumn[] identity = identityColumns?.ToArray() ?? [];
        DeltaGeneratedColumn[] generated = generatedColumns?.ToArray() ?? [];
        DeltaColumnDefault[] defaults = columnDefaults?.ToArray() ?? [];
        var (provider, retries, retryTimeoutMs, retryInitBackoffMs, retryMaxBackoffMs, cacheTtl, keys,
            values) = CloudOptions.ParseCloudOptions(cloudOptions);
        // The schema is borrowed: only one made from a dictionary, names etc. is disposed afterwards.
        try
        {
            await PolarsWrapper.DeltaCreateTableAsync(
                path,
                schema.Consume().Handle,
                partitionBy,
                properties?.Keys.ToArray(),
                properties?.Values.ToArray(),
                [.. identity.Select(c => c.Column)],
                [.. identity.Select(c => c.Start)],
                [.. identity.Select(c => c.Step)],
                [.. identity.Select(c => c.GeneratedAlways)],
                provider.ToNative(),
                retries,
                retryTimeoutMs,
                retryInitBackoffMs,
                retryMaxBackoffMs,
                cacheTtl,
                keys,
                values,
                clusterBy?.ToArray(),
                [.. generated.Select(c => c.Column)],
                [.. generated.Select(c => c.Expression)],
                [.. defaults.Select(c => c.Column)],
                [.. defaults.Select(c => c.Expression)],
                replace,
                orCreate, async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            schema.DisposeTempSchema();
        }
    }

    /// <summary>
    /// Adds columns, as Spark's <c>ALTER TABLE … ADD COLUMNS</c>: one metadata commit; the rows already written read
    /// null for them. Nested fields are added to their struct (inside arrays and maps too). Under column mapping they
    /// get ids and physical names. A column holding timestamps without time zone brings the timestampNtz feature into
    /// the protocol (Spark asks for it first).
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="columns">The columns, added in order (a later one may be placed after an earlier one).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <remarks>Fails when a column exists already (names compare without regard to case), its parent is not a struct,
    /// or <c>After</c> names no field of its struct; nothing is committed then.</remarks>
    public static void AddColumns(string path, IEnumerable<DeltaNewColumn> columns, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(AddColumnsCore(path, columns, cloudOptions, async: false, default));

    /// <inheritdoc cref="AddColumns(string, IEnumerable{DeltaNewColumn}, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="columns">The columns, added in order (a later one may be placed after an earlier one).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task AddColumnsAsync(string path, IEnumerable<DeltaNewColumn> columns, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AddColumnsCore(path, columns, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask AddColumnsCore(string path, IEnumerable<DeltaNewColumn> columns, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        DeltaNewColumn[] added = [.. columns];
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaAddColumnsAsync(
            path, [.. added.Select(c => c.Column)], [.. added.Select(c => c.Type.Handle)], [.. added.Select(c => c.Comment)],
            [.. added.Select(c => c.After)], [.. added.Select(c => c.First)], keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Removes table properties, as Spark's <c>ALTER TABLE … UNSET TBLPROPERTIES</c>: one metadata commit, none when
    /// nothing is removed. A property that turned a feature on stops using it; the feature stays in the protocol (drop
    /// it with <see cref="DropFeature"/>). Refused, naming the operation to use instead: <c>delta.columnMapping.mode</c>
    /// (<see cref="DropFeature"/>, which rewrites the files; Spark does that silently here), <c>delta.constraints.*</c>
    /// (<see cref="DropConstraint"/>), <c>delta.feature.*</c> and the protocol versions (<see cref="DropFeature"/>), and
    /// the properties the table keeps itself.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="keys">The properties; a <c>delta.</c> key matches without regard to case.</param>
    /// <param name="ifExists">Skip properties the table does not have instead of failing (Spark always skips them).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void UnsetTableProperties(string path, IEnumerable<string> keys, bool ifExists = false, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(UnsetTablePropertiesCore(path, keys, ifExists, cloudOptions, async: false, default));

    /// <inheritdoc cref="UnsetTableProperties(string, IEnumerable{string}, bool, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="keys">The properties; a <c>delta.</c> key matches without regard to case.</param>
    /// <param name="ifExists">Skip properties the table does not have instead of failing (Spark always skips them).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task UnsetTablePropertiesAsync(string path, IEnumerable<string> keys, bool ifExists = false, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        UnsetTablePropertiesCore(path, keys, ifExists, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask UnsetTablePropertiesCore(string path, IEnumerable<string> keys, bool ifExists, CloudOptions? cloudOptions,
        bool async, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(keys);
        var (_, _, _, _, _, _, cloudKeys, cloudValues) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaUnsetTablePropertiesAsync(path, [.. keys], ifExists, cloudKeys, cloudValues, async,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// What Spark's <c>DESCRIBE DETAIL</c> tells about a table at its latest version: id, location, creation and last
    /// commit times, partitioning and clustering, files and size, properties, protocol and table features. Reads the
    /// log only; any table that can be read is described (variant tables too).
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static DeltaTableDetail Detail(string path, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DetailCore(path, cloudOptions, async: false, default));

    /// <inheritdoc cref="Detail(string, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task<DeltaTableDetail> DetailAsync(string path, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        DetailCore(path, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask<DeltaTableDetail> DetailCore(string path, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        return DeltaTableDetail.Of(await PolarsWrapper.DeltaDetailAsync(path, keys, values, async, cancellationToken).ConfigureAwait(false));
    }

    /// <summary>
    /// Shallow-clones a table, as Spark's <c>CREATE TABLE … SHALLOW CLONE</c>: a new table whose version 0 refers to
    /// the source's data files by their absolute paths, copying none; the source's schema, partitioning, properties,
    /// protocol and domains (row tracking, clustering) come along, with a new table id. The clone is written and
    /// maintained on its own from then on: what it writes or deletes stays in the clone, and its <see cref="Vacuum"/>
    /// never deletes the source's files.
    /// </summary>
    /// <param name="sourcePath">The table to clone: a local directory or a cloud URL.</param>
    /// <param name="targetPath">Where the clone goes: an empty location on the same store (both local, or in the same
    /// bucket or container, reached with the same <paramref name="cloudOptions"/>).</param>
    /// <param name="version">The source version to clone; null for its latest.</param>
    /// <param name="asOf">The source version current at this time; null for its latest. Not with <paramref name="version"/>.</param>
    /// <param name="properties">Table properties set on the clone, over the source's.</param>
    /// <param name="cloudOptions">Cloud storage configuration, for both tables.</param>
    /// <remarks>The clone reads the source's files: a <see cref="Vacuum"/> of the source that deletes files the clone
    /// still refers to breaks the clone, as in Spark.</remarks>
    public static void Clone(string sourcePath, string targetPath, long? version = null, DateTimeOffset? asOf = null, Dictionary<string,
        string>? properties = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(CloneCore(sourcePath, targetPath, version, asOf, properties, cloudOptions, async: false, default));

    /// <inheritdoc cref="Clone(string, string, long?, DateTimeOffset?, Dictionary{string, string}, CloudOptions?)"/>
    /// <param name="sourcePath">The table to clone: a local directory or a cloud URL.</param>
    /// <param name="targetPath">Where the clone goes: an empty location on the same store (both local, or in the same
    /// bucket or container, reached with the same <paramref name="cloudOptions"/>).</param>
    /// <param name="version">The source version to clone; null for its latest.</param>
    /// <param name="asOf">The source version current at this time; null for its latest. Not with <paramref name="version"/>.</param>
    /// <param name="properties">Table properties set on the clone, over the source's.</param>
    /// <param name="cloudOptions">Cloud storage configuration, for both tables.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task CloneAsync(string sourcePath, string targetPath, long? version = null, DateTimeOffset? asOf = null, Dictionary<string,
        string>? properties = null, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        CloneCore(sourcePath, targetPath, version, asOf, properties, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask CloneCore(string sourcePath, string targetPath, long? version, DateTimeOffset? asOf, Dictionary<string,
        string>? properties, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaCloneAsync(sourcePath, targetPath, version, asOf, properties?.Keys.ToArray(), properties?.Values.ToArray(), keys,
            values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Turns a directory of Parquet files into a Delta table in place, as Spark's <c>CONVERT TO DELTA</c>: version 0
    /// lists every file (none is rewritten) with the schema their footers hold and, unless
    /// <paramref name="collectStatistics"/> is false, the statistics their footers give. Nothing is done when the
    /// directory holds a Delta table already.
    /// </summary>
    /// <param name="path">The directory: a local directory or a cloud URL. Every file outside directories and files
    /// whose names start with <c>_</c> or <c>.</c> is read as Parquet.</param>
    /// <param name="partitionBy">The partition columns and their types, when the files lie in Hive directories
    /// (<c>key=value</c>, percent-encoded, <c>__HIVE_DEFAULT_PARTITION__</c> for null); they come last in the table's
    /// schema. Null for none.</param>
    /// <param name="collectStatistics">Give each file the statistics of its footer (true, as Spark); false for none
    /// (Spark's <c>NO STATISTICS</c>).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <remarks>The schema is the union of the files' columns; a column whose type differs between files is refused,
    /// as are types Delta has no counterpart for (times, nanosecond timestamps). Types are read as Spark reads them:
    /// unsigned integers widened, timestamps not adjusted to UTC as timestamps without time zone.</remarks>
    public static void ConvertToDelta(string path, IntoSchema? partitionBy = null, bool collectStatistics = true,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(ConvertToDeltaCore(path, partitionBy, collectStatistics, cloudOptions, async: false, default));

    /// <inheritdoc cref="ConvertToDelta(string, IntoSchema?, bool, CloudOptions?)"/>
    /// <param name="path">The directory: a local directory or a cloud URL. Every file outside directories and files
    /// whose names start with <c>_</c> or <c>.</c> is read as Parquet.</param>
    /// <param name="partitionBy">The partition columns and their types, when the files lie in Hive directories
    /// (<c>key=value</c>, percent-encoded, <c>__HIVE_DEFAULT_PARTITION__</c> for null); they come last in the table's
    /// schema. Null for none.</param>
    /// <param name="collectStatistics">Give each file the statistics of its footer (true, as Spark); false for none
    /// (Spark's <c>NO STATISTICS</c>).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task ConvertToDeltaAsync(string path, IntoSchema? partitionBy = null, bool collectStatistics = true,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        ConvertToDeltaCore(path, partitionBy, collectStatistics, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask ConvertToDeltaCore(string path, IntoSchema? partitionBy, bool collectStatistics, CloudOptions? cloudOptions,
        bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        try
        {
            await PolarsWrapper.DeltaConvertToDeltaAsync(path, partitionBy?.Consume().Handle, collectStatistics, keys, values, async,
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            partitionBy?.DisposeTempSchema();
        }
    }

    /// <summary>
    /// Adds a CHECK constraint, as Spark's <c>ALTER TABLE … ADD CONSTRAINT</c>: every row a write adds must then make
    /// the expression true (false or null fails the write). The table's rows are checked first: when some violate it,
    /// it is not added. One metadata commit, on the version checked (a concurrent write makes it check again); the
    /// checkConstraints feature comes into the protocol.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="name">The constraint's name, any case (kept lower-cased, as Spark keeps it); not one the table has.</param>
    /// <param name="expression">A Boolean Spark SQL expression over the table's columns (<c>a &gt; 0</c>,
    /// <c>length(s) &lt; 10 OR s IS NULL</c>), deterministic, kept as written.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <remarks>Timestamps are read in <see cref="SessionTimeZone"/>.</remarks>
    public static void AddConstraint(string path, string name, string expression, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(AddConstraintCore(path, name, expression, cloudOptions, async: false, default));

    /// <inheritdoc cref="AddConstraint(string, string, string, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="name">The constraint's name, any case (kept lower-cased, as Spark keeps it); not one the table has.</param>
    /// <param name="expression">A Boolean Spark SQL expression over the table's columns (<c>a &gt; 0</c>,
    /// <c>length(s) &lt; 10 OR s IS NULL</c>), deterministic, kept as written.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task AddConstraintAsync(string path, string name, string expression, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AddConstraintCore(path, name, expression, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask AddConstraintCore(string path, string name, string expression, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(expression);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaAddConstraintAsync(path, name, expression, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Drops a CHECK constraint, as Spark's <c>ALTER TABLE … DROP CONSTRAINT</c>: one metadata commit. The
    /// checkConstraints feature stays (drop it with <see cref="DropFeature"/> once the table has no constraint).
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="name">The constraint's name, any case.</param>
    /// <param name="ifExists">Skip a constraint the table does not have instead of failing (nothing is committed then).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void DropConstraint(string path, string name, bool ifExists = false, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DropConstraintCore(path, name, ifExists, cloudOptions, async: false, default));

    /// <inheritdoc cref="DropConstraint(string, string, bool, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="name">The constraint's name, any case.</param>
    /// <param name="ifExists">Skip a constraint the table does not have instead of failing (nothing is committed then).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DropConstraintAsync(string path, string name, bool ifExists = false, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        DropConstraintCore(path, name, ifExists, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask DropConstraintCore(string path, string name, bool ifExists, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(name);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaDropConstraintAsync(path, name, ifExists, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Sets the default of a column, as Spark's <c>ALTER TABLE … ALTER COLUMN … SET DEFAULT</c>: one metadata commit;
    /// rows already written keep their values. The default is checked as one declared in <see cref="CreateTable"/>
    /// (see <see cref="DeltaColumnDefault"/>); the allowColumnDefaults feature comes into the protocol when the table
    /// has none (Spark asks for it first).
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">A top-level column, any case; not a generated or an identity column.</param>
    /// <param name="expression">A constant Spark SQL expression, kept as written.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void SetColumnDefault(string path, string column, string expression, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(SetColumnDefaultCore(path, column, expression, cloudOptions, async: false, default));

    /// <inheritdoc cref="SetColumnDefault(string, string, string, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">A top-level column, any case; not a generated or an identity column.</param>
    /// <param name="expression">A constant Spark SQL expression, kept as written.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task SetColumnDefaultAsync(string path, string column, string expression, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        SetColumnDefaultCore(path, column, expression, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask SetColumnDefaultCore(string path, string column, string expression, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(expression);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaSetColumnDefaultAsync(path, column, expression, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Drops the default of a column, as Spark's <c>ALTER TABLE … ALTER COLUMN … DROP DEFAULT</c>: one metadata
    /// commit, none when the column has no default.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">A top-level column, any case.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void DropColumnDefault(string path, string column, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DropColumnDefaultCore(path, column, cloudOptions, async: false, default));

    /// <inheritdoc cref="DropColumnDefault(string, string, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">A top-level column, any case.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DropColumnDefaultAsync(string path, string column, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        DropColumnDefaultCore(path, column, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask DropColumnDefaultCore(string path, string column, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaDropColumnDefaultAsync(path, column, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Changes the liquid clustering columns of a table, as Spark's <c>ALTER TABLE … CLUSTER BY</c> (no columns:
    /// <c>CLUSTER BY NONE</c>). A table that is not clustered becomes clustered; a partitioned one cannot. Data already
    /// clustered keeps its layout until <see cref="Optimize"/> with <c>full</c>; new data is clustered by the new columns.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="columns">The clustering columns, dotted for nested fields; at most four. Empty for none.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void ClusterBy(string path, IEnumerable<string> columns, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(ClusterByCore(path, columns, cloudOptions, async: false, default));

    /// <inheritdoc cref="ClusterBy(string, IEnumerable{string}, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="columns">The clustering columns, dotted for nested fields; at most four. Empty for none.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task ClusterByAsync(string path, IEnumerable<string> columns, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        ClusterByCore(path, columns, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask ClusterByCore(string path, IEnumerable<string> columns, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaClusterByAsync(path, [.. columns], keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Renames a column, as Spark's <c>ALTER TABLE … RENAME COLUMN</c>: one metadata commit, no data is rewritten.
    /// Needs column mapping (<see cref="DeltaTableProperties"/>: set <c>delta.columnMapping.mode</c> to <c>name</c>
    /// first). Partition columns and the columns named in <c>delta.dataSkippingStatsColumns</c> are renamed with it.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, any case; dotted for a nested field, with <c>element</c> for an array's
    /// element and <c>key</c> / <c>value</c> for a map's (<c>items.element.price</c>); a part holding a dot in backticks.</param>
    /// <param name="newName">The new name (of the last part, for a nested field). Names compare without regard to
    /// case: a name the struct already has, even differing only in case, is refused.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void RenameColumn(string path, string column, string newName, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(RenameColumnCore(path, column, newName, cloudOptions, async: false, default));

    /// <inheritdoc cref="RenameColumn(string, string, string, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, any case; dotted for a nested field, with <c>element</c> for an array's
    /// element and <c>key</c> / <c>value</c> for a map's (<c>items.element.price</c>); a part holding a dot in backticks.</param>
    /// <param name="newName">The new name (of the last part, for a nested field). Names compare without regard to
    /// case: a name the struct already has, even differing only in case, is refused.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task RenameColumnAsync(string path, string column, string newName, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        RenameColumnCore(path, column, newName, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask RenameColumnCore(string path, string column, string newName, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaRenameColumnAsync(path, column, newName, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Drops columns, as Spark's <c>ALTER TABLE … DROP COLUMNS</c>: one metadata commit; the data stays in the files
    /// until they are rewritten (<see cref="Purge"/>) but is no longer read, and a column added later under the same
    /// name is a new column. Needs column mapping (see <see cref="RenameColumn"/>). Partition columns, clustering columns (and structs holding
    /// them) and the last column of the table or of a struct cannot be dropped.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="columns">The columns, named as in <see cref="RenameColumn"/>.</param>
    /// <param name="ifExists">Skip columns the table does not have instead of failing (no commit when none exists).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void DropColumns(string path, IEnumerable<string> columns, bool ifExists = false, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DropColumnsCore(path, columns, ifExists, cloudOptions, async: false, default));

    /// <inheritdoc cref="DropColumns(string, IEnumerable{string}, bool, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="columns">The columns, named as in <see cref="RenameColumn"/>.</param>
    /// <param name="ifExists">Skip columns the table does not have instead of failing (no commit when none exists).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DropColumnsAsync(string path, IEnumerable<string> columns, bool ifExists = false, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        DropColumnsCore(path, columns, ifExists, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask DropColumnsCore(string path, IEnumerable<string> columns, bool ifExists, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(columns);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaDropColumnsAsync(path, [.. columns], ifExists, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Widens the type of a column, as Spark's <c>ALTER TABLE … ALTER COLUMN … TYPE</c>: one metadata commit; older
    /// files are read in their own type and cast. Needs type widening (<see cref="DeltaTableProperties"/>: set
    /// <c>delta.enableTypeWidening</c> to true first). Allowed: integers to wider integers or Float64 (from Int8, Int16,
    /// Int32) or a wide enough decimal, Float32 to Float64, decimals to wider decimals, Date to Datetime without a time
    /// zone (the table needs the timestampNtz feature). No commit when the column has the type already.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, named as in <see cref="RenameColumn"/>; an array element or map key or value too.</param>
    /// <param name="type">The new type, as data of this type would be written (Int64 is Delta's long, and so on).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void ChangeColumnType(string path, string column, DataType type, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(ChangeColumnTypeCore(path, column, type, cloudOptions, async: false, default));

    /// <inheritdoc cref="ChangeColumnType(string, string, DataType, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, named as in <see cref="RenameColumn"/>; an array element or map key or value too.</param>
    /// <param name="type">The new type, as data of this type would be written (Int64 is Delta's long, and so on).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task ChangeColumnTypeAsync(string path, string column, DataType type, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        ChangeColumnTypeCore(path, column, type, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask ChangeColumnTypeCore(string path, string column, DataType type, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(type);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaChangeColumnTypeAsync(path, column, type.Handle, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Lets a column hold nulls, as Spark's <c>ALTER TABLE … ALTER COLUMN … DROP NOT NULL</c>: one metadata commit
    /// (also when the column already may). Delta has no way back: a nullable column cannot be made NOT NULL again,
    /// in Spark either. Identity columns and map keys cannot be changed.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, named as in <see cref="RenameColumn"/>; <c>element</c> / <c>value</c> for the
    /// elements of an array or the values of a map.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void DropColumnNotNull(string path, string column, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DropColumnNotNullCore(path, column, cloudOptions, async: false, default));

    /// <inheritdoc cref="DropColumnNotNull(string, string, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, named as in <see cref="RenameColumn"/>; <c>element</c> / <c>value</c> for the
    /// elements of an array or the values of a map.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DropColumnNotNullAsync(string path, string column, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        DropColumnNotNullCore(path, column, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask DropColumnNotNullCore(string path, string column, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaDropColumnNotNullAsync(path, column, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Sets the comment of a column, as Spark's <c>ALTER TABLE … ALTER COLUMN … COMMENT</c>: one metadata commit; the
    /// comment is kept in the column's metadata (<c>comment</c>), where Spark, Databricks and Unity Catalog read it.
    /// Array elements and map keys and values take no comment.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, named as in <see cref="RenameColumn"/>.</param>
    /// <param name="comment">The comment (empty is kept as an empty comment).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void SetColumnComment(string path, string column, string comment, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(SetColumnCommentCore(path, column, comment, cloudOptions, async: false, default));

    /// <inheritdoc cref="SetColumnComment(string, string, string, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, named as in <see cref="RenameColumn"/>.</param>
    /// <param name="comment">The comment (empty is kept as an empty comment).</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task SetColumnCommentAsync(string path, string column, string comment, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        SetColumnCommentCore(path, column, comment, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask SetColumnCommentCore(string path, string column, string comment, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(comment);
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaSetColumnCommentAsync(path, column, comment, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Moves a column, or a field within its struct, as Spark's <c>ALTER TABLE … ALTER COLUMN … FIRST</c> /
    /// <c>AFTER</c>: one metadata commit that changes the order of the schema only (files hold columns by name, so no
    /// data is rewritten). Partition and clustering columns move too.
    /// </summary>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, named as in <see cref="RenameColumn"/>.</param>
    /// <param name="after">The column of the same struct to place it after, by its name only (for <c>address.zip</c>
    /// after <c>address.city</c>: <c>"city"</c>); null to place it first.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void MoveColumn(string path, string column, string? after = null, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(MoveColumnCore(path, column, after, cloudOptions, async: false, default));

    /// <inheritdoc cref="MoveColumn(string, string, string?, CloudOptions?)"/>
    /// <param name="path">The table location: a local directory or a cloud URL.</param>
    /// <param name="column">The column, named as in <see cref="RenameColumn"/>.</param>
    /// <param name="after">The column of the same struct to place it after, by its name only (for <c>address.zip</c>
    /// after <c>address.city</c>: <c>"city"</c>); null to place it first.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task MoveColumnAsync(string path, string column, string? after = null, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        MoveColumnCore(path, column, after, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask MoveColumnCore(string path, string column, string? after, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DeltaMoveColumnAsync(path, column, after, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes rows from a Delta Lake table that match a given predicate.
    /// <para>
    /// By default, this operation performs a Copy-on-Write (CoW), meaning any underlying data files containing matching rows are entirely rewritten.
    /// </para>
    /// <para>
    /// If Deletion Vectors are enabled on the table, this operation automatically shifts to a Merge-on-Read (MoR) approach. 
    /// Instead of expensive file rewrites, deleted rows are swiftly marked in a separate deletion vector file, which drastically improves deletion performance.
    /// </para>
    /// </summary>
    /// <param name="path">Path to the Delta table.</param>
    /// <param name="predicate">Filter expression to identify rows to delete.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    public static void Delete(string path, Expr predicate, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(DeleteCore(path, predicate, cloudOptions, async: false, default));

    /// <inheritdoc cref="Delete(string, Expr, CloudOptions?)"/>
    /// <param name="path">Path to the Delta table.</param>
    /// <param name="predicate">Filter expression to identify rows to delete.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DeleteAsync(string path, Expr predicate, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        DeleteCore(path, predicate, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask DeleteCore(string path, Expr predicate, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        var (provider, retries, retryTimeoutMs, retryInitBackoffMs, retryMaxBackoffMs, cacheTtl, keys,
            values) = CloudOptions.ParseCloudOptions(cloudOptions);

        using var clonedPredicate = predicate.CloneHandle();

        await PolarsWrapper.DeltaDeleteAsync(
            path,
            clonedPredicate,
            provider.ToNative(),
            retries,
            retryTimeoutMs,
            retryInitBackoffMs,
            retryMaxBackoffMs,
            cacheTtl,
            keys,
            values, async, cancellationToken
        ).ConfigureAwait(false);
    }
    /// <summary>
    /// Updates the columns of the rows that match a predicate, as SQL <c>UPDATE table SET col = expr WHERE predicate</c>.
    /// <para>
    /// Each value is evaluated over the row before the update and cast to the column's type; a value that does not fit
    /// fails the update. Columns not named in <paramref name="set"/> keep their values. With no predicate every row is updated.
    /// </para>
    /// <para>
    /// Identity columns cannot be updated; an update that sets one throws. Tables with deletion vectors, the change data
    /// feed or row tracking are handled as by <see cref="Delete"/>: with row tracking the updated rows keep their row ids.
    /// </para>
    /// </summary>
    /// <param name="path">Path to the Delta table.</param>
    /// <param name="predicate">Filter expression to identify rows to update; null updates every row.</param>
    /// <param name="set">Column names mapped to the expressions of their new values.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <example>
    /// <code>
    /// Delta.Update(path, Polars.Col("Id") == 3, new Dictionary&lt;string, Expr&gt; { ["Price"] = Polars.Col("Price") * 2 });
    /// </code>
    /// </example>
    public static void Update(string path, Expr? predicate, IReadOnlyDictionary<string, Expr> set, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(UpdateCore(path, predicate, set, cloudOptions, async: false, default));

    /// <inheritdoc cref="Update(string, Expr?, IReadOnlyDictionary{string, Expr}, CloudOptions?)"/>
    /// <param name="path">Path to the Delta table.</param>
    /// <param name="predicate">Filter expression to identify rows to update; null updates every row.</param>
    /// <param name="set">Column names mapped to the expressions of their new values.</param>
    /// <param name="cloudOptions">Cloud storage configuration.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task UpdateAsync(string path, Expr? predicate, IReadOnlyDictionary<string, Expr> set, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        UpdateCore(path, predicate, set, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask UpdateCore(string path, Expr? predicate, IReadOnlyDictionary<string, Expr> set, CloudOptions? cloudOptions,
        bool async, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);
        ArgumentNullException.ThrowIfNull(set);
        if (set.Count == 0) throw new ArgumentException("An update sets at least one column.", nameof(set));

        var (provider, retries, retryTimeoutMs, retryInitBackoffMs, retryMaxBackoffMs, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(cloudOptions);

        // The native call consumes the handles it is given.
        var columns = new string[set.Count];
        var valueHandles = new ExprHandle[set.Count];
        int i = 0;
        foreach (var (column, value) in set)
        {
            columns[i] = column;
            valueHandles[i] = value.CloneHandle();
            i++;
        }

        await PolarsWrapper.DeltaUpdateAsync(
            path,
            predicate?.CloneHandle(),
            columns,
            valueHandles,
            provider.ToNative(),
            retries,
            retryTimeoutMs,
            retryInitBackoffMs,
            retryMaxBackoffMs,
            cacheTtl,
            keys,
            values, async, cancellationToken
        ).ConfigureAwait(false);
    }
    /// <summary>
    /// Recursively delete files and directories in the table that are no longer needed by the table for maintaining the transaction history.
    /// </summary>
    /// <param name="path">The root URI of the Delta table (e.g., "s3://bucket/table").</param>
    /// <param name="retentionHours">
    /// The retention threshold in hours. Files removed before this threshold will be deleted. 
    /// Set to -1 to use the default retention period configured in the table (usually 168 hours / 7 days).
    /// </param>
    /// <param name="enforceRetention">
    /// If true, prevents the vacuum command from deleting files that have not yet reached the retention threshold. 
    /// Setting this to false allows forcing deletion of recent files (use with caution).
    /// </param>
    /// <param name="dryRun">
    /// If true, simply returns the number of files that would be deleted, without actually deleting them.
    /// </param>
    /// <param name="vacuumModeFull">
    /// Specifies the vacuum mode:
    /// <para>true (Full, the default, as in Spark): lists the whole table and removes every file past the retention that the table no longer references, orphan files of failed writes included.</para>
    /// <para>false (Lite, Spark's <c>VACUUM LITE</c>): removes only the files the log removed, read from the commits made before the retention since the last vacuum; no listing. Refused when the log no longer holds those commits (after log cleanup): run a full vacuum once.</para>
    /// </param>
    /// <param name="cloudOptions">Cloud storage credentials and configuration (e.g. AWS Keys, Azure Secrets).</param>
    /// <returns>The number of files deleted (or selected for deletion in dry-run mode).</returns>
    public static long Vacuum(string path, int? retentionHours = null, bool enforceRetention = true, bool dryRun = false,
        bool vacuumModeFull = true, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(VacuumCore(path, retentionHours, enforceRetention, dryRun, vacuumModeFull, cloudOptions, async: false, default));

    /// <inheritdoc cref="Vacuum(string, int?, bool, bool, bool, CloudOptions?)"/>
    /// <param name="path">The root URI of the Delta table (e.g., "s3://bucket/table").</param>
    /// <param name="retentionHours">
    /// The retention threshold in hours. Files removed before this threshold will be deleted.
    /// Set to -1 to use the default retention period configured in the table (usually 168 hours / 7 days).
    /// </param>
    /// <param name="enforceRetention">
    /// If true, prevents the vacuum command from deleting files that have not yet reached the retention threshold.
    /// Setting this to false allows forcing deletion of recent files (use with caution).
    /// </param>
    /// <param name="dryRun">
    /// If true, simply returns the number of files that would be deleted, without actually deleting them.
    /// </param>
    /// <param name="vacuumModeFull">
    /// Specifies the vacuum mode:
    /// <para>true (Full, the default, as in Spark): lists the whole table and removes every file past the retention that the table no longer references, orphan files of failed writes included.</para>
    /// <para>false (Lite, Spark's <c>VACUUM LITE</c>): removes only the files the log removed, read from the commits made before the retention since the last vacuum; no listing. Refused when the log no longer holds those commits (after log cleanup): run a full vacuum once.</para>
    /// </param>
    /// <param name="cloudOptions">Cloud storage credentials and configuration (e.g. AWS Keys, Azure Secrets).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task<long> VacuumAsync(string path, int? retentionHours = null, bool enforceRetention = true, bool dryRun = false,
        bool vacuumModeFull = true, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        VacuumCore(path, retentionHours, enforceRetention, dryRun, vacuumModeFull, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask<long> VacuumCore(string path, int? retentionHours, bool enforceRetention, bool dryRun, bool vacuumModeFull,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        int retentionArg = retentionHours ?? -1;
        if (retentionHours.HasValue && retentionHours.Value < 0)
            throw new ArgumentException("Retention hours cannot be negative.", nameof(retentionHours));
        return await PolarsWrapper.VacuumAsync(
            path,
            retentionArg,
            enforceRetention,
            dryRun,
            vacuumModeFull,
            keys,
            values, async, cancellationToken
        ).ConfigureAwait(false);
    }
    /// <summary>
    /// Restores the Delta table to a previous state: a version, or the version current at a time.
    /// <para>Note: This operation creates a new commit (version) that reflects the state of the table at the target point.</para>
    /// </summary>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="version">The version to restore to; null when restoring by time.</param>
    /// <param name="asOf">Restore to the latest version committed at or before this time; null when restoring by version.</param>
    /// <param name="ignoreMissingFiles">
    /// If true, the restore operation will ignore missing files (e.g., those deleted by Vacuum).
    /// If false, it will fail if any required files are missing.
    /// </param>
    /// <param name="protocolDowngradeAllowed">Whether to allow downgrading the Delta Protocol version during restore (rarely needed).</param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <returns>The new version number of the table after the restore operation (the current one when the table is
    /// already as the target).</returns>
    /// <exception cref="ArgumentException">Thrown if neither or both of version and asOf are provided.</exception>
    public static long Restore(string path, long? version = null, DateTimeOffset? asOf = null, bool ignoreMissingFiles = false,
        bool protocolDowngradeAllowed = false, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(RestoreCore(path, version, asOf, ignoreMissingFiles, protocolDowngradeAllowed, cloudOptions, async: false, default));

    /// <inheritdoc cref="Restore(string, long?, DateTimeOffset?, bool, bool, CloudOptions?)"/>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="version">The version to restore to; null when restoring by time.</param>
    /// <param name="asOf">Restore to the latest version committed at or before this time; null when restoring by version.</param>
    /// <param name="ignoreMissingFiles">
    /// If true, the restore operation will ignore missing files (e.g., those deleted by Vacuum).
    /// If false, it will fail if any required files are missing.
    /// </param>
    /// <param name="protocolDowngradeAllowed">Whether to allow downgrading the Delta Protocol version during restore (rarely needed).</param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task<long> RestoreAsync(string path, long? version = null, DateTimeOffset? asOf = null, bool ignoreMissingFiles = false,
        bool protocolDowngradeAllowed = false, CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        RestoreCore(path, version, asOf, ignoreMissingFiles, protocolDowngradeAllowed, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask<long> RestoreCore(string path, long? version, DateTimeOffset? asOf, bool ignoreMissingFiles,
        bool protocolDowngradeAllowed, CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        if (version.HasValue == asOf.HasValue)
            throw new ArgumentException("Give a version or a time to restore to (one of them).");
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        return await PolarsWrapper.RestoreAsync(path, version, asOf, ignoreMissingFiles, protocolDowngradeAllowed, keys, values, async,
            cancellationToken).ConfigureAwait(false);
    }
    /// <summary>
    /// Returns provenance information, including the operation, user, timestamp, etc., for each write to a table.
    /// </summary>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="limit">The number of latest commits to retrieve. Set to 0 (default) to retrieve all history.</param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <returns>A DataFrame containing the commit history.</returns>
    public static DataFrame History(string path, int limit = 0, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(HistoryCore(path, limit, cloudOptions, async: false, default));

    /// <inheritdoc cref="History(string, int, CloudOptions?)"/>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="limit">The number of latest commits to retrieve. Set to 0 (default) to retrieve all history.</param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task<DataFrame> HistoryAsync(string path, int limit = 0, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        HistoryCore(path, limit, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask<DataFrame> HistoryCore(string path, int limit, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        string json = await PolarsWrapper.HistoryAsync(path, limit, keys, values, async, cancellationToken).ConfigureAwait(false);
        byte[] buffer = Encoding.UTF8.GetBytes(json);

        var df = DataFrame.ReadJson(buffer, jsonFormat: JsonFormat.Json, inferSchemaLen: 2000);

        // =========================================================
        // Post-Processing
        // =========================================================

        // i64 -> Datetime
        if (df.ColumnNames.Contains("timestamp"))
        {
            df = df.WithColumns(
                Polars.Col("timestamp")
                    .Cast(DataType.Datetime(TimeUnit.Milliseconds, "UCT"))
                    .Alias("timestamp")
            );
        }

        // operationParameters (Struct -> Columns)
        if (df.ColumnNames.Contains("operationParameters"))
        {
            df = df.Unnest("operationParameters");
        }

        if (df.ColumnNames.Contains("operationMetrics"))
        {
            df = df.Unnest("operationMetrics");
        }

        if (df.ColumnNames.Contains("version"))
        {
            df = df.Sort("version", descending: true);
        }
        else
        {
            df = df.Sort("timestamp", descending: true);
        }

        string[] priorityCols = ["version", "timestamp", "operation", "mode", "predicate", "userName"];
        var existingCols = df.ColumnNames;
        var selection = priorityCols.Where(c => existingCols.Contains(c)).ToList();

        selection.AddRange(existingCols.Except(priorityCols));

        return df.Select(selection.Select(Polars.Col).ToArray());
    }
    /// <summary>
    /// Optimizes the layout of the Delta table by compacting small files (bin-packing) and optionally applying Z-Order clustering.
    /// <para>
    /// This operation significantly improves read performance by reducing the number of files and co-locating related data.
    /// </para>
    /// <para>
    /// If Deletion Vectors (DV) are enabled on the table, any soft-deleted rows tracked by the vectors 
    /// will be physically removed (materialized) from the newly compacted Parquet files, effectively clearing 
    /// the deletion vectors for the optimized partitions.
    /// </para>
    /// </summary>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="targetSizeMb">The target file size in Megabytes for the compacted files (default: 128 MB).</param>
    /// <param name="partitionFilters">
    /// Optional dictionary of partition key-value pairs to restrict optimization to specific partitions.
    /// <para>Example: <c>new Dictionary&lt;string, string&gt; { { "date", "2024-01-01" } }</c></para>
    /// </param>
    /// <param name="zOrderColumns">
    /// Optional list of column names to apply Z-Order clustering. 
    /// <para>Z-Ordering co-locates data based on these columns, significantly speeding up queries that filter on them.</para>
    /// </param>
    /// <param name="cloudOptions">Cloud storage credentials and configuration.</param>
    /// <param name="full">
    /// On a table with liquid clustering, also recluster the data clustered by earlier clustering columns (Spark's
    /// <c>OPTIMIZE FULL</c>). Without it, an optimize of such a table clusters new data only.
    /// </param>
    /// <returns>The number of new data files created during the optimization process.</returns>
    /// <remarks>
    /// On a table with liquid clustering (<see cref="ClusterBy"/>), optimize clusters the data by the clustering
    /// columns instead of compacting it: rows are laid out along a Hilbert curve over those columns, so that filters
    /// on any of them skip files. <paramref name="zOrderColumns"/> cannot be given then.
    /// </remarks>
    /// <exception cref="ArgumentException">Thrown if the path is empty or target size is invalid.</exception>
    public static long Optimize(string path, long targetSizeMb = 128, Dictionary<string, string>? partitionFilters = null,
        IEnumerable<string>? zOrderColumns = null, CloudOptions? cloudOptions = null, bool full = false) =>
        DualMode.Sync(OptimizeCore(path, targetSizeMb, partitionFilters, zOrderColumns, cloudOptions, full, async: false, default));

    /// <inheritdoc cref="Optimize(string, long, Dictionary{string, string}, IEnumerable{string}, CloudOptions?, bool)"/>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="targetSizeMb">The target file size in Megabytes for the compacted files (default: 128 MB).</param>
    /// <param name="partitionFilters">
    /// Optional dictionary of partition key-value pairs to restrict optimization to specific partitions.
    /// <para>Example: <c>new Dictionary&lt;string, string&gt; { { "date", "2024-01-01" } }</c></para>
    /// </param>
    /// <param name="zOrderColumns">
    /// Optional list of column names to apply Z-Order clustering.
    /// <para>Z-Ordering co-locates data based on these columns, significantly speeding up queries that filter on them.</para>
    /// </param>
    /// <param name="cloudOptions">Cloud storage credentials and configuration.</param>
    /// <param name="full">
    /// On a table with liquid clustering, also recluster the data clustered by earlier clustering columns (Spark's
    /// <c>OPTIMIZE FULL</c>). Without it, an optimize of such a table clusters new data only.
    /// </param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task<long> OptimizeAsync(string path, long targetSizeMb = 128, Dictionary<string, string>? partitionFilters = null,
        IEnumerable<string>? zOrderColumns = null, CloudOptions? cloudOptions = null, bool full = false,
        CancellationToken cancellationToken = default) =>
        OptimizeCore(path, targetSizeMb, partitionFilters, zOrderColumns, cloudOptions, full, async: true, cancellationToken).AsTask();

    internal static async ValueTask<long> OptimizeCore(string path, long targetSizeMb, Dictionary<string, string>? partitionFilters,
        IEnumerable<string>? zOrderColumns, CloudOptions? cloudOptions, bool full, bool async, CancellationToken cancellationToken)
    {
        // 1. Validation
        if (string.IsNullOrWhiteSpace(path))
            throw new ArgumentException("Path cannot be empty.", nameof(path));

        if (targetSizeMb <= 0)
            throw new ArgumentException("Target size must be greater than 0 MB.", nameof(targetSizeMb));

        // 2. Prepare Parameters
        // Serialize partition filters to JSON string for the Rust backend
        string? filterJson = null;
        if (partitionFilters != null && partitionFilters.Count > 0)
        {
            filterJson = JsonDictionaryWriter.SerializeDictionary(partitionFilters);
        }

        // Convert Z-Order columns to array (Rust FFI expects string[] or null)
        string[]? zOrderColsArr = zOrderColumns?.ToArray();
        if (zOrderColsArr != null && zOrderColsArr.Length == 0)
        {
            zOrderColsArr = null;
        }

        // 3. Parse Cloud Options
        // Unlike Restore, Optimize needs all cloud retry/timeout settings passed down
        var (provider, retries, timeout, initBackoff, maxBackoff, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(cloudOptions);

        // 4. Call Wrapper
        // The wrapper returns ulong (nuint), we cast to long for API consistency
        ulong result = await PolarsWrapper.OptimizeAsync(
            path,
            targetSizeMb,
            filterJson,
            zOrderColsArr,
            provider.ToNative(),
            retries,
            timeout,
            initBackoff,
            maxBackoff,
            cacheTtl,
            keys,
            values,
            full, async, cancellationToken
        ).ConfigureAwait(false);

        return (long)result;
    }
    /// <summary>
    /// Enables a specific feature on the Delta Table.
    /// <para>
    /// WARNING: Enabling features may upgrade the Delta Protocol version (e.g., to Reader v3 / Writer v7).
    /// Older readers may not be able to read the table after this operation.
    /// </para>
    /// </summary>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="featureName">The name of the feature to enable (use <see cref="DeltaTableFeatures"/> constants).</param>
    /// <param name="allowProtocolIncrease">
    /// If true, allows the operation to upgrade the table's Protocol Version if the feature requires it.
    /// If false, and the current protocol is too low, the operation will fail.
    /// </param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    public static void AddFeature(string path, string featureName, bool allowProtocolIncrease = true, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(AddFeatureCore(path, featureName, allowProtocolIncrease, cloudOptions, async: false, default));

    /// <inheritdoc cref="AddFeature(string, string, bool, CloudOptions?)"/>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="featureName">The name of the feature to enable (use <see cref="DeltaTableFeatures"/> constants).</param>
    /// <param name="allowProtocolIncrease">
    /// If true, allows the operation to upgrade the table's Protocol Version if the feature requires it.
    /// If false, and the current protocol is too low, the operation will fail.
    /// </param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task AddFeatureAsync(string path, string featureName, bool allowProtocolIncrease = true, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        AddFeatureCore(path, featureName, allowProtocolIncrease, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask AddFeatureCore(string path, string featureName, bool allowProtocolIncrease, CloudOptions? cloudOptions,
        bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);

        await PolarsWrapper.AddFeatureAsync(
            path,
            featureName,
            allowProtocolIncrease,
            keys,
            values, async, cancellationToken
        ).ConfigureAwait(false);
    }
    /// <summary>
    /// Drops a table feature, as Spark's <c>ALTER TABLE … DROP FEATURE</c>: the feature's traces are removed first
    /// (its properties turned off, and for deletion vectors, type widening and column mapping the data files rewritten),
    /// each step its own commit, then the feature leaves the protocol. A reader feature (deletionVectors, typeWidening,
    /// columnMapping, v2Checkpoint, vacuumProtocolCheck) is dropped under checkpoint protection: three empty commits
    /// with checkpoints, then the drop, so readers without the feature can read the table at once (no waiting for the
    /// history to expire); the table gets the checkpointProtection writer feature. Writer features (inCommitTimestamp,
    /// rowTracking, domainMetadata, checkConstraints) are dropped in one commit. An interrupted drop is finished by
    /// running it again. appendOnly, invariants, changeDataFeed, generatedColumns, identityColumns, timestampNtz and
    /// clustering cannot be dropped.
    /// <para>
    /// With <paramref name="truncateHistory"/> (Spark's <c>DROP FEATURE … TRUNCATE HISTORY</c>; reader features and
    /// checkpointProtection only) the history is deleted instead of protected, which <b>cannot be undone</b>: time
    /// travel to the deleted versions ends. The traces are removed and an empty commit is checkpointed; when traces had
    /// to be removed, the call fails asking to wait. Once the history is older than
    /// <c>delta.dropFeatureTruncateHistory.retentionDuration</c> (24 hours), running it again deletes the log before
    /// that checkpoint and drops the feature, with no checkpoint protection. checkpointProtection itself can only be
    /// dropped this way, once the history before its protected version is that old. A transaction that runs longer
    /// than that retention while the history is truncated can corrupt the table.
    /// </para>
    /// </summary>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="featureName">The feature, any case (see <see cref="DeltaTableFeatures"/>).</param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <param name="truncateHistory">Delete the history instead of protecting it (Spark's <c>TRUNCATE HISTORY</c>).</param>
    public static void DropFeature(string path, string featureName, CloudOptions? cloudOptions = null, bool truncateHistory = false) =>
        DualMode.Sync(DropFeatureCore(path, featureName, cloudOptions, truncateHistory, async: false, default));

    /// <inheritdoc cref="DropFeature(string, string, CloudOptions?, bool)"/>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="featureName">The feature, any case (see <see cref="DeltaTableFeatures"/>).</param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <param name="truncateHistory">Delete the history instead of protecting it (Spark's <c>TRUNCATE HISTORY</c>).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task DropFeatureAsync(string path, string featureName, CloudOptions? cloudOptions = null, bool truncateHistory = false,
        CancellationToken cancellationToken = default) =>
        DropFeatureCore(path, featureName, cloudOptions, truncateHistory, async: true, cancellationToken).AsTask();

    internal static async ValueTask DropFeatureCore(string path, string featureName, CloudOptions? cloudOptions, bool truncateHistory, bool async,
        CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        await PolarsWrapper.DropFeatureAsync(path, featureName, keys, values, truncateHistory, async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>
    /// Purges deleted rows and dropped columns from the table's current files, as Spark's <c>REORG TABLE … APPLY
    /// (PURGE)</c>: the files with deletion vectors and the files that still hold the data of dropped columns (a
    /// <see cref="DropColumns"/> under column mapping only hides them) are rewritten with their live rows and the
    /// table's columns, packed per partition, in one commit that changes no data. The old files stay for time travel
    /// until <see cref="Vacuum"/> removes them, so purge and then vacuum to remove the data from storage.
    /// </summary>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <param name="partitionFilters">Only the partitions whose partition columns have these values (a null value: the
    /// column is null), as Spark's <c>REORG TABLE … WHERE</c>; other columns are refused. Null: the whole table.</param>
    /// <returns>The number of files rewritten; 0 when no file needed it (nothing is committed then).</returns>
    public static long Purge(string path, CloudOptions? cloudOptions = null, IReadOnlyDictionary<string, string?>? partitionFilters = null) =>
        DualMode.Sync(PurgeCore(path, cloudOptions, partitionFilters, async: false, default));

    /// <inheritdoc cref="Purge(string, CloudOptions?, IReadOnlyDictionary{string, string?})"/>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <param name="partitionFilters">Only the partitions whose partition columns have these values (a null value: the
    /// column is null), as Spark's <c>REORG TABLE … WHERE</c>; other columns are refused. Null: the whole table.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task<long> PurgeAsync(string path, CloudOptions? cloudOptions = null, IReadOnlyDictionary<string,
        string?>? partitionFilters = null, CancellationToken cancellationToken = default) =>
        PurgeCore(path, cloudOptions, partitionFilters, async: true, cancellationToken).AsTask();

    internal static async ValueTask<long> PurgeCore(string path, CloudOptions? cloudOptions, IReadOnlyDictionary<string, string?>? partitionFilters,
        bool async, CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        return (long)await PolarsWrapper.DeltaPurgeAsync(path, keys, values, partitionFilters?.Keys.ToArray(), partitionFilters?.Values.ToArray(),
            async, cancellationToken).ConfigureAwait(false);
    }
    /// <summary>
    /// Upgrades the table to IcebergCompat version 2, the writer side of UniForm (Iceberg), as Spark's
    /// <c>REORG TABLE … APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION = 2))</c>: one commit turns the version on (with
    /// column mapping by name and deletion vectors off), the files written before are rewritten as the version writes
    /// them (their live rows, the partition columns in the files, field ids on every field, the version's tag), and
    /// <c>delta.universalFormat.enabledFormats</c> is set to <c>iceberg</c>. A new table gets a version from its
    /// properties instead (<c>delta.enableIcebergCompatV2</c> or <c>delta.enableIcebergCompatV3</c> in
    /// <see cref="CreateTable(string, IntoSchema, string[], IEnumerable{string}, Dictionary{string, string}, IEnumerable{DeltaIdentityColumn}, IEnumerable{DeltaGeneratedColumn}, IEnumerable{DeltaColumnDefault}, CloudOptions?)"/>).
    /// The Iceberg metadata itself is written by a catalog that keeps it (Spark converts a commit to a table in a catalog).
    /// </summary>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="icebergCompatVersion">The version: 2 (as in Delta, version 3 is set when the table is created).</param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <returns>The number of files rewritten.</returns>
    public static long UpgradeUniform(string path, int icebergCompatVersion = 2, CloudOptions? cloudOptions = null) =>
        DualMode.Sync(UpgradeUniformCore(path, icebergCompatVersion, cloudOptions, async: false, default));

    /// <inheritdoc cref="UpgradeUniform(string, int, CloudOptions?)"/>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="icebergCompatVersion">The version: 2 (as in Delta, version 3 is set when the table is created).</param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task<long> UpgradeUniformAsync(string path, int icebergCompatVersion = 2, CloudOptions? cloudOptions = null,
        CancellationToken cancellationToken = default) =>
        UpgradeUniformCore(path, icebergCompatVersion, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask<long> UpgradeUniformCore(string path, int icebergCompatVersion, CloudOptions? cloudOptions, bool async,
        CancellationToken cancellationToken)
    {
        var (_, _, _, _, _, _, keys, values) = CloudOptions.ParseCloudOptions(cloudOptions);
        return (long)await PolarsWrapper.DeltaUpgradeUniformAsync(path, icebergCompatVersion, keys, values, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Sets or updates properties on the Delta Table.
    /// </summary>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="properties">A dictionary of key-value pairs to set.</param>
    /// <param name="raiseIfNotExists">
    /// If true, the operation fails if you try to update a property that doesn't strictly exist (rarely used, default false).
    /// </param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    public static void SetTableProperties(string path, Dictionary<string, string> properties, bool raiseIfNotExists = false,
        CloudOptions? cloudOptions = null) =>
        DualMode.Sync(SetTablePropertiesCore(path, properties, raiseIfNotExists, cloudOptions, async: false, default));

    /// <inheritdoc cref="SetTableProperties(string, Dictionary{string, string}, bool, CloudOptions?)"/>
    /// <param name="path">The root URI of the Delta table.</param>
    /// <param name="properties">A dictionary of key-value pairs to set.</param>
    /// <param name="raiseIfNotExists">
    /// If true, the operation fails if you try to update a property that doesn't strictly exist (rarely used, default false).
    /// </param>
    /// <param name="cloudOptions">Cloud storage credentials.</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task SetTablePropertiesAsync(string path, Dictionary<string, string> properties, bool raiseIfNotExists = false,
        CloudOptions? cloudOptions = null, CancellationToken cancellationToken = default) =>
        SetTablePropertiesCore(path, properties, raiseIfNotExists, cloudOptions, async: true, cancellationToken).AsTask();

    internal static async ValueTask SetTablePropertiesCore(string path, Dictionary<string, string> properties, bool raiseIfNotExists,
        CloudOptions? cloudOptions, bool async, CancellationToken cancellationToken)
    {
        if (properties == null || properties.Count == 0)
            throw new ArgumentException("Properties dictionary cannot be empty.", nameof(properties));

        // 1. Prepare Properties (Unpack Dictionary)
        var propKeys = properties.Keys.ToArray();
        var propValues = properties.Values.ToArray();

        // 2. Prepare Cloud Options
        var (_, _, _, _, _, _, cloudKeys, cloudValues) = CloudOptions.ParseCloudOptions(cloudOptions);

        // 3. Call Wrapper
        await PolarsWrapper.SetTablePropertiesAsync(
            path,
            propKeys,
            propValues,
            raiseIfNotExists,
            cloudKeys,
            cloudValues, async, cancellationToken
        ).ConfigureAwait(false);
    }
    /// <summary>
    /// Reads the Change Data Feed (CDC) stream for a Delta table between the specified versions.
    /// The table must have 'delta.enableChangeDataFeed' set to 'true'.
    /// </summary>
    /// <param name="path">The URI or local path of the Delta table.</param>
    /// <param name="startVersion">The starting version (inclusive).</param>
    /// <param name="endVersion">The ending version (inclusive).</param>
    /// <param name="cloudOptions">Optional cloud storage credentials and retry policies.</param>
    /// <param name="allowSchemaChanges">Read a range across a change Spark refuses to read across (a column renamed, dropped or changed in type), with the schema the changes are read with; by default such a range is refused, as in Spark, since the feed does not record the change (read the parts before and after it separately).</param>
    /// <returns>A LazyFrame containing the change data stream.</returns>
    public static LazyFrame ReadChangeDataFeed(string path, long startVersion, long endVersion, CloudOptions? cloudOptions = null,
        bool allowSchemaChanges = false) =>
        DualMode.Sync(ReadChangeDataFeedCore(path, startVersion, endVersion, cloudOptions, allowSchemaChanges, async: false, default));

    /// <inheritdoc cref="ReadChangeDataFeed(string, long, long, CloudOptions?, bool)"/>
    /// <param name="path">The URI or local path of the Delta table.</param>
    /// <param name="startVersion">The starting version (inclusive).</param>
    /// <param name="endVersion">The ending version (inclusive).</param>
    /// <param name="cloudOptions">Optional cloud storage credentials and retry policies.</param>
    /// <param name="allowSchemaChanges">Read a range across a change Spark refuses to read across (a column renamed, dropped or changed in type), with the schema the changes are read with; by default such a range is refused, as in Spark, since the feed does not record the change (read the parts before and after it separately).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task<LazyFrame> ReadChangeDataFeedAsync(string path, long startVersion, long endVersion, CloudOptions? cloudOptions = null,
        bool allowSchemaChanges = false, CancellationToken cancellationToken = default) =>
        ReadChangeDataFeedCore(path, startVersion, endVersion, cloudOptions, allowSchemaChanges, async: true, cancellationToken).AsTask();

    internal static async ValueTask<LazyFrame> ReadChangeDataFeedCore(string path, long startVersion, long endVersion, CloudOptions? cloudOptions,
        bool allowSchemaChanges, bool async, CancellationToken cancellationToken)
    {
        if (startVersion > endVersion)
        {
            throw new ArgumentException("startVersion cannot be greater than endVersion.");
        }

        var (provider, retries, timeout, initBackoff, maxBackoff, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(cloudOptions);

        var handle = await PolarsWrapper.DeltaReadCdcAsync(
            path,
            startVersion,
            endVersion,
            provider.ToNative(),
            retries,
            timeout,
            initBackoff,
            maxBackoff,
            cacheTtl,
            keys,
            values,
            allowSchemaChanges, async, cancellationToken
        ).ConfigureAwait(false);

        return new LazyFrame(handle);
    }
    /// <summary>
    /// Reads the Change Data Feed (CDC) stream for a Delta table between the specified datetimes.
    /// The table must have 'delta.enableChangeDataFeed' set to 'true'.
    /// </summary>
    /// <param name="path">The URI or local path of the Delta table.</param>
    /// <param name="startTimestamp">The starting time (inclusive), in any offset.</param>
    /// <param name="endTimestamp">Optional. The ending time (inclusive). Defaults to now if null.</param>
    /// <param name="cloudOptions">Optional cloud storage credentials and retry policies.</param>
    /// <param name="allowSchemaChanges">Read a range across a change Spark refuses to read across (a column renamed, dropped or changed in type), with the schema the changes are read with; by default such a range is refused, as in Spark, since the feed does not record the change (read the parts before and after it separately).</param>
    /// <returns>A LazyFrame containing the change data stream filtered by the exact milliseconds.</returns>
    public static LazyFrame ReadChangeDataFeed(string path, DateTimeOffset startTimestamp, DateTimeOffset? endTimestamp = null,
        CloudOptions? cloudOptions = null, bool allowSchemaChanges = false) =>
        DualMode.Sync(ReadChangeDataFeedCore(path, startTimestamp, endTimestamp, cloudOptions, allowSchemaChanges, async: false, default));

    /// <inheritdoc cref="ReadChangeDataFeed(string, DateTimeOffset, DateTimeOffset?, CloudOptions?, bool)"/>
    /// <param name="path">The URI or local path of the Delta table.</param>
    /// <param name="startTimestamp">The starting time (inclusive), in any offset.</param>
    /// <param name="endTimestamp">Optional. The ending time (inclusive). Defaults to now if null.</param>
    /// <param name="cloudOptions">Optional cloud storage credentials and retry policies.</param>
    /// <param name="allowSchemaChanges">Read a range across a change Spark refuses to read across (a column renamed, dropped or changed in type), with the schema the changes are read with; by default such a range is refused, as in Spark, since the feed does not record the change (read the parts before and after it separately).</param>
    /// <param name="cancellationToken">Cancels the operation until its commit is sent; a commit sent is not cancelled.</param>
    public static Task<LazyFrame> ReadChangeDataFeedAsync(string path, DateTimeOffset startTimestamp, DateTimeOffset? endTimestamp = null,
        CloudOptions? cloudOptions = null, bool allowSchemaChanges = false, CancellationToken cancellationToken = default) =>
        ReadChangeDataFeedCore(path, startTimestamp, endTimestamp, cloudOptions, allowSchemaChanges, async: true, cancellationToken).AsTask();

    internal static async ValueTask<LazyFrame> ReadChangeDataFeedCore(string path, DateTimeOffset startTimestamp, DateTimeOffset? endTimestamp,
        CloudOptions? cloudOptions, bool allowSchemaChanges, bool async, CancellationToken cancellationToken)
    {
        DateTimeOffset actualEnd = endTimestamp ?? DateTimeOffset.UtcNow;

        if (startTimestamp > actualEnd)
        {
            throw new ArgumentException("startTimestamp cannot be greater than endTimestamp.");
        }

        long startMs = startTimestamp.ToUnixTimeMilliseconds();
        long endMs = actualEnd.ToUnixTimeMilliseconds();

        var (provider, retries, timeout, initBackoff, maxBackoff, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(cloudOptions);

        var handle = await PolarsWrapper.DeltaReadCdcByTimeAsync(
            path,
            startMs,
            endMs,
            provider.ToNative(),
            retries,
            timeout,
            initBackoff,
            maxBackoff,
            cacheTtl,
            keys,
            values,
            allowSchemaChanges, async, cancellationToken
        ).ConfigureAwait(false);

        return new LazyFrame(handle);
    }
}

/// <summary>
/// Merges rows into a Delta table, as SQL <c>MERGE INTO</c> (Spark with Delta): the clauses are evaluated in the order
/// they are added, and each row takes the first whose state and condition hold; a row no clause takes stays as it is.
/// Conditions and values see the table's columns as <c>m.Target(name)</c> and the source's as <c>m.Source(name)</c>.
/// With no clause, matched rows are updated to the source's and the others inserted (an upsert).
/// <para>
/// A source row whose key is null matches nothing. A target row matched by more than one source row fails the merge,
/// unless the merge only inserts or its one clause of matched rows is an unconditional delete (as Delta's check).
/// Clauses of whole rows pass over source columns the table lacks, unless the schema may evolve, and refuse a source
/// lacking a table column (identity and generated ones excepted), as Spark's <c>UPDATE SET *</c> / <c>INSERT *</c>,
/// unless the schema may evolve (then as a column the clause gives no value); a column a clause
/// gives no value keeps the target's value in an update and takes its default (else null; an identity column its
/// next value) in an insert; generated columns are computed from the new row, and checked where a clause sets them.
/// </para>
/// </summary>
public class DeltaMergeBuilder
{
    private readonly LazyFrame _sourceLf;
    // --- Physical Path ---
    private readonly string? _path;
    // --- Catalog  ---
    private readonly UnityCatalog? _catalog;
    private readonly string? _catalogName;
    private readonly string? _schemaName;
    private readonly string? _tableName;
    private readonly string[] _mergeKeys;
    private readonly bool _canEvolve;
    private readonly CloudOptions? _cloudOptions;

    private readonly MergeContext _ctx = new(global::Polars.NET.Core.Delta.DeltaKernelMerge.SourceSuffix);

    // The clauses in the order they are added.
    private readonly List<(MergeClauseKind Kind, Expr Condition, Dictionary<string, IntoExprColumn>? Set)> _clauses = [];
    private LazyFrame? _tableRows; // the table's rows, for selectors in setters (opened when first asked for)

    /// <summary>
    /// Physical Path Merge Builder
    /// </summary>
    internal DeltaMergeBuilder(
        LazyFrame sourceLf,
        string path,
        string[] mergeKeys,
        bool canEvolve = false,
        CloudOptions? cloudOptions = null)
    {
        _sourceLf = sourceLf;
        _path = path;
        _mergeKeys = mergeKeys;
        _canEvolve = canEvolve;
        _cloudOptions = cloudOptions;
    }

    /// <summary>
    /// Unity Catalog Merge Builder
    /// </summary>
    internal DeltaMergeBuilder(
        LazyFrame sourceLf,
        UnityCatalog catalog,
        string catalogName,
        string schemaName,
        string tableName,
        string[] mergeKeys,
        bool canEvolve = false,
        CloudOptions? cloudOptions = null)
    {
        _sourceLf = sourceLf;
        _catalog = catalog;
        _catalogName = catalogName;
        _schemaName = schemaName;
        _tableName = tableName;
        _mergeKeys = mergeKeys;
        _canEvolve = canEvolve;
        _cloudOptions = cloudOptions;
    }

    /// <summary>
    /// Updates the matched target rows (that meet <paramref name="condition"/>): the columns <paramref name="set"/>
    /// names, or (none) every table column, to the source's values (a source lacking one is refused unless the schema
    /// may evolve: then it keeps its value).
    /// </summary>
    public DeltaMergeBuilder WhenMatchedUpdate(Func<MergeContext, Expr>? condition = null, Action<MergeSetterBuilder>? set = null) =>
        Add(MergeClauseKind.MatchedUpdate, condition?.Invoke(_ctx), set);

    /// <summary>Updates the matched target rows (that meet <paramref name="condition"/>; null: all) to the source's values.</summary>
    public DeltaMergeBuilder WhenMatchedUpdate(Expr? condition) => Add(MergeClauseKind.MatchedUpdate, condition, null);

    /// <inheritdoc cref="WhenMatchedUpdate(Func{MergeContext, Expr}?, Action{MergeSetterBuilder}?)"/>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public DeltaMergeBuilder WhenMatchedUpdate(Func<MergeContext, Expr> conditionBuilder) => Add(MergeClauseKind.MatchedUpdate, conditionBuilder(_ctx), null);

    /// <summary>
    /// Updates the matched target rows (that meet <paramref name="condition"/>; null: all) at the table's columns the
    /// source has, to the source's values (the others keep theirs): an update by some columns, as <c>UpdateDelta</c> makes.
    /// </summary>
    internal DeltaMergeBuilder WhenMatchedUpdateOfSourceColumns(Expr? condition) => Add(MergeClauseKind.MatchedUpdate, condition, set =>
    {
        using PolarsSchema source = _sourceLf.CollectSchema(), table = _tableRows!.CollectSchema();
        foreach (string column in table.Names.Where(source.ContainsKey)) set.Set(column, m => m.Source(column));
    });

    /// <inheritdoc cref="WhenMatchedUpdateOfSourceColumns(Expr?)"/>
    internal DeltaMergeBuilder WhenMatchedUpdateOfSourceColumns(Func<MergeContext, Expr> condition) => WhenMatchedUpdateOfSourceColumns(condition(_ctx));

    /// <summary>Deletes the matched target rows (that meet <paramref name="condition"/>; null: all).</summary>
    public DeltaMergeBuilder WhenMatchedDelete(Expr? condition = null) => Add(MergeClauseKind.MatchedDelete, condition, null);

    /// <summary>Deletes the matched target rows that meet the condition <paramref name="conditionBuilder"/> builds.</summary>
    public DeltaMergeBuilder WhenMatchedDelete(Func<MergeContext, Expr> conditionBuilder) => Add(MergeClauseKind.MatchedDelete, conditionBuilder(_ctx), null);

    /// <summary>
    /// Inserts the source rows no target row matches (that meet <paramref name="condition"/>): the columns
    /// <paramref name="set"/> names (the others take their defaults, else null), or (none) the source row (a source lacking
    /// a table column is refused unless the schema may evolve: then the column takes its default, else null).
    /// </summary>
    public DeltaMergeBuilder WhenNotMatchedInsert(Func<MergeContext, Expr>? condition = null, Action<MergeSetterBuilder>? set = null) =>
        Add(MergeClauseKind.NotMatchedInsert, condition?.Invoke(_ctx), set);

    /// <summary>Inserts the source rows no target row matches (that meet <paramref name="condition"/>; null: all).</summary>
    public DeltaMergeBuilder WhenNotMatchedInsert(Expr? condition) => Add(MergeClauseKind.NotMatchedInsert, condition, null);

    /// <inheritdoc cref="WhenNotMatchedInsert(Func{MergeContext, Expr}?, Action{MergeSetterBuilder}?)"/>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public DeltaMergeBuilder WhenNotMatchedInsert(Func<MergeContext, Expr> conditionBuilder) => Add(MergeClauseKind.NotMatchedInsert, conditionBuilder(_ctx), null);

    /// <summary>
    /// Updates the target rows no source row matches (that meet <paramref name="condition"/>): the columns
    /// <paramref name="set"/> names, from the target's columns only (those rows have no source row). Reads the whole table.
    /// </summary>
    public DeltaMergeBuilder WhenNotMatchedBySourceUpdate(Action<MergeSetterBuilder> set, Func<MergeContext, Expr>? condition = null)
    {
        ArgumentNullException.ThrowIfNull(set);
        return Add(MergeClauseKind.NotMatchedBySourceUpdate, condition?.Invoke(_ctx), set);
    }

    /// <summary>Deletes the target rows no source row matches (that meet <paramref name="condition"/>; null: all). Reads the whole table.</summary>
    public DeltaMergeBuilder WhenNotMatchedBySourceDelete(Expr? condition = null) => Add(MergeClauseKind.NotMatchedBySourceDelete, condition, null);

    /// <summary>Deletes the target rows no source row matches that meet the condition <paramref name="conditionBuilder"/> builds.</summary>
    public DeltaMergeBuilder WhenNotMatchedBySourceDelete(Func<MergeContext, Expr> conditionBuilder) =>
        Add(MergeClauseKind.NotMatchedBySourceDelete, conditionBuilder(_ctx), null);

    /// <summary>Runs the merge, as one commit of the table.</summary>
    /// <exception cref="Kaminari.Seseragi.Lakehouse.Delta.DeltaException">The merge is not valid for the table (a key or a
    /// column set is not its own, a clause of rows no source row matches reads the source), a target row is matched by
    /// more than one source row, a generated column set does not hold, or the commit failed.</exception>
    public void Execute() =>
        DualMode.Sync(ExecuteCore(async: false, default));

    /// <inheritdoc cref="Execute()"/>
    public Task ExecuteAsync(CancellationToken cancellationToken = default) =>
        ExecuteCore(async: true, cancellationToken).AsTask();

    internal async ValueTask ExecuteCore(bool async, CancellationToken cancellationToken)
    {
        List<MergeClause> clauses = [.. _clauses.Select(c => new MergeClause(c.Kind, c.Condition.CloneHandle(),
            c.Set is null ? null : [.. c.Set.Select(static s => new MergeAssignment(s.Key, s.Value.Consume().CloneHandle()))]))];

        var (provider, retries, timeout, initBackoff, maxBackoff, cacheTtl, keys, values) =
            CloudOptions.ParseCloudOptions(_cloudOptions);

        if (_catalog != null)
        {
            await PolarsWrapper.CatalogMergeOrderedAsync(
                _catalog.Handle,
                _catalogName!,
                _schemaName!,
                _tableName!,
                _sourceLf.CloneHandle(),
                _mergeKeys,
                clauses,
                _canEvolve,
                provider.ToNative(),
                retries, timeout, initBackoff, maxBackoff, cacheTtl, keys, values, async, cancellationToken
            ).ConfigureAwait(false);
        }
        else
        {
            await PolarsWrapper.DeltaMergeOrderedAsync(
                _sourceLf.CloneHandle(),
                _path!,
                _mergeKeys,
                clauses,
                _canEvolve,
                provider.ToNative(),
                retries, timeout, initBackoff, maxBackoff, cacheTtl, keys, values, async, cancellationToken
            ).ConfigureAwait(false);
        }
    }

    private DeltaMergeBuilder Add(MergeClauseKind kind, Expr? condition, Action<MergeSetterBuilder>? set)
    {
        Dictionary<string, IntoExprColumn>? setters = null;
        if (set is not null)
        {
            _tableRows ??= _catalog is not null
                ? _catalog.ScanCatalogTable(_catalogName!, _schemaName!, _tableName!, cloudOptions: _cloudOptions)
                : LazyFrame.ScanDelta(_path!, cloudOptions: _cloudOptions);
            var builder = new MergeSetterBuilder(_ctx, _tableRows);
            set(builder);
            setters = builder.Setters;
        }
        _clauses.Add((kind, condition ?? Polars.Lit(true), setters));
        return this;
    }
}
