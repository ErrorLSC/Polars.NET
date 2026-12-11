using System.Globalization;
using Kaminari.Sazanami.Text;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Skipping;
using Kaminari.Seseragi.Lakehouse.Delta.Skipping;
using Kaminari.Samidare.IR;
using Kaminari.Seseragi.Files;
using Kaminari.Seseragi.Files.IO;
using Kaminari.Seseragi.Files.Parquet;
using Polars.NET.Core.Arrow;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Wrappers;

using Kaminari.Sazanami.Concurrency;

namespace Polars.NET.Core.Delta;

/// <summary>How a Delta table is read, beyond which version.</summary>
/// <param name="NRows">The most rows to return; null for all.</param>
/// <param name="RowIndexName">Adds a row index column of this name; null for none.</param>
/// <param name="RowIndexOffset">The first row index.</param>
/// <param name="IncludePathColumn">Adds a column of this name holding each row's data file; null for none.</param>
/// <param name="Parallel">How the engine parallelizes reading the files.</param>
/// <param name="LowMemory">Read with less memory, more slowly.</param>
/// <param name="UseStatistics">Skip row groups by their Parquet statistics.</param>
/// <param name="Rechunk">Make the result contiguous in memory.</param>
/// <param name="Cache">Cache the scan's result within a query.</param>
/// <param name="Schema">Return these columns (of the table, or the path column), cast to these types (strictly);
/// null for the table's columns. Borrowed, not consumed.</param>
/// <param name="RowIdColumn">Adds each row's stable row id (row tracking; Spark's <c>_metadata.row_id</c>) under this
/// name; null for none. The table must have row tracking on.</param>
/// <param name="RowCommitVersionColumn">Adds the version that last changed each row (row tracking; Spark's
/// <c>_metadata.row_commit_version</c>) under this name; null for none. The table must have row tracking on.</param>
/// <param name="VariantAsJson">Read variant columns, at any depth, as their JSON text (Spark's <c>to_json</c>).</param>
public sealed record KernelScanOptions(
    ulong? NRows = null,
    string? RowIndexName = null,
    uint RowIndexOffset = 0,
    string? IncludePathColumn = null,
    PlParallelStrategy Parallel = PlParallelStrategy.Auto,
    bool LowMemory = false,
    bool UseStatistics = true,
    bool Rechunk = false,
    bool Cache = true,
    SchemaHandle? Schema = null,
    string? RowIdColumn = null,
    string? RowCommitVersionColumn = null,
    bool VariantAsJson = false)
{
    /// <summary>Whether row tracking columns are asked for.</summary>
    internal bool WantsRowTracking => RowIdColumn is not null || RowCommitVersionColumn is not null;
}

/// <summary>
/// Builds a scan of a Delta table from a snapshot the managed kernel resolved. The kernel decides which files make
/// up the table; this turns them into one lazy frame: partition values become columns, deletion vectors remove
/// their rows, mapped columns get their logical names back.
/// The public Delta API (and Unity Catalog tables) read through it.
/// </summary>
public static class DeltaKernelScan
{
    internal const string RowIndexColumn = "__seseragi_row_index";

    /// <summary>Tests only: told how many data files each scan of a snapshot made in this async flow reads.</summary>
    internal static readonly AsyncLocal<Action<int>?> ScannedFilesForTests = new();

    /// <summary>A row's id under row tracking (Int64), as <see cref="ScanFile"/> gives it on request.</summary>
    internal const string RowIdColumn = "__seseragi_row_id";

    /// <summary>The version that last changed a row under row tracking (Int64), as <see cref="ScanFile"/> gives it on request.</summary>
    internal const string RowCommitVersionColumn = "__seseragi_row_commit_version";

    /// <summary>The change feed column saying what happened to the row: insert, delete, update_preimage or update_postimage.</summary>
    public const string ChangeTypeColumn = "_change_type";
    /// <summary>The change feed column holding the version of the commit that made the change.</summary>
    public const string CommitVersionColumn = "_commit_version";
    /// <summary>The change feed column holding the time of the commit that made the change.</summary>
    public const string CommitTimestampColumn = "_commit_timestamp";

    /// <summary>Scans a table at its latest version, at a version, or as of a time.</summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="version">The version to read; null for the latest.</param>
    /// <param name="asOf">Read the latest version committed at or before this time; not together with <paramref name="version"/>.</param>
    /// <param name="filter">Leaves out files that cannot hold a matching row. It does not filter rows.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <param name="options">Reading options; null for the defaults.</param>
    public static LazyFrameHandle Scan(
        string tablePath, long? version = null, DateTimeOffset? asOf = null, Predicate? filter = null, CloudArgs? cloud = null,
        KernelScanOptions? options = null) =>
        ScanPath(tablePath, version, asOf, filter, cloud, scannedFiles: null, options);


    /// <summary>As <see cref="Scan"/>, reporting how many data files are scanned.</summary>
    /// <param name="rowFilter">Rows a query keeps (the query compiler's IR, by logical column name): leaves out files
    /// that cannot hold one, as <paramref name="filter"/> does.</param>
    internal static LazyFrameHandle ScanPath(
        string tablePath, long? version, DateTimeOffset? asOf, Predicate? filter, CloudArgs? cloud, Action<int>? scannedFiles,
        KernelScanOptions? options = null, ScalarExpr? rowFilter = null) =>
        ScanPath(tablePath, version, asOf, filter, cloud, scannedFiles, options, rowFilter, out _, out _);

    /// <summary>As <see cref="ScanPath(string, long?, DateTimeOffset?, Predicate?, CloudArgs?, Action{int}?, KernelScanOptions?, ScalarExpr?)"/>, giving the version read.</summary>
    internal static LazyFrameHandle ScanPath(
        string tablePath, long? version, DateTimeOffset? asOf, Predicate? filter, CloudArgs? cloud, Action<int>? scannedFiles,
        KernelScanOptions? options, ScalarExpr? rowFilter, out long readVersion, out bool castsTypes)
    {
        (LazyFrameHandle frame, readVersion, castsTypes) =
            DualMode.Sync(ScanPathAsync(tablePath, version, asOf, filter, cloud, scannedFiles, options, rowFilter, async: false, default));
        return frame;
    }

    /// <summary>
    /// As <see cref="ScanPath(string, long?, DateTimeOffset?, Predicate?, CloudArgs?, Action{int}?, KernelScanOptions?, ScalarExpr?, out long, out bool)"/>:
    /// the table's log read asynchronously when <paramref name="async"/>; the frame's runs are not concerned.
    /// </summary>
    /// <returns>The frame, the version read, and whether the given schema changes a column's type.</returns>
    internal static async ValueTask<(LazyFrameHandle Frame, long ReadVersion, bool CastsTypes)> ScanPathAsync(
        string tablePath, long? version, DateTimeOffset? asOf, Predicate? filter, CloudArgs? cloud, Action<int>? scannedFiles,
        KernelScanOptions? options, ScalarExpr? rowFilter, bool async, CancellationToken cancellationToken)
    {
        if (version.HasValue && asOf.HasValue)
            throw new ArgumentException("Give a version or a time, not both.");

        // A local table is read with plain file calls; anything with a scheme goes through the object store.
        var (fileSystem, root) = TableStorage.Open(tablePath, cloud);

        try
        {
            Snapshot snapshot = asOf is DateTimeOffset time
                ? await Snapshot.LoadAsOfAsync(fileSystem, time, async, cancellationToken).ConfigureAwait(false)
                : await Snapshot.LoadAsync(fileSystem, version, async, cancellationToken).ConfigureAwait(false);
            LazyFrameHandle scanned = ScanSnapshot(fileSystem, root, snapshot, filter, cloud, scannedFiles, options, rowFilter);
            if (options is null) return (scanned, snapshot.Version, false);
            if (options.VariantAsJson) scanned = VariantColumns.AsJson(scanned, snapshot.Schema);
            bool castsTypes = options.Schema is SchemaHandle wanted && CastsTypes(wanted, scanned);
            return (ApplyOptions(scanned, snapshot.Schema, options), snapshot.Version, castsTypes);
        }
        finally
        {
            (fileSystem as IDisposable)?.Dispose();
        }
    }

    /// <summary>
    /// Reads the row-level changes of the commits from <paramref name="startVersion"/> to
    /// <paramref name="endVersion"/>, both included: the table's columns followed by
    /// <see cref="ChangeTypeColumn"/>, <see cref="CommitVersionColumn"/> and <see cref="CommitTimestampColumn"/>.
    /// The columns are those Spark reads the range with: the table's at the end version when it maps columns, else at
    /// the latest version.
    /// </summary>
    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="startVersion">The first commit to report.</param>
    /// <param name="endVersion">The last commit to report; null for the latest.</param>
    /// <param name="requireEnabled">Fail unless the change data feed was enabled for the whole range.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <param name="allowSchemaChanges">Read a range across a schema change Spark refuses to read across (see
    /// <see cref="ChangeFeed.ReadRange"/>).</param>
    public static LazyFrameHandle ReadChangeFeed(
        string tablePath, long startVersion, long? endVersion = null, bool requireEnabled = true, CloudArgs? cloud = null,
        bool allowSchemaChanges = false) =>
        DualMode.Sync(ReadChangeFeedAsync(tablePath, startVersion, endVersion, requireEnabled, cloud, allowSchemaChanges, async: false, default));

    /// <inheritdoc cref="ReadChangeFeed(string, long, long?, bool, CloudArgs?, bool)"/>
    /// <param name="async">Whether the table's log is read asynchronously (the frame's runs are not concerned).</param>
    public static async ValueTask<LazyFrameHandle> ReadChangeFeedAsync(
        string tablePath, long startVersion, long? endVersion, bool requireEnabled, CloudArgs? cloud, bool allowSchemaChanges, bool async,
        CancellationToken cancellationToken)
    {
        var (fileSystem, root) = TableStorage.Open(tablePath, cloud);
        try
        {
            ChangeRange range = await ChangeFeed.ReadRangeAsync(fileSystem, startVersion, endVersion, requireEnabled, allowSchemaChanges, async,
                cancellationToken).ConfigureAwait(false);
            return ChangeFrame(fileSystem, root, range.ReadSnapshot, range.Files, cloud ?? CloudArgs.Local);
        }
        finally
        {
            (fileSystem as IDisposable)?.Dispose();
        }
    }

    /// <summary>
    /// Reads the row-level changes of the commits made from <paramref name="start"/> to <paramref name="end"/>,
    /// both included. See <see cref="ReadChangeFeed(string, long, long?, bool, CloudArgs?, bool)"/>.
    /// </summary>
    public static LazyFrameHandle ReadChangeFeed(
        string tablePath, DateTimeOffset start, DateTimeOffset? end = null, bool requireEnabled = true, CloudArgs? cloud = null,
        bool allowSchemaChanges = false) =>
        DualMode.Sync(ReadChangeFeedAsync(tablePath, start, end, requireEnabled, cloud, allowSchemaChanges, async: false, default));

    /// <inheritdoc cref="ReadChangeFeed(string, DateTimeOffset, DateTimeOffset?, bool, CloudArgs?, bool)"/>
    /// <param name="async">Whether the table's log is read asynchronously (the frame's runs are not concerned).</param>
    public static async ValueTask<LazyFrameHandle> ReadChangeFeedAsync(
        string tablePath, DateTimeOffset start, DateTimeOffset? end, bool requireEnabled, CloudArgs? cloud, bool allowSchemaChanges, bool async,
        CancellationToken cancellationToken)
    {
        var (fileSystem, root) = TableStorage.Open(tablePath, cloud);
        try
        {
            ChangeRange? range = await ChangeFeed.ReadRangeBetweenAsync(fileSystem, start, end, requireEnabled, allowSchemaChanges, async,
                cancellationToken).ConfigureAwait(false);
            return range is null
                ? ChangeFrame(fileSystem, root, await Snapshot.LoadAsync(fileSystem, null, async, cancellationToken).ConfigureAwait(false), [],
                    cloud ?? CloudArgs.Local)
                : ChangeFrame(fileSystem, root, range.ReadSnapshot, range.Files, cloud ?? CloudArgs.Local);
        }
        finally
        {
            (fileSystem as IDisposable)?.Dispose();
        }
    }

    private static LazyFrameHandle ChangeFrame(
        IFileSystem fileSystem, string tableRoot, Snapshot snapshot, List<ChangeFile> changes, CloudArgs cloud)
    {
        StructType schema = snapshot.Schema;
        var partitionColumns = new HashSet<string>(snapshot.PartitionColumns, StringComparer.Ordinal);
        string[] widened = WidenedColumns(snapshot);
        string? variants = VariantTable(snapshot, tableRoot);

        List<LazyFrameHandle> frames = [];
        try
        {
            foreach (ChangeFile change in changes)
            {
                if (partitionColumns.Count > 0 && change.PartitionValues is null)
                    throw new DeltaException(
                        $"The commit of version {change.Version} removed '{change.Path}' without recording its partition values, so its rows cannot be reported.");

                string path = Combine(tableRoot, change.DecodedPath);
                IReadOnlyDictionary<string, DeltaType> oldTypes = OldTypes(path, cloud, widened, schema, variants);
                switch (change.Kind)
                {
                    case ChangeFileKind.Cdc:
                    {
                        using SchemaHandle fileSchema = PhysicalFileSchema(schema, partitionColumns, withChangeType: true, oldTypes);
                        LazyFrameHandle lf = ScanFiles([path], cloud, fileSchema, null, variantTable: variants);
                        frames.Add(ProjectChange(lf, snapshot, change, partitionColumns, changeType: null, oldTypes));
                        break;
                    }

                    case ChangeFileKind.Insert or ChangeFileKind.Delete:
                    {
                        // Rows the deletion vector marks were not live: not inserted by an add, already gone at a remove.
                        using DeletionVector? dead = change.DeletionVector is null ? null : DeletionVector.Read(fileSystem, change.DeletionVector);
                        bool anyDead = dead is { Cardinality: > 0 };
                        using SchemaHandle fileSchema = PhysicalFileSchema(schema, partitionColumns, oldTypes: oldTypes);
                        LazyFrameHandle lf = ScanFiles([path], cloud, fileSchema, anyDead ? RowIndexColumn : null, variantTable: variants);
                        if (anyDead) lf = FilterRows(lf, dead!.Rows, keep: false);
                        frames.Add(ProjectChange(lf, snapshot, change, partitionColumns, change.Kind == ChangeFileKind.Insert ? "insert" : "delete", oldTypes));
                        break;
                    }

                    case ChangeFileKind.DeletionVectorChange:
                    {
                        var (deleted, restored) = change.ChangedRows(fileSystem);
                        using RoaringBitmap64 deletedRows = deleted, restoredRows = restored;
                        (RoaringBitmap64, string)[] items = [(deleted, "delete"), (restored, "insert")];
                        foreach (var (rows, changeType) in items)
                        {
                            if (rows.IsEmpty) continue;
                            using SchemaHandle fileSchema = PhysicalFileSchema(schema, partitionColumns, oldTypes: oldTypes);
                            LazyFrameHandle lf = FilterRows(ScanFiles([path], cloud, fileSchema, RowIndexColumn, variantTable: variants), rows, keep: true);
                            frames.Add(ProjectChange(lf, snapshot, change, partitionColumns, changeType, oldTypes));
                        }
                        break;
                    }
                }
            }

            if (frames.Count == 0)
            {
                using SchemaHandle logical = LogicalSchema(schema, withChangeColumns: true);
                using DataFrameHandle empty = PolarsWrapper.DataFrameFromSchema(logical, 0);
                return PolarsWrapper.DataFrameToLazy(empty);
            }

            LazyFrameHandle[] all = [.. frames];
            frames.Clear(); // from here the result owns them
            if (all.Length == 1) return all[0];
            // Keep the order of the commits.
            return PolarsWrapper.LazyConcat(all, PlConcatType.Vertical, rechunk: false, parallel: true, toSupertypes: false, maintainOrder: true);
        }
        finally
        {
            foreach (LazyFrameHandle frame in frames) frame.Dispose();
        }
    }

    /// <summary>The table columns, then the change type (from the file when <paramref name="changeType"/> is null), version and time.</summary>
    private static LazyFrameHandle ProjectChange(
        LazyFrameHandle lf, Snapshot snapshot, ChangeFile change, HashSet<string> partitionColumns, string? changeType,
        IReadOnlyDictionary<string, DeltaType> oldTypes) =>
        Project(lf, snapshot, change.PartitionValues, partitionColumns, oldTypes, exprs =>
        {
            exprs.Add(changeType is null
                ? PolarsWrapper.Col(ChangeTypeColumn)
                : PolarsWrapper.Alias(PolarsWrapper.Lit(changeType), ChangeTypeColumn));
            exprs.Add(PolarsWrapper.Alias(PolarsWrapper.Lit(change.Version), CommitVersionColumn));

            using DataTypeHandle timestamp = PolarsWrapper.NewDateTimeType((byte)PlTimeUnit.Microseconds, "UTC");
            ExprHandle time = PolarsWrapper.ExprCast(
                PolarsWrapper.Lit(change.Timestamp.UtcDateTime), PolarsWrapper.DataTypeExprFromDataType(timestamp), strict: true, wrapNumerical: false);
            exprs.Add(PolarsWrapper.Alias(time, CommitTimestampColumn));
        });

    /// <summary>Scans the files of a snapshot.</summary>
    /// <param name="fileSystem">The table storage, used to read deletion vectors.</param>
    /// <param name="tableRoot">The location data file paths are relative to.</param>
    /// <param name="snapshot">The table state to read.</param>
    /// <param name="filter">Leaves out files that cannot hold a matching row. It does not filter rows.</param>
    /// <param name="cloud">Cloud settings used to read the data files; null for a local table.</param>
    public static LazyFrameHandle Scan(IFileSystem fileSystem, string tableRoot, Snapshot snapshot, Predicate? filter = null, CloudArgs? cloud = null) =>
        ScanSnapshot(fileSystem, tableRoot, snapshot, filter, cloud, scannedFiles: null);

    /// <summary>Whether a given schema gives a column of the frame another type than it has.</summary>
    private static bool CastsTypes(SchemaHandle wanted, LazyFrameHandle frame)
    {
        var types = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, type) in PolarsSchemaExtractor.GetFields(frame))
        {
            using (type) types[name] = PolarsWrapper.GetDataTypeString(type);
        }
        ulong count = PolarsWrapper.GetSchemaLen(wanted);
        for (ulong i = 0; i < count; i++)
        {
            PolarsWrapper.GetSchemaFieldAt(wanted, i, out string name, out DataTypeHandle type);
            using (type)
            {
                if (types.TryGetValue(name, out string? had) && had != PolarsWrapper.GetDataTypeString(type)) return true;
            }
        }
        return false;
    }

    /// <summary>
    /// The scan options that act on the whole result: the columns of <see cref="KernelScanOptions.Schema"/> (strict
    /// casts), then a row index, then the row limit.
    /// </summary>
    private static LazyFrameHandle ApplyOptions(LazyFrameHandle lf, StructType tableSchema, KernelScanOptions options)
    {
        if (options.RowIndexName is not null && options.RowIndexOffset > int.MaxValue)
        {
            lf.Dispose();
            throw new ArgumentOutOfRangeException(nameof(options),
                $"The row index offset {options.RowIndexOffset} is above {int.MaxValue}, the largest the engine takes; give a smaller one.");
        }
        if (options.Schema is SchemaHandle wanted)
        {
            ulong count = PolarsWrapper.GetSchemaLen(wanted);
            var exprs = new ExprHandle[count];
            for (ulong i = 0; i < count; i++)
            {
                PolarsWrapper.GetSchemaFieldAt(wanted, i, out string name, out DataTypeHandle type);
                using (type)
                {
                    bool known = tableSchema.Field(name) is not null
                        || (options.IncludePathColumn is not null && name == options.IncludePathColumn)
                        || name == options.RowIdColumn || name == options.RowCommitVersionColumn;
                    if (!known)
                    {
                        foreach (ExprHandle e in exprs.Take((int)i)) e.Dispose();
                        lf.Dispose();
                        throw new DeltaException($"The schema names the column '{name}', which the Delta table does not have.");
                    }
                    exprs[i] = PolarsWrapper.Alias(
                        PolarsWrapper.ExprCast(PolarsWrapper.Col(name), PolarsWrapper.DataTypeExprFromDataType(type), strict: true, wrapNumerical: false),
                        name);
                }
            }
            lf = PolarsWrapper.LazySelect(lf, exprs);
        }
        if (options.RowIndexName is string index) lf = PolarsWrapper.LazyFrameWithRowIndex(lf, index, (int)options.RowIndexOffset);
        if (options.NRows is ulong n)
            lf = PolarsWrapper.LazySlice(lf, 0, (uint)Math.Min(n, uint.MaxValue));
        return lf;
    }

    private static LazyFrameHandle ScanSnapshot(
        IFileSystem fileSystem, string tableRoot, Snapshot snapshot, Predicate? filter, CloudArgs? cloud, Action<int>? scannedFiles,
        KernelScanOptions? options = null, ScalarExpr? rowFilter = null)
    {
        string? pathColumn = options?.IncludePathColumn;
        Action<List<ExprHandle>>? keepPath = pathColumn is null ? null : exprs => exprs.Add(PolarsWrapper.Col(pathColumn));
        cloud ??= CloudArgs.Local;
        StructType schema = snapshot.Schema;
        IReadOnlyList<AddAction> files = (filter, rowFilter) switch
        {
            (null, null) => snapshot.Files,
            (_, null) => snapshot.FilesMatching(filter),
            (null, _) => snapshot.FilesMatching(rowFilter),
            _ => snapshot.FilesMatching(ScalarExpr.NewBinary(BinaryOp.And, FileFilter.ToFilter(filter, snapshot.Schema), rowFilter)),
        };
        scannedFiles?.Invoke(files.Count);
        ScannedFilesForTests.Value?.Invoke(files.Count);

        var partitionColumns = new HashSet<string>(snapshot.PartitionColumns, StringComparer.Ordinal);
        string[] widened = WidenedColumns(snapshot);
        string? variants = VariantTable(snapshot, tableRoot);

        // Files that share their partition values (and, after a date column was widened, their physical type for
        // it) are scanned together; a file with a deletion vector on its own.
        var groups = new Dictionary<string, (List<AddAction> Files, IReadOnlyDictionary<string, DeltaType> AsDate)>(StringComparer.Ordinal);
        List<AddAction> withVectors = [];
        (string RowId, string CommitVersion)? tracking = options is { WantsRowTracking: true } ? RowTrackingColumns(snapshot) : null;
        foreach (AddAction file in files)
        {
            // A file on its own: with a deletion vector, or when its rows' ids are asked for (they start at the
            // file's base row id).
            if (file.DeletionVector is not null || tracking is not null)
            {
                withVectors.Add(file);
                continue;
            }
            IReadOnlyDictionary<string, DeltaType> oldTypes = OldTypes(Combine(tableRoot, file.DecodedPath), cloud, widened, snapshot.Schema, variants);
            string key = PartitionKey(snapshot, file) + "|" + string.Join(",", oldTypes.OrderBy(t => t.Key, StringComparer.Ordinal).Select(t => $"{t.Key}:{t.Value}"));
            if (!groups.TryGetValue(key, out var group)) groups[key] = group = ([], oldTypes);
            group.Files.Add(file);
        }

        List<LazyFrameHandle> frames = [];
        try
        {
            // A table with variant columns is read by the managed reader: its files as one dataset, partition values
            // as the dataset's partition columns (one reader at full parallelism instead of one per partition), unless
            // a widened column needs each file's own types.
            LazyFrameHandle? together = variants is not null && widened.Length == 0 && groups.Count > 0
                ? ScanVariantTable(snapshot, tableRoot, [.. groups.Values.SelectMany(g => g.Files)], partitionColumns, cloud, options, rowFilter, keepPath)
                : null;
            if (together is not null) frames.Add(together);
            else foreach (var (group, oldTypes) in groups.Values)
            {
                using SchemaHandle fileSchema = PhysicalFileSchema(schema, partitionColumns, oldTypes: oldTypes);
                string[] paths = [.. group.Select(f => Combine(tableRoot, f.DecodedPath))];
                LazyFrameHandle lf = ScanFiles(paths, cloud, fileSchema, null, options, variants);
                frames.Add(Project(lf, snapshot, group[0].PartitionValues, partitionColumns, oldTypes, keepPath));
            }

            foreach (AddAction file in withVectors)
                frames.Add(ScanFile(fileSystem, tableRoot, snapshot, file, cloud, options: options,
                    rowTracking: tracking, rowIdAs: options?.RowIdColumn, rowCommitVersionAs: options?.RowCommitVersionColumn));

            if (frames.Count == 0)
            {
                using SchemaHandle logical = LogicalSchema(schema);
                using DataFrameHandle empty = PolarsWrapper.DataFrameFromSchema(logical, 0);
                LazyFrameHandle none = PolarsWrapper.DataFrameToLazy(empty);
                List<ExprHandle> extra = [];
                if (pathColumn is not null)
                {
                    using DataTypeHandle text = PolarsWrapper.NewPrimitiveType((int)PlDataType.String);
                    extra.Add(PolarsWrapper.Alias(
                        PolarsWrapper.ExprCast(PolarsWrapper.LitNull(), PolarsWrapper.DataTypeExprFromDataType(text), strict: true, wrapNumerical: false), pathColumn));
                }
                if (tracking is not null)
                {
                    if (options!.RowIdColumn is string id) extra.Add(PolarsWrapper.Alias(DmlTable.NullInt64(), id));
                    if (options.RowCommitVersionColumn is string version) extra.Add(PolarsWrapper.Alias(DmlTable.NullInt64(), version));
                }
                return extra.Count == 0 ? none : PolarsWrapper.LazyWithColumns(none, [.. extra]);
            }
            LazyFrameHandle[] all = [.. frames];
            frames.Clear(); // from here the result owns them
            if (all.Length == 1) return all[0];
            return PolarsWrapper.LazyConcat(all, PlConcatType.Vertical, rechunk: options?.Rechunk ?? false, parallel: true, toSupertypes: false, maintainOrder: false);
        }
        finally
        {
            foreach (LazyFrameHandle frame in frames) frame.Dispose();
        }
    }

    /// <summary>
    /// Scans one data file of a snapshot as table rows. Rows its deletion vector marks are left out, and so are
    /// <paramref name="dropRows"/>; with <paramref name="onlyRows"/> only those rows are kept. With
    /// <paramref name="withRowIndex"/> the file's row positions follow the table's columns, as Int64 in
    /// <see cref="RowIndexColumn"/>. With <paramref name="rowTracking"/> (the table's materialized column names),
    /// each row's id and commit version follow, in <see cref="RowIdColumn"/> and <see cref="RowCommitVersionColumn"/>:
    /// the materialized value where the file has one, else the file's base row id plus the row's position in the
    /// file, and its default row commit version.
    /// </summary>
    /// <exception cref="DeltaException">Row ids are asked for but the file has no base row id.</exception>
    internal static LazyFrameHandle ScanFile(
        IFileSystem fileSystem, string tableRoot, Snapshot snapshot, AddAction file, CloudArgs cloud,
        RoaringBitmap64? dropRows = null, RoaringBitmap64? onlyRows = null, bool withRowIndex = false, KernelScanOptions? options = null,
        (string RowId, string CommitVersion)? rowTracking = null, string? rowIdAs = RowIdColumn, string? rowCommitVersionAs = RowCommitVersionColumn)
    {
        var partitionColumns = new HashSet<string>(snapshot.PartitionColumns, StringComparer.Ordinal);
        using DeletionVector? vector = file.DeletionVector is null ? null : DeletionVector.Read(fileSystem, file.DeletionVector);
        using RoaringBitmap64? merged = vector is not null && dropRows is { IsEmpty: false } ? vector.Rows.Union(dropRows) : null;
        RoaringBitmap64? dead = merged ?? (dropRows is { IsEmpty: false } ? dropRows : vector?.Rows);
        bool anyDead = dead is { IsEmpty: false };
        bool needIndex = withRowIndex || anyDead || onlyRows is not null || rowTracking is not null;
        if (rowTracking is not null && (file.BaseRowId is null || file.DefaultRowCommitVersion is null))
            throw new DeltaException(
                $"The file {file.Path} of a table with row tracking has no base row id or default row commit version: the table's row "
                + "tracking metadata is incomplete. Turning row tracking on again in Spark (ALTER TABLE ... SET TBLPROPERTIES "
                + $"('{RowTracking.EnableKey}' = 'true')) backfills it.");

        string path = Combine(tableRoot, file.DecodedPath);
        string? variants = VariantTable(snapshot, tableRoot);
        IReadOnlyDictionary<string, DeltaType> oldTypes = OldTypes(path, cloud, WidenedColumns(snapshot), snapshot.Schema, variants);
        string[] materialized = rowTracking is var (idName, versionName) ? [idName, versionName] : [];
        using SchemaHandle fileSchema = PhysicalFileSchema(snapshot.Schema, partitionColumns, oldTypes: oldTypes, int64Columns: materialized);
        LazyFrameHandle lf = ScanFiles([path], cloud, fileSchema, needIndex ? RowIndexColumn : null, options, variants);
        if (anyDead) lf = FilterRows(lf, dead!, keep: false);
        if (onlyRows is not null) lf = FilterRows(lf, onlyRows, keep: true);
        string? pathColumn = options?.IncludePathColumn;

        return Project(lf, snapshot, file.PartitionValues, partitionColumns, oldTypes, exprs =>
        {
            using DataTypeHandle int64 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64);
            ExprHandle Index() =>
                PolarsWrapper.ExprCast(PolarsWrapper.Col(RowIndexColumn), PolarsWrapper.DataTypeExprFromDataType(int64), strict: true, wrapNumerical: false);
            if (withRowIndex) exprs.Add(PolarsWrapper.Alias(Index(), RowIndexColumn));
            if (pathColumn is not null && !withRowIndex) exprs.Add(PolarsWrapper.Col(pathColumn));
            if (rowTracking is var (rowId, commitVersion))
            {
                // A file without the materialized columns reads them as null (the scan fills absent columns).
                if (rowIdAs is not null)
                    exprs.Add(PolarsWrapper.Alias(
                        PolarsWrapper.FillNull(PolarsWrapper.Col(rowId), PolarsWrapper.Add(PolarsWrapper.Lit(file.BaseRowId!.Value), Index())),
                        rowIdAs));
                if (rowCommitVersionAs is not null)
                    exprs.Add(PolarsWrapper.Alias(
                        PolarsWrapper.FillNull(PolarsWrapper.Col(commitVersion), PolarsWrapper.Lit(file.DefaultRowCommitVersion!.Value)),
                        rowCommitVersionAs));
            }
        });
    }

    /// <summary>The materialized row tracking columns of a table whose rows' ids are asked for.</summary>
    /// <exception cref="DeltaException">The table does not have row tracking on.</exception>
    private static (string RowId, string CommitVersion) RowTrackingColumns(Snapshot snapshot) =>
        RowTracking.IsEnabled(snapshot.Protocol, snapshot.Metadata) && RowTracking.MaterializedColumns(snapshot.Metadata) is { } columns
            ? columns
            : throw new DeltaException(
                $"Row ids and row commit versions need row tracking, which the table does not have on; turn it on with the table property {RowTracking.EnableKey}.");

    private static readonly IReadOnlyDictionary<string, DeltaType> NoOldTypes = new Dictionary<string, DeltaType>();

    /// <summary>
    /// The physical names of the data columns with a widened type at any depth (type widening). The engine casts
    /// only some types up while scanning (not decimals, not dates to timestamps, not inside lists), so for these
    /// the scan reads each file's own types and casts them to the table's.
    /// </summary>
    private static string[] WidenedColumns(Snapshot snapshot) =>
        [.. snapshot.Schema.Fields
            .Where(f => !snapshot.PartitionColumns.Contains(f.Name) && Widened(f)) // partition values are text
            .Select(f => f.PhysicalName)];

    // A record that cannot be read counts as widened: each file is then read in its own types, which is always right.
    private static bool Widened(StructField field) => SchemaEvolution.TypeChanges(field) is not { Count: 0 } || WidenedInside(field.Type);

    private static bool WidenedInside(DeltaType type) => type switch
    {
        StructType s => s.Fields.Any(Widened),
        ArrayType a => WidenedInside(a.ElementType),
        MapType m => WidenedInside(m.KeyType) || WidenedInside(m.ValueType),
        _ => false,
    };

    /// <summary>
    /// Of <paramref name="candidates"/>, the columns the file at <paramref name="path"/> holds in another type than
    /// the table's, with that type: the table's type (field names and metadata kept) with the file's older types
    /// at the leaves that differ, at any depth. Reads the file's schema only when there are candidates.
    /// </summary>
    private static IReadOnlyDictionary<string, DeltaType> OldTypes(
        string path, CloudArgs cloud, string[] candidates, StructType schema, string? variantTable = null)
    {
        if (candidates.Length == 0) return NoOldTypes;
        using LazyFrameHandle lf = ScanFiles([path], cloud, null, null, variantTable: variantTable);
        var result = new Dictionary<string, DeltaType>(StringComparer.Ordinal);
        foreach (var (name, type) in PolarsSchemaExtractor.GetFields(lf))
        {
            using (type)
            {
                if (!candidates.Contains(name)) continue;
                StructField field = schema.Fields.First(f => f.PhysicalName == name);
                if (OldType(field.Type, type) is { } old) result[name] = old;
            }
        }
        return result;
    }

    /// <summary>The table type with the file's older types where they differ (null when none does).</summary>
    private static DeltaType? OldType(DeltaType table, DataTypeHandle file)
    {
        PlDataType kind = PolarsWrapper.GetDataTypeKind(file);
        switch (table)
        {
            case StructType s when kind == PlDataType.Struct:
            {
                var fileFields = new Dictionary<string, DataTypeHandle>(StringComparer.Ordinal);
                try
                {
                    ulong count = PolarsWrapper.GetStructLen(file);
                    for (ulong i = 0; i < count; i++)
                    {
                        PolarsWrapper.GetStructField(file, i, out string name, out DataTypeHandle type);
                        fileFields[name] = type;
                    }
                    bool changed = false;
                    var fields = new List<StructField>(s.Fields.Count);
                    foreach (StructField f in s.Fields)
                    {
                        // A field the file lacks (added later) is read as null in the table's type.
                        DeltaType? old = fileFields.TryGetValue(f.PhysicalName, out DataTypeHandle? t) ? OldType(f.Type, t) : null;
                        changed |= old is not null;
                        fields.Add(old is null ? f : new StructField
                        {
                            Name = f.Name, Type = old, Nullable = f.Nullable, Metadata = f.Metadata, JsonMetadataKeys = f.JsonMetadataKeys,
                        });
                    }
                    return changed ? new StructType(fields) : null;
                }
                finally
                {
                    foreach (DataTypeHandle t in fileFields.Values) t.Dispose();
                }
            }
            case ArrayType a when kind is PlDataType.List:
            {
                using DataTypeHandle inner = PolarsWrapper.GetInnerType(file);
                return OldType(a.ElementType, inner) is { } old ? new ArrayType(old, a.ContainsNull) : null;
            }
            case MapType m when kind is PlDataType.Map:
            {
                using DataTypeHandle keyType = PolarsWrapper.GetMapKeyType(file);
                using DataTypeHandle valueType = PolarsWrapper.GetMapValueType(file);
                DeltaType? key = OldType(m.KeyType, keyType), value = OldType(m.ValueType, valueType);
                return key is null && value is null ? null : new MapType(key ?? m.KeyType, value ?? m.ValueType, m.ValueContainsNull);
            }
            case StructType or ArrayType or MapType:
                return null;
        }
        DeltaType? fileType = kind switch
        {
            PlDataType.Int8 => new PrimitiveType(PrimitiveType.Byte),
            PlDataType.Int16 => new PrimitiveType(PrimitiveType.Short),
            PlDataType.Int32 => new PrimitiveType(PrimitiveType.Integer),
            PlDataType.Int64 => new PrimitiveType(PrimitiveType.Long),
            PlDataType.Float32 => new PrimitiveType(PrimitiveType.Float),
            PlDataType.Date => new PrimitiveType(PrimitiveType.Date),
            PlDataType.Decimal => DecimalOf(file),
            _ => null, // a type nothing widens from
        };
        // Only a type the table's could have been widened from is an older one.
        return fileType is not null && SchemaEvolution.CanWiden(fileType, table) ? fileType : null;

        static DecimalType DecimalOf(DataTypeHandle type)
        {
            PolarsWrapper.GetDecimalInfo(type, out int precision, out int scale);
            return new DecimalType(precision, scale);
        }
    }

    /// <param name="variantTable">The table's root when it has variant columns: its files are then read through
    /// <see cref="ScanManaged"/>.</param>
    internal static LazyFrameHandle ScanFiles(
        string[] paths, CloudArgs cloud, SchemaHandle? schema, string? rowIndexName, KernelScanOptions? options = null,
        string? variantTable = null) =>
        variantTable is not null
            ? ScanManaged(paths, cloud, schema, rowIndexName, options)
            : PolarsWrapper.ScanParquetFiles(
            paths,
            parallel: options?.Parallel ?? PlParallelStrategy.Auto,
            lowMemory: options?.LowMemory ?? false,
            useStatistics: options?.UseStatistics ?? true,
            ignoreExtraColumns: true,
            lenientCasts: true,
            rechunk: options?.Rechunk ?? false,
            cache: options?.Cache ?? true,
            rowIndexName: rowIndexName,
            includePathColumn: options?.IncludePathColumn,
            schema: schema,
            cloudProvider: cloud.Provider,
            cloudRetries: cloud.Retries,
            cloudRetryTimeoutMs: cloud.RetryTimeoutMs,
            cloudRetryInitBackoffMs: cloud.RetryInitBackoffMs,
            cloudRetryMaxBackoffMs: cloud.RetryMaxBackoffMs,
            cloudCacheTtl: cloud.CacheTtl,
            cloudKeys: cloud.Keys,
            cloudValues: cloud.Values);

    // ------------------------------------------------------------------ variant tables: the managed Parquet reader

    /// <summary>The table's root when its schema has variant columns (at any depth), else null.</summary>
    private static string? VariantTable(Snapshot snapshot, string tableRoot) => VariantColumns.HasVariant(snapshot.Schema) ? tableRoot : null;

    /// <summary>
    /// The files read by Seseragi's Parquet reader, which opens VARIANT (the engine cannot yet), with the policies of
    /// <see cref="ScanFiles"/>: the columns of <paramref name="schema"/> (the first file's when null), those a file
    /// lacks as nulls, others ignored, types converted leniently; a row index (each file's row numbers when one file
    /// is read) and a path column when asked. Nothing is read when the frame is created (with no schema, the first
    /// file's footer); each run reads only the columns and leading rows the query uses, by ranged reads.
    /// </summary>
    /// <param name="datasetFiles">The files with what is known of them (sizes, partition values); null: <paramref name="paths"/> alone.</param>
    /// <param name="partitionSchema">The types of the partition columns <paramref name="datasetFiles"/> give values of.</param>
    /// <param name="filter">Rows a query keeps (the query compiler's IR, by the files' column names): the reader leaves
    /// out the row groups and pages that cannot hold one and the rows it can tell fail it (the query still filters).</param>
    private static LazyFrameHandle ScanManaged(
        string[] paths, CloudArgs cloud, SchemaHandle? schema, string? rowIndexName, KernelScanOptions? options,
        ParquetDatasetFile[]? datasetFiles = null, Apache.Arrow.Schema? partitionSchema = null, ScalarExpr? filter = null)
    {
        Apache.Arrow.Schema? given = null;
        if (schema is not null)
        {
            using DataFrameHandle empty = PolarsWrapper.DataFrameFromSchema(schema, 0);
            given = PolarsWrapper.ArrowSchemaOf(empty);
        }
        ParquetDatasetFile[] files = datasetFiles ?? [.. paths.Select(p => new ParquetDatasetFile(p))];
        string? pathColumn = options?.IncludePathColumn;
        int parallelism = options?.Parallel == PlParallelStrategy.None ? 1 : Environment.ProcessorCount;

        // The stream's schema: the reader's (row index first, then the columns, then the path column). The store and
        // dataset it is read from stay with the scan, to tell which filters the reader applies exactly.
        var probeStorage = ManagedStorage.Open(paths, cloud);
        ParquetDataset? probeDataset = null;
        Apache.Arrow.Schema streamSchema;
        try
        {
            probeDataset = ParquetDataset.Open(files, DatasetOptionsFor(probeStorage.Store));
            using var reader = probeDataset.OpenReader(new ParquetReadOptions { RowIndexColumn = rowIndexName, Int96Timezone = "UTC" });
            streamSchema = reader.Schema;
        }
        catch
        {
            probeDataset?.Dispose();
            probeStorage.Dispose();
            throw;
        }
        ParquetDataset probe = probeDataset;
        // The row index keeps the reader's numbering (each file's rows when one file is read): no filter over it.
        var scan = new IO.ManagedFrames.Scan(streamSchema, null, 0, null);
        return IO.Plugins.ManagedScans.Open($"delta[{IO.Plugins.ManagedScans.Shown(paths.Length == 1 ? paths[0] : $"{paths.Length} files")}]",
            IO.Plugins.ManagedScans.Identity(), scan, null, Batches, Exactly, new ProbeOwner(probe, probeStorage),
            engineOnly: rowIndexName is null ? [] : [rowIndexName]);

        ParquetDatasetOptions DatasetOptionsFor(IFileStore? store) => new()
        {
            Store = store,
            Schema = given,
            AllowMissingColumns = true,
            AllowLossyCasts = true,
            Partitioning = HivePartitioning.Off,
            PartitionSchema = partitionSchema,
            FilePathColumn = pathColumn,
        };

        // The query compiler's filter (rows it keeps; it still filters) and the engine's (those reported applied are
        // applied exactly).
        ScalarExpr? Both(ScalarExpr? engine) => (filter, engine) switch
        {
            ({ } a, { } b) => ScalarExpr.NewBinary(BinaryOp.And, a, b),
            var (a, b) => a ?? b,
        };

        bool Exactly(ScalarExpr engine)
        {
            using var reader = probe.OpenReader(new ParquetReadOptions { Int96Timezone = "UTC", Filter = Both(engine), FilterRows = true });
            return reader.FiltersExactly;
        }

        IEnumerable<Apache.Arrow.RecordBatch> Batches(IO.Plugins.ScanRun run)
        {
            using var storage = ManagedStorage.Open(paths, cloud);
            using var dataset = ParquetDataset.Open(files, DatasetOptionsFor(storage.Store));
            string[]? columns = run.Columns is { } asked
                ? [.. asked.Where(c => c != rowIndexName && c != pathColumn)]
                : null;
            // Some column is read to count the rows (the row index or the path alone hold none of their own).
            if (columns is []) columns = [dataset.Schema.FieldsList[0].Name];
            ScalarExpr? rows = Both(run.Filter);
            using var reader = dataset.OpenReader(new ParquetReadOptions
            {
                Columns = columns,
                MaxRows = run.Limit,
                RowIndexColumn = rowIndexName,
                MaxDegreeOfParallelism = parallelism,
                Int96Timezone = "UTC", // a Spark TIMESTAMP: the instants the table's type says
                Filter = rows,
                FilterRows = rows is not null,
            });
            foreach (var batch in reader.ReadBatches()) yield return batch;
        }
    }

    /// <summary>The dataset a managed scan tells exact filters by, and its store: released with the scan.</summary>
    private sealed class ProbeOwner(ParquetDataset dataset, ManagedStorage storage) : IDisposable
    {
        public void Dispose()
        {
            try
            {
                dataset.Dispose();
            }
            finally
            {
                storage.Dispose();
            }
        }
    }

    /// <summary>
    /// The files of a table with variant columns (none with a deletion vector or a widened column) read by
    /// <see cref="ScanManaged"/> as one dataset: a partition column is the dataset's, of the file's partition value
    /// (named by its physical name); the table's columns in schema order under their logical names, then
    /// <paramref name="extra"/>. A row filter (by logical names) prunes when the names are the files' (no column
    /// mapping). Null when a partition column's type cannot be a dataset's partition column.
    /// </summary>
    private static LazyFrameHandle? ScanVariantTable(
        Snapshot snapshot, string tableRoot, AddAction[] files, HashSet<string> partitionColumns, CloudArgs cloud,
        KernelScanOptions? options, ScalarExpr? rowFilter, Action<List<ExprHandle>>? extra)
    {
        StructField[] partitions = [.. snapshot.Schema.Fields.Where(f => partitionColumns.Contains(f.Name))];
        Apache.Arrow.Schema? partitionSchema = null;
        if (partitions.Length > 0)
        {
            using SchemaHandle logical = LogicalSchema(snapshot.Schema);
            using DataFrameHandle empty = PolarsWrapper.DataFrameFromSchema(logical, 0);
            Apache.Arrow.Schema arrow = PolarsWrapper.ArrowSchemaOf(empty);
            Apache.Arrow.Field[] fields = [.. partitions.Select(p => new Apache.Arrow.Field(p.PhysicalName, arrow.GetFieldByName(p.Name).DataType, nullable: true))];
            if (!fields.All(f => PartitionType(f.DataType))) return null;
            partitionSchema = new Apache.Arrow.Schema(fields, null);
        }
        ParquetDatasetFile[] datasetFiles = [.. files.Select(f => new ParquetDatasetFile(
            Combine(tableRoot, f.DecodedPath), f.Size, partitionSchema is null ? null : PartitionValues(snapshot.PartitionValuesOf(f))))];
        bool mapped = snapshot.ColumnMappingMode != ColumnMappingMode.None;
        using SchemaHandle fileSchema = PhysicalFileSchema(snapshot.Schema, partitionColumns);
        LazyFrameHandle lf = ScanManaged([.. datasetFiles.Select(f => f.Path)], cloud, fileSchema, null, options,
            datasetFiles, partitionSchema, mapped ? null : rowFilter);

        List<ExprHandle> exprs = [];
        try
        {
            foreach (StructField field in snapshot.Schema.Fields)
            {
                ExprHandle column = PolarsWrapper.Col(field.PhysicalName);
                exprs.Add(PolarsWrapper.Alias(partitionColumns.Contains(field.Name) ? column : ToLogical(column, field.Type), field.Name));
            }
            extra?.Invoke(exprs);
            ExprHandle[] all = [.. exprs];
            exprs.Clear();
            return PolarsWrapper.LazySelect(lf, all);
        }
        finally
        {
            foreach (ExprHandle expr in exprs) expr.Dispose();
        }

        // The types a dataset's partition column may have (binary may not).
        static bool PartitionType(Apache.Arrow.Types.IArrowType type) => type is Apache.Arrow.Types.BooleanType
            or Apache.Arrow.Types.Int8Type or Apache.Arrow.Types.Int16Type or Apache.Arrow.Types.Int32Type or Apache.Arrow.Types.Int64Type
            or Apache.Arrow.Types.FloatType or Apache.Arrow.Types.DoubleType or Apache.Arrow.Types.Decimal128Type
            or Apache.Arrow.Types.Date32Type or Apache.Arrow.Types.TimestampType
            or Apache.Arrow.Types.StringType or Apache.Arrow.Types.StringViewType;

        // A file's partition values by physical name, as the log writes them (see PartitionLiteral): text the dataset
        // reads as numbers and strings, dates, times and flags parsed here; empty for null.
        Dictionary<string, object?> PartitionValues(Dictionary<string, string?> byLogicalName)
        {
            var values = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (StructField field in partitions)
            {
                string? value = byLogicalName[field.Name];
                values[field.PhysicalName] = string.IsNullOrEmpty(value) ? null : (field.Type as PrimitiveType)?.Name switch
                {
                    PrimitiveType.Date or PrimitiveType.Timestamp or PrimitiveType.TimestampNtz when TryTemporalPartition(((PrimitiveType)field.Type).Name, value, out long units) =>
                        Temporal(field, value, units),
                    PrimitiveType.Boolean when bool.TryParse(value, out bool flag) => flag,
                    PrimitiveType.Float or PrimitiveType.Double when double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out double real) => real,
                    PrimitiveType.Date or PrimitiveType.Timestamp or PrimitiveType.TimestampNtz or PrimitiveType.Boolean or PrimitiveType.Float or PrimitiveType.Double =>
                        throw new DeltaException($"The partition value '{value}' of column '{field.Name}' is not a valid {((PrimitiveType)field.Type).Name}."),
                    _ => value,
                };
            }
            return values;
        }

        // The managed reader takes dates and timestamps as .NET values: within .NET's years.
        static object Temporal(StructField field, string value, long units)
        {
            bool date = ((PrimitiveType)field.Type).Name == PrimitiveType.Date;
            (long min, long max) = date ? (-EpochDay, 3_652_058L - EpochDay) : (MinMicros, MaxMicros); // DateOnly's, DateTime's range
            if (units < min || units > max)
                throw new DeltaException(
                    $"The partition value '{value}' of column '{field.Name}' lies outside the years 1 to 9999, the years a table with variant columns is read in.");
            return date ? DateOnly.FromDayNumber(EpochDay + (int)units) : DateTime.UnixEpoch.AddTicks(units * TimeSpan.TicksPerMicrosecond);
        }
    }

    /// <summary>
    /// The store the managed reader reads data files from: the local file system for local paths (null: the
    /// dataset's default), else the table's object store at the URL's bucket or container (a file of a shallow clone
    /// may lie outside the table), with the table's credentials.
    /// </summary>
    internal sealed class ManagedStorage(IFileStore? store, IDisposable? owner) : IDisposable
    {
        /// <summary>Tests only: wraps every store managed scans read through (to count their reads).</summary>
        internal static Func<IFileStore, IFileStore>? WrapForTests;

        public IFileStore? Store { get; } = store;

        public static ManagedStorage Open(string[] paths, CloudArgs cloud)
        {
            var storage = OpenStore(paths, cloud);
            return WrapForTests is { } wrap ? new(wrap(storage.Store ?? new LocalFileStore()), storage) : storage;
        }

        private static ManagedStorage OpenStore(string[] paths, CloudArgs cloud)
        {
            var (store, owner) = ManagedStores.Open(paths, cloud);
            return new(store, owner);
        }

        public void Dispose() => owner?.Dispose();
    }

    internal static string Combine(string root, string relative)
    {
        // A local file by its URI (a shallow clone's, a deletion vector's): file:/dir/f as Spark writes it, file:///dir/f.
        if (relative.StartsWith("file:", StringComparison.Ordinal)) return LocalPathOf(relative);
        if (relative.Contains("://", StringComparison.Ordinal) || Path.IsPathRooted(relative)) return relative;
        return root.Contains("://", StringComparison.Ordinal)
            ? root.TrimEnd('/') + "/" + relative
            : Path.Combine(root, relative.Replace('/', Path.DirectorySeparatorChar));
    }

    /// <summary>The local path of a (decoded) <c>file:</c> URI, its host dropped.</summary>
    private static string LocalPathOf(string uri)
    {
        string rest = uri["file:".Length..];
        if (rest.StartsWith("//", StringComparison.Ordinal))
        {
            int slash = rest.IndexOf('/', 2);
            rest = slash < 0 ? "/" : rest[slash..];
        }
        // file:/C:/dir on Windows.
        return rest.Length > 2 && rest[0] == '/' && rest[2] == ':' ? rest[1..] : rest;
    }

    private static string PartitionKey(Snapshot snapshot, AddAction file)
    {
        if (snapshot.PartitionColumns.Count == 0) return "";
        var sb = new System.Text.StringBuilder();
        foreach (var (name, value) in snapshot.PartitionValuesOf(file))
        {
            // Length-prefixed so that no two different sets of values share a key.
            sb.Append(name.Length).Append(':').Append(name);
            if (value is null) sb.Append("=N;");
            else sb.Append("=V").Append(value.Length).Append(':').Append(value).Append(';');
        }
        return sb.ToString();
    }

    /// <summary>
    /// Selects the table's columns in schema order: a data column from the file under its logical name, a partition
    /// column as a constant of the file's partition value. <paramref name="extra"/> adds columns after them.
    /// </summary>
    private static LazyFrameHandle Project(
        LazyFrameHandle lf, Snapshot snapshot, IReadOnlyDictionary<string, string?>? loggedPartitionValues,
        HashSet<string> partitionColumns, IReadOnlyDictionary<string, DeltaType>? oldTypes = null, Action<List<ExprHandle>>? extra = null)
    {
        Dictionary<string, string?>? partitionValues =
            partitionColumns.Count > 0 ? snapshot.LogicalPartitionValues(loggedPartitionValues ?? EmptyValues) : null;
        List<ExprHandle> exprs = [];
        try
        {
            foreach (StructField field in snapshot.Schema.Fields)
            {
                if (!partitionColumns.Contains(field.Name))
                {
                    ExprHandle column = PolarsWrapper.Col(field.PhysicalName);
                    if (oldTypes is not null && oldTypes.ContainsKey(field.PhysicalName))
                    {
                        // A file from before the column was widened: its values in the older type, cast up
                        // (a date becomes midnight of that day).
                        // Cast under the physical names (the file's), then renamed.
                        column = CastTo(column, field.Type, physicalNames: true);
                    }
                    exprs.Add(PolarsWrapper.Alias(ToLogical(column, field.Type), field.Name));
                    continue;
                }

                using DataTypeHandle type = ToEngineType(field.Type, physicalNames: false);
                ExprHandle literal = PartitionLiteral(field, partitionValues![field.Name]);
                ExprHandle cast = PolarsWrapper.ExprCast(literal, PolarsWrapper.DataTypeExprFromDataType(type), strict: true, wrapNumerical: false);
                exprs.Add(PolarsWrapper.Alias(cast, field.Name));
            }
            extra?.Invoke(exprs);
            ExprHandle[] all = [.. exprs];
            exprs.Clear();
            return PolarsWrapper.LazySelect(lf, all);
        }
        finally
        {
            foreach (ExprHandle expr in exprs) expr.Dispose();
        }
    }

    private static readonly IReadOnlyDictionary<string, string?> EmptyValues = new Dictionary<string, string?>();

    /// <summary>Keeps, or drops, the rows of a frame at the given positions. The frame must carry the row index column.</summary>
    private static LazyFrameHandle FilterRows(LazyFrameHandle lf, RoaringBitmap64 rows, bool keep)
    {
        ExprHandle isListed = RowIsListed(rows);
        return PolarsWrapper.LazyFilter(lf, keep ? isListed : PolarsWrapper.Not(isListed));
    }

    /// <summary>The most ranges a row set is matched by as range tests; more go into one set membership test.</summary>
    private const int MaxRangeTests = 8;

    /// <summary>
    /// A boolean expression: whether the row (by <see cref="RowIndexColumn"/>) is one of <paramref name="rows"/>. A set
    /// of a few ranges (a deleted block of rows) becomes range tests; any other set a membership test against its
    /// rows, copied into the engine from native memory.
    /// </summary>
    internal static ExprHandle RowIsListed(RoaringBitmap64 rows)
    {
        using DataTypeHandle int64 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64);
        ExprHandle Row() => PolarsWrapper.ExprCast(
            PolarsWrapper.Col(RowIndexColumn), PolarsWrapper.DataTypeExprFromDataType(int64), strict: true, wrapNumerical: false);

        int ranges = 0;
        foreach (var _ in rows.Ranges)
        {
            if (++ranges > MaxRangeTests) break;
        }
        if (ranges == 0) return PolarsWrapper.Lit(false);
        if (ranges <= MaxRangeTests && rows.Cardinality > 2L * ranges)
        {
            ExprHandle? any = null;
            foreach (var (start, count) in rows.Ranges)
            {
                ExprHandle test = PolarsWrapper.IsBetween(Row(), PolarsWrapper.Lit(start), PolarsWrapper.Lit(start + count - 1), PlClosedInterval.Both);
                any = any is null ? test : PolarsWrapper.Or(any, test);
            }
            return any!;
        }

        using var values = new NativeArray<long>(checked((int)rows.Cardinality));
        Span<long> span = values.AsSpan(0, (int)rows.Cardinality);
        rows.CopyTo(span);
        return PolarsWrapper.IsIn(
            Row(), PolarsWrapper.Implode(PolarsWrapper.Lit(PolarsWrapper.SeriesNew("rows", span)), maintainOrder: false), nullsEqual: false);
    }

    /// <summary>A partition value as a literal; the log keeps it as text. The caller casts it to the column type.</summary>
    private static ExprHandle PartitionLiteral(StructField field, string? value)
    {
        if (value is null) return PolarsWrapper.LitNull();
        // An empty string stands for null except in a string column, where writers differ; follow the protocol: null.
        if (value.Length == 0) return PolarsWrapper.LitNull();

        if (field.Type is PrimitiveType primitive)
        {
            switch (primitive.Name)
            {
                // Days or microseconds: the caller's cast makes them a date or a timestamp, in any year.
                case PrimitiveType.Date when TryTemporalPartition(primitive.Name, value, out long days):
                    return PolarsWrapper.Lit((int)days);
                case PrimitiveType.Timestamp or PrimitiveType.TimestampNtz when TryTemporalPartition(primitive.Name, value, out long micros):
                    return PolarsWrapper.Lit(micros);
                case PrimitiveType.Boolean when bool.TryParse(value, out bool flag):
                    return PolarsWrapper.Lit(flag);
                case PrimitiveType.Date or PrimitiveType.Timestamp or PrimitiveType.TimestampNtz or PrimitiveType.Boolean:
                    throw new DeltaException($"The partition value '{value}' of column '{field.Name}' is not a valid {primitive.Name}.");
            }
        }
        return PolarsWrapper.Lit(value);
    }

    /// <summary>
    /// A date or timestamp partition value as Spark's cast reads it (an instant without a zone in the session time zone,
    /// <see cref="DeltaSession.Zone"/>; a wall time's zone left out), as file skipping reads it: days or microseconds
    /// since 1970-01-01 (UTC); false when Spark reads none. A region zone's offsets before 1973 are .NET's (skipping,
    /// which cannot be sure of them, keeps such files).
    /// </summary>
    private static bool TryTemporalPartition(string type, string value, out long units)
    {
        if (type != PrimitiveType.Date)
            return type == PrimitiveType.Timestamp
                ? SparkDates.TryParseTimestamp(value, DeltaSession.Zone, historicOffsets: true, out units)
                : SparkDates.TryParseTimestampNtz(value, allowZone: true, out units);
        bool read = SparkDates.TryParseDate(value, out int days);
        units = days;
        return read;
    }

    private static readonly int EpochDay = DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
    private static readonly long MinMicros = (DateTime.MinValue - DateTime.UnixEpoch).Ticks / TimeSpan.TicksPerMicrosecond;
    private static readonly long MaxMicros = (DateTime.MaxValue - DateTime.UnixEpoch).Ticks / TimeSpan.TicksPerMicrosecond;

    /// <summary>Whether a column has a field, at some depth, whose physical name differs from its logical one.</summary>
    internal static bool NeedsRenaming(DeltaType type) => type switch
    {
        StructType s => s.Fields.Any(f => f.PhysicalName != f.Name || NeedsRenaming(f.Type)),
        ArrayType a => NeedsRenaming(a.ElementType),
        MapType m => NeedsRenaming(m.KeyType) || NeedsRenaming(m.ValueType),
        _ => false,
    };

    /// <summary>
    /// Gives a column read under physical names (column mapping) the logical names of its struct fields, at every
    /// depth: inside structs, list elements and map entries. Takes ownership of <paramref name="physical"/>.
    /// A struct cast would not do: the engine casts struct fields by name.
    /// </summary>
    private static ExprHandle ToLogical(ExprHandle physical, DeltaType type) => Renamed(physical, type, toPhysical: false);

    /// <summary>
    /// Renames the struct fields of a column, at every depth (inside structs, list elements and map entries), from
    /// their logical names to their physical ones (column mapping) or back. The column must already have the
    /// table's type (fields in its order). Takes ownership of <paramref name="column"/>; null structs stay null.
    /// </summary>
    internal static ExprHandle Renamed(ExprHandle column, DeltaType type, bool toPhysical)
    {
        if (!NeedsRenaming(type)) return column;
        string From(StructField f) => toPhysical ? f.Name : f.PhysicalName;
        string To(StructField f) => toPhysical ? f.PhysicalName : f.Name;
        switch (type)
        {
            case StructType s when !s.Fields.Any(f => NeedsRenaming(f.Type)):
                // Only this level is renamed; the rename keeps null structs null.
                return PolarsWrapper.StructRenameFields(column, [.. s.Fields.Select(To)]);

            case StructType s:
            {
                var fields = new ExprHandle[s.Fields.Count];
                for (int i = 0; i < fields.Length; i++)
                {
                    ExprHandle field = PolarsWrapper.StructFieldByName(PolarsWrapper.CloneExpr(column), [From(s.Fields[i])]);
                    fields[i] = PolarsWrapper.Alias(Renamed(field, s.Fields[i].Type, toPhysical), To(s.Fields[i]));
                }
                // Rebuilt field by field, so a null struct is put back explicitly.
                return PolarsWrapper.IfElse(PolarsWrapper.IsNull(column), PolarsWrapper.LitNull(), PolarsWrapper.AsStruct(fields));
            }

            case ArrayType a:
                return PolarsWrapper.ListEval(column, Renamed(PolarsWrapper.Col(""), a.ElementType, toPhysical));

            case MapType m:
            {
                // Renamed through its entries (key / value structs; the entry names are fixed, their contents may be
                // renamed), then a map again: the entries keep their order, null maps stay null.
                ExprHandle key = PolarsWrapper.Alias(Renamed(PolarsWrapper.StructFieldByName(PolarsWrapper.Col(""), ["key"]), m.KeyType, toPhysical), "key");
                ExprHandle value = PolarsWrapper.Alias(Renamed(PolarsWrapper.StructFieldByName(PolarsWrapper.Col(""), ["value"]), m.ValueType, toPhysical), "value");
                return PolarsWrapper.ListToMap(PolarsWrapper.ListEval(PolarsWrapper.MapEntries(column), PolarsWrapper.AsStruct([key, value])));
            }

            default:
                return column;
        }
    }

    /// <summary>The columns expected in a data file: every non-partition column under its physical name.</summary>
    private static SchemaHandle PhysicalFileSchema(
        StructType schema, HashSet<string> partitionColumns, bool withChangeType = false, IReadOnlyDictionary<string, DeltaType>? oldTypes = null,
        string[]? int64Columns = null)
    {
        SchemaHandle handle = PolarsWrapper.SchemaCreate();
        if (withChangeType)
        {
            using DataTypeHandle text = PolarsWrapper.NewPrimitiveType((int)PlDataType.String);
            PolarsWrapper.SchemaAddField(handle, ChangeTypeColumn, text);
        }
        foreach (StructField field in schema.Fields)
        {
            if (partitionColumns.Contains(field.Name)) continue;
            using DataTypeHandle type = oldTypes is not null && oldTypes.TryGetValue(field.PhysicalName, out DeltaType? old)
                ? ToEngineType(old, physicalNames: true)
                : ToEngineType(field.Type, physicalNames: true);
            PolarsWrapper.SchemaAddField(handle, field.PhysicalName, type);
        }
        foreach (string name in int64Columns ?? [])
        {
            using DataTypeHandle int64 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64);
            PolarsWrapper.SchemaAddField(handle, name, int64);
        }
        return handle;
    }

    private static SchemaHandle LogicalSchema(StructType schema, bool withChangeColumns = false)
    {
        SchemaHandle handle = PolarsWrapper.SchemaCreate();
        foreach (StructField field in schema.Fields)
        {
            using DataTypeHandle type = ToEngineType(field.Type, physicalNames: false);
            PolarsWrapper.SchemaAddField(handle, field.Name, type);
        }
        if (withChangeColumns)
        {
            using DataTypeHandle text = PolarsWrapper.NewPrimitiveType((int)PlDataType.String);
            using DataTypeHandle int64 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64);
            using DataTypeHandle timestamp = PolarsWrapper.NewDateTimeType((byte)PlTimeUnit.Microseconds, "UTC");
            PolarsWrapper.SchemaAddField(handle, ChangeTypeColumn, text);
            PolarsWrapper.SchemaAddField(handle, CommitVersionColumn, int64);
            PolarsWrapper.SchemaAddField(handle, CommitTimestampColumn, timestamp);
        }
        return handle;
    }

    /// <summary>
    /// A column strictly cast to the engine type of a table type (an older file's values, or data written). The engine
    /// casts a map's values but never its keys, so a type holding maps is cast through their entries (lists of key /
    /// value structs), then made maps again.
    /// </summary>
    internal static ExprHandle CastTo(ExprHandle column, DeltaType type, bool physicalNames)
    {
        using DataTypeHandle target = ToEngineType(type, physicalNames);
        if (HasMap(type))
        {
            using DataTypeHandle entries = ToEngineType(type, physicalNames, mapsAsEntries: true);
            column = PolarsWrapper.ExprCast(column, PolarsWrapper.DataTypeExprFromDataType(entries), strict: true, wrapNumerical: false);
        }
        return PolarsWrapper.ExprCast(column, PolarsWrapper.DataTypeExprFromDataType(target), strict: true, wrapNumerical: false);

        static bool HasMap(DeltaType t) => t switch
        {
            MapType => true,
            ArrayType a => HasMap(a.ElementType),
            StructType s => s.Fields.Any(f => HasMap(f.Type)),
            _ => false,
        };
    }

    /// <summary>The engine type a table column is read as (logical field names).</summary>
    internal static DataTypeHandle EngineType(DeltaType type) => ToEngineType(type, physicalNames: false);

    /// <summary>The engine type a table column is read as (logical field names); with <paramref name="variantAsJson"/> variants are strings.</summary>
    internal static DataTypeHandle EngineType(DeltaType type, bool variantAsJson) => ToEngineType(type, physicalNames: false, variantAsJson);

    /// <summary>The field names of a variant column's struct, in the order the Parquet Variant encoding stores them.</summary>
    internal static readonly string[] VariantFields = ["value", "metadata"];

    /// <summary>
    /// A variant column is read as it is stored (the Parquet Variant encoding): a struct of its value and metadata
    /// binaries. <c>variantAsJson</c> decodes it.
    /// </summary>
    private static DataTypeHandle VariantType()
    {
        using DataTypeHandle value = PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary);
        using DataTypeHandle metadata = PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary);
        return PolarsWrapper.NewStructType(VariantFields, [value, metadata]);
    }

    /// <summary>
    /// The engine type of a Delta type (timestamps in microseconds); with <paramref name="mapsAsEntries"/>, maps as
    /// their entries: lists of key / value structs.
    /// </summary>
    private static DataTypeHandle ToEngineType(DeltaType type, bool physicalNames, bool variantAsJson = false, bool mapsAsEntries = false)
    {
        switch (type)
        {
            case PrimitiveType p:
                return p.Name switch
                {
                    PrimitiveType.String => PolarsWrapper.NewPrimitiveType((int)PlDataType.String),
                    PrimitiveType.Long => PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64),
                    PrimitiveType.Integer => PolarsWrapper.NewPrimitiveType((int)PlDataType.Int32),
                    PrimitiveType.Short => PolarsWrapper.NewPrimitiveType((int)PlDataType.Int16),
                    PrimitiveType.Byte => PolarsWrapper.NewPrimitiveType((int)PlDataType.Int8),
                    PrimitiveType.Float => PolarsWrapper.NewPrimitiveType((int)PlDataType.Float32),
                    PrimitiveType.Double => PolarsWrapper.NewPrimitiveType((int)PlDataType.Float64),
                    PrimitiveType.Boolean => PolarsWrapper.NewPrimitiveType((int)PlDataType.Boolean),
                    PrimitiveType.Binary => PolarsWrapper.NewPrimitiveType((int)PlDataType.Binary),
                    PrimitiveType.Date => PolarsWrapper.NewPrimitiveType((int)PlDataType.Date),
                    PrimitiveType.Timestamp => PolarsWrapper.NewDateTimeType((byte)PlTimeUnit.Microseconds, "UTC"),
                    PrimitiveType.TimestampNtz => PolarsWrapper.NewDateTimeType((byte)PlTimeUnit.Microseconds, null),
                    PrimitiveType.Variant => variantAsJson ? PolarsWrapper.NewPrimitiveType((int)PlDataType.String) : VariantType(),
                    _ => throw new DeltaProtocolException($"The Delta type '{p.Name}' cannot be read yet."),
                };

            case DecimalType d:
                return PolarsWrapper.NewDecimalType(d.Precision, d.Scale);

            case ArrayType a:
            {
                using DataTypeHandle element = ToEngineType(a.ElementType, physicalNames, variantAsJson, mapsAsEntries);
                return PolarsWrapper.NewListType(element);
            }

            case MapType m:
            {
                using DataTypeHandle key = ToEngineType(m.KeyType, physicalNames, variantAsJson, mapsAsEntries);
                using DataTypeHandle value = ToEngineType(m.ValueType, physicalNames, variantAsJson, mapsAsEntries);
                if (!mapsAsEntries) return PolarsWrapper.NewMapType(key, value);
                using DataTypeHandle entry = PolarsWrapper.NewStructType(["key", "value"], [PolarsWrapper.CloneHandle(key), PolarsWrapper.CloneHandle(value)]);
                return PolarsWrapper.NewListType(entry);
            }

            case StructType s:
            {
                var names = new string[s.Fields.Count];
                var types = new DataTypeHandle[s.Fields.Count];
                try
                {
                    for (int i = 0; i < names.Length; i++)
                    {
                        names[i] = physicalNames ? s.Fields[i].PhysicalName : s.Fields[i].Name;
                        types[i] = ToEngineType(s.Fields[i].Type, physicalNames, variantAsJson, mapsAsEntries);
                    }
                    return PolarsWrapper.NewStructType(names, types);
                }
                finally
                {
                    foreach (DataTypeHandle? t in types) t?.Dispose();
                }
            }

            default:
                throw new DeltaProtocolException($"The Delta type '{type}' cannot be read yet.");
        }
    }
}
