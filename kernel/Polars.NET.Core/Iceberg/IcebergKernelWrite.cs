using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Files.Avro;
using Kaminari.Seseragi.Files;
using Apache.Arrow;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Maintenance;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Transforms;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Merging;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Iceberg;

/// <summary>What a write does with a table that is there already (one that is not is created).</summary>
public enum IcebergKernelWriteMode
{
    /// <summary>Adds the rows to the table.</summary>
    Append,
    /// <summary>Replaces the table's rows (or those <c>overwriteWhere</c> matches).</summary>
    Overwrite,
    /// <summary>Replaces the partitions the rows fall into.</summary>
    OverwritePartitions,
    /// <summary>Refuses to write.</summary>
    ErrorIfExists,
    /// <summary>Writes nothing.</summary>
    Ignore,
}

/// <summary>
/// Writes Apache Iceberg tables at a path (as Iceberg's Hadoop catalog keeps them: <c>metadata/vN.metadata.json</c>
/// and <c>version-hint.text</c>) with Polars.NET's own Iceberg kernel, format versions 2 and 3.
/// </summary>
public static class IcebergKernelWrite
{
    /// <summary>The properties Iceberg keeps for itself (they describe the metadata, not settings of the table).</summary>
    private static readonly string[] Reserved =
    [
        "uuid", "snapshot-count", "current-snapshot-id", "current-snapshot-summary", "current-snapshot-timestamp-ms", "current-schema",
        "default-partition-spec", "default-sort-order",
    ];

    /// <summary>Creates an empty table of format version 2 (3 with the property <c>format-version</c> 3).</summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="schema">Its columns (every one optional, as Iceberg reads Polars' columns).</param>
    /// <param name="partitionColumns">The partition fields' source columns (dotted for a struct's field); null for none.</param>
    /// <param name="partitionTransforms">Their transforms, as the spec writes them (<c>bucket[16]</c>).</param>
    /// <param name="partitionNames">Their names.</param>
    /// <param name="sortOrder">Its sort order's fields, in order; null or none: unsorted.</param>
    /// <param name="properties">Table properties; <c>format-version</c> 2 (the default) or 3.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="IcebergException">A table exists there, a column's type has no Iceberg type this writer writes,
    /// the partitioning or sort order is not valid, or a property is reserved.</exception>
    public static void CreateTable(
        string location, SchemaHandle schema, string[]? partitionColumns, string[]? partitionTransforms, string[]? partitionNames,
        IReadOnlyList<IcebergKernelSortField>? sortOrder, IReadOnlyDictionary<string, string>? properties, CloudArgs? cloud) =>
        DualMode.Sync(CreateTableAsync(location, schema, partitionColumns, partitionTransforms, partitionNames, sortOrder, properties, cloud, async: false, default));

    /// <inheritdoc cref="CreateTable"/>
    /// <param name="async">Whether the table's metadata is written asynchronously.</param>
    /// <param name="cancellationToken">Cancels the creation until its metadata is committed.</param>
    public static async ValueTask CreateTableAsync(
        string location, SchemaHandle schema, string[]? partitionColumns, string[]? partitionTransforms, string[]? partitionNames,
        IReadOnlyList<IcebergKernelSortField>? sortOrder, IReadOnlyDictionary<string, string>? properties, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(location);
        ArgumentNullException.ThrowIfNull(schema);
        (IcebergSchema table, int lastColumnId) = NewTables.AssignIds(IcebergWriteColumns.Columns(schema));
        FormatVersionTypes.Check(table.Struct, NewFormatVersion(properties), $"at {location}");
        PartitionSpec spec = NewTables.Spec(table, Partitioning(partitionColumns, partitionTransforms, partitionNames));
        SortOrder order = NewSortOrder(table, sortOrder, $"The table at {location} was not created: ");
        Dictionary<string, string> settings = NewProperties(properties);

        using IcebergTableFiles t = await OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
        await PathTables.CreateAsync(t.Store, new NewTableMetadata(Guid.NewGuid().ToString(), t.Root, table, lastColumnId, spec, order, settings,
            DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), NewFormatVersion(properties)), location, async, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes rows to the table at a path (format version 2 or 3), creating it from the rows' columns (and
    /// <paramref name="partitionColumns"/>, <paramref name="properties"/>) when there is none: made by the commit of the
    /// rows (its first metadata file holds their snapshot, as Spark's CREATE TABLE AS SELECT makes one), so that a write
    /// that fails or is cancelled leaves no table. The rows are aligned to the
    /// table's columns by name: a column the rows lack is null (refused for a required one), one the table lacks is
    /// refused, and each is cast to its column's type where no value can change (int to long, float to double, a wider
    /// decimal); other types are refused. The data files are written by the managed Parquet writer (field ids, the
    /// table's compression, cut at <c>write.target-file-size-bytes</c>), their metrics read from their footers, and the
    /// files committed as one snapshot: appended, replacing every row (<see cref="IcebergKernelWriteMode.Overwrite"/>),
    /// the rows <paramref name="overwriteWhere"/> matches (the rows written must match it too), or the partitions the
    /// rows fall into (<see cref="IcebergKernelWriteMode.OverwritePartitions"/>; the table's current partitioning).
    /// </summary>
    /// <param name="rows">The rows (consumed).</param>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="mode">What to do with a table that is there.</param>
    /// <param name="overwriteWhere">With <see cref="IcebergKernelWriteMode.Overwrite"/>, the rows replaced (a row for which
    /// it is null is kept); null replaces every row. Consumed.</param>
    /// <param name="partitionColumns">A new table's partition fields' source columns; must be the table's when it is there.</param>
    /// <param name="partitionTransforms">Their transforms.</param>
    /// <param name="partitionNames">Their names.</param>
    /// <param name="properties">A new table's properties; refused when the table is there.</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="ArgumentException"><paramref name="overwriteWhere"/> is given with another mode than Overwrite.</exception>
    /// <exception cref="IcebergException">The table is there (with <see cref="IcebergKernelWriteMode.ErrorIfExists"/>), is
    /// not one this writer writes (another format version, a catalog's), the rows do not fit its columns (or do not
    /// match <paramref name="overwriteWhere"/>), or the commit failed.</exception>
    public static void Write(
        LazyFrameHandle rows, string location, IcebergKernelWriteMode mode, ExprHandle? overwriteWhere, string[]? partitionColumns,
        string[]? partitionTransforms, string[]? partitionNames, IReadOnlyDictionary<string, string>? properties, bool canEvolve, CloudArgs? cloud,
        string? branch = null, string? wapId = null) =>
        DualMode.Sync(WriteAsync(rows, location, mode, overwriteWhere, partitionColumns, partitionTransforms, partitionNames, properties, canEvolve, cloud,
            async: false, default, branch, wapId));

    /// <inheritdoc cref="Write"/>
    /// <param name="async">Whether to run asynchronously: metadata read and the commit awaited, the engine's streaming of
    /// the files run on a thread of its own (<see cref="EngineWork"/>). False: all on the calling thread.</param>
    /// <param name="cancellationToken">Cancels the write until its commit is sent (the files written are then deleted); a
    /// commit sent is not cancelled.</param>
    /// <param name="branch">The branch written to (null: <c>main</c>); one other than <c>main</c> exists already (a table is
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    /// made on <c>main</c>).</param>
    public static async ValueTask WriteAsync(
        LazyFrameHandle rows, string location, IcebergKernelWriteMode mode, ExprHandle? overwriteWhere, string[]? partitionColumns,
        string[]? partitionTransforms, string[]? partitionNames, IReadOnlyDictionary<string, string>? properties, bool canEvolve, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken, string? branch = null, string? wapId = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        LazyFrameHandle? owned = rows;
        try
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(location);
            if (overwriteWhere is not null && mode != IcebergKernelWriteMode.Overwrite)
                throw new ArgumentException($"overwriteWhere replaces rows: it is given with the save mode Overwrite, not {mode}.", nameof(overwriteWhere));
            NewPartitionField[] partitioning = Partitioning(partitionColumns, partitionTransforms, partitionNames);
            string to = Branch(branch);
            CheckWapId(wapId);
            using IcebergTableFiles t = await OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
            {
                PathTable? table = await PathTables.LoadAsync(t.Store, t.Root, async, cancellationToken).ConfigureAwait(false);
                try
                {
                    bool created = table is null;
                    if (table is not null)
                    {
                        if (mode == IcebergKernelWriteMode.ErrorIfExists) throw new IcebergException($"An Iceberg table exists at {location} already.");
                        if (mode == IcebergKernelWriteMode.Ignore) return;
                        CheckDefinition(table.Metadata, partitioning, properties, location);
                        SnapshotProducer.Head(table.Metadata, to, $"at {location}"); // a missing branch, or a tag, refused before rows are written
                        if (wapId is not null) Kaminari.Seseragi.Lakehouse.Iceberg.Writing.Wap.CheckNew(table.Metadata, wapId, $"at {location}");
                    }
                    else
                    {
                        if (to != "main")
                            throw new IcebergException($"No Iceberg table is at {location}: a table is made on its main branch. Write the table, make the branch "
                                                       + $"'{to}' (Iceberg.CreateBranch), then write to it.");
                        NewTableMetadata made;
                        using (SchemaHandle schema = PolarsWrapper.GetLazySchema(rows))
                        {
                            (IcebergSchema columns, int lastColumnId) = NewTables.AssignIds(IcebergWriteColumns.Columns(schema));
                            FormatVersionTypes.Check(columns.Struct, NewFormatVersion(properties), $"at {location}");
                            made = new NewTableMetadata(Guid.NewGuid().ToString(), t.Root, columns, lastColumnId, NewTables.Spec(columns, partitioning),
                                new SortOrder(0, []), NewProperties(properties), DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), NewFormatVersion(properties));
                        }
                        // Staged, made by the commit of the rows (as Spark's CREATE TABLE AS SELECT makes one): a write that
                        // fails leaves no table.
                        table = await PathTables.StageAsync(t.Store, made, location, async, cancellationToken).ConfigureAwait(false);
                    }
                    owned = null;
                    using var target = new PathTarget(t.Store, table, t.Root);
                    await CommitAsync(t, target, rows, created ? IcebergKernelWriteMode.Append : mode, overwriteWhere, canEvolve && !created, async, cancellationToken, to, wapId)
                        .ConfigureAwait(false);
                    if (target.Staged)
                    {
                        // No rows: the table is made empty, unless the write was cancelled before.
                        cancellationToken.ThrowIfCancellationRequested();
                        await target.CommitCreateAsync(async).ConfigureAwait(false);
                    }
                }
                finally
                {
                    table?.Dispose();
                }
            }
        }
        finally
        {
            owned?.Dispose();
            overwriteWhere?.Dispose();
        }
    }

    /// <summary>
    /// Deletes the rows of the table at a path that <paramref name="predicate"/> matches (a row for which it is null is
    /// kept), as one snapshot, the way the table's <c>write.delete.mode</c> says: copy-on-write (the default), a data
    /// file whose every row matches removed, one holding some written again without them (<c>delete</c>, or
    /// <c>overwrite</c> when a file was written again); merge-on-read, the rows written to position delete files
    /// (<c>delete</c>; see <see cref="IcebergMergeOnRead.Delete"/>). When no row matches, nothing is committed.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="predicate">The rows to delete, over the table's columns (consumed).</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">The table is not one this writer writes, or the commit failed.</exception>
    public static void Delete(string location, ExprHandle predicate, CloudArgs? cloud, string? branch = null, string? wapId = null) =>
        DualMode.Sync(DeleteAsync(location, predicate, cloud, async: false, default, branch, wapId));

    /// <inheritdoc cref="Delete"/>
    /// <param name="async">Whether to run asynchronously (the engine's part on a thread of its own: <see cref="EngineWork"/>).</param>
    /// <param name="cancellationToken">Cancels the delete until its commit is sent (the files written are then deleted).</param>
    /// <param name="branch">The branch whose rows are deleted (null: <c>main</c>).</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    public static async ValueTask DeleteAsync(string location, ExprHandle predicate, CloudArgs? cloud, bool async, CancellationToken cancellationToken,
        string? branch = null, string? wapId = null)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        try
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(location);
            using IcebergTableFiles t = await OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
            using PathTable table = await LoadAsync(t, location, async, cancellationToken).ConfigureAwait(false);
            using var target = new PathTarget(t.Store, table, t.Root);
            await IcebergRowLevel.DeleteAsync(t, target, predicate, async, cancellationToken, Branch(branch), StagedUnder(target, wapId)).ConfigureAwait(false);
        }
        finally
        {
            predicate.Dispose();
        }
    }

    /// <summary>
    /// Updates the rows of the table at a path that <paramref name="predicate"/> matches (null: every row; a row for
    /// which it is null is kept), setting each column of <paramref name="columns"/> to its value of
    /// <paramref name="values"/> (over the row before the update, cast to the column's type), as one snapshot, the way
    /// the table's <c>write.update.mode</c> says (see <see cref="IcebergUpdate"/>). When no row matches, nothing is committed.
    /// </summary>
    /// <param name="location">The table's directory (a local path or a cloud URL).</param>
    /// <param name="predicate">The rows to update (consumed); null for every row.</param>
    /// <param name="columns">The columns set.</param>
    /// <param name="values">Their values (consumed).</param>
    /// <param name="cloud">Cloud settings for a cloud URL; null for a local table.</param>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">The table is not one this writer writes, a column set is not the table's, or
    /// the commit failed.</exception>
    public static void Update(string location, ExprHandle? predicate, string[] columns, ExprHandle[] values, CloudArgs? cloud, string? branch = null,
        string? wapId = null) =>
        DualMode.Sync(UpdateAsync(location, predicate, columns, values, cloud, async: false, default, branch, wapId));

    /// <inheritdoc cref="Update"/>
    /// <param name="async">Whether to run asynchronously (the engine's part on a thread of its own: <see cref="EngineWork"/>).</param>
    /// <param name="cancellationToken">Cancels the update until its commit is sent (the files written are then deleted).</param>
    /// <param name="branch">The branch whose rows are updated (null: <c>main</c>).</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    public static async ValueTask UpdateAsync(string location, ExprHandle? predicate, string[] columns, ExprHandle[] values, CloudArgs? cloud, bool async,
        CancellationToken cancellationToken, string? branch = null, string? wapId = null)
    {
        List<MergeAssignment> set = Assignments(columns, values);
        ExprHandle matches = predicate ?? PolarsWrapper.Lit(true);
        try
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(location);
            using IcebergTableFiles t = await OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
            using PathTable table = await LoadAsync(t, location, async, cancellationToken).ConfigureAwait(false);
            using var target = new PathTarget(t.Store, table, t.Root);
            await IcebergUpdate.UpdateAsync(t, target, matches, set, async, cancellationToken, Branch(branch), StagedUnder(target, wapId)).ConfigureAwait(false);
        }
        finally
        {
            matches.Dispose();
            foreach (MergeAssignment a in set) a.Value.Dispose();
        }
    }

    /// <summary>
    /// Merges <paramref name="source"/> (consumed) into the table at a path by <paramref name="keys"/>, with
    /// <paramref name="clauses"/> (consumed; none: update matched rows to the source's and insert the others), as one
    /// snapshot the way the table's <c>write.merge.mode</c> says (see <see cref="IcebergMerge"/>). When the merge changes
    /// nothing, nothing is committed.
    /// </summary>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    /// <exception cref="IcebergException">The table is not one this writer writes, the merge is not valid for it, a
    /// table row is matched by more than one source row with an update of matched rows, or the commit failed.</exception>
    /// <returns>The rows the clauses took, by kind.</returns>
    internal static MergeRowCounts Merge(string location, LazyFrameHandle source, string[] keys, IReadOnlyList<MergeClause> clauses, bool canEvolve, CloudArgs? cloud,
        string? branch = null, string? wapId = null) =>
        DualMode.Sync(MergeAsync(location, source, keys, clauses, canEvolve, cloud, async: false, default, branch, wapId));

    /// <inheritdoc cref="Merge"/>
    /// <param name="async">Whether to run asynchronously (the engine's part on a thread of its own: <see cref="EngineWork"/>).</param>
    /// <param name="cancellationToken">Cancels the merge until its commit is sent (the files written are then deleted).</param>
    /// <param name="canEvolve">Whether a clause of whole rows evolves the table's schema (see <see cref="IcebergMerge.MergeAsync"/>).</param>
    /// <param name="branch">The branch merged into (null: <c>main</c>).</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    internal static async ValueTask<MergeRowCounts> MergeAsync(string location, LazyFrameHandle source, string[] keys, IReadOnlyList<MergeClause> clauses, bool canEvolve,
        CloudArgs? cloud, bool async, CancellationToken cancellationToken, string? branch = null, string? wapId = null)
    {
        ArgumentNullException.ThrowIfNull(source);
        IReadOnlyList<MergeClause> used = clauses.Count == 0 ? Upsert() : clauses;
        try
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(location);
            ArgumentNullException.ThrowIfNull(keys);
            using IcebergTableFiles t = await OpenAsync(location, cloud, async, cancellationToken).ConfigureAwait(false);
            using PathTable table = await LoadAsync(t, location, async, cancellationToken).ConfigureAwait(false);
            using var target = new PathTarget(t.Store, table, t.Root);
            using DataFrameHandle rows = await CollectSourceAsync(source, async, cancellationToken).ConfigureAwait(false);
            source = null!;
            return await IcebergMerge.MergeAsync(t, target, rows, keys, used, canEvolve, async, cancellationToken, Branch(branch), StagedUnder(target, wapId)).ConfigureAwait(false);
        }
        finally
        {
            source?.Dispose();
            foreach (MergeClause clause in used) clause.Dispose();
            if (!ReferenceEquals(used, clauses)) foreach (MergeClause clause in clauses) clause.Dispose();
        }
    }

    /// <summary>The table at a path, loaded.</summary>
    /// <exception cref="IcebergTableNotFoundException">No Iceberg table is there.</exception>
    private static async ValueTask<PathTable> LoadAsync(IcebergTableFiles t, string location, bool async, CancellationToken cancellationToken) =>
        await PathTables.LoadAsync(t.Store, t.Root, async, cancellationToken).ConfigureAwait(false)
        ?? throw new IcebergTableNotFoundException($"No Iceberg table is at {location}.");

    /// <summary>A merge's source (consumed) collected by the engine (<see cref="EngineWork"/>).</summary>
    internal static ValueTask<DataFrameHandle> CollectSourceAsync(LazyFrameHandle source, bool async, CancellationToken cancellationToken) =>
        EngineWork.RunAsync(_ => PolarsWrapper.LazyCollect(source, PlEngine.Auto), async, cancellationToken);

    /// <summary>The clauses of a merge given none: matched rows updated to the source's, the others inserted.</summary>
    internal static IReadOnlyList<MergeClause> Upsert() =>
        [new(MergeClauseKind.MatchedUpdate, PolarsWrapper.Lit(true)), new(MergeClauseKind.NotMatchedInsert, PolarsWrapper.Lit(true))];

    /// <summary>Columns and their values (consumed) as assignments.</summary>
    /// <exception cref="ArgumentException">They differ in number (the values are disposed).</exception>
    internal static List<MergeAssignment> Assignments(string[] columns, ExprHandle[] values)
    {
        ArgumentNullException.ThrowIfNull(columns);
        ArgumentNullException.ThrowIfNull(values);
        if (columns.Length != values.Length)
        {
            foreach (ExprHandle value in values) value?.Dispose();
            throw new ArgumentException("Every column set needs its value.", nameof(values));
        }
        return [.. columns.Zip(values, static (c, v) => new MergeAssignment(c, v))];
    }

    /// <summary>
    /// Writes <paramref name="rows"/> (consumed) to the table <paramref name="target"/> holds and commits them as
    /// <paramref name="mode"/> says (Append, ErrorIfExists and Ignore append: the table's existence was dealt with);
    /// <paramref name="overwriteWhere"/> not consumed. The data files written are removed when the commit fails, unless
    /// whether it took is not known.
    /// </summary>
    internal static async ValueTask CommitAsync(IcebergTableFiles t, ICommitTarget target, LazyFrameHandle rows, IcebergKernelWriteMode mode,
        ExprHandle? overwriteWhere, bool canEvolve, bool async, CancellationToken cancellationToken, string branch = "main", string? wapId = null)
    {
        TableMetadata m = target.Metadata;
        List<ContentFile> files;
        List<TableEdit> edits = [];
        TableChange? evolution;
        try
        {
            // Rows of another shape evolve the schema first (committed with the snapshot): the files are written by the new one.
            if (canEvolve) edits = Evolution(m, rows, target.Name);
            evolution = edits.Count == 0 ? null : TableEditor.Apply(m, edits, target.Name);
            TableMetadata written = evolution?.WithSchema(m) ?? m;
            files = await EngineWork.RunAsync(
                token => WriteDataFiles(t, written, rows, overwriteWhere is null ? null : PolarsWrapper.CloneExpr(overwriteWhere), token), async, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            rows.Dispose(); // consumed by the write; released here when it was cancelled before it began
        }
        try
        {
            TableLocations locations = TableLocations.Of(m);
            IWritableFileSystem store = await t.FilesAsync(locations, async, cancellationToken).ConfigureAwait(false);
            if (mode is IcebergKernelWriteMode.Append or IcebergKernelWriteMode.ErrorIfExists or IcebergKernelWriteMode.Ignore)
            {
                if (files.Count > 0)
                    await new AppendFiles(files) { SchemaChange = evolution, Branch = branch, WapId = wapId }.CommitAsync(target, store, locations, async, cancellationToken).ConfigureAwait(false);
                else if (edits.Count > 0) await Kaminari.Seseragi.Lakehouse.Iceberg.Evolution.AlterTable.RunAsync(target, edits, null, async, cancellationToken).ConfigureAwait(false); // no rows: the schema alone
            }
            else if (overwriteWhere is not null)
            {
                await IcebergCopyOnWrite.ReplaceRowsAsync(t, target, overwriteWhere, files, overwrite: true, async, cancellationToken, evolution, branch, wapId).ConfigureAwait(false);
            }
            else if (mode == IcebergKernelWriteMode.Overwrite)
            {
                await new OverwriteFiles { Added = files, RemovesEveryFile = true, RowFilter = RowFilter.Everything, SchemaChange = evolution, Branch = branch, WapId = wapId }
                    .CommitAsync(target, store, locations, async, cancellationToken).ConfigureAwait(false);
            }
            else if (files.Count > 0)
            {
                await new ReplacePartitions(files, m.Spec(m.DefaultSpecId)) { SchemaChange = evolution, Branch = branch, WapId = wapId }.CommitAsync(target, store, locations, async, cancellationToken)
                    .ConfigureAwait(false);
            }
            else if (edits.Count > 0)
            {
                await Kaminari.Seseragi.Lakehouse.Iceberg.Evolution.AlterTable.RunAsync(target, edits, null, async, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception e) when (e is not IcebergCommitStateUnknownException)
        {
            await DeleteDataFilesAsync(t, m, files, async).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// The schema edits rows of another shape make (<see cref="WriteEvolution"/>: columns added, types widened), to commit
    /// with their snapshot; none when the table takes them as it is.
    /// </summary>
    internal static List<TableEdit> Evolution(TableMetadata m, LazyFrameHandle rows, string table)
    {
        IcebergStruct data;
        using (SchemaHandle schema = PolarsWrapper.GetLazySchema(rows)) data = IcebergWriteColumns.Columns(schema);
        return WriteEvolution.Edits(m.CurrentSchema, data, table);
    }

    /// <summary>Refuses a definition given for a table that is there and differs from its own.</summary>
    internal static void CheckDefinition(TableMetadata m, NewPartitionField[] partitioning, IReadOnlyDictionary<string, string>? properties, string location)
    {
        if (properties is { Count: > 0 })
            throw new IcebergException($"Table properties are set when a table is created; the table at {location} is there already.");
        if (partitioning.Length == 0) return;
        PartitionSpec asked = NewTables.Spec(m.CurrentSchema, partitioning);
        PartitionSpec own = m.Spec(m.DefaultSpecId);
        bool same = asked.Fields.Count == own.Fields.Count && asked.Fields.Zip(own.Fields).All(static p =>
            p.First.SourceIds.SequenceEqual(p.Second.SourceIds) && p.First.Transform.Kind == p.Second.Transform.Kind
            && p.First.Transform.Parameter == p.Second.Transform.Parameter && p.First.Name == p.Second.Name);
        if (!same)
            throw new IcebergException($"The table at {location} is partitioned by [{string.Join(", ", own.Fields.Select(f => f.Transform.Text + " " + f.Name))}], "
                                       + "not as the write asks; leave the partitioning out to write into the table as it is.");
    }

    /// <summary>
    /// Writes the rows' data files for the table (aligned to its columns, partitioned by its current spec, sorted by its
    /// order: see <see cref="IcebergSortKeys"/>), their
    /// metrics read from their footers; the files written are removed when this throws. With
    /// <paramref name="mustMatch"/> (consumed), a row it does not match (false or null) is refused.
    /// </summary>
    /// <param name="rows">The rows (consumed).</param>
    /// <param name="cancellationToken">Seen between the engine's batches: the engine stops and the files written are removed.</param>
    /// <param name="fileSize">The size a file closes at; null for the table's target size (<c>write.target-file-size-bytes</c>).</param>
    /// <param name="lineage">Whether the rows are written again with their row lineage (moved rows of a table that keeps it,
    /// <see cref="IcebergRowLineage"/>): the two lineage columns after the table's (null where the rows lack them).</param>
    /// <param name="zOrder">The columns to Z-order the rows by instead of the table's order (the files then record none); null
    /// for the table's order.</param>
    internal static List<ContentFile> WriteDataFiles(IcebergTableFiles t, TableMetadata m, LazyFrameHandle rows, ExprHandle? mustMatch,
        CancellationToken cancellationToken = default, ulong? fileSize = null, bool lineage = false, IReadOnlyList<ZOrderColumn>? zOrder = null)
    {
        string location = t.Location;
        TableLocations locations = TableLocations.Of(m);
        IWritableFileSystem store = t.Files(locations);
        // Each file's location, by its path in the store (paths are named one at a time).
        Dictionary<string, string> locationOf = new(StringComparer.Ordinal);
        IcebergSchema schema = lineage && IcebergRowLineage.Kept(m) ? Kaminari.Seseragi.Lakehouse.Iceberg.Scan.RowLineage.WithColumns(m.CurrentSchema) : m.CurrentSchema;
        // The columns the files hold (unknown ones are left out of data files); the rows are aligned to them below.
        IcebergSchema written = IcebergWriteColumns.Written(schema);
        foreach (IcebergField field in written.Fields) IcebergGeo.CheckWritable(field.Type, field.Name);
        PartitionSpec spec = m.Spec(m.DefaultSpecId);
        int trailing = mustMatch is null ? 0 : 1;
        LazyFrameHandle shaped;
        bool[] reshaped;
        try
        {
            shaped = IcebergWriteColumns.Aligned(rows, schema, location, out reshaped);
            // The rows' match, as a last column that is checked, not written.
            if (mustMatch is not null)
            {
                ExprHandle check = mustMatch;
                mustMatch = null;
                shaped = PolarsWrapper.LazyWithColumns(shaped, [PolarsWrapper.Alias(PolarsWrapper.FillNull(check, PolarsWrapper.Lit(false)), MatchColumn)]);
            }
        }
        finally
        {
            mustMatch?.Dispose();
        }
        // Sorted by the table's order (when it has one this writer applies), as Spark's writes sort; or along a Z-order curve.
        int sortOrderId;
        try
        {
            (shaped, sortOrderId) = zOrder is null ? IcebergSortKeys.Sorted(shaped, m) : (IcebergSortKeys.ZOrdered(shaped, zOrder), 0);
        }
        catch
        {
            shaped.Dispose();
            throw;
        }
        Action<RecordBatch>? inspect = trailing == 1 ? chunk => CheckMatched(chunk, location) : null;
        KernelWriteOptions options = IcebergWriteSettings.WriteOptions(m.Properties);
        string writeId = Guid.NewGuid().ToString();
        // The table's data file format (write.format.default): Parquet, or Avro or ORC as Iceberg's Java library writes them.
        TableFileFormat fileFormat = IcebergWriteSettings.DataFormat(m.Properties, $"The table at {location}");
        DatasetFileFormat? format = fileFormat switch
        {
            TableFileFormat.Avro => IcebergWriteSettings.AvroFormat(written, m.Properties),
            TableFileFormat.Orc => IcebergWriteSettings.OrcFormat(written, m.Properties),
            _ => null,
        };
        string extension = fileFormat switch
        {
            TableFileFormat.Avro => ".avro",
            TableFileFormat.Orc => ".orc",
            _ => ".parquet",
        };
        // Each file's partition values, by its path (paths are named one at a time).
        Dictionary<string, object?[]> partitionOf = new(StringComparer.Ordinal);
        Func<RecordBatch, ManagedSink.ReshapedBatch>? reshape = IcebergWriteColumns.Reshaper(written, reshaped, location);
        ManagedSink.SinkResult sunk;
        try
        {
            if (spec.Fields.Count == 0)
            {
                sunk = ManagedSink.Sink<object?>(store, shaped, [], false, exported => IcebergWriteColumns.WriterSchema(exported, written),
                    static _ => null, (_, index) => Named(null, $"{index:D5}-0-{writeId}-00001{extension}"), options, fileSize ?? IcebergWriteSettings.TargetFileSize(m.Properties), inspect, trailing,
                    format, cancellationToken, reshape);
            }
            else
            {
                var keys = new PartitionKeys(spec, written);
                sunk = ManagedSink.SinkKeyed(store, shaped, keys.Count, keys.Compute, row => keys.Values(row.Keys, row.Row),
                    exported => IcebergWriteColumns.WriterSchema(exported, written), PathFor, options, fileSize ?? IcebergWriteSettings.TargetFileSize(m.Properties), inspect, trailing, format,
                    cancellationToken, reshape);

                string PathFor(object?[] values, long index)
                {
                    string relative = Named(keys.PathOf(values), $"{index:D5}-0-{writeId}-00001{extension}");
                    partitionOf[relative] = values;
                    return relative;
                }
            }
        }
        catch (Kaminari.Seseragi.Files.Orc.OrcValueException e)
        {
            // A value the table's ORC data files cannot hold as given: the table's error, the column and value named.
            throw new IcebergException($"A row cannot be written to an ORC data file of the table at {location}: {e.Message}", e);
        }
        List<ContentFile> files = [];
        try
        {
            var config = new MetricsConfig(written, m.Properties);
            foreach (ManagedSink.Written file in sunk.Files)
            {
                object?[] partition = partitionOf.GetValueOrDefault(file.Relative) ?? [];
                ContentFile made = file switch
                {
                    { Footer: { } footer } => DataFileMetrics.Of(locationOf[file.Relative], file.Size, footer.Metadata.Thrift!, written, config, partition, spec.SpecId, footer.Exact),
                    { Orc: { } orc } => OrcDataFiles.Of(locationOf[file.Relative], file.Size, orc, written, config, partition, spec.SpecId),
                    _ => AvroDataFiles.Of(locationOf[file.Relative], file.Size, file.Rows, partition, spec.SpecId),
                };
                files.Add(made with { SortOrderId = sortOrderId });
            }
            return files;
        }
        catch
        {
            foreach (ManagedSink.Written file in sunk.Files) store.Delete(file.Relative);
            throw;
        }
        finally
        {
            foreach (ManagedSink.Written file in sunk.Files) file.Footer?.Dispose();
        }

        // A new data file's path in the store, its location noted.
        string Named(string? partitionPath, string fileName)
        {
            string at = locations.DataFile(partitionPath, fileName), relative = locations.Relative(at);
            lock (locationOf) locationOf[relative] = at;
            return relative;
        }
    }

    /// <summary>Removes data files this write made (they are not the table's); not cancelled: they go whatever stopped the write.</summary>
    internal static async ValueTask DeleteDataFilesAsync(IcebergTableFiles t, TableMetadata m, IEnumerable<ContentFile> files, bool async)
    {
        TableLocations locations = TableLocations.Of(m);
        IWritableFileSystem store = await t.FilesAsync(locations, async, default).ConfigureAwait(false);
        foreach (ContentFile file in files)
            await store.DeleteAsync(locations.Relative(file.FilePath), async, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>The last column of rows written with overwriteWhere: whether the row matches it.</summary>
    private const string MatchColumn = "__iceberg_overwrite_matches";

    /// <summary>Refuses a chunk of the rows holding one that overwriteWhere does not match (its last column).</summary>
    private static void CheckMatched(RecordBatch chunk, string location)
    {
        var matches = (Apache.Arrow.BooleanArray)chunk.Column(chunk.ColumnCount - 1);
        for (int i = 0; i < matches.Length; i++)
        {
            if (matches.GetValue(i) == true) continue;
            string values = string.Join(", ", Enumerable.Range(0, Math.Min(chunk.ColumnCount - 1, 6))
                .Select(c => $"{chunk.Schema.FieldsList[c].Name}={Shown(chunk.Column(c), i)}"));
            throw new IcebergException($"A row written to the table at {location} does not match overwriteWhere ({values}): the rows that replace the rows "
                                       + "it matches must match it too.");
        }

        static string Shown(IArrowArray a, int i) => a.IsNull(i) ? "null" : a switch
        {
            Apache.Arrow.Int32Array x => x.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            Apache.Arrow.Int64Array x => x.GetValue(i)!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            Apache.Arrow.DoubleArray x => x.GetValue(i)!.Value.ToString("R", System.Globalization.CultureInfo.InvariantCulture),
            Apache.Arrow.FloatArray x => x.GetValue(i)!.Value.ToString("R", System.Globalization.CultureInfo.InvariantCulture),
            Apache.Arrow.BooleanArray x => x.GetValue(i)!.Value ? "true" : "false",
            Apache.Arrow.StringArray or Apache.Arrow.LargeStringArray or Apache.Arrow.StringViewArray => $"'{System.Text.Encoding.UTF8.GetString(Kaminari.Sazanami.Arrow.Compute.ArrowBytes.Of(a, i))}'",
            _ => $"({a.Data.DataType.Name})",
        };
    }

    /// <summary>The table's storage, its location as the metadata names it (a local table by its full path) and the cloud settings.</summary>
    /// <summary>The branch a write goes to: <paramref name="branch"/>, <c>main</c> when null.</summary>
    /// <exception cref="ArgumentException">An empty or blank name.</exception>
    /// <summary>A write-audit-publish id as given: null (none), or a name that is not blank.</summary>
    /// <exception cref="ArgumentException">It is empty or white space.</exception>
    internal static void CheckWapId(string? wapId)
    {
        if (wapId is not null) ArgumentException.ThrowIfNullOrWhiteSpace(wapId, nameof(wapId));
    }

    /// <summary>
    /// <paramref name="wapId"/> checked (<see cref="CheckWapId"/>) and refused when a snapshot of the table has it already
    /// (<see cref="Kaminari.Seseragi.Lakehouse.Iceberg.Writing.Wap.CheckNew"/>), before rows are written.
    /// </summary>
    internal static string? StagedUnder(ICommitTarget target, string? wapId)
    {
        CheckWapId(wapId);
        if (wapId is not null) Kaminari.Seseragi.Lakehouse.Iceberg.Writing.Wap.CheckNew(target.Metadata, wapId, target.Name);
        return wapId;
    }

    internal static string Branch(string? branch)
    {
        if (branch is null) return "main";
        ArgumentException.ThrowIfNullOrWhiteSpace(branch);
        return branch;
    }

    internal static async ValueTask<IcebergTableFiles> OpenAsync(string location, CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        (string root, string? metadataFile) = IcebergKernelScan.Split(location.Trim());
        if (metadataFile is not null)
            throw new IcebergException($"{location} is a metadata file; a table is written by its directory (the one above its metadata directory).");
        cloud = (cloud ?? CloudArgs.Local).WithProviderFrom(root);
        (IWritableFileSystem store, string opened) = await TableStorage.OpenAsync(root, cloud, async, cancellationToken).ConfigureAwait(false);
        return new IcebergTableFiles(store, opened, cloud, location);
    }

    /// <summary>A new table's sort order (id 1, as Java's library numbers it; unsorted: id 0) of <paramref name="fields"/> over its schema.</summary>
    internal static SortOrder NewSortOrder(IcebergSchema schema, IReadOnlyList<IcebergKernelSortField>? fields, string table) =>
        fields is null or { Count: 0 } ? new SortOrder(0, []) : new SortOrder(1, SortOrders.Fields(schema, [.. fields.Select(static f => f.ToNew())], table));

    internal static NewPartitionField[] Partitioning(string[]? columns, string[]? transforms, string[]? names)
    {
        int count = columns?.Length ?? 0;
        if ((transforms?.Length ?? 0) != count || (names?.Length ?? 0) != count)
            throw new ArgumentException("Every partition field needs its column, transform and name.");
        return [.. Enumerable.Range(0, count).Select(i => new NewPartitionField(columns![i], transforms![i], names![i]))];
    }

    /// <summary>
    /// The format version a new table is made in: its <c>format-version</c> property, 2 (the default, as Spark's) or 3
    /// (row lineage, deletion vectors).
    /// </summary>
    /// <exception cref="IcebergException">The property names another version.</exception>
    internal static int NewFormatVersion(IReadOnlyDictionary<string, string>? given) =>
        given is not null && given.TryGetValue("format-version", out string? value)
            ? value.Trim() switch
            {
                "2" => 2,
                "3" => 3,
                _ => throw new IcebergException($"Tables are created in format version 2 or 3 (format-version '{value}' was asked for): this writer writes those."),
            }
            : MetadataJson.FormatVersion;

    /// <summary>
    /// A new table's properties: the given ones, Parquet compressed with ZSTD unless they say otherwise (as Iceberg's
    /// Java library sets it for new tables); <c>format-version</c> checked (<see cref="NewFormatVersion"/>) and taken out
    /// (it is the metadata's own field), unless <paramref name="keepFormatVersion"/> (a catalog takes it from the
    /// properties, as Java's client sends it).
    /// </summary>
    internal static Dictionary<string, string> NewProperties(IReadOnlyDictionary<string, string>? given, bool keepFormatVersion = false)
    {
        int formatVersion = NewFormatVersion(given);
        Dictionary<string, string> properties = new(StringComparer.Ordinal);
        if (keepFormatVersion && formatVersion != MetadataJson.FormatVersion) properties["format-version"] = formatVersion.ToString(System.Globalization.CultureInfo.InvariantCulture);
        foreach (var (key, value) in given ?? new Dictionary<string, string>())
        {
            if (key == "format-version") continue;
            if (Reserved.Contains(key)) throw new IcebergException($"The table property '{key}' is reserved: Iceberg sets it from the table's metadata.");
            properties[key] = value;
        }
        properties.TryAdd("write.parquet.compression-codec", "zstd");
        // A table this writer could not write into is not made: its data and delete file formats and their settings checked now.
        switch (IcebergWriteSettings.DataFormat(properties, "A new table"))
        {
            case TableFileFormat.Avro:
                IcebergWriteSettings.AvroCompression(properties);
                break;
            case TableFileFormat.Orc:
                IcebergWriteSettings.OrcOptions(properties);
                break;
            default:
                IcebergWriteSettings.WriteOptions(properties);
                break;
        }
        IcebergWriteSettings.DeleteFormat(properties, "A new table");
        return properties;
    }


}
