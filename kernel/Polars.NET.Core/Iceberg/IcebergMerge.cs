using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Iceberg;
using Kaminari.Seseragi.Lakehouse.Iceberg.Evolution;
using Kaminari.Seseragi.Lakehouse.Iceberg.Manifests;
using Kaminari.Seseragi.Lakehouse.Iceberg.Metadata;
using Kaminari.Seseragi.Lakehouse.Iceberg.Scan;
using Kaminari.Seseragi.Lakehouse.Iceberg.Writing;
using Polars.NET.Core.Delta;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Merging;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Helpers;

namespace Polars.NET.Core.Iceberg;

/// <summary>
/// Merges a source into an Iceberg table (SQL <c>MERGE INTO</c>), by equality of the merge keys, as Spark (with Iceberg
/// 1.12) merges: every row of the full join of the table's rows and the source takes the first clause, in the order
/// given, whose state (matched, not matched, not matched by source) and condition hold; a row no clause takes stays as
/// it is (a source row is not inserted). Conditions and assignments see the table's columns by name and the source's as
/// name + <see cref="SourceSuffix"/>. A source row whose key is null matches nothing. With an update of matched rows, a
/// table row matched by more than one source row is an error (Spark's cardinality check). The table's
/// <c>write.merge.mode</c> says how the rows are changed: copy-on-write (the default), the data files Spark rewrites
/// written again (those holding a matched row; every file with a clause of unmatched table rows) without the rows
/// replaced or deleted (<see cref="OverwriteFiles"/>); merge-on-read, the updated and inserted rows written
/// to new data files and the replaced ones to position delete files (<see cref="RowDelta"/>). A merge that only inserts
/// appends (<see cref="AppendFiles"/>); one that changes nothing commits nothing. Only the data files that may hold a
/// matching key are read, unless a clause of rows not matched by the source needs the whole table.
/// </summary>
internal static class IcebergMerge
{
    /// <summary>The suffix that tells source columns apart (the public API's <c>MergeContext</c>).</summary>
    public const string SourceSuffix = "_src_tmp";

    private const string InTarget = "__iceberg_in_target", InSource = "__iceberg_in_source", ClauseColumn = "__iceberg_clause";

    /// <summary>
    /// Merges <paramref name="source"/> (not consumed) into the table <paramref name="target"/> holds by
    /// <paramref name="keys"/>, with <paramref name="clauses"/> (not consumed), made again on the table as it is when
    /// another writer's commit conflicts.
    /// </summary>
    /// <returns>The snapshot committed; null when the merge changed nothing.</returns>
    /// <exception cref="IcebergException">A key or a column set is not the table's, a clause of rows not matched by the
    /// source reads the source, or a table row is matched by more than one source row with an update of matched rows.</exception>
    public static Snapshot? Merge(IcebergTableFiles t, ICommitTarget target, DataFrameHandle source, string[] keys, IReadOnlyList<MergeClause> clauses,
        bool canEvolve = false) =>
        DualMode.Sync(MergeAsync(t, target, source, keys, clauses, canEvolve, async: false, default));

    /// <inheritdoc cref="Merge"/>
    /// <remarks>The engine's part (files planned, rows joined, files written) runs as <see cref="EngineWork"/>; the commit is awaited.</remarks>
    /// <param name="canEvolve">Whether the source's columns a clause takes (every one for a clause of whole rows, an update
    /// or insert without assignments; else those a matched update's or an insert's assignments name) are added where the
    /// table lacks them and widened where the source holds wider values, in the merge's commit, and assigned structs may
    /// lack fields (as Spark's <c>MERGE WITH SCHEMA EVOLUTION</c>).</param>
    /// <param name="branch">The branch merged into (its snapshot read, the snapshot committed to it).</param>
    /// <param name="wapId">The write-audit-publish id the snapshot is staged under (no ref moved to it; Iceberg.PublishChanges publishes it); null: committed to the branch.</param>
    public static async ValueTask<Snapshot?> MergeAsync(IcebergTableFiles t, ICommitTarget target, DataFrameHandle source, string[] keys,
        IReadOnlyList<MergeClause> clauses, bool canEvolve, bool async, CancellationToken cancellationToken, string branch = "main", string? wapId = null)
    {
        if (keys.Length == 0) throw new ArgumentException("A merge needs at least one key.", nameof(keys));
        if (clauses.Count == 0) throw new ArgumentException("A merge needs at least one clause.", nameof(clauses));
        string[] sourceColumns = ColumnNames(source);
        bool bySource = clauses.Any(static c => c.Kind is MergeClauseKind.NotMatchedBySourceDelete or MergeClauseKind.NotMatchedBySourceUpdate);
        // The source columns that evolve the schema (as Spark's MERGE WITH SCHEMA EVOLUTION takes them).
        HashSet<string> evolving = canEvolve ? MergeEvolution.Columns(clauses, sourceColumns) : [];
        for (int attempt = 1; ; attempt++)
        {
            TableMetadata m = target.Metadata;
            // The schema evolved first (committed with the merge): the table read and the files written by the new one.
            TableChange? evolution = null;
            if (evolving.Count > 0)
            {
                IcebergStruct columns;
                using (SchemaHandle sourceSchema = PolarsWrapper.GetDataFrameSchema(source)) columns = IcebergWriteColumns.Columns(sourceSchema);
                columns = new IcebergStruct([.. columns.Fields.Where(f => evolving.Contains(f.Name))]);
                List<TableEdit> edits = WriteEvolution.Edits(m.CurrentSchema, columns, target.Name);
                evolution = edits.Count == 0 ? null : TableEditor.Apply(m, edits, target.Name);
                m = evolution?.WithSchema(m) ?? m;
            }
            IcebergSchema schema = m.CurrentSchema;
            Check(schema, keys, sourceColumns, clauses, canEvolve, t.Location);
            CheckTagged(schema, source);
            TableLocations locations = TableLocations.Of(m);
            IWritableFileSystem store = t.Files(locations);
            List<ContentFile> written = [];
            Dictionary<string, DeletedRows> touched = [];
            try
            {
                SnapshotOperation? operation = await EngineWork.RunAsync(Plan, async, cancellationToken).ConfigureAwait(false);
                if (operation is null) return null;
                return await operation.CommitAsync(target, store, locations, async, cancellationToken).ConfigureAwait(false);
            }
            catch (IcebergCommitConflictException) when (attempt <= RetryPolicy.Of(m.Properties).Retries)
            {
                // Made again on the table as the other writer left it: these files are not the table's.
                await IcebergKernelWrite.DeleteDataFilesAsync(t, m, written, async).ConfigureAwait(false);
                await target.RefreshAsync(async, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not IcebergCommitStateUnknownException)
            {
                await IcebergKernelWrite.DeleteDataFilesAsync(t, m, written, async).ConfigureAwait(false);
                throw;
            }
            finally
            {
                foreach (DeletedRows rows in touched.Values) rows.Dispose();
            }

            // The engine's part: the candidate files planned, the rows joined and checked, the files written (each noted in
            // written as soon as it is); null when the merge changes nothing.
            SnapshotOperation? Plan(CancellationToken token)
            {
                var scans = new PlannedScans(t, m, Kaminari.Seseragi.Lakehouse.Iceberg.Writing.SnapshotProducer.Head(m, branch, target.Name), branch);

                // The data files that may hold a matching key (every file when unmatched table rows are changed).
                Dictionary<string, ScanTask> candidates = new(StringComparer.Ordinal);
                ScalarExpr? pushed = null;
                if (scans.Snapshot is not null)
                {
                    ExprHandle filter = bySource ? PolarsWrapper.Lit(true) : KeyRange(schema, source, keys) ?? PolarsWrapper.Lit(true);
                    (IReadOnlyList<ScanTask> tasks, pushed) = scans.Plan(filter, null);
                    foreach (ScanTask task in tasks) candidates.TryAdd(task.File.FilePath, task);
                }
                HashSet<string> files = candidates.Keys.ToHashSet(StringComparer.Ordinal);
                Dictionary<string, MergeStructs.Shape> sourceShapes = Shapes(source);
                LazyFrameHandle Joined() => Join(scans, files, source, schema, sourceColumns, sourceShapes, keys, clauses);

                // The type of an assignment's value over the joined rows (for columns holding structs).
                MergeStructs.Shape TypeOf(ExprHandle value)
                {
                    using LazyFrameHandle typed = PolarsWrapper.LazySelect(Joined(), [PolarsWrapper.Alias(value, "value")]);
                    using SchemaHandle typedSchema = PolarsWrapper.GetLazySchema(typed);
                    PolarsWrapper.GetSchemaFieldAt(typedSchema, 0, out _, out DataTypeHandle type);
                    using (type) return MergeStructs.Of(type);
                }

                if (clauses.Any(static c => c.Kind == MergeClauseKind.MatchedUpdate)) CheckCardinality(Joined(), keys, t.Location);
                token.ThrowIfCancellationRequested();

                // The table rows the clauses replace or delete, by data file; the rows they write (updated, inserted).
                touched = IcebergMergeOnRead.PositionsOf(PolarsWrapper.LazyFilter(Joined(), Taking(clauses,
                    MergeClauseKind.MatchedUpdate, MergeClauseKind.MatchedDelete, MergeClauseKind.NotMatchedBySourceUpdate, MergeClauseKind.NotMatchedBySourceDelete)));
                bool mergeOnRead = IcebergRowLevel.MergeOnRead(m, t.Location, "merge");
                // Copy-on-write rewrites the files Spark rewrites: those holding a matched row (whether a clause takes it
                // or not), every file with a clause of unmatched table rows.
                HashSet<string> affected = mergeOnRead || touched.Count == 0 ? [] : bySource ? files : MatchedFiles(Joined());
                token.ThrowIfCancellationRequested();
                // A column of the joined rows goes along: a selection of literals alone would make one row of none. Row
                // lineage (v3): an updated row keeps its id, an inserted one has none (its table side is null); both
                // have the commit's sequence number.
                bool lineage = IcebergRowLineage.Kept(m);
                LazyFrameHandle newRows = PolarsWrapper.LazySelect(PolarsWrapper.LazySelect(
                        PolarsWrapper.LazyFilter(Joined(), Taking(clauses, MergeClauseKind.MatchedUpdate, MergeClauseKind.NotMatchedBySourceUpdate, MergeClauseKind.NotMatchedInsert)),
                        [.. NewColumns(schema, sourceColumns, clauses, t.Location, sourceShapes, TypeOf, canEvolve), .. IcebergRowLineage.Updated(m), PolarsWrapper.Col(ClauseColumn)]),
                    [.. schema.Fields.Select(f => PolarsWrapper.Col(f.Name)), .. IcebergRowLineage.Names(m)]);
                IsolationLevel isolation = Isolation.Of(m.Properties, "merge");
                if (touched.Count == 0)
                {
                    // Nothing replaced: the rows inserted are appended (none: nothing is committed).
                    written = IcebergKernelWrite.WriteDataFiles(t, m, newRows, null, token, lineage: lineage);
                    return written.Count == 0 ? null : new AppendFiles(written) { SchemaChange = evolution, Branch = branch, WapId = wapId };
                }
                if (mergeOnRead)
                {
                    List<ContentFile> rows = IcebergKernelWrite.WriteDataFiles(t, m, newRows, null, token, lineage: lineage);
                    written = [.. rows];
                    token.ThrowIfCancellationRequested();
                    HashSet<string> merged = new(StringComparer.Ordinal);
                    List<ContentFile> deletes = IcebergMergeOnRead.WriteDeleteFiles(t, m, locations, store, candidates, touched, merged);
                    written.AddRange(deletes);
                    return new RowDelta
                    {
                        AddedRows = rows, AddedDeletes = deletes, RemovedDeletes = merged, ReferencedDataFiles = touched.Keys.ToHashSet(StringComparer.Ordinal),
                        Command = RowLevelCommand.Merge, BaseSnapshotId = scans.Snapshot!.SnapshotId, ConflictDetectionFilter = bySource ? null : pushed,
                        Isolation = isolation, SchemaChange = evolution, Branch = branch, WapId = wapId,
                    };
                }
                // Those files written again: their rows not replaced or deleted, then the rows written.
                LazyFrameHandle kept = PolarsWrapper.LazySelect(Untouched(scans.Rows(affected, paths: true, positions: true, lineage: lineage), touched),
                    [.. schema.Fields.Select(f => PolarsWrapper.Col(f.Name)), .. IcebergRowLineage.Carried(m)]);
                written = IcebergKernelWrite.WriteDataFiles(t, m, DmlTable.Concat([kept, newRows])!, null, token, lineage: lineage);
                return new OverwriteFiles
                {
                    Added = written, Removed = affected, BaseSnapshotId = scans.Snapshot!.SnapshotId, ConflictDetectionFilter = bySource ? null : pushed,
                    Isolation = isolation, SchemaChange = evolution, Branch = branch, WapId = wapId,
                };
            }
        }
    }

    /// <summary>
    /// Refuses what Spark refuses: a key that is not a column of both; a column set that is not the table's (or set twice
    /// by a clause); a clause of rows not matched by the source that reads source columns, or that updates without
    /// assignments; without evolution, a clause of whole rows whose source lacks a table column. Source columns the table
    /// lacks are only read: a clause of whole rows passes them over, as Spark's.
    /// </summary>
    private static void Check(IcebergSchema schema, string[] keys, string[] sourceColumns, IReadOnlyList<MergeClause> clauses, bool canEvolve, string location)
    {
        HashSet<string> table = [.. schema.Fields.Select(static f => f.Name)];
        // A clause of whole rows takes every column from the source: without evolution, one it lacks is refused (as Spark's
        // UPDATE SET * / INSERT *); an unknown column, always null, is not looked for.
        if (!canEvolve && MergeEvolution.TakesWholeRows(clauses)
            && schema.Fields.Where(f => !sourceColumns.Contains(f.Name) && f.Type is not IcebergPrimitive { Kind: PrimitiveKind.Unknown }).Select(static f => f.Name).ToArray()
                is { Length: > 0 } lacking)
            throw new IcebergException(MergeEvolution.Lacking(lacking));
        foreach (string key in keys)
        {
            if (!table.Contains(key)) throw new IcebergException($"The merge key '{key}' is not a column of the table at {location}.");
            if (!sourceColumns.Contains(key)) throw new IcebergException($"The merge key '{key}' is not a column of the source.");
            // Equal variants or geometries may be stored apart (an object's fields in another order, another WKB byte order):
            // their bytes do not tell rows apart, so they key nothing.
            if (schema.Fields.First(f => f.Name == key).Type is IcebergPrimitive { Kind: PrimitiveKind.Variant or PrimitiveKind.Geometry or PrimitiveKind.Geography or PrimitiveKind.Unknown } p)
                throw new IcebergException($"The merge key '{key}' is of type {p}, whose values are not matched by equality: key the merge by other columns.");
        }
        foreach (MergeClause clause in clauses)
        {
            if (clause.Set is { } set)
            {
                foreach (MergeAssignment a in set)
                {
                    if (!table.Contains(a.Column))
                        throw new IcebergException($"The table at {location} has no column '{a.Column}' to set (its columns: {string.Join(", ", schema.Fields.Select(f => f.Name))}).");
                }
                if (set.GroupBy(static a => a.Column, StringComparer.Ordinal).FirstOrDefault(static g => g.Count() > 1) is { } twice)
                    throw new IcebergException($"A merge clause sets the column '{twice.Key}' twice.");
            }
            if (clause.Kind is MergeClauseKind.NotMatchedBySourceUpdate or MergeClauseKind.NotMatchedBySourceDelete)
            {
                if (clause.Kind == MergeClauseKind.NotMatchedBySourceUpdate && clause.Set is not { Count: > 0 })
                    throw new IcebergException("A merge clause updating table rows no source row matches names the columns it sets: there is no source row to take.");
                IEnumerable<ExprHandle> read = [clause.Condition, .. clause.Set?.Select(static a => a.Value) ?? []];
                if (read.SelectMany(PolarsWrapper.RootNames).FirstOrDefault(static n => n.EndsWith(SourceSuffix, StringComparison.Ordinal)) is { } column)
                    throw new IcebergException($"A merge clause of table rows no source row matches reads the source's column '{column[..^SourceSuffix.Length]}': "
                                               + "those rows have no source row; read the table's columns only.");
            }
        }
    }

    /// <summary>
    /// A filter every matching table row passes: each key of an integer or string type between the source's smallest
    /// and largest value. Null when no key is of such a type or the source has no key values.
    /// </summary>
    private static ExprHandle? KeyRange(IcebergSchema schema, DataFrameHandle source, string[] keys)
    {
        string[] usable = [.. keys.Where(k => schema.Fields.First(f => f.Name == k).Type is IcebergPrimitive
        {
            Kind: PrimitiveKind.Int or PrimitiveKind.Long or PrimitiveKind.String,
        })];
        if (usable.Length == 0 || PolarsWrapper.DataFrameHeight(source) == 0) return null;
        List<ExprHandle> bounds = [];
        foreach (string key in usable)
        {
            bounds.Add(PolarsWrapper.Alias(PolarsWrapper.Min(PolarsWrapper.Col(key)), "lo:" + key));
            bounds.Add(PolarsWrapper.Alias(PolarsWrapper.Max(PolarsWrapper.Col(key)), "hi:" + key));
        }
        using JsonDocument row = DeltaKernelWrite.OneRow(source, [.. bounds]);
        ExprHandle? filter = null;
        foreach (string key in usable)
        {
            JsonElement lo = row.RootElement.GetProperty("lo:" + key), hi = row.RootElement.GetProperty("hi:" + key);
            if (lo.ValueKind == JsonValueKind.Null || hi.ValueKind == JsonValueKind.Null) continue; // null keys only: they match nothing
            ExprHandle Value(JsonElement v) => v.ValueKind == JsonValueKind.String ? PolarsWrapper.Lit(v.GetString()!) : PolarsWrapper.Lit(v.GetInt64());
            ExprHandle range = PolarsWrapper.And(PolarsWrapper.GtEq(PolarsWrapper.Col(key), Value(lo)), PolarsWrapper.LtEq(PolarsWrapper.Col(key), Value(hi)));
            filter = filter is null ? range : PolarsWrapper.And(filter, range);
        }
        return filter;
    }

    /// <summary>
    /// The full join of the candidate files' rows (the table's columns, their file and position, a table marker) and the
    /// source (its columns suffixed, those of the table cast to its types; a source marker) on the keys (null keys match
    /// nothing), with the index of the clause each row takes (-1: none).
    /// </summary>
    private static LazyFrameHandle Join(PlannedScans scans, IReadOnlySet<string> files, DataFrameHandle source, IcebergSchema schema, string[] sourceColumns,
        IReadOnlyDictionary<string, MergeStructs.Shape> sourceShapes, string[] keys, IReadOnlyList<MergeClause> clauses)
    {
        LazyFrameHandle table = PolarsWrapper.LazyWithColumns(scans.Rows(files, paths: true, positions: true, lineage: IcebergRowLineage.Kept(scans.Metadata)),
            [PolarsWrapper.Alias(PolarsWrapper.Lit(true), InTarget)]);
        List<ExprHandle> columns = [];
        foreach (string column in sourceColumns)
        {
            ExprHandle value = PolarsWrapper.Col(column);
            if (schema.Fields.FirstOrDefault(f => f.Name == column) is { } field
                && !(StructShape(field) is { } shape && MergeStructs.Compare(sourceShapes[column], shape, column).Kind != MergeStructs.Difference.None))
            {
                // A source column of the table's takes its type (a value that does not fit fails); one whose struct fields
                // differ from the table's is brought to them as the rows are written (NewColumns).
                value = IcebergWriteColumns.CastTo(value, field.Type, column);
            }
            columns.Add(PolarsWrapper.Alias(value, column + SourceSuffix));
        }
        columns.Add(PolarsWrapper.Alias(PolarsWrapper.Lit(true), InSource));
        LazyFrameHandle rows = PolarsWrapper.LazySelect(PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(source)), [.. columns]);
        LazyFrameHandle joined = PolarsWrapper.Join(table, rows, [.. keys.Select(PolarsWrapper.Col)], [.. keys.Select(k => PolarsWrapper.Col(k + SourceSuffix))],
            PlJoinType.Outer, suffix: null, PlJoinValidation.ManyToMany, PlJoinCoalesce.KeepColumns, PlJoinMaintainOrder.None, PlJoinSide.None,
            nullsEqual: false, sliceOffset: null, sliceLen: 0);
        return PolarsWrapper.LazyWithColumns(joined, [PolarsWrapper.Alias(ClauseOf(clauses), ClauseColumn)]);
    }

    /// <summary>The index of the first clause that takes each joined row (its state and condition hold; a null condition does not); -1 for none.</summary>
    private static ExprHandle ClauseOf(IReadOnlyList<MergeClause> clauses)
    {
        static ExprHandle InTable() => PolarsWrapper.IsNotNull(PolarsWrapper.Col(InTarget));
        static ExprHandle FromSource() => PolarsWrapper.IsNotNull(PolarsWrapper.Col(InSource));
        ExprHandle clause = PolarsWrapper.Lit(-1);
        for (int i = clauses.Count - 1; i >= 0; i--)
        {
            ExprHandle state = clauses[i].Kind switch
            {
                MergeClauseKind.MatchedUpdate or MergeClauseKind.MatchedDelete => PolarsWrapper.And(InTable(), FromSource()),
                MergeClauseKind.NotMatchedInsert => PolarsWrapper.And(FromSource(), PolarsWrapper.Not(InTable())),
                _ => PolarsWrapper.And(InTable(), PolarsWrapper.Not(FromSource())),
            };
            ExprHandle condition = PolarsWrapper.FillNull(PolarsWrapper.CloneExpr(clauses[i].Condition), PolarsWrapper.Lit(false));
            clause = PolarsWrapper.IfElse(PolarsWrapper.And(state, condition), PolarsWrapper.Lit(i), clause);
        }
        return clause;
    }

    /// <summary>Refuses source columns a variant or geospatial column of the table cannot take (another CRS or edges; not text for a variant).</summary>
    private static void CheckTagged(IcebergSchema schema, DataFrameHandle source)
    {
        if (!schema.Fields.Any(static f => IcebergWriteColumns.Tagged(f.Type))) return;
        using SchemaHandle sourceSchema = PolarsWrapper.GetDataFrameSchema(source);
        for (ulong i = 0; i < PolarsWrapper.GetSchemaLen(sourceSchema); i++)
        {
            PolarsWrapper.GetSchemaFieldAt(sourceSchema, i, out string? name, out DataTypeHandle type);
            using (type)
            {
                if (schema.Fields.FirstOrDefault(f => f.Name == name) is { } field && IcebergWriteColumns.Tagged(field.Type))
                    IcebergWriteColumns.CheckFits(IcebergWriteColumns.IcebergTypeOf(type, name!), field.Type, name!);
            }
        }
    }

    /// <summary>Whether a joined row takes a clause of one of <paramref name="kinds"/>.</summary>
    private static ExprHandle Taking(IReadOnlyList<MergeClause> clauses, params MergeClauseKind[] kinds)
    {
        int[] indexes = [.. Enumerable.Range(0, clauses.Count).Where(i => kinds.Contains(clauses[i].Kind))];
        return indexes.Length == 0
            ? PolarsWrapper.Lit(false)
            : PolarsWrapper.IsIn(PolarsWrapper.Col(ClauseColumn), PolarsWrapper.Implode(PolarsWrapper.Lit(PolarsWrapper.SeriesNew("clauses", indexes)), maintainOrder: false),
                nullsEqual: false);
    }

    /// <summary>
    /// The table's columns of the rows a clause writes, cast to the columns' types: an update's assignments over the
    /// table row (whole: the source's columns, the table's where the source lacks one); an insert's assignments (whole:
    /// the source row), columns they leave out their write defaults (null where none).
    /// </summary>
    private static ExprHandle[] NewColumns(IcebergSchema schema, string[] sourceColumns, IReadOnlyList<MergeClause> clauses, string location,
        IReadOnlyDictionary<string, MergeStructs.Shape> sourceShapes, Func<ExprHandle, MergeStructs.Shape> typeOf, bool canEvolve)
    {
        var columns = new ExprHandle[schema.Fields.Count];
        for (int f = 0; f < columns.Length; f++)
        {
            IcebergField field = schema.Fields[f];
            bool inSource = sourceColumns.Contains(field.Name);
            MergeStructs.Shape? shape = StructShape(field);
            ExprHandle value = PolarsWrapper.LitNull();
            for (int i = clauses.Count - 1; i >= 0; i--)
            {
                MergeClause clause = clauses[i];
                if (clause.Kind is MergeClauseKind.MatchedDelete or MergeClauseKind.NotMatchedBySourceDelete) continue;
                bool insert = clause.Kind == MergeClauseKind.NotMatchedInsert;
                // An insert leaving a column out writes its write default (format version 3), else null.
                ExprHandle own = clause.Set is { } set
                    ? set.FirstOrDefault(a => a.Column == field.Name) is { Value: not null } a
                        ? shape is null ? PolarsWrapper.CloneExpr(a.Value) : Fit(PolarsWrapper.CloneExpr(a.Value), typeOf(PolarsWrapper.CloneExpr(a.Value)), "assignment", false, insert)
                        : insert ? IcebergWriteColumns.WriteDefault(field, location) ?? PolarsWrapper.LitNull() : PolarsWrapper.Col(field.Name)
                    : inSource
                        ? shape is null ? PolarsWrapper.Col(field.Name + SourceSuffix) : Fit(PolarsWrapper.Col(field.Name + SourceSuffix), sourceShapes[field.Name], "source column", true, insert)
                        : insert ? IcebergWriteColumns.WriteDefault(field, location) ?? PolarsWrapper.LitNull() : PolarsWrapper.Col(field.Name);
                value = PolarsWrapper.IfElse(PolarsWrapper.Eq(PolarsWrapper.Col(ClauseColumn), PolarsWrapper.Lit(i)), own, value);

                // A value of a column holding structs, brought to its fields: with evolution, a whole row's struct lacking
                // a field keeps an updated row's value of it and gives an inserted row its write default (or null); an
                // assigned struct, or one inside a list or map (no value of the table row's to keep), its write default (or
                // null) in either.
                ExprHandle Fit(ExprHandle given, MergeStructs.Shape type, string what, bool wholeRows, bool inserted) =>
                    MergeStructs.Fit(given, type, shape!, field.Name, what, wholeRows, canEvolve,
                        (path, inCollection) => inserted || inCollection || !wholeRows ? NestedDefault(field, path, location) : MergeStructs.FieldOf(field.Name, path),
                        static message => new IcebergException(message));
            }
            columns[f] = PolarsWrapper.Alias(IcebergWriteColumns.CastTo(value, field.Type, field.Name), field.Name);
        }
        return columns;
    }

    /// <summary>The engine type of a column holding structs (not a variant or geospatial one); null for others.</summary>
    private static MergeStructs.Shape? StructShape(IcebergField field)
    {
        if (IcebergWriteColumns.Tagged(field.Type)) return null;
        using DataTypeHandle engine = IcebergWriteColumns.EngineType(field.Type, field.Name);
        MergeStructs.Shape shape = MergeStructs.Of(engine);
        return MergeStructs.HoldsStruct(shape) ? shape : null;
    }

    /// <summary>The source's columns' types.</summary>
    private static Dictionary<string, MergeStructs.Shape> Shapes(DataFrameHandle source)
    {
        Dictionary<string, MergeStructs.Shape> shapes = new(StringComparer.Ordinal);
        using SchemaHandle schema = PolarsWrapper.GetDataFrameSchema(source);
        for (ulong i = 0; i < PolarsWrapper.GetSchemaLen(schema); i++)
        {
            PolarsWrapper.GetSchemaFieldAt(schema, i, out string? name, out DataTypeHandle type);
            using (type) shapes[name!] = MergeStructs.Of(type);
        }
        return shapes;
    }

    /// <summary>
    /// The write default of the struct field at <paramref name="path"/> below a column (through structs, list elements,
    /// map keys and values: <see cref="MergeStructs.ElementStep"/>…), as a literal; a null literal when none, refused
    /// when the table requires the field.
    /// </summary>
    private static ExprHandle NestedDefault(IcebergField column, IReadOnlyList<string> path, string location)
    {
        IcebergField? field = FieldAt(column, path);
        if (field is not null && IcebergWriteColumns.WriteDefault(field, location) is { } value) return value;
        if (field is { Required: true })
            throw new IcebergException($"The merge's source for the column '{column.Name}' lacks the struct field '{MergeStructs.PathText(column.Name, path)}', "
                                       + "which the table requires and has no write default to fill in: give the field.");
        return PolarsWrapper.LitNull();
    }

    /// <summary>The struct field at <paramref name="path"/> below a column (as <see cref="NestedDefault"/> walks it); null when there is none.</summary>
    private static IcebergField? FieldAt(IcebergField column, IReadOnlyList<string> path)
    {
        IcebergField? field = column;
        IcebergType? type = column.Type;
        foreach (string step in path)
        {
            (field, type) = (type, step) switch
            {
                (IcebergList l, MergeStructs.ElementStep) => (null, l.Element),
                (IcebergMap m, MergeStructs.KeyStep) => (null, m.Key),
                (IcebergMap m, MergeStructs.ValueStep) => (null, m.Value),
                (IcebergStruct s, _) when s.Fields.FirstOrDefault(f => f.Name == step) is { } below => (below, below.Type),
                _ => (null, null),
            };
            if (type is null) return null;
        }
        return field;
    }


    /// <summary>
    /// Refuses a merge whose matched rows include a table row matched by more than one source row (consumed: the joined
    /// rows), naming its keys, as Spark's cardinality check does when matched rows are updated.
    /// </summary>
    private static void CheckCardinality(LazyFrameHandle joined, string[] keys, string location)
    {
        LazyFrameHandle matched = PolarsWrapper.LazyFilter(joined,
            PolarsWrapper.And(PolarsWrapper.IsNotNull(PolarsWrapper.Col(InTarget)), PolarsWrapper.IsNotNull(PolarsWrapper.Col(InSource))));
        LazyFrameHandle counted = PolarsWrapper.LazyGroupByAgg(matched, [PolarsWrapper.Col(PlannedScans.FileColumn), PolarsWrapper.Col(PlannedScans.PositionColumn)],
        [
            PolarsWrapper.Alias(PolarsWrapper.Len(), "n"),
            .. keys.Select(k => PolarsWrapper.Alias(PolarsWrapper.First(PolarsWrapper.Col(k), ignoreNulls: false), k)),
        ], null, maintainOrder: false);
        LazyFrameHandle repeated = PolarsWrapper.LazySlice(PolarsWrapper.LazyFilter(counted, PolarsWrapper.Gt(PolarsWrapper.Col("n"), PolarsWrapper.Lit(1))), 0, 1);
        using DataFrameHandle first = PolarsWrapper.LazyCollect(repeated, PlEngine.Auto);
        if (PolarsWrapper.DataFrameHeight(first) == 0) return;
        using JsonDocument row = DeltaKernelWrite.OneRow(first, [.. keys.Select(PolarsWrapper.Col), PolarsWrapper.Col("n")]);
        string shown = string.Join(", ", keys.Select(k => $"{k}={row.RootElement.GetProperty(k)}"));
        throw new IcebergException($"The merge matched a row of the table at {location} ({shown}) with {row.RootElement.GetProperty("n")} source rows, and an "
                                   + "update of matched rows would take it more than once: make the source's keys unique among the rows that match.");
    }

    /// <summary>The data files holding a table row a source row matches (the joined rows consumed).</summary>
    private static HashSet<string> MatchedFiles(LazyFrameHandle joined)
    {
        LazyFrameHandle matched = PolarsWrapper.LazySelect(PolarsWrapper.LazyFilter(joined,
                PolarsWrapper.And(PolarsWrapper.IsNotNull(PolarsWrapper.Col(InTarget)), PolarsWrapper.IsNotNull(PolarsWrapper.Col(InSource)))),
            [PolarsWrapper.Col(PlannedScans.FileColumn)]);
        using DataFrameHandle df = PolarsWrapper.LazyCollect(matched, PlEngine.Auto);
        using SeriesHandle column = PolarsWrapper.DataFrameGetColumn(df, PlannedScans.FileColumn);
        using SeriesHandle chunked = PolarsWrapper.SeriesRechunk(column);
        using IArrowArray array = PolarsWrapper.SeriesToArrow(chunked);
        HashSet<string> files = new(StringComparer.Ordinal);
        for (int i = 0; i < array.Length; i++) files.Add(Encoding.UTF8.GetString(ArrowBytes.Of(array, i)));
        return files;
    }

    /// <summary>The rows (consumed; with their file and position) that <paramref name="touched"/> does not hold.</summary>
    private static LazyFrameHandle Untouched(LazyFrameHandle rows, Dictionary<string, DeletedRows> touched)
    {
        List<string> paths = [];
        List<long> positions = [];
        foreach ((string path, DeletedRows deleted) in touched)
        {
            foreach (long position in deleted.Positions)
            {
                paths.Add(path);
                positions.Add(position);
            }
        }
        using SeriesHandle pathSeries = PolarsWrapper.SeriesNewStringSimd(PlannedScans.FileColumn, [.. paths]);
        using SeriesHandle positionSeries = PolarsWrapper.SeriesNew(PlannedScans.PositionColumn, [.. positions]);
        using DataFrameHandle frame = PolarsWrapper.DataFrameNew([pathSeries, positionSeries]);
        return PolarsWrapper.Join(rows, PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(frame)),
            [PolarsWrapper.Col(PlannedScans.FileColumn), PolarsWrapper.Col(PlannedScans.PositionColumn)],
            [PolarsWrapper.Col(PlannedScans.FileColumn), PolarsWrapper.Col(PlannedScans.PositionColumn)],
            PlJoinType.Anti, suffix: null, PlJoinValidation.ManyToMany, PlJoinCoalesce.KeepColumns, PlJoinMaintainOrder.None, PlJoinSide.None,
            nullsEqual: false, sliceOffset: null, sliceLen: 0);
    }

    private static string[] ColumnNames(DataFrameHandle df)
    {
        using SchemaHandle schema = PolarsWrapper.GetDataFrameSchema(df);
        ulong count = PolarsWrapper.GetSchemaLen(schema);
        var names = new string[count];
        for (ulong i = 0; i < count; i++)
        {
            PolarsWrapper.GetSchemaFieldAt(schema, i, out string? name, out DataTypeHandle type);
            type.Dispose();
            names[i] = name ?? "";
        }
        return names;
    }
}
