using System.Globalization;
using System.Text.Json;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Schema;
using Kaminari.Seseragi.Lakehouse.Skipping;
using Polars.NET.Core.Enums;
using Polars.NET.Core.Exceptions;
using Polars.NET.Core.Merging;
using Polars.NET.Core.Wrappers;
using Kaminari.Sazanami.Concurrency;
using Polars.NET.Core.Helpers;
using Polars.NET.Core.Storage;

namespace Polars.NET.Core.Delta;

/// <summary>What a merge did.</summary>
internal sealed record DeltaMergeResult(
    long? Version, long SourceRows, long InsertedRows, long UpdatedRows, long DeletedRows, long CopiedRows,
    int RemovedFiles, int AddedFiles, int DeletionVectorsAdded, int ChangeFiles, bool SchemaEvolved);

/// <summary>
/// Merges a source into a Delta table through the managed kernel, by equality of the merge keys. Every row of the
/// full join of target and source takes the first clause, in the order given, whose state (matched, not matched,
/// not matched by source) and condition hold; a row no clause takes stays as it is (a source row is not inserted).
/// Conditions see the target's columns by name and the source's as name + <see cref="MergeJoin.SourceSuffix"/>.
/// The public Delta API calls it.
/// </summary>
/// <remarks>
/// As SQL MERGE: a source row whose key is null matches nothing; a target row matched by more than one source row is
/// an error, unless the merge only inserts or its one clause of matched rows is an unconditional delete. Only files that can hold a matching key are read, unless a
/// not-matched-by-source clause needs the whole table. Updated and inserted rows go to new files; the rows they
/// replace are marked in deletion vectors when the table has them on, else their files are rewritten.
/// Names match the table's without regard to case, as Spark's: the source's columns and struct fields, the keys, the
/// columns assignments set and those conditions and values read are taken as the table spells them; a column or field
/// the table lacks keeps the source's spelling (schema evolution adds it so). Source columns that differ only in case
/// are refused.
/// </remarks>
internal static class DeltaKernelMerge
{

    private const string FileColumn = DmlTable.FileColumn;

    /// <summary>The clauses that update, delete and insert rows.</summary>
    private static readonly MergeClauseKind[] Updates = [MergeClauseKind.MatchedUpdate, MergeClauseKind.NotMatchedBySourceUpdate],
        Deletes = [MergeClauseKind.MatchedDelete, MergeClauseKind.NotMatchedBySourceDelete],
        Inserts = [MergeClauseKind.NotMatchedInsert];

    /// <param name="tablePath">The table location: a local directory or a cloud URL.</param>
    /// <param name="source">The source rows; consumed.</param>
    /// <param name="keys">The merge keys: columns of both, equal for a match.</param>
    /// <param name="clauses">The clauses in order; consumed. None: update matched rows and insert the others.</param>
    /// <param name="canEvolve">
    /// Evolve the schema by the source's columns a clause takes (every one for a clause of whole rows; else those a matched
    /// update's or an insert's assignments name): add those the table lacks, merge their struct fields, widen types; and
    /// let assigned structs lack fields (null), as Spark's <c>MERGE WITH SCHEMA EVOLUTION</c>.
    /// </param>
    /// <param name="cloud">Cloud settings for a cloud URL.</param>
    public static DeltaMergeResult Merge(
        string tablePath, LazyFrameHandle source, string[] keys, IReadOnlyList<MergeClause> clauses, bool canEvolve = false,
        CloudArgs? cloud = null) =>
        DualMode.Sync(MergeAsync(tablePath, source, keys, clauses, canEvolve, cloud, async: false, default));

    /// <inheritdoc cref="Merge"/>
    /// <param name="async">Whether to run asynchronously (the engine's part on a thread of its own: <see cref="EngineWork"/>).</param>
    /// <param name="cancellationToken">Cancels the merge until its commit is sent (the files written are then deleted).</param>
    public static async ValueTask<DeltaMergeResult> MergeAsync(
        string tablePath, LazyFrameHandle source, string[] keys, IReadOnlyList<MergeClause> clauses, bool canEvolve, CloudArgs? cloud,
        bool async, CancellationToken cancellationToken)
    {
        // Retried as a whole on a commit conflict, each attempt with its own copies of the source and conditions.
        try
        {
            return await ConflictRetry.RunAsync((a, ct) => MergeOnceAsync(
                tablePath, PolarsWrapper.LazyClone(source), keys, [.. clauses.Select(static c => c.Copy())], canEvolve, cloud, a, ct),
                async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            source.Dispose();
            foreach (MergeClause clause in clauses) clause.Dispose();
        }
    }

    private static async ValueTask<DeltaMergeResult> MergeOnceAsync(
        string tablePath, LazyFrameHandle source, string[] keys, IReadOnlyList<MergeClause> clauses, bool canEvolve,
        CloudArgs? cloud, bool async, CancellationToken cancellationToken)
    {
        List<MergeClause> owned = [.. clauses];
        DmlTable? opened = null;
        try
        {
            if (keys.Length == 0) throw new ArgumentException("A merge needs at least one key.", nameof(keys));
            if (clauses.Count == 0)
            {
                clauses = [new(MergeClauseKind.MatchedUpdate, PolarsWrapper.Lit(true)), new(MergeClauseKind.NotMatchedInsert, PolarsWrapper.Lit(true))];
                owned.AddRange(clauses);
            }

            DmlTable table = opened = await DmlTable.OpenAsync(tablePath, cloud, async, cancellationToken).ConfigureAwait(false);
            (Transaction? transaction, DeltaMergeResult result) = await EngineWork.RunAsync(Prepare, async, cancellationToken).ConfigureAwait(false);
            if (transaction is null) return result;
            long version = await DeltaKernelWrite.CommitAsync(transaction, table.FileSystem, tablePath, async, cancellationToken).ConfigureAwait(false);
            return result with { Version = version };

            // The engine's part: the source read, the join planned and run, the new files written; the transaction
            // to commit (null when the merge changes nothing) and what it did.
            (Transaction?, DeltaMergeResult) Prepare(CancellationToken token)
            {
                Snapshot snapshot = table.Snapshot;

                source = TableSpelled(source, snapshot.Schema);
                using DataFrameHandle sourceRows = PolarsWrapper.LazyCollect(source, PlEngine.Auto);
                source = null!;
                StructType sourceSchema = DeltaKernelWrite.WithTableMaps(DeltaKernelWrite.SchemaOf(sourceRows), snapshot.Schema);
                keys = [.. keys.Select(k => DeltaKernelWrite.ByName(snapshot.Schema, k)?.Name ?? k)];
                clauses = [.. clauses.Select(c => TableSpelled(c, snapshot.Schema, sourceSchema))];
                // The source columns a clause takes (every one for a clause of whole rows, else those its assignments name: as
                // Spark's MERGE WITH SCHEMA EVOLUTION) are checked against the table and, with evolution, evolve it; source
                // columns the table lacks are only read without evolution (Spark passes them over too), and the table's
                // columns no clause takes are written in its types (a source column of them is not looked at, as Spark).
                // Without evolution only a clause of whole rows takes source columns as they are: an assignment's value is
                // brought to its column as the rows are merged, whatever the source's column of that name holds.
                HashSet<string> taken = canEvolve || MergeEvolution.TakesWholeRows(clauses)
                    ? MergeEvolution.Columns(clauses, sourceSchema.Fields.Select(static f => f.Name))
                    : [];
                StructType written = new([.. sourceSchema.Fields
                    .Where(f => snapshot.Schema.Field(f.Name) is not null || canEvolve && taken.Contains(f.Name))
                    .Select(f => taken.Contains(f.Name) ? f : new StructField { Name = f.Name, Type = snapshot.Schema.Field(f.Name)!.Type, Nullable = true })]);
                StructType schema = Evolve(snapshot, written, keys, canEvolve, out MetadataAction? newMetadata);
                bool evolved = newMetadata is not null;
                MergeJoin.CheckClauses(clauses, [.. schema.Fields.Select(static f => f.Name)], "The table", static m => new DeltaException(m));
                if (!canEvolve) CheckWholeRows(schema, sourceSchema, clauses);

                // Files that can hold a matching key; all of them when rows without a source match may be changed.
                bool bySource = clauses.Any(c => c.Kind is MergeClauseKind.NotMatchedBySourceDelete or MergeClauseKind.NotMatchedBySourceUpdate);
                Predicate? keyRange = bySource ? null : KeyRange(sourceRows, snapshot, keys);
                IReadOnlyList<AddAction> candidates = keyRange is null ? snapshot.Files : snapshot.FilesMatching(keyRange);

                List<IdentityColumn> generate = IdentityToGenerate(snapshot.Schema, sourceSchema, clauses);

                var transaction = Transaction.Start(table.FileSystem, snapshot, "MERGE");
                transaction.ReadPredicate(keyRange).ReadFiles(candidates);
                RecordParameters(transaction, keys, clauses);

                // The rows the clauses change, with their action. Planned in two passes, as Spark does: the first
                // collects only which target rows change and how; the second runs the join again and streams the new
                // rows (and change data) into files, so changed rows are never held whole.
                Dictionary<string, MergeStructs.Shape> sourceShapes = MergeStructs.Shapes(sourceRows);
                LazyFrameHandle joined = WithReadSpellings(
                    Join(table, candidates, sourceRows, snapshot.Schema, sourceSchema, schema, sourceShapes, keys), snapshot.Schema, sourceSchema, clauses);
                // Only a source whose keys repeat can match a target row more than once.
                if (CardinalityChecked(clauses) && KeysRepeat(sourceRows, keys)
                    && MergeJoin.RepeatedMatch(PolarsWrapper.LazyClone(joined), keys, FileColumn, DeltaKernelScan.RowIndexColumn) is var (shown, count))
                {
                    throw new DeltaException($"The merge matched a target row ({shown}) with {count} source rows, more than one source row: "
                                             + "make the source's merge keys unique among the rows that match (only a merge whose one clause of matched rows "
                                             + "is an unconditional delete, or one that only inserts, takes them).");
                }
                using LazyFrameHandle changed = PolarsWrapper.LazyFilter(MergeJoin.WithClause(joined, clauses), MergeJoin.TakingAny());
                using DataFrameHandle actions = PolarsWrapper.LazyCollect(
                    PolarsWrapper.LazySelect(PolarsWrapper.LazyClone(changed),
                        [PolarsWrapper.Col(FileColumn), PolarsWrapper.Col(DeltaKernelScan.RowIndexColumn), PolarsWrapper.Col(MergeJoin.ClauseColumn)]),
                    PlEngine.Auto);

                var plan = new DmlPlan(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                Counts counts = Apply(table, candidates, actions, changed, schema, sourceSchema, clauses, generate, plan, sourceShapes, canEvolve, token);
                // The metadata goes in once the rows are planned: inserted rows move identity high water marks.
                newMetadata = DeltaKernelIdentity.WithMarks(newMetadata, snapshot.Metadata, DeltaKernelIdentity.Marks(generate, counts.Inserted));
                if (newMetadata is not null) transaction.SetMetadata(newMetadata);

                long sourceCount = PolarsWrapper.DataFrameHeight(sourceRows);
                if (plan.IsEmpty && newMetadata is null)
                    return (null, new DeltaMergeResult(null, sourceCount, 0, 0, 0, 0, 0, 0, 0, 0, false));

                plan.AddTo(transaction);
                transaction.WithMetric("numSourceRows", sourceCount)
                           .WithMetric("numTargetRowsInserted", counts.Inserted)
                           .WithMetric("numTargetRowsUpdated", counts.Updated)
                           .WithMetric("numTargetRowsDeleted", counts.Deleted)
                           .WithMetric("numTargetRowsMatchedUpdated", counts.MatchedUpdated)
                           .WithMetric("numTargetRowsMatchedDeleted", counts.MatchedDeleted)
                           .WithMetric("numTargetRowsNotMatchedBySourceUpdated", counts.BySourceUpdated)
                           .WithMetric("numTargetRowsNotMatchedBySourceDeleted", counts.BySourceDeleted)
                           .WithMetric("numTargetRowsCopied", plan.CopiedRows)
                           .WithMetric("numOutputRows", counts.Inserted + counts.Updated + plan.CopiedRows)
                           .WithMetric("numTargetFilesAdded", plan.Adds.Count)
                           .WithMetric("numTargetFilesRemoved", plan.Removes.Count)
                           .WithMetric("numTargetChangeFilesAdded", plan.ChangeFiles.Count)
                           .WithMetric("numTargetDeletionVectorsAdded", plan.VectorsAdded);
                return (transaction, new DeltaMergeResult(
                    null, sourceCount, counts.Inserted, counts.Updated, counts.Deleted, plan.CopiedRows,
                    plan.Removes.Count, plan.Adds.Count, plan.VectorsAdded, plan.ChangeFiles.Count, evolved));
            }
        }
        finally
        {
            source?.Dispose();
            foreach (MergeClause clause in owned) clause.Dispose();
            if (opened is not null) await opened.CloseAsync(async).ConfigureAwait(false);
        }
    }

    // ------------------------------------------------------------------
    // Names
    // ------------------------------------------------------------------

    /// <summary>
    /// The source (consumed) with its column and struct field names spelled as the table spells them, at any depth
    /// (Spark matches them without regard to case); names the table lacks stay as they are.
    /// </summary>
    /// <exception cref="DeltaException">Two source columns, or fields of one struct, differ only in case.</exception>
    private static LazyFrameHandle TableSpelled(LazyFrameHandle source, StructType table)
    {
        StructType given = DeltaKernelWrite.SchemaOf(source);
        StructType named = DeltaKernelWrite.WithTableNames(given, table, "The merge's source");
        if (!Renamed(given, named)) return source;
        return PolarsWrapper.LazySelect(source, [.. given.Fields.Select((f, i) =>
            PolarsWrapper.Alias(Spelled(PolarsWrapper.Col(f.Name), f.Type, named.Fields[i].Type), named.Fields[i].Name))]);

        // A value (consumed) with its struct fields renamed, at any depth: struct fields, list elements, map keys and values.
        static ExprHandle Spelled(ExprHandle value, DeltaType given, DeltaType named)
        {
            if (!Renamed(given, named)) return value;
            switch (given, named)
            {
                case (StructType g, StructType n):
                {
                    ExprHandle[] fields = [.. g.Fields.Select((f, i) => PolarsWrapper.Alias(
                        Spelled(PolarsWrapper.StructFieldByName(PolarsWrapper.CloneExpr(value), [f.Name]), f.Type, n.Fields[i].Type), n.Fields[i].Name))];
                    // Rebuilt field by field, so a null struct is put back explicitly.
                    return PolarsWrapper.IfElse(PolarsWrapper.IsNull(value), PolarsWrapper.LitNull(), PolarsWrapper.AsStruct(fields));
                }
                case (ArrayType g, ArrayType n):
                    return PolarsWrapper.ListEval(value, Spelled(PolarsWrapper.Col(""), g.ElementType, n.ElementType));
                case (MapType g, MapType n):
                {
                    ExprHandle key = PolarsWrapper.Alias(Spelled(PolarsWrapper.StructFieldByName(PolarsWrapper.Col(""), ["key"]), g.KeyType, n.KeyType), "key");
                    ExprHandle item = PolarsWrapper.Alias(Spelled(PolarsWrapper.StructFieldByName(PolarsWrapper.Col(""), ["value"]), g.ValueType, n.ValueType), "value");
                    return PolarsWrapper.ListToMap(PolarsWrapper.ListEval(PolarsWrapper.MapEntries(value), PolarsWrapper.AsStruct([key, item])));
                }
                default:
                    return value;
            }
        }

        // Whether a name differs, at any depth.
        static bool Renamed(DeltaType given, DeltaType named) => (given, named) switch
        {
            (StructType g, StructType n) => g.Fields.Zip(n.Fields).Any(static p => p.First.Name != p.Second.Name || Renamed(p.First.Type, p.Second.Type)),
            (ArrayType g, ArrayType n) => Renamed(g.ElementType, n.ElementType),
            (MapType g, MapType n) => Renamed(g.KeyType, n.KeyType) || Renamed(g.ValueType, n.ValueType),
            _ => false,
        };
    }

    /// <summary>
    /// A clause whose assignments set the table's column of their name in any case, else the source's column of it
    /// (one evolution adds, in the source's spelling: Spark's); it shares the clause's expressions.
    /// </summary>
    private static MergeClause TableSpelled(MergeClause clause, StructType table, StructType source) => clause.Set is { } set
        ? clause with { Set = [.. set.Select(a => a with { Column = (DeltaKernelWrite.ByName(table, a.Column) ?? DeltaKernelWrite.ByName(source, a.Column))?.Name ?? a.Column })] }
        : clause;

    /// <summary>
    /// The joined rows (consumed) with the columns the clauses read under another case also under the name they read
    /// them by: a source column (name + <see cref="MergeJoin.SourceSuffix"/>) as the source spells it, a target column as the
    /// table does.
    /// </summary>
    private static LazyFrameHandle WithReadSpellings(LazyFrameHandle joined, StructType table, StructType source, IReadOnlyList<MergeClause> clauses)
    {
        Dictionary<string, string> spellings = new(StringComparer.Ordinal);
        foreach (string read in clauses.SelectMany(Reads).SelectMany(PolarsWrapper.RootNames))
        {
            string? column = read.EndsWith(MergeJoin.SourceSuffix, StringComparison.Ordinal)
                ? DeltaKernelWrite.ByName(source, read[..^MergeJoin.SourceSuffix.Length]) is { } field ? field.Name + MergeJoin.SourceSuffix : null
                : DeltaKernelWrite.ByName(table, read)?.Name;
            if (column is not null && column != read) spellings.TryAdd(read, column);
        }
        return spellings.Count == 0
            ? joined
            : PolarsWrapper.LazyWithColumns(joined, [.. spellings.Select(static p => PolarsWrapper.Alias(PolarsWrapper.Col(p.Value), p.Key))]);

        static IEnumerable<ExprHandle> Reads(MergeClause clause) => [clause.Condition, .. clause.Set?.Select(static a => a.Value) ?? []];
    }

    // ------------------------------------------------------------------
    // Schema
    // ------------------------------------------------------------------

    /// <summary>
    /// The schema the merge writes, by the rules of a write (<see cref="SchemaEvolution"/>): with
    /// <paramref name="canEvolve"/> the source's new columns are added (under column mapping too) and, with type
    /// widening on, column types widened. A source column whose type does not fit is cast to the table's as the
    /// rows are merged (a value that does not fit fails). Checks the keys.
    /// </summary>
    private static StructType Evolve(Snapshot snapshot, StructType source, string[] keys, bool canEvolve, out MetadataAction? metadata)
    {
        StructType table = snapshot.Schema;
        foreach (string key in keys)
        {
            if (table.Field(key) is null)
                throw new DeltaException($"The merge key '{key}' is not a column of the table (its columns: {string.Join(", ", table.Fields.Select(f => f.Name))}).");
            if (source.Field(key) is null) throw new DeltaException($"The merge key '{key}' is not a column of the source.");
        }
        // Shared scalar columns that would not widen are taken in the table's type: the merge casts them. Nested
        // columns are merged field by field (new nested fields added with evolution).
        bool widening = canEvolve && SchemaEvolution.WideningEnabled(snapshot.Metadata, snapshot.Protocol);
        var adjusted = new StructType([.. source.Fields.Select(f =>
            table.Field(f.Name) is StructField t && t.Type is PrimitiveType or DecimalType
                && !(widening && SchemaEvolution.CanWiden(t.Type, f.Type))
                ? new StructField { Name = f.Name, Type = t.Type, Nullable = true }
                : f)]);
        return SchemaEvolution.Merge(snapshot.Metadata, snapshot.Protocol, adjusted, canEvolve, out metadata, allowMissingColumns: true, data: "source");
    }

    // ------------------------------------------------------------------
    // Pruning
    // ------------------------------------------------------------------

    /// <summary>
    /// A predicate every matching target row satisfies: each key between the source's smallest and largest value.
    /// Null when the source has no key values, or no key is of a type the range can be taken over.
    /// </summary>
    private static Predicate? KeyRange(DataFrameHandle sourceRows, Snapshot snapshot, string[] keys)
    {
        string[] usable = [.. keys.Where(k => snapshot.Schema.Field(k)!.Type is PrimitiveType
        {
            Name: PrimitiveType.Byte or PrimitiveType.Short or PrimitiveType.Integer or PrimitiveType.Long or PrimitiveType.String or PrimitiveType.Date
        })];
        if (usable.Length == 0 || PolarsWrapper.DataFrameHeight(sourceRows) == 0) return null;

        using JsonDocument row = MergeJoin.KeyBounds(sourceRows, usable, k => DeltaKernelScan.EngineType(snapshot.Schema.Field(k)!.Type));
        List<Predicate> parts = [];
        foreach (string key in usable)
        {
            JsonElement lo = row.RootElement.GetProperty("lo:" + key), hi = row.RootElement.GetProperty("hi:" + key);
            if (lo.ValueKind == JsonValueKind.Null || hi.ValueKind == JsonValueKind.Null) continue; // only null keys here: they match nothing
            var type = (PrimitiveType)snapshot.Schema.Field(key)!.Type;
            object Value(JsonElement v) => type.Name switch
            {
                PrimitiveType.String => v.GetString()!,
                PrimitiveType.Date => DateOnly.ParseExact(v.GetString()!, "yyyy-MM-dd", CultureInfo.InvariantCulture),
                _ => v.GetInt64(),
            };
            var column = new ColumnPath(key);
            parts.Add(Predicate.Ge(column, Value(lo)));
            parts.Add(Predicate.Le(column, Value(hi)));
        }
        return parts.Count == 0 ? null : Predicate.And([.. parts]);
    }

    // ------------------------------------------------------------------
    // Planning in the engine
    // ------------------------------------------------------------------

    /// <summary>
    /// The full join (<see cref="MergeJoin.Join"/>) of the candidate files' rows (table columns, row index, file index)
    /// and the source's columns, those written cast to their types.
    /// </summary>
    private static LazyFrameHandle Join(
        DmlTable table, IReadOnlyList<AddAction> candidates, DataFrameHandle sourceRows, StructType tableSchema, StructType sourceSchema,
        StructType writtenSchema, IReadOnlyDictionary<string, MergeStructs.Shape> sourceShapes, string[] keys)
    {
        LazyFrameHandle target = table.ScanCandidates(candidates, maintainOrder: true) ?? EmptyTarget(tableSchema, table.RowIdColumns);
        List<(string, ExprHandle)> columns = [];
        foreach (StructField field in sourceSchema.Fields)
        {
            // A source column written takes the type it is written as (a value that does not fit fails); others are only read.
            // One whose struct fields differ from the table's is brought to them as the rows are written (NewRowColumns).
            ExprHandle value = PolarsWrapper.Col(field.Name);
            if (writtenSchema.Field(field.Name) is { } written
                && !(StructShape(written.Type) is { } shape && MergeStructs.Compare(sourceShapes[field.Name], shape, field.Name).Kind != MergeStructs.Difference.None))
            {
                using DataTypeHandle engineType = DeltaKernelScan.EngineType(written.Type);
                value = PolarsWrapper.ExprCast(value, PolarsWrapper.DataTypeExprFromDataType(engineType), strict: true, wrapNumerical: false);
            }
            columns.Add((field.Name, value));
        }
        return MergeJoin.Join(target, sourceRows, columns, keys);

        // No target rows, with the columns a scanned file would have.
        static LazyFrameHandle EmptyTarget(StructType schema, string[] rowIdColumns)
        {
            SchemaHandle handle = PolarsWrapper.SchemaCreate();
            try
            {
                foreach (StructField field in schema.Fields)
                {
                    using DataTypeHandle type = DeltaKernelScan.EngineType(field.Type);
                    PolarsWrapper.SchemaAddField(handle, field.Name, type);
                }
                using DataTypeHandle int64 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int64);
                using DataTypeHandle int32 = PolarsWrapper.NewPrimitiveType((int)PlDataType.Int32);
                PolarsWrapper.SchemaAddField(handle, DeltaKernelScan.RowIndexColumn, int64);
                PolarsWrapper.SchemaAddField(handle, FileColumn, int32);
                foreach (string column in rowIdColumns) PolarsWrapper.SchemaAddField(handle, column, int64);
                using DataFrameHandle empty = PolarsWrapper.DataFrameFromSchema(handle, 0);
                return PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(empty));
            }
            finally
            {
                handle.Dispose();
            }
        }
    }

    /// <summary>
    /// Whether a target row matched by more than one source row fails the merge, as in Delta: unless the merge only
    /// inserts, or its one clause of matched rows is an unconditional delete.
    /// </summary>
    private static bool CardinalityChecked(IReadOnlyList<MergeClause> clauses)
    {
        if (clauses.All(static c => c.Kind == MergeClauseKind.NotMatchedInsert)) return false;
        MergeClause[] matched = [.. clauses.Where(static c => c.Kind is MergeClauseKind.MatchedUpdate or MergeClauseKind.MatchedDelete)];
        return !(matched is [{ Kind: MergeClauseKind.MatchedDelete } only] && Unconditional(only));

        // Whether a clause is a condition-less one (the builders give true for none).
        static bool Unconditional(MergeClause clause)
        {
            using ExprHandle always = PolarsWrapper.Lit(true);
            return PolarsWrapper.ExprToString(clause.Condition) == PolarsWrapper.ExprToString(always);
        }
    }

    /// <summary>Whether two source rows have the same keys, none null (null keys match nothing).</summary>
    private static bool KeysRepeat(DataFrameHandle sourceRows, string[] keys)
    {
        ExprHandle notNull = keys.Select(k => PolarsWrapper.IsNotNull(PolarsWrapper.Col(k))).Aggregate(PolarsWrapper.And);
        LazyFrameHandle counted = PolarsWrapper.LazyGroupByAgg(
            PolarsWrapper.LazyFilter(PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(sourceRows)), notNull),
            [.. keys.Select(PolarsWrapper.Col)], [PolarsWrapper.Alias(PolarsWrapper.Len(), "n")], null, maintainOrder: false);
        LazyFrameHandle repeated = PolarsWrapper.LazySlice(PolarsWrapper.LazyFilter(counted, PolarsWrapper.Gt(PolarsWrapper.Col("n"), PolarsWrapper.Lit(1))), 0, 1);
        using DataFrameHandle first = PolarsWrapper.LazyCollect(repeated, PlEngine.Auto);
        return PolarsWrapper.DataFrameHeight(first) > 0;
    }

    /// <summary>
    /// Refuses a clause of whole rows (without evolution) whose source lacks a column of the table, as Spark's UPDATE SET *
    /// and INSERT * refuse it; identity and generated columns, whose values the table gives, are not looked for.
    /// </summary>
    private static void CheckWholeRows(StructType schema, StructType sourceSchema, IReadOnlyList<MergeClause> clauses)
    {
        if (!MergeEvolution.TakesWholeRows(clauses)) return;
        HashSet<string> given = [.. IdentityColumns.Of(schema).Select(static c => c.Name)];
        string[] lacking = [.. schema.Fields
            .Where(f => sourceSchema.Field(f.Name) is null && !given.Contains(f.Name) && !f.Metadata.ContainsKey(Constraints.GenerationExpressionKey))
            .Select(static f => f.Name)];
        if (lacking.Length > 0) throw new DeltaException(MergeEvolution.Lacking(lacking));
    }

    // ------------------------------------------------------------------
    // Applying the plan
    // ------------------------------------------------------------------

    /// <summary>The rows a merge changed, target rows counted once each.</summary>
    private readonly record struct Counts(long Inserted, long MatchedUpdated, long MatchedDeleted, long BySourceUpdated, long BySourceDeleted)
    {
        public long Updated => MatchedUpdated + BySourceUpdated;
        public long Deleted => MatchedDeleted + BySourceDeleted;
    }

    /// <param name="actions">The changed rows' file, row index and action (the first pass).</param>
    /// <param name="changed">The changed rows in full: the query, run again for what is written (the second pass).</param>
    private static Counts Apply(
        DmlTable table, IReadOnlyList<AddAction> candidates, DataFrameHandle actions, LazyFrameHandle changed, StructType schema,
        StructType sourceSchema, IReadOnlyList<MergeClause> clauses, IReadOnlyList<IdentityColumn> generate, DmlPlan plan,
        IReadOnlyDictionary<string, MergeStructs.Shape> sourceShapes, bool canEvolve, CancellationToken cancellationToken)
    {
        if (PolarsWrapper.DataFrameHeight(actions) == 0) return default;
        Snapshot snapshot = table.Snapshot;
        LazyFrameHandle Rows() => PolarsWrapper.LazyClone(changed);

        // The type of an assignment's value over the changed rows (for columns holding structs).
        MergeStructs.Shape TypeOf(ExprHandle value) => MergeStructs.TypeOf(Rows(), value);
        ExprHandle Is(params MergeClauseKind[] kinds) => MergeJoin.Taking(clauses, kinds);

        // Target rows replaced or deleted, per candidate file.
        using RowsByFile hits = TouchedRows(
            PolarsWrapper.LazyFilter(PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(actions)), Is([.. Updates, .. Deletes])));
        long inserted = Count(actions, MergeJoin.Indexes(clauses, MergeClauseKind.NotMatchedInsert));
        long matchedUpdated = Count(actions, MergeJoin.Indexes(clauses, MergeClauseKind.MatchedUpdate));
        long bySourceUpdated = Count(actions, MergeJoin.Indexes(clauses, MergeClauseKind.NotMatchedBySourceUpdate));
        long bySourceDeleted = Count(actions, MergeJoin.Indexes(clauses, MergeClauseKind.NotMatchedBySourceDelete));
        // A target row an unconditional delete takes with several source rows is deleted once (Spark counts it once).
        long touchedRows = hits.TotalRows;
        long matchedDeleted = touchedRows - matchedUpdated - bySourceUpdated - bySourceDeleted;
        long updated = matchedUpdated + bySourceUpdated;

        List<LazyFrameHandle> written = [];
        List<LazyFrameHandle> changes = [];
        try
        {
            // Updated and inserted rows: the values their clause gives (an update's assignments or the source row over
            // the target row, an insert's assignments or the source row). Under row tracking an updated row keeps the
            // target row's id (an inserted one has none: null) and takes the commit's version.
            string[] rowIds = table.RowIdColumns;
            LazyFrameHandle newRows = table.Changed(PolarsWrapper.LazySelect(PolarsWrapper.LazyFilter(Rows(), Is([.. Inserts, .. Updates])),
            [
                .. NewRowColumns(schema, snapshot.Schema, sourceSchema, clauses, generate, sourceShapes, TypeOf, canEvolve), .. rowIds.Select(PolarsWrapper.Col),
                PolarsWrapper.Col(MergeJoin.ClauseColumn),
            ]));
            // An inserted row takes the defaults of the columns its clause gives no value (Spark refuses a source that
            // lacks a column for a whole-row insert instead); then each generated column its clause gives no value is
            // computed from the new row (an inserted row's, an updated row's new values: Spark's); one given is checked.
            var defaults = DeltaColumnDefaults.Of(schema, DateTimeOffset.UtcNow);
            foreach (string column in defaults.Names)
            {
                int[] giving = Giving(clauses, sourceSchema, column);
                newRows = defaults.Fill(newRows, new HashSet<string>(StringComparer.Ordinal) { column }, () => PolarsWrapper.And(
                    Is(Inserts), PolarsWrapper.Not(MergeJoin.InClauses(giving))));
            }
            var generated = DeltaGeneratedColumns.Of(schema);
            foreach (string column in generated.Names)
            {
                int[] giving = Giving(clauses, sourceSchema, column);
                if (giving.Length == 0) newRows = generated.Compute(newRows, new HashSet<string>(StringComparer.Ordinal) { column });
                else newRows = generated.Recompute(newRows, generated.Names.Where(n => n != column).ToHashSet(StringComparer.Ordinal),
                    () => PolarsWrapper.Not(MergeJoin.InClauses(giving)));
            }
            written.Add(Project(PolarsWrapper.LazyClone(newRows), schema, rowIds));

            if (table.ChangeFeedEnabled)
            {
                changes.Add(ChangeRows(PolarsWrapper.LazyFilter(Rows(), Is(Updates)), schema, snapshot.Schema, rowIds, "update_preimage"));
                // A target row deleted with several source rows (an unconditional delete) is one change.
                LazyFrameHandle deletes = PolarsWrapper.LazyUnique(PolarsWrapper.LazyFilter(Rows(), Is(Deletes)),
                    PolarsWrapper.SelectorCols([FileColumn, DeltaKernelScan.RowIndexColumn]), PlUniqueKeepStrategy.First, maintainOrder: false);
                changes.Add(ChangeRows(deletes, schema, snapshot.Schema, rowIds, "delete"));
                changes.Add(DmlTable.WithChangeType(Project(PolarsWrapper.LazyFilter(PolarsWrapper.LazyClone(newRows), Is(Updates)), schema, rowIds), "update_postimage"));
                changes.Add(DmlTable.WithChangeType(Project(PolarsWrapper.LazyFilter(PolarsWrapper.LazyClone(newRows), Is(Inserts)), schema, rowIds), "insert"));
            }
            newRows.Dispose();

            foreach (LazyFrameHandle kept in plan.DropRows(table, candidates, hits)) written.Add(Conform(kept, schema, snapshot.Schema, rowIds));
            if (inserted > 0 || updated > 0 || plan.Rewritten > 0)
            {
                plan.Adds.AddRange(DeltaKernelWrite.WriteFiles(table, EngineExprs.Concat(written)!, schema, plan.Now, checkNotNull: true,
                    cancellationToken: cancellationToken));
            }

            if (changes.Count > 0)
                plan.ChangeFiles.AddRange(DeltaKernelWrite.WriteChangeFiles(table, EngineExprs.Concat(changes)!, schema, cancellationToken));
            return new Counts(inserted, matchedUpdated, matchedDeleted, bySourceUpdated, bySourceDeleted);
        }
        finally
        {
            foreach (LazyFrameHandle frame in written.Concat(changes)) frame.Dispose();
        }

        // The touched target rows per file (a row taken with several source rows once: only an unconditional delete
        // takes such rows, the cardinality check refuses the others).
        static RowsByFile TouchedRows(LazyFrameHandle rows)
        {
            using DataFrameHandle df = PolarsWrapper.LazyCollect(
                PolarsWrapper.LazySelect(rows, [PolarsWrapper.Col(FileColumn), PolarsWrapper.Col(DeltaKernelScan.RowIndexColumn)]), PlEngine.Auto);
            return RowsByFile.Of(df);
        }
    }

    /// <summary>The rows the clauses of <paramref name="indexes"/> take.</summary>
    private static long Count(DataFrameHandle rows, int[] indexes)
    {
        if (indexes.Length == 0) return 0;
        return EngineExprs.Count(PolarsWrapper.LazyFilter(PolarsWrapper.DataFrameToLazy(PolarsWrapper.CloneDataFrame(rows)), MergeJoin.InClauses(indexes)));
    }

    /// <summary>
    /// The identity columns whose values inserted rows get generated (an insert clause gives them no value); refuses
    /// what Spark refuses: an update clause giving an identity column a value, an insert clause giving a GENERATED
    /// ALWAYS one a value.
    /// </summary>
    private static List<IdentityColumn> IdentityToGenerate(StructType tableSchema, StructType sourceSchema, IReadOnlyList<MergeClause> clauses)
    {
        List<IdentityColumn> generate = [];
        foreach (IdentityColumn column in IdentityColumns.Of(tableSchema))
        {
            bool generated = false;
            foreach (MergeClause clause in clauses)
            {
                bool gives = Gives(clause, sourceSchema, column.Name);
                switch (clause.Kind)
                {
                    case MergeClauseKind.MatchedUpdate or MergeClauseKind.NotMatchedBySourceUpdate when gives:
                        throw DeltaKernelIdentity.UpdateNotSupported(column.Name);
                    case MergeClauseKind.NotMatchedInsert when gives && !column.AllowExplicitInsert:
                        throw DeltaKernelIdentity.ExplicitInsert(column.Name);
                    case MergeClauseKind.NotMatchedInsert when !gives:
                        generated = true;
                        break;
                }
            }
            if (generated) generate.Add(column);
        }
        return generate;
    }

    /// <summary>
    /// Whether a clause that writes rows gives <paramref name="column"/> a value: its assignments name it, or (none) the
    /// source has it.
    /// </summary>
    private static bool Gives(MergeClause clause, StructType sourceSchema, string column) =>
        clause.Kind is not (MergeClauseKind.MatchedDelete or MergeClauseKind.NotMatchedBySourceDelete)
        && (clause.Set is { } set ? set.Any(a => a.Column == column) : sourceSchema.Field(column) is not null);

    /// <summary>The indexes of the clauses that give <paramref name="column"/> a value.</summary>
    private static int[] Giving(IReadOnlyList<MergeClause> clauses, StructType sourceSchema, string column) =>
        [.. Enumerable.Range(0, clauses.Count).Where(i => Gives(clauses[i], sourceSchema, column))];

    /// <summary>
    /// The columns of updated and inserted rows over the written schema: the value the row's clause gives (an
    /// assignment, or the source's column for a clause of whole rows); else an update keeps the target's value and an
    /// insert has none (or a generated identity: those in <paramref name="generate"/> get consecutive values).
    /// </summary>
    private static IEnumerable<ExprHandle> NewRowColumns(StructType schema, StructType tableSchema, StructType sourceSchema, IReadOnlyList<MergeClause> clauses,
        IReadOnlyList<IdentityColumn> generate, IReadOnlyDictionary<string, MergeStructs.Shape> sourceShapes, Func<ExprHandle, MergeStructs.Shape> typeOf,
        bool canEvolve)
    {
        foreach (StructField field in schema.Fields)
        {
            bool inTable = tableSchema.Field(field.Name) is not null;
            MergeStructs.Shape? shape = StructShape(field.Type);
            IdentityColumn? identity = generate.FirstOrDefault(c => c.Name == field.Name);
            ExprHandle value = PolarsWrapper.LitNull();
            for (int i = clauses.Count - 1; i >= 0; i--)
            {
                MergeClause clause = clauses[i];
                if (clause.Kind is MergeClauseKind.MatchedDelete or MergeClauseKind.NotMatchedBySourceDelete) continue;
                bool insert = clause.Kind == MergeClauseKind.NotMatchedInsert;
                ExprHandle own = !Gives(clause, sourceSchema, field.Name)
                    ? insert
                        ? identity is null ? PolarsWrapper.LitNull() : DeltaKernelIdentity.Value(identity, InsertOrdinal())
                        : inTable ? TargetValue(field, tableSchema) : PolarsWrapper.LitNull()
                    : clause.Set is { } set
                        ? shape is null
                            ? PolarsWrapper.CloneExpr(set.First(a => a.Column == field.Name).Value)
                            : Fit(PolarsWrapper.CloneExpr(set.First(a => a.Column == field.Name).Value), typeOf(PolarsWrapper.CloneExpr(set.First(a => a.Column == field.Name).Value)), "assignment", false, insert)
                    : shape is null ? PolarsWrapper.Col(field.Name + MergeJoin.SourceSuffix) : Fit(PolarsWrapper.Col(field.Name + MergeJoin.SourceSuffix), sourceShapes[field.Name], "source column", true, insert);
                value = PolarsWrapper.IfElse(PolarsWrapper.Eq(PolarsWrapper.Col(MergeJoin.ClauseColumn), PolarsWrapper.Lit(i)), own, value);

                // A value of a column holding structs, brought to its fields: with evolution, a whole row's struct lacking a
                // field keeps an updated row's value of it and gives an inserted row null; an assigned struct, or one inside a
                // list or map, null in either (Delta's MERGE WITH SCHEMA EVOLUTION).
                ExprHandle Fit(ExprHandle given, MergeStructs.Shape type, string what, bool wholeRows, bool inserted) =>
                    MergeStructs.Fit(given, type, shape, field.Name, what, wholeRows, canEvolve,
                        (path, inCollection) => inserted || inCollection || !wholeRows ? PolarsWrapper.LitNull() : MergeStructs.FieldOf(field.Name, path),
                        static message => new DeltaException(message));
            }
            using DataTypeHandle type = DeltaKernelScan.EngineType(field.Type);
            yield return PolarsWrapper.Alias(
                PolarsWrapper.ExprCast(value, PolarsWrapper.DataTypeExprFromDataType(type), strict: true, wrapNumerical: false), field.Name);
        }

        // The position (0, 1, …) of an inserted row among the inserted rows.
        ExprHandle InsertOrdinal()
        {
            ExprHandle isInsert = EngineExprs.Int64(MergeJoin.Taking(clauses, Inserts));
            return PolarsWrapper.Sub(PolarsWrapper.CumSum(isInsert, false), PolarsWrapper.Lit(1L));
        }
    }

    /// <summary>A table column's value (read by the table's schema) with the struct fields of the schema written (fields an evolution added null).</summary>
    private static ExprHandle TargetValue(StructField written, StructType tableSchema) =>
        StructShape(written.Type) is { } shape && StructShape(tableSchema.Field(written.Name)!.Type) is { } read
            ? MergeStructs.Conform(PolarsWrapper.Col(written.Name), read, shape)
            : PolarsWrapper.Col(written.Name);

    /// <summary>The engine type of a column holding structs; null for others.</summary>
    private static MergeStructs.Shape? StructShape(DeltaType type)
    {
        using DataTypeHandle engine = DeltaKernelScan.EngineType(type);
        return MergeStructs.StructShape(engine);
    }

    /// <summary>Target rows (before the merge) over the written schema, with their row ids, and a change type.</summary>
    private static LazyFrameHandle ChangeRows(LazyFrameHandle rows, StructType schema, StructType tableSchema, string[] rowIds, string changeType) =>
        DmlTable.WithChangeType(Conform(rows, schema, tableSchema, rowIds), changeType);

    /// <summary>
    /// Table rows read under the table's schema, over the written one: widened columns cast, added columns null;
    /// then the <paramref name="rowIds"/> columns as they are.
    /// </summary>
    private static LazyFrameHandle Conform(LazyFrameHandle rows, StructType schema, StructType tableSchema, string[] rowIds) =>
        PolarsWrapper.LazySelect(rows, [.. schema.Fields.Select(field =>
        {
            // Columns of the table in the type written (it may have been widened, its structs given fields); added ones null.
            using DataTypeHandle type = DeltaKernelScan.EngineType(field.Type);
            ExprHandle value = tableSchema.Field(field.Name) is not null ? TargetValue(field, tableSchema) : PolarsWrapper.LitNull();
            return PolarsWrapper.Alias(
                PolarsWrapper.ExprCast(value, PolarsWrapper.DataTypeExprFromDataType(type), strict: true, wrapNumerical: false), field.Name);
        }), .. rowIds.Select(PolarsWrapper.Col)]);

    /// <summary>The schema's columns, then the <paramref name="rowIds"/> columns.</summary>
    private static LazyFrameHandle Project(LazyFrameHandle rows, StructType schema, string[] rowIds) =>
        PolarsWrapper.LazySelect(rows, [.. schema.Fields.Select(f => PolarsWrapper.Col(f.Name)), .. rowIds.Select(PolarsWrapper.Col)]);

    // ------------------------------------------------------------------
    // Commit info
    // ------------------------------------------------------------------

    /// <summary>The operation parameters Spark records for a merge.</summary>
    private static void RecordParameters(Transaction transaction, string[] keys, IReadOnlyList<MergeClause> clauses)
    {
        transaction.WithParameter("predicate", JsonText.StringArray([string.Join(" AND ", keys.Select(k => $"source.{k} = target.{k}"))]));
        string Clauses(Func<MergeClauseKind, bool> which) => JsonText.ObjectArray(clauses.Where(c => which(c.Kind)).Select(c => new Dictionary<string, string>
        {
            ["predicate"] = PolarsWrapper.ExprToString(c.Condition),
            ["actionType"] = Updates.Contains(c.Kind) ? "update" : Inserts.Contains(c.Kind) ? "insert" : "delete",
        }));
        transaction.WithParameter("matchedPredicates", Clauses(k => k is MergeClauseKind.MatchedUpdate or MergeClauseKind.MatchedDelete))
                   .WithParameter("notMatchedPredicates", Clauses(k => k is MergeClauseKind.NotMatchedInsert))
                   .WithParameter("notMatchedBySourcePredicates", Clauses(k => k is MergeClauseKind.NotMatchedBySourceDelete or MergeClauseKind.NotMatchedBySourceUpdate));
    }
}
