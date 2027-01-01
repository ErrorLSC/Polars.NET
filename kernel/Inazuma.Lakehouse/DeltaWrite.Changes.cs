using Apache.Arrow;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Samidare.Sql;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Sazanami.Buffers;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Scan;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;
using Microsoft.FSharp.Collections;

namespace Kaminari.Inazuma.Lakehouse;

internal enum DeltaOperation { Update, Delete, Merge }

/// <summary>What a statement does with rows of a table.</summary>
/// <param name="Operation">What it is.</param>
/// <param name="Parameters">What the log says of it: names, and values as JSON.</param>
/// <param name="MeetsOnce">Whether a row of the table that comes twice is one too many: a MERGE updates it.</param>
/// <param name="SourceRows">How many rows a MERGE read of its source.</param>
internal sealed record DeltaChange(DeltaOperation Operation, IReadOnlyList<(string Name, string Json)> Parameters, bool MeetsOnce = false, long SourceRows = 0);

/// <summary>A row of the table meets several of a MERGE's source (<see cref="DeltaChange.MeetsOnce"/>); which one the caller looks for.</summary>
internal sealed class RowMetTwiceException : Exception;

// Rows of the table that are updated or deleted, and new ones. A query gives those rows alone, each with its place; then each file they are in is removed, if none of its other rows is left, or they are
// marked in its deletion vector, if the table has those, or its other rows are written again.
internal sealed partial class DeltaWrite
{
    private readonly record struct Changed(long Updated, long Deleted, long Inserted)
    {
        public long All => Updated + Deleted + Inserted;
    }

    /// <summary>Updates, deletes or merges rows, and commits that, if there are any; gives how many there were.</summary>
    /// <param name="scan">The version the query reads, with the places of rows.</param>
    /// <param name="rows">
    /// The rows something is done with, each with the index of its file and its number there as the last two columns: of a delete alone, else behind the values it will have (<see cref="Plan"/>), and of a merge behind its mark
    /// (<see cref="SqlChanges"/>; null: nothing is done). Null: all there are are deleted.
    /// </param>
    /// <param name="change">What is done.</param>
    /// <param name="compile">Makes a query of a plan.</param>
    /// <param name="inspect">Sees each batch of rows before it is written, and may refuse it.</param>
    /// <param name="async">Whether files and the log are waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it, until its commit is sent.</param>
    /// <exception cref="NotSupportedException">The table numbers its rows.</exception>
    /// <exception cref="RowMetTwiceException">A row is there twice.</exception>
    /// <exception cref="DeltaInvariantViolationException">A row breaks a rule of the table.</exception>
    /// <exception cref="DeltaCommitConflictException">Another writer changed the table.</exception>
    public async ValueTask<long> ChangeAsync(DeltaScan scan, PlannedTable? rows, DeltaChange change, Func<PlannedTable, CompiledQuery> compile, Action<RecordBatch> inspect, bool async, CancellationToken cancellationToken)
    {
        Snapshot table = scan.Snapshot;
        TableFeatures.EnsureWritable(table.Protocol, table.Metadata);
        if (RowTracking.IsEnabled(table.Protocol, table.Metadata))
            throw new NotSupportedException($"The Delta table at '{directory}' tracks its rows ({RowTracking.EnableKey}), whose ids a row written again would have to keep: its rows are not updated, deleted or merged by SQL yet.");
        using TrackingFileSystem files = new(new LocalFileSystem(directory));
        try
        {
            DmlPlan plan = new(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            Changed done;
            if (change.Operation == DeltaOperation.Delete && await WholeFilesAsync(scan, rows, compile, async, cancellationToken).ConfigureAwait(false) is { } whole)
            {
                // (Who reads the changes takes the rows of removed files for deleted ones.)
                long deleted = 0;
                foreach (int f in whole)
                {
                    long own = await scan.LiveRowsAsync(f, async, cancellationToken).ConfigureAwait(false);
                    if (own == 0 && rows is not null) continue;
                    deleted += own;
                    plan.Remove(table.Files[f]);
                }
                done = new(0, deleted, 0);
            }
            else done = await PlanAsync(plan, files, scan, compile(rows!), change, compile, inspect, async, cancellationToken).ConfigureAwait(false);
            if (plan.IsEmpty) return done.All;
            // (Whether a row is taken may hang on any other: as if all had been read.)
            Transaction transaction = Transaction.Start(files, table, change.Operation switch { DeltaOperation.Update => "UPDATE", DeltaOperation.Delete => "DELETE", _ => "MERGE" }).ReadPredicate(null).ReadFiles(table.Files);
            foreach (var (name, json) in change.Parameters) transaction.WithParameter(name, json);
            plan.AddTo(transaction);
            _ = change.Operation switch
            {
                DeltaOperation.Update => transaction.WithMetric("numUpdatedRows", done.Updated),
                DeltaOperation.Delete => transaction.WithMetric("numDeletedRows", done.Deleted),
                _ => transaction.WithMetric("numSourceRows", change.SourceRows)
                    .WithMetric("numTargetRowsInserted", done.Inserted)
                    .WithMetric("numTargetRowsUpdated", done.Updated)
                    .WithMetric("numTargetRowsDeleted", done.Deleted)
                    .WithMetric("numTargetRowsCopied", plan.CopiedRows)
                    .WithMetric("numOutputRows", done.Inserted + done.Updated + plan.CopiedRows)
                    .WithMetric("numTargetFilesAdded", plan.Adds.Count)
                    .WithMetric("numTargetFilesRemoved", plan.Removes.Count)
                    .WithMetric("numTargetChangeFilesAdded", plan.ChangeFiles.Count)
                    .WithMetric("numTargetDeletionVectorsAdded", plan.VectorsAdded),
            };
            await TableCommits.CommitAsync(transaction, files, directory, async, cancellationToken).ConfigureAwait(false);
            return done.All;
        }
        finally
        {
            await files.RollbackAsync(async, CancellationToken.None).ConfigureAwait(false);
        }
    }

    // The files all of whose rows a DELETE takes, where the log tells: every one without a condition, and where that reads nothing but what the table is partitioned by those whose values meet it. Null: the rows tell.
    private static async ValueTask<IReadOnlyList<int>?> WholeFilesAsync(DeltaScan scan, PlannedTable? rows, Func<PlannedTable, CompiledQuery> compile, bool async, CancellationToken cancellationToken)
    {
        int count = scan.Snapshot.Files.Count;
        if (rows is null) return [.. Enumerable.Range(0, count)];
        if (SqlFrontend.ConditionOf(rows) is not { } condition || !ScalarExprOps.collectColumns(condition).All(scan.Snapshot.PartitionColumns.Contains)) return null;
        if (count == 0) return [];
        // (A row for each file: its values, and its index. They are the dataset's, which outlives this.)
        var partitions = scan.Dataset.Partitions!;
        Schema schema = new(partitions.Fields, null);
        MemoryBatchSource files = new("files", schema, [new RecordBatch(schema, partitions.Columns, count)]);
        LogicalPlan plan = LogicalPlan.NewProject(LogicalPlan.NewFilter(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), files.Schema), condition),
            ListModule.OfSeq([Tuple.Create(SqlChanges.File, ScalarExpr.NewColumn(SqlChanges.File))]));
        List<int> whole = [];
        using IBatchStream run = compile(SqlFrontend.Table("files", plan, [SourceBinding.NewTable(files)])).Execute();
        while (await run.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
        {
            using (batch) whole.AddRange(((Int32Array)batch.Column(0)).Values);
        }
        return whole;
    }

    // Writes the files there will be, and says which go.
    private async ValueTask<Changed> PlanAsync(DmlPlan plan, TrackingFileSystem files, DeltaScan scan, CompiledQuery query, DeltaChange change, Func<PlannedTable, CompiledQuery> compile, Action<RecordBatch> inspect, bool async, CancellationToken cancellationToken)
    {
        bool feeds = DmlPlan.FeedsChanges(scan.Snapshot), isDelete = change.Operation == DeltaOperation.Delete;
        using DeltaFiles data = new(files, _schema, _partitions, _properties, isChangeData: false), changes = new(files, _schema, _partitions, _properties, isChangeData: true);
        try
        {
            using RowsByFile.Builder updatedAt = new(), deletedAt = new();
            long inserted = await TakeAsync().ConfigureAwait(false);
            using RowsByFile updated = updatedAt.Build(), deleted = deletedAt.Build(), taken = updated.Union(deleted);
            Changed done = new(updated.TotalRows, deleted.TotalRows, inserted);
            if (done.All == 0) return done;
            using RowsByFile again = [];
            List<(AddAction, RoaringBitmap64)> marked = [];
            bool marks = DmlPlan.MarksRows(scan.Snapshot);
            foreach (var (index, rows) in taken.OrderBy(static f => f.Key))
            {
                AddAction file = scan.Snapshot.Files[index];
                long others = await scan.LiveRowsAsync(index, async, cancellationToken).ConfigureAwait(false) - rows.Cardinality;
                if (others > 0 && marks)
                {
                    marked.Add((file, rows));
                    continue;
                }
                plan.Remove(file);
                if (others <= 0) continue;
                again.Add(index, rows.Clone());
                plan.CopiedRows += others;
                plan.Rewritten++;
            }
            await plan.MarkDeletedAsync(files, scan.Snapshot, marked, async, cancellationToken).ConfigureAwait(false);
            if (again.Count > 0) await CopyAsync(scan.Part(again, others: true), data, null, isChecked: !isDelete, compile, async, cancellationToken).ConfigureAwait(false);
            if (feeds && updated.Count > 0) await CopyAsync(scan.Part(updated, others: false), changes, "update_preimage", isChecked: false, compile, async, cancellationToken).ConfigureAwait(false);
            if (feeds && deleted.Count > 0) await CopyAsync(scan.Part(deleted, others: false), changes, "delete", isChecked: false, compile, async, cancellationToken).ConfigureAwait(false);
            // (The rows a DELETE keeps are not checked, as Spark does not.)
            plan.Adds.AddRange(DataFiles.Added(await data.FinishAsync(async).ConfigureAwait(false), _schema, _partitions, plan.Now, _properties, checkNotNull: !isDelete));
            foreach (WrittenFile file in await changes.FinishAsync(async).ConfigureAwait(false))
            {
                plan.ChangeFiles.Add(new() { Path = StorageLocations.Encode(file.Relative), PartitionValues = DataFiles.Logged(file.Values, _schema, _partitions), Size = file.Size });
                file.Footer.Dispose();
            }
            return done;

            // Writes the rows as they will be, and notes the places of those that were there; gives how many are new.
            async ValueTask<long> TakeAsync()
            {
                long added = 0, met = 0;
                using RowsByFile.Builder metAt = new();
                using (IBatchStream run = query.Execute())
                {
                    while (await run.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
                    {
                        using (batch)
                        {
                            if (batch.Length == 0) continue;
                            if (change.Operation != DeltaOperation.Merge)
                            {
                                if (!isDelete) await WriteAsync(batch, "update_postimage").ConfigureAwait(false);
                                Note(batch, isDelete ? deletedAt : updatedAt);
                                continue;
                            }
                            if (change.MeetsOnce)
                            {
                                using RecordBatch? there = Those(batch, batch.ColumnCount - 2, null);
                                if (there is not null) Note(there, metAt);
                                met += there?.Length ?? 0;
                            }
                            int mark = batch.ColumnCount - 3;
                            using RecordBatch? changed = Those(batch, mark, SqlChanges.Updated), gone = Those(batch, mark, SqlChanges.Deleted), made = Those(batch, mark, SqlChanges.Inserted);
                            if (changed is not null)
                            {
                                await WriteAsync(changed, "update_postimage").ConfigureAwait(false);
                                Note(changed, updatedAt);
                            }
                            if (gone is not null) Note(gone, deletedAt);
                            if (made is null) continue;
                            await WriteAsync(made, "insert").ConfigureAwait(false);
                            added += made.Length;
                        }
                    }
                }
                if (!change.MeetsOnce) return added;
                using RowsByFile once = metAt.Build();
                return once.TotalRows == met ? added : throw new RowMetTwiceException();
            }
        }
        catch
        {
            await data.GiveUpAsync(async).ConfigureAwait(false);
            await changes.GiveUpAsync(async).ConfigureAwait(false);
            throw;
        }

        async ValueTask WriteAsync(RecordBatch batch, string kind)
        {
            inspect(batch);
            Verify(batch);
            data.Write(batch);
            if (feeds) changes.Write(batch, kind);
            await data.HoldMemoryAsync(async).ConfigureAwait(false);
            await changes.HoldMemoryAsync(async).ConfigureAwait(false);
        }

        static void Note(RecordBatch batch, RowsByFile.Builder places) => places.Add(((Int32Array)batch.Column(batch.ColumnCount - 2)).Values, ((Int64Array)batch.Column(batch.ColumnCount - 1)).Values);
    }

    private DeltaBatchSource SourceOf(DeltaScan part) => new(Path.GetFileName(directory), part, [.. part.Columns.FieldsList.Select(static f => new TableColumn(f.Name, f.Name))]);

    // What a plan gives over rows of the table.
    private PlannedTable Over(DeltaScan part, Func<LogicalPlan, LogicalSchema, LogicalPlan> plan)
    {
        DeltaBatchSource source = SourceOf(part);
        return SqlFrontend.Table(source.Name, plan(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema), source.Schema), [SourceBinding.NewTable(source)]);
    }

    // Rows of the table as they are, into new files; or as a plan gives them, in an order, or each with its bucket.
    private async ValueTask CopyAsync(DeltaScan part, DeltaFiles into, string? kind, bool isChecked, Func<PlannedTable, CompiledQuery> compile, bool async, CancellationToken cancellationToken, Func<LogicalPlan, LogicalSchema, LogicalPlan>? laid = null)
    {
        PlannedTable own = Over(part, static (rows, _) => rows);
        if (isChecked) own = Checked(own, []);
        if (laid is not null) own = SqlFrontend.Table(own.Name, laid(LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), own.Schema), own.Schema), [SourceBinding.NewTable(own)]);
        using IBatchStream run = compile(own).Execute();
        while (await run.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
        {
            using (batch)
            {
                if (batch.Length == 0) continue;
                if (isChecked) Verify(batch);
                into.Write(batch, kind);
            }
            await into.HoldMemoryAsync(async).ConfigureAwait(false);
        }
    }

    // The rows of a batch with a value in a column of whole numbers, or with that one; null: none.
    private static RecordBatch? Those(RecordBatch batch, int column, int? value)
    {
        Int32Array numbers = (Int32Array)batch.Column(column);
        using NativeArray<int> rows = new(batch.Length);
        int count = 0;
        for (int row = 0; row < batch.Length; row++)
        {
            rows.At(count) = row;
            if (numbers.GetValue(row) is { } own && (value is null || own == value)) count++;
        }
        return count == 0 ? null : count == batch.Length ? ArrowBatches.SliceShared(batch.Schema, [.. batch.Arrays], 0, count) : ArrowTake.Take(batch, rows.AsSpan(0, count));
    }
}
