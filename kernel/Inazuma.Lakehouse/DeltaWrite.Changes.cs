using Apache.Arrow;
using Kaminari.Inazuma.Files;
using Kaminari.Samidare;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Scan;
using Kaminari.Seseragi.Lakehouse.Engine;
using Kaminari.Seseragi.Lakehouse.Storage;

namespace Kaminari.Inazuma.Lakehouse;

// Rows of the table that are updated or deleted. A query gives those rows alone, each with its place; then each file they are in is removed, if none of its other rows is left, or they are
// marked in its deletion vector, if the table has those, or its other rows are written again.
internal sealed partial class DeltaWrite
{
    /// <summary>Updates or deletes rows, and commits that, if there are any; gives how many there were.</summary>
    /// <param name="scan">The version the query reads, with the places of rows.</param>
    /// <param name="query">
    /// The rows taken, each with the index of its file and its number there as the last two columns: of an update behind the values it will have (<see cref="Plan"/>), of a delete alone. Null: all there are are deleted.
    /// </param>
    /// <param name="updates">Whether they are updated.</param>
    /// <param name="condition">What is said of the rows taken, for the log.</param>
    /// <param name="compile">Makes a query of a plan.</param>
    /// <param name="inspect">Sees each batch of updated rows before it is written, and may refuse it.</param>
    /// <param name="async">Whether files and the log are waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it, until its commit is sent.</param>
    /// <exception cref="NotSupportedException">The table numbers its rows.</exception>
    /// <exception cref="DeltaInvariantViolationException">A row breaks a rule of the table.</exception>
    /// <exception cref="DeltaCommitConflictException">Another writer changed the table.</exception>
    public async ValueTask<long> ChangeAsync(DeltaScan scan, CompiledQuery? query, bool updates, string condition, Func<PlannedTable, CompiledQuery> compile, Action<RecordBatch> inspect, bool async, CancellationToken cancellationToken)
    {
        Snapshot table = scan.Snapshot;
        TableFeatures.EnsureWritable(table.Protocol, table.Metadata);
        if (RowTracking.IsEnabled(table.Protocol, table.Metadata))
            throw new NotSupportedException($"The Delta table at '{directory}' tracks its rows ({RowTracking.EnableKey}), whose ids a row written again would have to keep: its rows are not updated or deleted by SQL yet.");
        using TrackingFileSystem files = new(new LocalFileSystem(directory));
        try
        {
            DmlPlan plan = new(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            long rows = 0;
            if (query is not null) rows = await PlanAsync(plan, files, scan, query, updates, compile, inspect, async, cancellationToken).ConfigureAwait(false);
            else
            {
                // (Who reads the changes takes the rows of removed files for deleted ones.)
                for (int f = 0; f < table.Files.Count; f++)
                {
                    rows += await scan.LiveRowsAsync(f, async, cancellationToken).ConfigureAwait(false);
                    plan.Remove(table.Files[f]);
                }
            }
            if (plan.IsEmpty) return rows;
            // (Whether a row is taken may hang on any other: as if all had been read.)
            Transaction transaction = Transaction.Start(files, table, updates ? "UPDATE" : "DELETE").ReadPredicate(null).ReadFiles(table.Files).WithParameter("predicate", JsonText.StringArray([condition]));
            plan.AddTo(transaction);
            transaction.WithMetric(updates ? "numUpdatedRows" : "numDeletedRows", rows);
            await TableCommits.CommitAsync(transaction, files, directory, async, cancellationToken).ConfigureAwait(false);
            return rows;
        }
        finally
        {
            await files.RollbackAsync(async, CancellationToken.None).ConfigureAwait(false);
        }
    }

    // Writes the files there will be, and says which go.
    private async ValueTask<long> PlanAsync(DmlPlan plan, TrackingFileSystem files, DeltaScan scan, CompiledQuery query, bool updates, Func<PlannedTable, CompiledQuery> compile, Action<RecordBatch> inspect, bool async, CancellationToken cancellationToken)
    {
        bool feeds = DmlPlan.FeedsChanges(scan.Snapshot);
        using DeltaFiles data = new(files, _schema, _partitions, _properties, isChangeData: false), changes = new(files, _schema, _partitions, _properties, isChangeData: true);
        try
        {
            using RowsByFile taken = await TakenAsync(query, updates ? WriteUpdated : null, async, cancellationToken).ConfigureAwait(false);
            if (taken.Count == 0) return 0;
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
            if (again.Count > 0) await CopyAsync(scan.Part(again, others: true), data, null).ConfigureAwait(false);
            if (feeds) await CopyAsync(scan.Part(taken, others: false), changes, updates ? "update_preimage" : "delete").ConfigureAwait(false);
            // (The rows a DELETE keeps are not checked, as Spark does not.)
            plan.Adds.AddRange(DataFiles.Added(await data.FinishAsync(async).ConfigureAwait(false), _schema, _partitions, plan.Now, _properties, checkNotNull: updates));
            foreach (WrittenFile file in await changes.FinishAsync(async).ConfigureAwait(false))
            {
                plan.ChangeFiles.Add(new() { Path = StorageLocations.Encode(file.Relative), PartitionValues = DataFiles.Logged(file.Values, _schema, _partitions), Size = file.Size });
                file.Footer.Dispose();
            }
            return taken.TotalRows;
        }
        catch
        {
            await data.GiveUpAsync(async).ConfigureAwait(false);
            await changes.GiveUpAsync(async).ConfigureAwait(false);
            throw;
        }

        async ValueTask WriteUpdated(RecordBatch batch)
        {
            inspect(batch);
            Verify(batch);
            data.Write(batch);
            if (feeds) changes.Write(batch, "update_postimage");
            await data.HoldMemoryAsync(async).ConfigureAwait(false);
            await changes.HoldMemoryAsync(async).ConfigureAwait(false);
        }

        // Rows of the table as they are, into new files.
        async ValueTask CopyAsync(DeltaScan part, DeltaFiles into, string? change)
        {
            DeltaBatchSource source = new(Path.GetFileName(directory), part, [.. part.Columns.FieldsList.Select(static f => new TableColumn(f.Name, f.Name))]);
            PlannedTable own = SqlFrontend.Table(source.Name, LogicalPlan.NewScan(LogicalPlanSource.NewSlot(0), source.Schema), [SourceBinding.NewTable(source)]);
            bool isChecked = updates && change is null;
            using IBatchStream run = compile(isChecked ? Checked(own, []) : own).Execute();
            while (await run.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
            {
                using (batch)
                {
                    if (batch.Length == 0) continue;
                    if (isChecked) Verify(batch);
                    into.Write(batch, change);
                }
                await into.HoldMemoryAsync(async).ConfigureAwait(false);
            }
        }
    }

    // The places of the rows a query gives, each batch handed on before.
    private static async ValueTask<RowsByFile> TakenAsync(CompiledQuery query, Func<RecordBatch, ValueTask>? use, bool async, CancellationToken cancellationToken)
    {
        using RowsByFile.Builder places = new();
        using IBatchStream run = query.Execute();
        while (await run.ReadAsync(async, cancellationToken).ConfigureAwait(false) is { } batch)
        {
            using (batch)
            {
                if (batch.Length == 0) continue;
                if (use is not null) await use(batch).ConfigureAwait(false);
                places.Add(((Int32Array)batch.Column(batch.ColumnCount - 2)).Values, ((Int64Array)batch.Column(batch.ColumnCount - 1)).Values);
            }
        }
        return places.Build();
    }
}
