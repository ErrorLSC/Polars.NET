using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Bitmaps;
using Kaminari.Seseragi.Lakehouse.Delta;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Delta.Scan;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Inazuma.Lakehouse;

// Small files put together, and those with deleted rows written without them: no row of the table is another, and who adds rows meanwhile is not in the way.
internal sealed partial class DeltaWrite
{
    /// <summary>Compacts files, and commits that, if any is worth it; gives how many were replaced, or null where the condition is not of whole partitions.</summary>
    /// <param name="scan">The table as it is, with the places of rows.</param>
    /// <param name="rows">The rows of the partitions that are meant, as a DELETE would take them; null: the whole table.</param>
    /// <param name="condition">The condition by which they are, as it is written.</param>
    /// <param name="compile">Makes a query of a plan.</param>
    /// <param name="async">Whether files and the log are waited for without a thread.</param>
    /// <param name="cancellationToken">Ends it, until its commit is sent.</param>
    /// <exception cref="NotSupportedException">The table is clustered, or numbers its rows.</exception>
    /// <exception cref="DeltaCommitConflictException">Another writer changed one of the files.</exception>
    public async ValueTask<long?> OptimizeAsync(DeltaScan scan, PlannedTable? rows, string condition, Func<PlannedTable, CompiledQuery> compile, bool async, CancellationToken cancellationToken)
    {
        Snapshot table = scan.Snapshot;
        TableFeatures.EnsureWritable(table.Protocol, table.Metadata);
        if (RowTracking.IsEnabled(table.Protocol, table.Metadata))
            throw new NotSupportedException($"The Delta table at '{directory}' tracks its rows ({RowTracking.EnableKey}), whose ids a row written again would have to keep: it is not optimized by SQL yet.");
        if (Clustering.PhysicalColumns(table.DomainMetadata) is { Count: > 0 })
            throw new NotSupportedException($"The Delta table at '{directory}' is clustered (CLUSTER BY), and its files are laid out by those columns: it is not optimized by SQL yet.");
        if (await WholeFilesAsync(scan, rows, compile, async, cancellationToken).ConfigureAwait(false) is not { } chosen) return null;

        Dictionary<AddAction, int> numbers = new(ReferenceEqualityComparer.Instance);
        foreach (int f in chosen) numbers.Add(table.Files[f], f);
        long target = (long)Math.Min(DataFiles.TargetFileSize(_properties), long.MaxValue);
        List<AddAction>[] bins = [.. Compaction.ByPartition(table, numbers.Keys).SelectMany(files => Compaction.Bins(files, target))];
        if (bins.Length == 0) return 0;

        using TrackingFileSystem files = new(new LocalFileSystem(directory));
        try
        {
            DmlPlan plan = new(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            foreach (List<AddAction> bin in bins)
            {
                foreach (AddAction add in DataFiles.Added(await TogetherAsync(files, scan, bin.Select(f => numbers[f]), compile, async, cancellationToken).ConfigureAwait(false), _schema, _partitions, plan.Now, _properties, checkNotNull: false))
                    plan.Adds.Add(Compaction.Rearranged(add));
                foreach (AddAction file in bin) plan.Remove(file, dataChange: false);
            }
            Transaction transaction = Compaction.Begin(files, table, bins.SelectMany(static b => b), JsonText.StringArray(rows is null ? [] : [condition]), []);
            Compaction.AddTo(transaction, plan, chosen.Count);
            await TableCommits.CommitAsync(transaction, files, directory, async, cancellationToken).ConfigureAwait(false);
            return plan.Removes.Count;
        }
        finally
        {
            await files.RollbackAsync(async, CancellationToken.None).ConfigureAwait(false);
        }
    }

    // The rows left in some files of one partition, as one file; none where all are deleted.
    private async ValueTask<List<WrittenFile>> TogetherAsync(TrackingFileSystem files, DeltaScan scan, IEnumerable<int> bin, Func<PlannedTable, CompiledQuery> compile, bool async, CancellationToken cancellationToken)
    {
        using DeltaFiles written = new(files, _schema, _partitions, _properties, isChangeData: false, isWhole: true);
        try
        {
            using RowsByFile none = [];
            foreach (int file in bin) none.Add(file, RoaringBitmap64.Empty());
            await CopyAsync(scan.Part(none, others: true), written, null, isChecked: false, compile, async, cancellationToken).ConfigureAwait(false);
            return await written.FinishAsync(async).ConfigureAwait(false);
        }
        catch
        {
            await written.GiveUpAsync(async).ConfigureAwait(false);
            throw;
        }
    }
}
