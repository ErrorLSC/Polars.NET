using Kaminari.Sazanami.Bitmaps;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Seseragi.Lakehouse.Delta.Actions;
using Kaminari.Seseragi.Lakehouse.Engine;

namespace Kaminari.Seseragi.Lakehouse.Delta;

/// <summary>
/// The rows of each data file an operation touches, keyed by the file's index among those it looked at, as native bitmaps; disposing
/// it disposes them.
/// </summary>
internal sealed class RowsByFile : Dictionary<int, RoaringBitmap64>, IDisposable
{
    /// <summary>The rows touched in all files.</summary>
    public long TotalRows => Values.Sum(static r => r.Cardinality);

    /// <summary>The rows of these and those of others, as bitmaps of their own.</summary>
    public RowsByFile Union(RowsByFile others)
    {
        RowsByFile all = [];
        foreach (var (file, rows) in this) all.Add(file, others.TryGetValue(file, out RoaringBitmap64? more) ? rows.Union(more) : rows.Clone());
        foreach (var (file, rows) in others)
        {
            if (!ContainsKey(file)) all.Add(file, rows.Clone());
        }
        return all;
    }

    public void Dispose()
    {
        foreach (RoaringBitmap64 rows in Values) rows.Dispose();
        Clear();
    }

    /// <summary>Collects the places of rows, which come in any order. Not thread-safe.</summary>
    public sealed class Builder : IDisposable
    {
        private readonly Dictionary<int, RoaringBitmap64.Builder> _files = [];

        /// <summary>Adds rows, each by its file and its number there.</summary>
        public void Add(ReadOnlySpan<int> files, ReadOnlySpan<long> rows)
        {
            // (The rows of a file come together, as they are read.)
            while (files.Length > 0)
            {
                int file = files[0], run = files.IndexOfAnyExcept(file) is > 0 and var end ? end : files.Length;
                if (!_files.TryGetValue(file, out RoaringBitmap64.Builder? builder)) _files[file] = builder = new();
                builder.AddRange(rows[..run]);
                files = files[run..];
                rows = rows[run..];
            }
        }

        /// <summary>The rows added, by file; one that came more than once is there once.</summary>
        public RowsByFile Build()
        {
            RowsByFile result = [];
            try
            {
                foreach (var (file, builder) in _files) result.Add(file, builder.Build());
                return result;
            }
            catch
            {
                result.Dispose();
                throw;
            }
        }

        public void Dispose()
        {
            foreach (RoaringBitmap64.Builder builder in _files.Values) builder.Dispose();
        }
    }
}

/// <summary>The rows a MERGE changed, each row of the table counted once; <c>Alone</c> are those that meet no row of its source.</summary>
internal readonly record struct MergedRows(long Inserted, long MatchedUpdated, long MatchedDeleted, long AloneUpdated, long AloneDeleted)
{
    public long Updated => MatchedUpdated + AloneUpdated;
    public long Deleted => MatchedDeleted + AloneDeleted;
}

/// <summary>The actions a row-level operation commits, collected file by file.</summary>
internal sealed class DmlPlan(long now)
{
    private readonly List<(AddAction File, RoaringBitmap64 Rows)> _marked = [];

    public long Now => now;
    public List<RemoveAction> Removes { get; } = [];
    public List<AddAction> Adds { get; } = [];
    public List<CdcAction> ChangeFiles { get; } = [];
    /// <summary>The rows that files written again keep (<see cref="Touch"/>).</summary>
    public long CopiedRows { get; private set; }
    public int VectorsAdded { get; private set; }
    /// <summary>The files written again for the rows they keep (<see cref="Touch"/>).</summary>
    public int Rewritten { get; private set; }

    public bool IsEmpty => Removes.Count == 0 && Adds.Count == 0;

    /// <summary>Whether a table's new deleted rows are marked in deletion vectors: the feature is supported and turned on.</summary>
    public static bool MarksRows(Snapshot table) =>
        table.Protocol.MinWriterVersion >= 7
        && (table.Protocol.WriterFeatures ?? []).Contains(TableFeatures.DeletionVectors)
        && TableFeatures.IsTrue(table.Metadata.Configuration, TableFeatures.EnableDeletionVectorsKey);

    /// <summary>Whether a table's changed rows are also written as change data.</summary>
    public static bool FeedsChanges(Snapshot table) => TableFeatures.IsTrue(table.Metadata.Configuration, ChangeFeed.EnableKey);

    /// <summary>Removes a data file (as it is now, deletion vector included).</summary>
    /// <param name="file">The file.</param>
    /// <param name="dataChange">False when the rows stay in the table, rewritten elsewhere (optimize).</param>
    public void Remove(AddAction file, bool dataChange = true) => Removes.Add(file.ToRemove(now, dataChange));

    /// <summary>
    /// Takes rows out of a data file: the file goes when they are all it has; else they are marked where the table marks
    /// rows (<see cref="MarkAsync"/> then writes the vectors of all such files); else the file goes too, and its other rows
    /// are to be written again.
    /// </summary>
    /// <param name="file">The file.</param>
    /// <param name="rows">The rows updated or deleted, none of them deleted before; the caller's, who keeps them until <see cref="MarkAsync"/> is done.</param>
    /// <param name="live">How many rows the file has that were not deleted before.</param>
    /// <param name="marks">Whether the table marks rows (<see cref="MarksRows"/>).</param>
    /// <returns>Whether the caller writes the file's other rows again.</returns>
    public bool Touch(AddAction file, RoaringBitmap64 rows, long live, bool marks)
    {
        long others = live - rows.Cardinality;
        if (others > 0 && marks)
        {
            _marked.Add((file, rows));
            return false;
        }
        Remove(file);
        if (others <= 0) return false;
        CopiedRows += others;
        Rewritten++;
        return true;
    }

    /// <summary>
    /// Marks the rows gathered by <see cref="Touch"/> deleted with deletion vectors, merged with the vectors their files
    /// have: writes one vector file, then removes each file and adds it back with its new vector.
    /// </summary>
    public void Mark(IWritableFileSystem fileSystem, Snapshot table) => DualMode.Sync(MarkAsync(fileSystem, table, async: false, default));

    /// <inheritdoc cref="Mark"/>
    public async ValueTask MarkAsync(IWritableFileSystem fileSystem, Snapshot table, bool async, CancellationToken cancellationToken)
    {
        if (_marked.Count == 0) return;
        List<DeletionVector> vectors = [];
        IReadOnlyList<DeletionVectorDescriptor> descriptors;
        try
        {
            foreach (var (file, rows) in _marked)
            {
                if (file.DeletionVector is null)
                {
                    vectors.Add(new DeletionVector(rows.Clone()));
                    continue;
                }
                using DeletionVector old = await DeletionVector.ReadAsync(fileSystem, file.DeletionVector, async, cancellationToken).ConfigureAwait(false);
                vectors.Add(new DeletionVector(old.Rows.Union(rows)));
            }
            descriptors = await DeletionVector.WriteFileAsync(
                fileSystem, vectors, FilePrefixes.ForDeletionVectors(table.Metadata.Configuration), async, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            foreach (DeletionVector vector in vectors) vector.Dispose();
        }
        for (int i = 0; i < _marked.Count; i++)
        {
            AddAction file = _marked[i].File;
            Remove(file);
            Adds.Add(new AddAction
            {
                Path = file.Path,
                PartitionValues = file.PartitionValues,
                Size = file.Size,
                ModificationTime = file.ModificationTime,
                DataChange = true,
                Stats = FileStats.WithLooseBounds(file.Stats),
                Tags = file.Tags,
                DeletionVector = descriptors[i],
                BaseRowId = file.BaseRowId,
                DefaultRowCommitVersion = file.DefaultRowCommitVersion,
                ClusteringProvider = file.ClusteringProvider,
            });
            VectorsAdded++;
        }
        _marked.Clear();
    }

    /// <summary>Adds the plan's actions to the transaction, with the metrics every row-level operation records.</summary>
    public void AddTo(Transaction transaction)
    {
        foreach (RemoveAction remove in Removes) transaction.Add(remove);
        foreach (AddAction add in Adds) transaction.Add(add);
        foreach (CdcAction cdc in ChangeFiles) transaction.Add(cdc);
        transaction.WithMetric("numRemovedFiles", Removes.Count)
                   .WithMetric("numAddedFiles", Adds.Count)
                   .WithMetric("numDeletionVectorsAdded", VectorsAdded)
                   .WithMetric("numDeletionVectorsRemoved", Removes.Count(static r => r.DeletionVector is not null))
                   .WithMetric("numAddedChangeFiles", ChangeFiles.Count)
                   .WithMetric("numCopiedRows", CopiedRows);
    }

    /// <summary>Adds the actions of a MERGE, with the metrics Spark records for one behind those of every operation.</summary>
    /// <param name="transaction">The commit.</param>
    /// <param name="sourceRows">How many rows its source had.</param>
    /// <param name="rows">What it changed.</param>
    public void AddMergeTo(Transaction transaction, long sourceRows, MergedRows rows)
    {
        AddTo(transaction);
        transaction.WithMetric("numSourceRows", sourceRows)
                   .WithMetric("numTargetRowsInserted", rows.Inserted)
                   .WithMetric("numTargetRowsUpdated", rows.Updated)
                   .WithMetric("numTargetRowsDeleted", rows.Deleted)
                   .WithMetric("numTargetRowsMatchedUpdated", rows.MatchedUpdated)
                   .WithMetric("numTargetRowsMatchedDeleted", rows.MatchedDeleted)
                   .WithMetric("numTargetRowsNotMatchedBySourceUpdated", rows.AloneUpdated)
                   .WithMetric("numTargetRowsNotMatchedBySourceDeleted", rows.AloneDeleted)
                   .WithMetric("numTargetRowsCopied", CopiedRows)
                   .WithMetric("numOutputRows", rows.Inserted + rows.Updated + CopiedRows)
                   .WithMetric("numTargetFilesAdded", Adds.Count)
                   .WithMetric("numTargetFilesRemoved", Removes.Count)
                   .WithMetric("numTargetChangeFilesAdded", ChangeFiles.Count)
                   .WithMetric("numTargetDeletionVectorsAdded", VectorsAdded);
    }
}
