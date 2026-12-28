using Apache.Arrow;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Arrow.Ipc;
using Kaminari.Seseragi.Files.IO;

namespace Kaminari.Seseragi.Files.Ipc;

/// <summary>What the messages of Arrow IPC files say of a dataset: its rows; and samples of columns, a few record batches apart. (Nothing in them tells of values.)</summary>
internal sealed class IpcDatasetStatistics(IpcDataset dataset) : DatasetStatistics(dataset.Store, dataset.Files)
{
    /// <summary>The most batches of a file whose messages are read for an estimate, the batches a sample is taken from.</summary>
    private const int MostMessages = 64, Places = 4;

    private readonly int[] _batches = new int[dataset.Files.Count]; // of each file looked at; -1: a stream's, which are not known beforehand

    private IpcFile Open(int index) => DualMode.Sync(IpcDataset.OpenFileAsync(dataset.Store, dataset.Files[index], dataset.Footers, index, map: false, useAsync: false, default, dataset.Options.FooterCache));

    protected override FileRows Rows(int index, bool exactly)
    {
        using IpcFile file = Open(index);
        long bytes = file.Source.Length;
        _batches[index] = file.IsStream ? -1 : file.BatchCount;
        if (exactly) return new(DualMode.Sync(file.RowCountAsync(useAsync: false, default)), Exact: true, bytes);
        int most = Remote ? 1 : MostMessages;
        double rows = 0;
        if (file.Stream is { } stream)
        {
            DualMode.Sync(stream.ScanAheadAsync(most, useAsync: false, default));
            var (known, over) = stream.Progress;
            for (int b = 0; b < known; b++) rows += stream.BatchAt(b).Rows;
            if (over || known == 0) return new(rows, Exact: over && stream.Failure is null, bytes);
            IpcBlock last = stream.BatchAt(known - 1).Block;
            return new(rows * bytes / (last.Offset + last.MetadataLength + last.BodyLength), Exact: false, bytes);
        }
        int count = file.BatchCount, read = Math.Min(count, most);
        for (int m = 0; m < read; m++) rows += DualMode.Sync(file.BatchRowsAsync((int)((long)m * count / read), useAsync: false, default));
        return new(read == count ? rows : rows / read * count, Exact: read == count, bytes);
    }

    protected override (List<RecordBatch> Pieces, bool Whole)? PiecesOf(string column)
    {
        if (dataset.Options.CaseInsensitiveNames || dataset.FileSchema.GetFieldIndex(column) < 0 || dataset.PartitionSchema?.GetFieldIndex(column) >= 0 || _batches.Any(static b => b < 0)) return null;
        (int File, int Batch)[] places = [.. _batches.SelectMany(static (n, f) => Enumerable.Range(0, n).Select(b => (f, b)))];
        int read = Math.Min(places.Length, Places);
        List<RecordBatch> pieces = [];
        try
        {
            for (int s = 0; s < read; s++)
            {
                var (f, b) = places[(int)((2L * s + 1) * places.Length / (2 * read))];
                using IpcFile file = Open(f);
                if (file.Schema.GetFieldIndex(column) < 0) return null;
                pieces.Add(file.ReadBatch(b, new IpcReadOptions { Columns = [column], MaxDegreeOfParallelism = 1, MemoryMap = IpcMemoryMap.Auto }));
            }
            (List<RecordBatch>, bool)? found = (pieces, read == places.Length);
            pieces = [];
            return found;
        }
        finally
        {
            foreach (RecordBatch piece in pieces) piece.Dispose();
        }
    }
}
