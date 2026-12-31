using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Spilling;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Inazuma.Execution;

/// <summary>Rows kept as they came, in a file: batch after batch, or, <paramref name="turned"/>, from the last row to the first.</summary>
/// <param name="file">The file, its own.</param>
/// <param name="schema">The columns of its batches.</param>
/// <param name="batches">The rows, one batch behind another.</param>
/// <param name="at">Where each column of the result lies among them; -1: it is not read.</param>
/// <param name="turned">Whether they are given from the last to the first.</param>
internal sealed class KeptSpill(SpillFile file, Schema schema, List<SpilledBatch> batches, int[] at, bool turned) : SpilledRows
{
    public override long Count { get; } = batches.Sum(static b => (long)b.Rows);

    public override IStageEntry Start(EngineOptions options) => new Reading(this, options.Workers);

    /// <summary>Writes the rows of <paramref name="pieces"/>, its own from now on, behind <paramref name="batches"/>.</summary>
    public static void Write(SpillFile file, List<RecordBatch> pieces, List<SpilledBatch> batches, int threads)
    {
        var written = new SpilledBatch[pieces.Count];
        try
        {
            WorkGroup.For(0, written.Length, threads, p =>
            {
                // A copy of the rows alone: their strings may lie in the memory of a batch that has many more.
                using BlockAppender appender = new(pieces[p].Schema);
                using ArrowBlocks blocks = new();
                using BlockScratch scratch = new();
                blocks.Open(pieces[p], views: true);
                for (int start = 0; start < pieces[p].Length; start += Step)
                {
                    scratch.Reset();
                    int length = Math.Min(Step, pieces[p].Length - start);
                    Span<ColumnBlock> columns = scratch.Rent<ColumnBlock>(pieces[p].ColumnCount);
                    for (int c = 0; c < columns.Length; c++) columns[c] = blocks.Block(c, start, length, scratch);
                    appender.Append(columns, length, scratch, share: false);
                }
                using RecordBatch batch = appender.Take();
                written[p] = file.Write(batch);
            });
        }
        finally
        {
            foreach (RecordBatch piece in pieces) piece.Dispose();
        }
        batches.AddRange(written.Where(static b => b.Rows > 0));
    }

    private const int Step = 2048;

    public override void Dispose() => file.Dispose();

    private sealed class Reading(KeptSpill rows, int threads) : IStageEntry
    {
        private readonly OrderedQueue<SharedRows> _ahead = new(threads, threads, help: false, opened: false, dropped: static lot => lot.Release());
        private int _next;

        public async ValueTask<SharedRows?> NextAsync(bool async, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            while (_next < rows.Batches && _ahead.HasRoom)
            {
                int batch = _next++;
                _ahead.Fork(() => rows.Lot(batch));
            }
            return _ahead.Count == 0 ? null : await _ahead.TakeAsync(async).ConfigureAwait(false);
        }

        public void Dispose() => _ahead.Dispose();
    }

    private int Batches => batches.Count;

    private SharedRows Lot(int number)
    {
        SpilledBatch batch = batches[turned ? batches.Count - 1 - number : number];
        return new(KeptPieces.Of([file.Read(batch, schema)], at, threads: 1, turned), batch.Rows);
    }
}
