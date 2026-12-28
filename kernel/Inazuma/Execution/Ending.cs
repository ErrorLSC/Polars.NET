using Apache.Arrow;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// Rows counted from the end, in order: of the last <paramref name="last"/> rows the first <paramref name="count"/>, but none of the last <paramref name="without"/>. Where there are fewer,
/// those that would lie before the first row are counted too and not there (the third from the end of two rows is none). No more than
/// the last rows are held, and up to some pieces before them (<see cref="Gathering"/>).
/// </summary>
internal sealed class EndSink(KeptColumn[] columns, long last, long count, long without = 0, IReadOnlySet<int>? read = null) : StageSink
{
    private readonly KeptColumn[] _inputs = [.. columns.Where((_, c) => read?.Contains(c) != false).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= KeptColumns.Registers(_inputs);

    public override StageSink Pruned(IReadOnlySet<int> read) => new EndSink(columns, last, count, without, read);

    public override IGathering Start() => new Gathering(this, last, count, without);

    public override bool Merges => false;

    /// <summary>The rows from the end that are still among them, by the pieces they came in: a piece goes once enough rows came behind it.</summary>
    private sealed class Gathering(EndSink sink, long last, long count, long without) : IGathering, IOrderedSink
    {
        private readonly RowGatherer _rows = new(sink._inputs, KeptPieces.MostRows, inPieces: true);

        public Schema Schema => _rows.Schema;

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true)
        {
            _rows.Append(columns, length, scratch, share);
            _rows.KeepLast(last);
        }

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true)
        {
            _rows.Append(columns, length, keep, kept, scratch, share);
            _rows.KeepLast(last);
        }

        public void Append(RecordBatch piece)
        {
            _rows.Append(piece);
            _rows.KeepLast(last);
        }

        public IRowBlocks Finish(int threads, StopFlag stop)
        {
            long held = _rows.Count, first = last == long.MaxValue ? 0 : held - last; // (rows were let go of only where more than the last ones are held: before the first row there is then none)
            IRowBlocks rows = KeptPieces.Of(Cut(_rows.TakePieces(), Math.Clamp(first, 0, held), Math.Clamp(Math.Min(first + Math.Min(count, last), held - without), 0, held)), sink.Positions(), threads);
            Dispose();
            return rows;
        }

        public void Dispose() => _rows.Dispose();
    }

    /// <summary>For each column its place among the inputs; -1 where it is not read.</summary>
    private int[] Positions() => KeptColumns.Places(columns, Inputs, read);

    /// <summary>The rows from <paramref name="start"/> up to <paramref name="end"/> of <paramref name="pieces"/>, which are its own from now on: one piece at least, though it be of no rows.</summary>
    private static List<RecordBatch> Cut(List<RecordBatch> pieces, long start, long end)
    {
        List<RecordBatch> cut = [];
        int at = 0;
        try
        {
            for (long row = 0; at < pieces.Count; at++)
            {
                RecordBatch piece = pieces[at];
                int from = (int)Math.Clamp(start - row, 0, piece.Length), to = (int)Math.Clamp(end - row, from, piece.Length);
                row += piece.Length;
                if (to - from == piece.Length && piece.Length > 0) cut.Add(piece);
                else
                {
                    if (from < to || at == pieces.Count - 1 && cut.Count == 0) cut.Add(ArrowBatches.SliceShared(piece.Schema, [.. piece.Arrays], from, to - from));
                    piece.Dispose();
                }
            }
            return cut;
        }
        catch
        {
            foreach (RecordBatch piece in cut) piece.Dispose();
            for (; at < pieces.Count; at++) pieces[at].Dispose();
            throw;
        }
    }
}
