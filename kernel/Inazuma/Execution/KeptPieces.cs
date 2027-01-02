using Apache.Arrow;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Concurrency;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// Rows kept as the batches that threads made of them, one behind another, for stages that read them by blocks: they are not put
/// together, which would copy each of them once more. Each of the batches is a piece (<see cref="IRowBlocks.EndOfPiece"/>).
/// </summary>
internal sealed unsafe class KeptPieces : IRowBlocks
{
    /// <summary>The rows from which on a batch is a piece as it is: whoever reads the pieces has a run of rows of its own of each.</summary>
    public const int LeastRows = 8192;

    /// <summary>The rows a piece has, about, that is made of smaller ones.</summary>
    public const int MostRows = 65536;

    private readonly KeptRows[] _pieces;
    private readonly int[] _starts; // the number of each one's first row

    private readonly bool _turned; // each piece from its last row to its first

    private KeptPieces(KeptRows[] pieces, bool turned)
    {
        (_pieces, _turned) = (pieces, turned);
        _starts = new int[pieces.Length];
        for (int p = 0; p < pieces.Length; p++)
        {
            _starts[p] = Rows;
            Rows = checked(Rows + pieces[p].Rows);
        }
    }

    public int Rows { get; }

    public long LeastBytes => _pieces.Sum(static p => p.LeastBytes);

    /// <summary>The rows of <paramref name="batches"/> (one at least; its own from now on, also where this fails), those of few rows put together by up to <paramref name="threads"/> threads.</summary>
    /// <param name="batches">The rows.</param>
    /// <param name="at">Where each column lies in them; -1: it is not read.</param>
    /// <param name="threads">How many threads may work.</param>
    /// <param name="turned">Whether they are given from the last to the first.</param>
    /// <param name="leastRows"><see cref="LeastRows"/>; fewer for tests.</param>
    /// <param name="mostRows"><see cref="MostRows"/>; fewer for tests.</param>
    public static IRowBlocks Of(List<RecordBatch> batches, int[] at, int threads, bool turned = false, int leastRows = LeastRows, int mostRows = MostRows)
    {
        List<List<RecordBatch>> runs = [];
        int rows = 0; // of the last run; as many as one has where no batch goes behind it
        foreach (RecordBatch batch in batches)
        {
            if (runs.Count == 0 || batch.Length >= leastRows || rows + batch.Length > mostRows)
            {
                runs.Add([batch]);
                rows = batch.Length >= leastRows ? mostRows : batch.Length;
            }
            else
            {
                runs[^1].Add(batch);
                rows += batch.Length;
            }
        }
        var whole = new RecordBatch?[runs.Count];
        try
        {
            WorkGroup.For(0, runs.Count, runs.Count == batches.Count ? 1 : threads, r => whole[r] = RowGatherer.Together(runs[r], threads: 1));
        }
        catch
        {
            for (int r = 0; r < runs.Count; r++)
            {
                if (runs[r].Count > 1) whole[r]?.Dispose(); // else it is one of the batches
            }
            batches.ForEach(static batch => batch.Dispose());
            throw;
        }
        foreach (List<RecordBatch> run in runs)
        {
            if (run.Count > 1) run.ForEach(static batch => batch.Dispose()); // copied
        }
        var pieces = new KeptRows[runs.Count];
        int opened = 0;
        try
        {
            // (One that fails to open disposes its batch itself.)
            while (opened < pieces.Length) pieces[opened] = new(whole[opened++]!, at);
        }
        catch
        {
            foreach (KeptRows? piece in pieces) piece?.Dispose();
            foreach (RecordBatch? batch in whole.AsSpan(opened)) batch!.Dispose();
            throw;
        }
        if (turned) return new KeptPieces([.. pieces.Reverse()], turned);
        return pieces is [var only] ? only : new KeptPieces(pieces, turned);
    }

    /// <summary>The number of the last of the pieces that begin at <paramref name="starts"/> which begins at <paramref name="row"/> or before it.</summary>
    public static int PieceOf(ReadOnlySpan<int> starts, int row) => starts.BinarySearch(row) is var at && at >= 0 ? at : ~at - 1;

    public int EndOfPiece(int start) => PieceOf(_starts, start) + 1 is var next && next < _starts.Length ? _starts[next] : Rows;

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
    {
        ColumnBlock block = default;
        Blocks(new(in column), start, length, scratch, new(ref block));
        return block;
    }

    public long Items(int column, int start, int length)
    {
        int piece = PieceOf(_starts, start);
        return _pieces[piece].Items(column, First(piece, start, length), length);
    }

    public void Blocks(ReadOnlySpan<int> columns, int start, int length, BlockScratch scratch, Span<ColumnBlock> blocks)
    {
        int piece = PieceOf(_starts, start);
        int first = First(piece, start, length);
        for (int c = 0; c < columns.Length; c++) blocks[c] = _pieces[piece].Block(columns[c], first, length, scratch);
        if (!_turned) return;
        int* rows = scratch.RentPointer<int>(length); // each is written
        for (int row = 0; row < length; row++) rows[row] = length - 1 - row;
        for (int c = 0; c < columns.Length; c++) blocks[c] = BlockKernels.Take(blocks[c], rows, length, nullRows: false, scratch);
    }

    // Where in a piece the rows lie that are its given ones from `start` on.
    private int First(int piece, int start, int length) => start - _starts[piece] is var from && _turned ? _pieces[piece].Rows - from - length : from;

    public void Dispose()
    {
        foreach (KeptRows piece in _pieces) piece.Dispose();
    }
}
