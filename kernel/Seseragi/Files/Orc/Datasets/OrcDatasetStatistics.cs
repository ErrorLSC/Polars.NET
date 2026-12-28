using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Rows;
using Kaminari.Sazanami.Statistics;

namespace Kaminari.Seseragi.Files.Orc;

/// <summary>
/// What the footers of ORC files say of a dataset: its rows, and of columns of numbers and dates the least and the greatest value and the share of nulls; and samples of
/// columns, a row group each out of a few places.
/// </summary>
internal sealed class OrcDatasetStatistics(OrcDataset dataset) : DatasetStatistics(dataset.Store, dataset.Files)
{
    private readonly Tail?[] _tails = new Tail?[dataset.Files.Count];

    private sealed record Tail(OrcFooter Footer, OrcSchema Schema, long Rows);

    protected override FileRows Rows(int index, bool exactly)
    {
        OrcDatasetFile file = dataset.Files[index];
        Tail tail = _tails[index] = DualMode.Sync(OrcDataset.OfFileAsync(dataset.Store, file, dataset.Versions, index, static orc => new Tail(orc.Footer, orc.OrcSchema, orc.RowCount), useAsync: false, default));
        return new(file.Rows?.RowCount ?? tail.Rows, Exact: true, file.Size ?? 0);
    }

    // Whether the files' columns are found by the dataset's names of them, and hold their values.
    private bool Named(string column) => dataset.Ids is null && !dataset.Options.CaseInsensitiveNames && dataset.FileSchema.GetFieldIndex(column) >= 0 && !(dataset.PartitionSchema?.GetFieldIndex(column) >= 0);

    protected override ColumnBounds? BoundsOf(string column)
    {
        if (!Named(column)) return null;
        IArrowType type = dataset.FileSchema.GetFieldByName(column).DataType;
        bool floating = type is FloatType or DoubleType;
        if (!floating && type is not (IntegerType or Date32Type)) return null;
        long? low = null, high = null;
        double? least = null, greatest = null;
        double nulls = 0, rows = 0;
        bool known = true, counted = true;
        foreach (Tail? tail in _tails)
        {
            if (tail is not { Rows: > 0 }) continue;
            rows += tail.Rows;
            if (tail.Schema.Schema.GetFieldIndex(column) is not (>= 0 and var field))
            {
                nulls += tail.Rows; // a file without it has nulls alone
                continue;
            }
            if (tail.Schema.Columns[field] is var id && id >= tail.Footer.Statistics.Length) return null;
            OrcColumnStatistics said = tail.Footer.Statistics[id];
            // (Old writers count a few values too few: good enough for a share.)
            if (said.HasNull != false)
            {
                if (said.Values is { } values) nulls += Math.Max(0, tail.Rows - (double)values);
                else counted = false;
            }
            if (floating && said is { DoubleMin: { } a, DoubleMax: { } b } && !double.IsNaN(a) && !double.IsNaN(b)) (least, greatest) = (Math.Min(least ?? a, a), Math.Max(greatest ?? b, b));
            else if (!floating && (type is Date32Type ? (said.DateMin, said.DateMax) : (said.IntMin, said.IntMax)) is ({ } from, { } to)) (low, high) = (Math.Min(low ?? from, from), Math.Max(high ?? to, to));
            else if (said.Values != 0) known = false; // of another type in this file, or not said
        }
        if (rows == 0) return null;
        double? share = counted ? nulls / rows : null;
        return !known ? share is null ? null : new(null, null, share)
            : low is { } l && high is { } h ? new(LiteralValue.NewInt64(l), LiteralValue.NewInt64(h), share)
            : least is { } x && greatest is { } y ? new(LiteralValue.NewFloat64(x), LiteralValue.NewFloat64(y), share)
            : new(null, null, share);
    }

    /// <summary>The places a sample is taken from, spread over the rows for they often come in an order, and the rows of each, whole row groups where they are of the usual size.</summary>
    private const int Places = 4, PieceRows = 10_000;

    protected override (List<RecordBatch> Pieces, bool Whole)? PiecesOf(string column)
    {
        if (!Named(column)) return null;
        long total = _tails.Sum(static t => t!.Rows);
        bool whole = total <= Places * PieceRows;
        // Files whose values lie apart, as numbers given out in turn do, need not be read to know that a sample would not stand for them.
        if (!whole && ColumnSample.LieApart([.. _tails.Select(t => SpanOf(t!)).OfType<(double, double)>()])) return null;
        List<RecordBatch> pieces = [];
        try
        {
            long before = 0;
            int next = 0;
            for (int f = 0; f < _tails.Length; before += _tails[f++]!.Rows)
            {
                Tail tail = _tails[f]!;
                List<(long, long)> ranges = [];
                for (; !whole && next < Places && (2 * next + 1) * total / (2 * Places) is var row && row < before + tail.Rows; next++)
                {
                    long at = InStep(tail.Footer, row - before);
                    if (ranges is [.., var (start, count)] && start + count > at) continue;
                    ranges.Add((at, Math.Min(PieceRows, tail.Rows - at)));
                }
                if (tail.Rows == 0 || !whole && ranges.Count == 0) continue;
                if (tail.Schema.Schema.GetFieldIndex(column) < 0) return null;
                pieces.AddRange(DualMode.Sync(OrcDataset.OfFileAsync(dataset.Store, dataset.Files[f], dataset.Versions, f, orc => Read(orc, whole ? null : RowRanges.Of([.. ranges])), useAsync: false, default)));
            }
            (List<RecordBatch>, bool)? found = (pieces, whole);
            pieces = [];
            return found;
        }
        finally
        {
            foreach (RecordBatch piece in pieces) piece.Dispose();
        }

        (double, double)? SpanOf(Tail tail) => tail.Schema.Schema.GetFieldIndex(column) is >= 0 and var field && tail.Schema.Columns[field] is var id && id < tail.Footer.Statistics.Length
            ? tail.Footer.Statistics[id] switch
            {
                { IntMin: { } least, IntMax: { } greatest } => (least, greatest),
                { DateMin: { } least, DateMax: { } greatest } => (least, greatest),
                { DoubleMin: { } least, DoubleMax: { } greatest } when double.IsFinite(least) && double.IsFinite(greatest) => (least, greatest),
                _ => null,
            }
            : null;

        List<RecordBatch> Read(OrcFile file, RowRanges? rows)
        {
            using OrcReader reader = file.OpenReader(new OrcReadOptions { Columns = [column], Rows = rows });
            return [.. reader.ReadBatches()];
        }
    }

    // The first row of the row group of a file's row.
    private static long InStep(OrcFooter footer, long row)
    {
        long start = 0;
        foreach (OrcStripeInfo stripe in footer.Stripes)
        {
            if (row < start + (long)stripe.Rows) break;
            start += (long)stripe.Rows;
        }
        return footer.RowIndexStride is > 0 and var stride ? row - (row - start) % (long)stride : row;
    }
}
