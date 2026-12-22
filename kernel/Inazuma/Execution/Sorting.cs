using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>All rows in the order of <paramref name="keys"/>, those tied in the order they came.</summary>
internal sealed class SortSink(KeptColumn[] columns, (KeptColumn Column, SortKey Order)[] keys, IReadOnlySet<int>? read = null) : StageSink
{
    private readonly KeptColumn[] _inputs = [.. columns.Where((_, c) => read?.Contains(c) != false).Concat(keys.Select(static k => k.Column)).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= [.. _inputs.Select(static c => c.Register)];

    public override StageSink Pruned(IReadOnlySet<int> read) => new SortSink(columns, keys, read);

    public override IGathering Start() => new Gathering(this);

    public override bool Merges => false;

    private int At(KeptColumn column) => Inputs.IndexOf(column.Register);

    private sealed class Gathering(SortSink sort) : IGathering, IOrderedSink
    {
        private readonly RowGatherer _rows = new(sort._inputs);

        public Schema Schema => _rows.Schema;

        public long MostRows => _rows.MostRows;

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => _rows.Append(columns, length, scratch, share);

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, ReadOnlySpan<ulong> keep, int kept, BlockScratch scratch, bool share = true) =>
            _rows.Append(columns, length, keep, kept, scratch, share);

        public void Append(RecordBatch piece) => _rows.Append(piece);

        public IRowBlocks Finish(int threads)
        {
            using RecordBatch batch = _rows.Take(threads);
            TakenRows sorted = sort.Sorted(batch);
            Dispose();
            return sorted;
        }

        public void Dispose() => _rows.Dispose();
    }

    // The columns read, their rows in the order of the keys.
    private TakenRows Sorted(RecordBatch batch)
    {
        using NativeArray<int> order = new(Math.Max(1, batch.Length));
        Span<int> rows = order.AsSpan(0, batch.Length);
        for (int i = 0; i < rows.Length; i++) rows[i] = i;
        var (ordering, orders) = Keys(batch);
        rows.Sort((x, y) =>
        {
            for (int k = 0; k < ordering.Length; k++)
            {
                int sign = ArrowOrder.Compare(ordering[k], x, ordering[k], y, orders[k]);
                if (sign != 0) return sign;
            }
            return x.CompareTo(y);
        });
        int[] at = Positions(out int[] inputs);
        return new(batch, rows, inputs, at);
    }

    // Keys of nulls alone order nothing.
    private (ArrowOrder.Column[] Columns, SortKey[] Orders) Keys(RecordBatch batch)
    {
        var ordering = keys.Where(static k => k.Column.Type is not NullType).ToArray();
        return (ArrowOrder.Columns([.. ordering.Select(k => new OrderColumn(batch.Column(At(k.Column))))]), [.. ordering.Select(static k => k.Order)]);
    }

    /// <summary>For each column its place among <paramref name="inputs"/>, the inputs taken; -1 where it is not read.</summary>
    private int[] Positions(out int[] inputs)
    {
        int[] taken = [.. columns.Where((_, c) => read?.Contains(c) != false).Select(At).Distinct()];
        inputs = taken;
        return [.. columns.Select((column, c) => read?.Contains(c) == false ? -1 : taken.IndexOf(At(column)))];
    }
}
