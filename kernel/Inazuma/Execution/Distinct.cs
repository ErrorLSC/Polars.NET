using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// One row, whole and as it is, of each group of rows with equal <paramref name="keys"/>: with
/// <paramref name="first"/> the first of them, the groups in the order they appear in, which one thread sees to; else any.
/// </summary>
internal sealed class DistinctSink(KeptColumn[] columns, GroupKey[] keys, bool first, IReadOnlySet<int>? read = null) : StageSink
{
    private GroupKey[] Keys => keys;

    private readonly KeptColumn[] _kept = [.. columns.Where((_, c) => read?.Contains(c) != false).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= [.. _kept.Select(static c => c.Register).Concat(keys.Select(static k => k.Register)).Distinct()];

    public override StageSink Pruned(IReadOnlySet<int> read) => new DistinctSink(columns, keys, first, read);

    public override IGathering Start() => new Gathering(this);

    public override bool Merges => true;

    public override bool OneThread => first;

    private int[] Positions() => [.. columns.Select((column, c) => read?.Contains(c) == false ? -1 : _kept.IndexOf(_kept.First(k => k.Register == column.Register)))];

    private sealed unsafe class Gathering : IPartialGathering
    {
        private readonly DistinctSink _sink;
        private readonly KeyGroups _groups;
        private readonly RowGatherer _rows; // the first row seen of each group: the columns kept, then keys that are none of them
        private readonly int[] _keys; // where each key lies among the blocks appended
        private readonly IArrowType[] _keyTypes;

        public Gathering(DistinctSink sink)
        {
            _sink = sink;
            _groups = new(sink.Keys.Length);
            _keys = [.. sink.Keys.Select(k => sink.Inputs.IndexOf(k.Register))];
            _keyTypes = [.. sink.Keys.Select(static k => k.Type)];
            // A key that is none of them is only merged by: its type may be any its blocks are stored for.
            _rows = new([.. sink._kept, .. sink.Inputs.AsSpan(sink._kept.Length).ToArray().Select(r => new KeptColumn(r, Views(sink.Keys.First(k => k.Register == r).Type)))]);

            static IArrowType Views(IArrowType type) => type switch
            {
                StringType => StringViewType.Default,
                BinaryType => BinaryViewType.Default,
                _ => type,
            };
        }

        public int Rows => _groups.Count;

        // Long strings are copied, once for each group: a few new rows should not hold the batch they came in.
        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => Add(columns, length, scratch, share: false);

        private void Add(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share)
        {
            Span<ColumnBlock> keys = scratch.Rent<ColumnBlock>(_keys.Length);
            for (int k = 0; k < keys.Length; k++) keys[k] = columns[_keys[k]];
            int* groups = scratch.RentPointer<int>(length);
            int known = _groups.Count;
            _groups.Assign(keys, _keyTypes, new(groups, length), scratch);
            int added = _groups.Count - known;
            if (added == 0) return;
            // Groups are numbered as they appear: a row opens one when its number is the next.
            Span<ulong> opens = scratch.RentMask(length);
            opens.Clear();
            for (int i = 0, next = known; next < _groups.Count; i++)
            {
                if (groups[i] != next) continue;
                opens[i >> 6] |= 1UL << (i & 63);
                next++;
            }
            _rows.Append(columns, length, opens, added, scratch, share);
        }

        public void Merge(IPartialGathering other)
        {
            Gathering from = (Gathering)other;
            using RecordBatch batch = from._rows.Take(threads: 1);
            from._groups.Clear();
            using ArrowBlocks blocks = new();
            using BlockScratch scratch = new();
            blocks.Open([.. Enumerable.Range(0, batch.ColumnCount).Select(batch.Column)], views: true);
            for (int start = 0; start < batch.Length; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, batch.Length - start);
                Span<ColumnBlock> columns = scratch.Rent<ColumnBlock>(batch.ColumnCount);
                for (int c = 0; c < columns.Length; c++) columns[c] = blocks.Block(c, start, length, scratch);
                Add(columns, length, scratch, share: true); // all of them rows kept
            }
        }

        private const int Step = 2048;

        public IRowBlocks Finish(int threads, StopFlag stop)
        {
            KeptRows rows = new(_rows.Take(threads), _sink.Positions());
            Dispose();
            return rows;
        }

        public void Dispose()
        {
            _groups.Dispose();
            _rows.Dispose();
        }
    }
}
