using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

// The values of a group as a list.
internal sealed unsafe partial class AggregateTable
{
    /// <summary>
    /// Every value of an input in each group, nulls among them, as a list in the order of the rows (<see cref="AggKind.List"/>). The
    /// values are kept as they come, of whatever a block holds, each with its group and its place in the order of all rows: threads
    /// take the rows of a group in any order, and tables are merged in any. Once a group has all its rows its values are put in the
    /// order of their places and the lists are made (<see cref="Pick"/>): one batch of a column of lists, read as any other.
    /// Until then the values only grow, as those of a median do (<see cref="HeldValues"/>). With <paramref name="keep"/> (the
    /// column of a condition; -1: none) the values of the rows it is true for alone are kept. With <paramref name="steps"/> the
    /// list is of the rows those leave of a group, in the order they put them (<see cref="RowStep"/>): the columns they read (a
    /// condition, keys, the values taken once) are kept beside the values, each once, and once the values lie group after group in
    /// the order of the rows the steps run over each group's run of row numbers (<see cref="Run"/>); the values are taken by
    /// what is left of the numbers, once. Keys order as the rows of a sort are ordered (<see cref="RowSort"/>: the same places of
    /// nulls, the same order of values, rows equal in all keys as they were).
    /// </summary>
    private sealed class Listed(int input, int keep, RowStep[] steps, IArrowType item, bool keyed, ScalarExpr shown) : Collected(input)
    {
        /// <summary>The column of the condition whose rows alone are listed; -1: every row.</summary>
        public int Keep => keep;

        /// <summary>The steps over a group's rows, over the columns of the sink's inputs; none: every row, in the order of the rows.</summary>
        public RowStep[] Steps => steps;

        private readonly ListKey[] _beside = Beside(steps, input); // the columns of the steps other than the values
        private readonly RowStep[] _program = [.. steps.Select(s => s.Over(r => r == input ? 0 : 1 + System.Array.FindIndex(Beside(steps, input), k => k.Register == r)))]; // over the columns as they are kept
        private readonly Schema _values = new([new Field("item", item, true), .. Beside(steps, input).Select(static (k, i) => new Field($"beside {i}", k.Type, true))], null);
        private readonly ColumnBlock[] _row = new ColumnBlock[1 + Beside(steps, input).Length]; // a block of values and of each column beside them, as they are appended

        private static ListKey[] Beside(RowStep[] steps, int input) => [.. steps.SelectMany(static s => s.Columns).Where(k => k.Register != input).DistinctBy(static k => k.Register)];
        private readonly Schema _made = new([new Field("list", new ListType(item), true)], null);
        private readonly List<RecordBatch> _pieces = []; // the values, one piece behind another, but for those still being appended
        private readonly object _gate = new();
        private BlockAppender? _open;
        private NativeArray<int> _groupOf = new(); // of each value, where there are keys
        private NativeArray<Int128> _places = new(); // of each value: where its row is among all
        private int _length;
        private bool _sealed; // the values lie group after group, each group's in the order of their rows, in one piece
        private bool _picked;
        private long _bytes; // of the pieces
        private RecordBatch? _lists; // the lists of the groups, once they are made
        private ArrowBlocks? _read;
        private List<(int At, RecordBatch Lists)>? _parts; // the lists of the parts of a table put together, until they are one batch

        /// <summary>The rows of values that go from one batch to another at a time.</summary>
        private const int Step = 4096;

        public override int Count => _length;

        public override bool IsSealed => _sealed;

        /// <summary>The bytes of the values in pieces and of the lists made (those still being appended are counted once they are a piece).</summary>
        public override long BytesUsed => _bytes + (_lists is { } lists ? ArrowSizes.AboutBytes(lists) : 0);

        public override int Of(AggKind kind) => 0;

        public override void Add(in ColumnBlock block, int* groups, int only, int rows, Int128 first, Int128* places, BlockScratch scratch) =>
            throw new InvalidOperationException("A group's list takes its values with the columns of its steps.");

        /// <summary>
        /// Takes the values of a block's rows (<paramref name="columns"/>: the sink's inputs), of those the condition is true for where
        /// there is one (<paramref name="true"/>: those rows; null: every row), with the columns the steps read.
        /// </summary>
        public void Add(ReadOnlySpan<ColumnBlock> columns, ulong* @true, int* groups, int only, int rows, Int128 first, Int128* places, BlockScratch scratch)
        {
            _row[0] = columns[Input];
            for (int k = 0; k < _beside.Length; k++) _row[1 + k] = columns[_beside[k].Register];
            if (@true != null) AddTrue(new(@true, Masks.Words(rows)), groups, only, rows, first, places, scratch);
            else AddAll(groups, only, rows, first, places, scratch);
        }

        private void AddAll(int* groups, int only, int rows, Int128 first, Int128* places, BlockScratch scratch)
        {
            if (rows == 0) return;
            Room(rows);
            (_open ??= new(_values)).Append(_row, rows, scratch, share: false);
            if (keyed)
            {
                Span<int> groupOf = _groupOf.AsSpan(_length, rows);
                if (groups != null) new ReadOnlySpan<int>(groups, rows).CopyTo(groupOf);
                else groupOf.Fill(only);
            }
            Span<Int128> placed = _places.AsSpan(_length, rows);
            if (places != null) new ReadOnlySpan<Int128>(places, rows).CopyTo(placed);
            else
            {
                for (int i = 0; i < rows; i++) placed[i] = first + i;
            }
            _length += rows;
        }

        // The same of the rows a condition is true for (not of those it is false or null for): `kept`.
        private void AddTrue(ReadOnlySpan<ulong> kept, int* groups, int only, int rows, Int128 first, Int128* places, BlockScratch scratch)
        {
            int count = Masks.Count(kept);
            if (count == rows) AddAll(groups, only, rows, first, places, scratch);
            if (count == 0 || count == rows) return;
            Room(count);
            (_open ??= new(_values)).Append(_row, rows, kept, count, scratch, share: false);
            Span<Int128> placed = _places.AsSpan(_length, count);
            Span<int> groupOf = keyed ? _groupOf.AsSpan(_length, count) : default;
            int at = 0;
            for (int w = 0; w < kept.Length; w++)
            {
                for (ulong word = kept[w]; word != 0; word &= word - 1)
                {
                    int row = (w << 6) + BitOperations.TrailingZeroCount(word);
                    placed[at] = places != null ? places[row] : first + row;
                    if (keyed) groupOf[at] = groups != null ? groups[row] : only;
                    at++;
                }
            }
            _length += count;
        }

        // Room for so many values more.
        private void Room(int more)
        {
            long needed = (long)_length + more;
            if (needed <= _places.Capacity && (!keyed || needed <= _groupOf.Capacity)) return;
            if (needed > System.Array.MaxLength) throw new NotSupportedException($"{needed} values at once are more than a query holds: {ExactExpressions.Text(shown)}");
            _places.Grow((int)needed, _length);
            if (keyed) _groupOf.Grow((int)needed, _length);
            HeldValues.Check(shown, needed);
        }

        // The values being appended as a piece: what others read is whole then.
        private void Close()
        {
            lock (_gate)
            {
                if (_open is not { Rows: > 0 } open) return;
                _pieces.Add(open.Take());
                _bytes += ArrowSizes.AboutBytes(_pieces[^1]);
            }
        }

        public override void Merge(Collected other, ReadOnlySpan<int> groups, int first)
        {
            var from = (Listed)other;
            var (start, end) = from.IsKeyed && from._sealed ? (from.FirstOf(first), from.FirstOf(first + groups.Length)) : (0, from._length);
            int count = end - start;
            if (count == 0) return;
            Room(count);
            from.Close();
            _open ??= new(_values);
            // The values of the rows from `start` to `end`, piece by piece: read here alone, so several may take from one part at a time.
            using (ArrowBlocks read = new())
            using (BlockScratch scratch = new())
            {
                int before = 0;
                ColumnBlock[] blocks = new ColumnBlock[_row.Length]; // (its own: several may merge into tables of one kind at a time, never into one)
                foreach (RecordBatch piece in from._pieces)
                {
                    int low = Math.Max(start, before) - before, high = Math.Min(end, before + piece.Length) - before;
                    before += piece.Length;
                    if (low >= high) continue;
                    read.Open(piece, views: true);
                    for (int at = low; at < high; at += Step)
                    {
                        scratch.Reset();
                        int length = Math.Min(Step, high - at);
                        for (int c = 0; c < blocks.Length; c++) blocks[c] = read.Block(c, at, length, scratch);
                        _open.Append(blocks, length, scratch, share: false);
                    }
                }
            }
            from._places.AsSpan(start, count).CopyTo(_places.AsSpan(_length, count));
            if (keyed)
            {
                Span<int> ours = _groupOf.AsSpan(_length, count);
                if (!from.IsKeyed) ours.Fill(groups[0]);
                else
                {
                    ReadOnlySpan<int> theirs = from._groupOf.AsSpan(start, count);
                    for (int i = 0; i < count; i++) ours[i] = groups[theirs[i] - first];
                }
            }
            _length += count;
        }

        private bool IsKeyed => keyed;

        // The first value of a group or of one behind it, of values that lie group after group.
        private int FirstOf(int group)
        {
            int low = 0, high = _length;
            while (low < high)
            {
                int middle = (int)(((uint)low + (uint)high) >> 1);
                if (_groupOf.At(middle) < group) low = middle + 1;
                else high = middle;
            }
            return low;
        }

        // All the values as one piece; null: there is none.
        private RecordBatch? Whole()
        {
            Close();
            if (_pieces.Count == 0) return null;
            if (_pieces.Count > 1)
            {
                RecordBatch all = ArrowConcat.Concatenate(_pieces, 1);
                foreach (RecordBatch piece in _pieces) piece.Dispose();
                _pieces.Clear();
                _pieces.Add(all);
                _bytes = ArrowSizes.AboutBytes(all);
            }
            return _pieces[0];
        }

        /// <summary>
        /// Where each value goes for them to lie group after group (the groups in <paramref name="order"/>, or, without one, as they are
        /// numbered: <paramref name="count"/> of them), each group's in the order of their rows: the values to take, one after another.
        /// The groups and places are put so, unless nobody looks at them again (<paramref name="last"/>: the lists are made of the
        /// values next, the groups as they are numbered); null: the values lie so already.
        /// </summary>
        private NativeArray<int>? Arrange(ReadOnlySpan<int> order, int count, bool last = false)
        {
            int length = _length;
            ReadOnlySpan<Int128> places = _places.AsSpan(0, length);
            NativeArray<int> taken = new(Math.Max(1, length));
            try
            {
                Span<int> rows = taken.AsSpan(0, length);
                using NativeArray<int> starts = new(count + 1), renumbered = new(Math.Max(1, count));
                Span<int> next = starts.AsSpan(0, count + 1), now = renumbered.AsSpan(0, count);
                next.Clear(); // counted up
                for (int g = 0; g < count; g++) now[order.IsEmpty ? g : order[g]] = g;
                // (Values that came in the order of their places lie so in every group.)
                bool moved = false, asTheyCame = true;
                for (int v = 1; v < length && asTheyCame; v++) asTheyCame = places[v - 1] < places[v];
                if (asTheyCame || !ByNumbers(places, now, rows))
                {
                    if (!keyed)
                    {
                        for (int v = 0; v < length; v++) rows[v] = v;
                        next[0] = length;
                    }
                    else
                    {
                        ReadOnlySpan<int> groupOf = _groupOf.AsSpan(0, length);
                        foreach (int group in groupOf) next[now[group] + 1]++;
                        for (int g = 0; g < count; g++) next[g + 1] += next[g];
                        for (int v = 0; v < length; v++) rows[next[now[groupOf[v]]]++] = v;
                    }
                    // Each group's values by their places, where they did not come so: `next` has the end of each group now.
                    using NativeArray<Int128> keys = new(1);
                    for (int g = 0, start = 0; !asTheyCame && g < count; start = next[g++])
                    {
                        Span<int> own = rows[start..next[g]];
                        bool ascending = true;
                        for (int v = 1; v < own.Length && ascending; v++) ascending = places[own[v - 1]] < places[own[v]];
                        if (ascending) continue;
                        keys.Grow(own.Length, 0);
                        Span<Int128> by = keys.AsSpan(0, own.Length);
                        for (int v = 0; v < own.Length; v++) by[v] = places[own[v]];
                        by.Sort(own);
                    }
                }
                for (int v = 0; v < length && !moved; v++) moved = rows[v] != v;
                // The groups under their new numbers, and the places, as the values will lie.
                if (keyed && !last && (moved || !order.IsEmpty))
                {
                    NativeArray<int> groups = new(Math.Max(1, length));
                    for (int v = 0; v < length; v++) groups.At(v) = now[_groupOf.At(rows[v])];
                    _groupOf.Dispose();
                    _groupOf = groups;
                }
                if (!moved)
                {
                    taken.Dispose();
                    return null;
                }
                if (!last) _places.Reorder(rows);
                return taken;
            }
            catch
            {
                taken.Dispose();
                throw;
            }
        }

        /// <summary>
        /// The values in the order of their groups (as <paramref name="now"/> numbers them) and, in a group, of their places, where a
        /// group's number and a place together are one number of 64 bits (both halves of a place take few bits of theirs, but for
        /// places no one has): sorted as numbers are, on this thread. False: they are no such number, and nothing is written.
        /// </summary>
        private bool ByNumbers(ReadOnlySpan<Int128> places, ReadOnlySpan<int> now, Span<int> rows)
        {
            int length = rows.Length;
            ulong upper = 0, lower = 0;
            foreach (Int128 place in places) (upper, lower) = (upper | (ulong)((UInt128)place >> 64), lower | (ulong)place);
            int low = 64 - BitOperations.LeadingZeroCount(lower), high = 64 - BitOperations.LeadingZeroCount(upper);
            int ofGroup = keyed ? 32 - BitOperations.LeadingZeroCount((uint)Math.Max(0, now.Length - 1)) : 0, bits = low + high + ofGroup;
            if (bits > 64) return false;
            using NativeArray<ulong> numbers = new(Math.Max(1, length)); // every one is written
            Span<ulong> keys = numbers.AsSpan(0, length);
            ReadOnlySpan<int> groupOf = keyed ? _groupOf.AsSpan(0, length) : default;
            for (int v = 0; v < length; v++)
            {
                UInt128 place = (UInt128)places[v];
                // (A shift by all 64 bits is none: such a half leaves no room for the other, which is 0 then.)
                ulong number = (ulong)place | (low == 64 ? 0 : (ulong)(place >> 64) << low);
                keys[v] = keyed && ofGroup > 0 ? number | (ulong)now[groupOf[v]] << (low + high) : number;
            }
            RowSort.Order(keys, bits, rows, 1);
            return true;
        }

        public override void Seal(ReadOnlySpan<int> order)
        {
            RecordBatch? values = Whole();
            using NativeArray<int>? taken = Arrange(order, order.Length);
            if (taken is not null && values is not null)
            {
                _pieces[0] = ArrowTake.Take(values, taken.AsSpan(0, _length), shareViewData: false);
                _bytes = ArrowSizes.AboutBytes(_pieces[0]);
                values.Dispose();
            }
            _sealed = true;
        }

        public override void Pick(int count)
        {
            if (_picked)
            {
                Together();
                return;
            }
            _picked = true;
            RecordBatch? values = Whole();
            using NativeArray<int>? taken = Arrange([], count, last: true);
            _sealed = true;
            using NativeArray<int> ends = new(count + 1);
            Span<int> offsets = ends.AsSpan(0, count + 1);
            offsets.Clear();
            if (!keyed) offsets[1..].Fill(_length); // one group (none: a table yet without its one group)
            else
            {
                foreach (int group in _groupOf.AsSpan(0, _length)) offsets[group + 1]++;
                for (int g = 0; g < count; g++) offsets[g + 1] += offsets[g];
            }
            using (ArrowBlocks read = new())
            using (BlockScratch scratch = new())
            {
                ColumnBlock items = ColumnBlock.Nulls(0);
                if (values is not null)
                {
                    read.Open(values, views: true);
                    items = read.Block(0, 0, _length, scratch);
                    if (_program.Length == 0)
                    {
                        if (taken is not null) items = BlockKernels.Take(items, taken.Pointer, _length, nullRows: false, scratch);
                    }
                    else
                    {
                        using NativeArray<int> rows = new(Math.Max(1, _length));
                        Span<int> numbers = rows.AsSpan(0, _length);
                        if (taken is not null) taken.AsSpan(0, _length).CopyTo(numbers);
                        else
                        {
                            for (int v = 0; v < numbers.Length; v++) numbers[v] = v;
                        }
                        int left = Run(read, numbers, offsets, scratch);
                        bool asTheyLie = left == _length;
                        for (int v = 0; v < left && asTheyLie; v++) asTheyLie = numbers[v] == v;
                        if (!asTheyLie) items = BlockKernels.Take(items, rows.Pointer, left, nullRows: false, scratch);
                    }
                }
                _lists = Made(new ColumnBlock { Storage = StorageType.List, Values = ends.Pointer, Length = count, Entries = &items }, scratch);
            }
            Settle();
        }

        /// <summary>
        /// Runs the steps over the rows of each group: <paramref name="rows"/> holds the numbers of the values group after group, each
        /// group's in the order of its rows, and <paramref name="offsets"/> where each group's begin (one more than there are groups).
        /// Each step leaves some of a group's numbers, in an order, at the front of what the groups together took before it; both
        /// are as the last step leaves them. How many numbers are left.
        /// </summary>
        private int Run(ArrowBlocks read, Span<int> rows, Span<int> offsets, BlockScratch scratch)
        {
            int groups = offsets.Length - 1, all = rows.Length;
            using NativeArray<int> room = new(Math.Max(1, all));
            foreach (RowStep step in _program)
            {
                int left = offsets[groups], at = 0, start = 0;
                switch (step.Kind)
                {
                    case RowStepKind.Keep:
                    {
                        // The rows the condition is true for (not false, not null): `True`, by the numbers.
                        ColumnBlock condition = BlockKernels.Flatten(read.Block(step.Columns[0].Register, 0, all, scratch), StorageType.Bit, scratch);
                        ulong* bits = condition.Bits.IsEmpty ? null : (ulong*)condition.Values, valid = condition.Valid;
                        for (int g = 0; g < groups; g++)
                        {
                            int end = offsets[g + 1];
                            offsets[g] = at;
                            for (int v = start; v < end; v++)
                            {
                                int row = rows[v];
                                if (bits != null && (bits[row >> 6] >> (row & 63) & 1) != 0 && (valid == null || (valid[row >> 6] >> (row & 63) & 1) != 0)) rows[at++] = row;
                            }
                            start = end;
                        }
                        break;
                    }
                    case RowStepKind.Once:
                    {
                        ColumnBlock block = read.Block(step.Columns[0].Register, 0, all, scratch);
                        ColumnBlock values = block.Storage == StorageType.Null ? block : BlockKernels.Flatten(block, block.Storage, scratch);
                        for (int g = 0; g < groups; g++)
                        {
                            int end = offsets[g + 1];
                            offsets[g] = at;
                            int kept = ListBlocks.Once(values, rows[start..end], room.AsSpan(0, end - start));
                            rows.Slice(start, kept).CopyTo(rows[at..]);
                            at += kept;
                            start = end;
                        }
                        break;
                    }
                    case RowStepKind.Sort:
                        if (left > 1) InOrder(read, step.Columns, rows[..left], offsets, room.AsSpan(0, left), scratch);
                        continue;
                    case RowStepKind.Slice:
                        for (int g = 0; g < groups; g++)
                        {
                            int end = offsets[g + 1];
                            offsets[g] = at;
                            // From the offset on (below 0: so many before the end), so many at most: what of that the group has.
                            long count = end - start, from = step.Offset < 0 ? step.Offset + count : step.Offset, to = from > long.MaxValue - step.Length ? long.MaxValue : from + step.Length;
                            (from, to) = (Math.Clamp(from, 0, count), Math.Clamp(to, 0, count));
                            if (to > from)
                            {
                                rows.Slice(start + (int)from, (int)(to - from)).CopyTo(rows[at..]);
                                at += (int)(to - from);
                            }
                            start = end;
                        }
                        break;
                    case RowStepKind.Reverse:
                        for (int g = 0; g < groups; g++) rows[offsets[g]..offsets[g + 1]].Reverse();
                        continue;
                    default:
                        throw new InvalidOperationException($"A step over a group's rows: {step.Kind}.");
                }
                offsets[groups] = at;
            }
            return offsets[groups];
        }

        /// <summary>
        /// Puts each group's numbers (<paramref name="rows"/>, the groups beginning at <paramref name="offsets"/>) in the order of the
        /// keys, those equal in all of them as they were. The keys are sorted as the columns of rows are, behind the group's number:
        /// a sort that keeps tied rows as they came.
        /// </summary>
        private void InOrder(ArrowBlocks read, ListKey[] by, Span<int> rows, ReadOnlySpan<int> offsets, Span<int> order, BlockScratch scratch)
        {
            int length = rows.Length, groups = offsets.Length - 1, first = groups > 1 ? 1 : 0;
            ColumnBlock[] keys = new ColumnBlock[first + by.Length];
            using NativeArray<int> groupOf = new(first == 0 ? 1 : length);
            if (first > 0)
            {
                for (int g = 0; g < groups; g++) groupOf.AsSpan(offsets[g], offsets[g + 1] - offsets[g]).Fill(g);
                keys[0] = ColumnBlock.Flat(StorageType.Int32, groupOf.Pointer, null, length);
            }
            fixed (int* numbers = rows)
            {
                for (int k = 0; k < by.Length; k++) keys[first + k] = BlockKernels.Take(read.Block(by[k].Register, 0, _length, scratch), numbers, length, nullRows: false, scratch);
            }
            Schema schema = new([.. first > 0 ? [new Field("group", Int32Type.Default, false)] : (ReadOnlySpan<Field>)[], .. by.Select(static (k, i) => new Field($"key {i}", k.Type, true))], null);
            using BlockAppender appender = new(schema);
            appender.Append(keys, length, scratch, share: false);
            using RecordBatch batch = appender.Take();
            // (One thread's: the groups of a table's parts are picked by several at a time.)
            using SortColumns columns = new(Enumerable.Range(0, batch.ColumnCount).Select(batch.Column), 1);
            if (RowSort.Order(columns.Columns, [.. first > 0 ? [default] : (ReadOnlySpan<SortKey>)[], .. by.Select(static k => k.Order)], length, order, 1)) return;
            for (int i = 0; i < length; i++) order[i] = rows[order[i]];
            order.CopyTo(rows);
        }

        // A batch of the lists of a block.
        private RecordBatch Made(ColumnBlock lists, BlockScratch scratch)
        {
            using BlockAppender made = new(_made);
            made.Append([lists], lists.Length, scratch, share: false);
            return made.Take();
        }

        public override void Reserve(int count)
        {
            _parts = [];
            _picked = true;
        }

        public override void Put(Collected part, int count, int at)
        {
            var from = (Listed)part;
            from.Pick(count);
            RecordBatch lists = from._lists!;
            from._lists = null;
            lock (_gate) _parts!.Add((at, lists));
        }

        // The lists of the parts as one batch, in the order of their groups.
        private void Together()
        {
            if (_parts is not { Count: > 0 } parts) return;
            RecordBatch[] lists = [.. parts.OrderBy(static p => p.At).Select(static p => p.Lists)];
            _parts = null;
            try
            {
                _lists = lists.Length == 1 ? lists[0] : ArrowConcat.Concatenate(lists, 1);
            }
            finally
            {
                if (lists.Length > 1 || _lists is null)
                {
                    foreach (RecordBatch part in lists) part.Dispose();
                }
            }
        }

        // The lists as blocks.
        private ArrowBlocks Lists()
        {
            if (_read is { } read) return read;
            lock (_gate)
            {
                if (_read is null)
                {
                    ArrowBlocks opened = new();
                    opened.Open([_lists!.Column(0)], views: true);
                    _read = opened;
                }
                return _read;
            }
        }

        public override void Reorder(ReadOnlySpan<int> order)
        {
            if (!_picked) return; // (before that the values were put in the order: `Seal`)
            Together();
            using BlockScratch scratch = new();
            RecordBatch reordered;
            fixed (int* rows = order)
            {
                ColumnBlock lists = Lists().Block(0, 0, _lists!.Length, scratch);
                reordered = Made(BlockKernels.Take(lists, rows, order.Length, nullRows: false, scratch), scratch);
            }
            _read!.Dispose();
            _read = null;
            _lists.Dispose();
            _lists = reordered;
        }

        public override ColumnBlock Read(int pick, int start, int length, BlockScratch scratch)
        {
            if (!_picked || _lists is null) throw new InvalidOperationException("A group's list is read once its groups are settled.");
            return Lists().Block(0, start, length, scratch);
        }

        public override void Clear()
        {
            Settle();
            _read?.Dispose();
            _read = null;
            _lists?.Dispose();
            _lists = null;
            foreach (var (_, lists) in _parts ?? []) lists.Dispose();
            _parts = null;
            (_sealed, _picked) = (false, false);
        }

        public override void Settle()
        {
            _open?.Dispose();
            _open = null;
            foreach (RecordBatch piece in _pieces) piece.Dispose();
            _pieces.Clear();
            _bytes = 0;
            _groupOf.Dispose();
            _places.Dispose();
            _length = 0;
        }

        public override void Dispose() => Clear();
    }
}
