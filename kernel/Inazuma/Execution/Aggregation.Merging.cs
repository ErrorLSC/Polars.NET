using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Inazuma.Binding;
using Kaminari.Samidare.IR;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Concurrency;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Kernels;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Inazuma.Execution;

/// <summary>Where the first rows of groups are among all rows: the number of a run of rows, and that of the row in it.</summary>
internal sealed unsafe class GroupPlaces(int groups) : IDisposable
{
    private readonly NativeArray<long> _runs = new(Math.Max(1, groups)), _rows = new(Math.Max(1, groups));

    public Int128 this[int group]
    {
        set => (_runs[group], _rows[group]) = ((long)(value >> 64), (long)value);
    }

    public ColumnBlock Runs(int start, int length) => ColumnBlock.Flat(StorageType.Int64, _runs.Pointer + start, null, length);

    public ColumnBlock Rows(int start, int length) => ColumnBlock.Flat(StorageType.Int64, _rows.Pointer + start, null, length);

    public void Dispose()
    {
        _runs.Dispose();
        _rows.Dispose();
    }
}

// Tables taken into one another, and many groups: small tables put in order of partitions, then merged a partition at a time.
internal sealed unsafe partial class AggregateTable
{
    public void Merge(IPartialGathering other)
    {
        AggregateTable from = (AggregateTable)other;
        Merge(from, 0, from._count);
        from.Clear();
    }

    /// <summary>How many groups there are.</summary>
    public int Groups => _count;

    /// <summary>Takes in the groups of <paramref name="other"/>, which stays as it is; <paramref name="groups"/> says which one here each of them is.</summary>
    public void Merge(AggregateTable other, Span<int> groups) => Merge(other, 0, groups);

    // Takes in the groups of another table from `first` to before `end`.
    private void Merge(AggregateTable other, int first, int end)
    {
        if (first == end) return;
        // The group here of each group there.
        using NativeArray<int> map = new(end - first);
        Merge(other, first, map.AsSpan(0, end - first));
    }

    private void Merge(AggregateTable other, int first, Span<int> groups)
    {
        if (groups.IsEmpty) return;
        if (_groups is null) groups[0] = 0;
        else
        {
            _groups.Merge(other._groups!, first, groups);
            Grow(_groups.Count);
        }
        MergeStates(other, first, groups);
    }

    // The states of the groups there from `first` on into those of `groups` here.
    private void MergeStates(AggregateTable other, int first, ReadOnlySpan<int> groups)
    {
        if (_part != TablePart.Distincts)
        {
            Add(_rows, other._rows, groups, first);
            for (int i = 0; i < _nulls.Length; i++)
            {
                if (other._nulls[i] is { } nulls) Add(NullsOf(i), nulls, groups, first);
            }
            _wide.Merge(other._wide, groups, first);
            _narrow.Merge(other._narrow, groups, first);
            _longs.Merge(other._longs, groups, first);
            _doubles.Merge(other._doubles, groups, first);
            _deviations.Merge(other._deviations, groups, first);
            _regressions.Merge(other._regressions, groups, first);
            _shapes.Merge(other._shapes, groups, first);
            _tallies.Merge(other._tallies, groups, first);
            for (int i = 0; i < _extremes.Count; i++) _extremes[i].Merge(other._extremes[i], groups, first);
            for (int i = 0; i < _collected.Count; i++) _collected[i].Merge(other._collected[i], groups, first);
        }
        for (int i = 0; i < _distincts.Count && _part != TablePart.Others; i++) _distincts[i].Merge(other._distincts[i], groups, first);
        if (_picked.Count > 0)
        {
            using NativeArray<int> room = new(2 * groups.Length);
            int* from = room.Pointer, slots = from + groups.Length;
            for (int p = 0; p < _picked.Count; p++)
            {
                int taken = _picked[p].By.Length > 0 ? Choose(_picked[p], other._picked[p], groups, first, from, slots) : _picked[p].Places.Merge(other._picked[p].Places, groups, first, from, slots);
                foreach (var (_, values) in _picked[p].Values) _values[values].Set(other._values[values], from, slots, taken);
            }
        }
        MergeCells(other, first, groups);
        _newest = Math.Max(_newest, other._newest);

        static void Add(NativeArray<long> counts, NativeArray<long> others, ReadOnlySpan<int> groups, int first)
        {
            for (int g = 0; g < groups.Length; g++) counts.At(groups[g]) += others.At(first + g);
        }
    }

    /// <summary>Whether some of its groups may be merged without the others.</summary>
    public bool Splits => _distincts.All(static d => d.IsSealed) && _collected.All(static c => c.IsSealed) && _cells.All(static c => c.Splits);

    /// <summary>
    /// Takes in <paramref name="count"/> groups of <paramref name="finer"/> from <paramref name="first"/> on, a table of the same aggregates
    /// by more keys: those with equal <paramref name="columns"/> of its keys, which are the keys here, are one group.
    /// </summary>
    public void MergeFiner(AggregateTable finer, int[] columns, int first, int count)
    {
        if (count == 0) return;
        using NativeArray<int> map = new(count);
        Span<int> groups = map.AsSpan(0, count);
        if (_groups is null) groups.Clear();
        else
        {
            using BlockScratch scratch = new();
            for (int start = 0; start < count; start += Step)
            {
                scratch.Reset();
                int length = Math.Min(Step, count - start);
                Span<ColumnBlock> keys = scratch.Rent<ColumnBlock>(columns.Length);
                for (int k = 0; k < keys.Length; k++) keys[k] = finer._groups!.Keys(columns[k], first + start, length, _sink.Keys[k].Storage, scratch);
                _groups.Assign(keys, _keyTypes, groups.Slice(start, length), scratch);
            }
            Grow(_groups.Count);
        }
        MergeStates(finer, first, groups);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Many groups: small tables, each put in order of partitions once it is full, then merged a partition at a time

    public bool Partitions => _groups is not null;

    public void Partition()
    {
        using NativeArray<int> order = new(Math.Max(1, _count));
        Span<int> groups = order.AsSpan(0, _count);
        _starts = new int[KeyGroups.Partitions + 1];
        _groups!.Partition(groups, _starts);
        PutInOrder(groups);
        ReorderCells(groups);
    }

    // The states in the order of partitions, to be merged into others.
    private void PutInOrder(ReadOnlySpan<int> order)
    {
        foreach (Distincts distincts in _distincts) distincts.Seal(order);
        foreach (Collected collected in _collected) collected.Seal(order);
        Renumber(order, places: true, threads: 1);
    }

    /// <summary>The groups a table takes in at a time where that can be chosen: what stays in a thread's cache.</summary>
    public const int GroupsAtOnce = 16384;

    /// <summary>What comes after this table, full: another one, or where grouping hardly makes fewer of the rows (or of the distinct values: few groups may have as many as rows), those as they are (<see cref="PartitionedRows"/>).</summary>
    public IPartialGathering Next() => _groups is null || Shrinks && !_distincts.Exists(d => 2L * d.Pairs > RowsTaken) ? new AggregateTable(_sink) : new PartitionedRows(_sink);

    public bool Shrinks => RowsTaken >= 2L * _count;

    // The rows of all its groups.
    private long RowsTaken
    {
        get
        {
            long rows = 0;
            foreach (long group in _rows.AsSpan(0, _count)) rows += group;
            return rows;
        }
    }

    public IGathering? Combine(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop)
    {
        if (Merged(_sink, parts, threads, stop, partitioned: false, last: true) is not { } tables) return null;
        if (tables.Length == 0) return new AggregateTable(_sink);
        // In any order they are read as they lie: laid behind one another every key and state would be written once more, into new memory.
        if (!_sink.InOrder)
        {
            Check(_sink, tables.Sum(static t => (long)t._count));
            return new Parts(tables);
        }
        try
        {
            return Concatenated(_sink, tables, threads);
        }
        finally
        {
            foreach (AggregateTable table in tables) table.Dispose();
        }
    }

    public double ShareLeft(IReadOnlyList<IPartialGathering> parts, StopFlag stop) => ShareLeft(_sink, parts, stop);

    /// <summary>As <see cref="IPartialGathering.ShareLeft"/>, for parts of either kind. They stay as they are.</summary>
    public static double ShareLeft(AggregateSink sink, IReadOnlyList<IPartialGathering> parts, StopFlag stop)
    {
        const int Looked = KeyGroups.Partitions / 64;
        using AggregateTable table = new(sink);
        foreach (IPartialGathering part in parts)
        {
            if (stop.IsSet) break;
            if (part is PartitionedRows rows) rows.AppendTo(table, 0, Looked);
            else if (part is AggregateTable groups) table.Merge(groups, groups._starts![0], groups._starts[Looked]);
        }
        return table.Held / Math.Max(1.0, parts.Sum(static p => (double)p.Held) * Looked / KeyGroups.Partitions);
    }

    public IReadOnlyList<IPartialGathering>? Condense(IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop) => Merged(_sink, parts, threads, stop, partitioned: true);

    /// <summary>A table for each range of partitions, with what the parts, partitioned all, have of it; those without groups are left out. The parts are disposed then. Null once <paramref name="stop"/> is set.
    /// The <paramref name="last"/> time nothing more is made of them but their rows.</summary>
    /// <exception cref="MemoryLimitException">There is no room for them; the parts are as they were, and still the caller's.</exception>
    public static AggregateTable[]? Merged(AggregateSink sink, IReadOnlyList<IPartialGathering> parts, int threads, StopFlag stop, bool partitioned, bool last = false)
    {
        if (sink.Keys.Length == 0)
        {
            AggregateTable one = new(sink);
            try
            {
                foreach (IPartialGathering part in parts)
                {
                    one.TakePart(part, 0, KeyGroups.Partitions);
                    part.Dispose();
                }
                return [one];
            }
            catch
            {
                one.Dispose();
                throw;
            }
        }
        long held = parts.Sum(static p => (long)p.Rows);
        // Neighbouring partitions together: enough of them for every thread, none larger than need be.
        int ranges = (int)Math.Clamp(held / GroupsAtOnce, Math.Min(4 * threads, KeyGroups.Partitions), KeyGroups.Partitions);
        var merged = new AggregateTable?[ranges];
        List<AggregateTable> besides = []; // of ranges several threads work on: the distinct values, some in each
        // A range with most of the distinct values, as those of a group of very many rows, would keep one thread at work when all others are done.
        long[] values = [.. Enumerable.Range(0, ranges).Select(r => !partitioned && !last || threads == 1 ? 0 : ValuesOf(sink, parts, Low(r), Low(r + 1)))];
        long most = Math.Max(SharedValues, 2 * values.Sum() / threads);
        int Low(int range) => (int)((long)range * KeyGroups.Partitions / ranges);
        bool done = false;
        try
        {
            WorkGroup.For(0, ranges, threads, r =>
            {
                if (values[r] > most) return;
                AggregateTable table = merged[r] = new(sink);
                Take(table, r);
                if (partitioned) table.Partition();
            });
            for (int r = 0; r < ranges && !stop.IsSet; r++)
            {
                if (merged[r] is not null) continue;
                AggregateTable[] shared = SharedOf(r);
                merged[r] = shared[0];
                besides.AddRange(shared[1..]);
                if (!partitioned) shared[0].TakeCounts(besides);
                else WorkGroup.For(0, shared.Length, threads, t => shared[t].Partition());
            }
            if (stop.IsSet) return null;
            done = true;
        }
        catch (MemoryLimitException)
        {
            using (NativeMemoryLedger.Limit(0))
            {
                WorkGroup.For(0, parts.Count, threads, p =>
                {
                    if (parts[p] is AggregateTable table) foreach (Distincts distincts in table._distincts) distincts.Regroup();
                });
            }
            throw;
        }
        finally
        {
            foreach (AggregateTable? table in merged.Concat(besides))
            {
                if (!done || table!._count == 0) table?.Dispose();
            }
        }
        foreach (IPartialGathering part in parts) part.Dispose();
        return [.. merged.OfType<AggregateTable>().Concat(besides).Where(static t => t._count > 0)];

        // Of the parts that are rows tables are made first, a part each.
        AggregateTable[] SharedOf(int range)
        {
            var (low, high) = (Low(range), Low(range + 1));
            PartitionedRows[] rows = [.. parts.OfType<PartitionedRows>().Where(p => p.Starts[low] < p.Starts[high])];
            var made = new AggregateTable?[rows.Length];
            try
            {
                WorkGroup.For(0, made.Length, threads, p => rows[p].AppendTo(made[p] = new(sink), low, high));
                return Shared(sink, [.. parts.OfType<AggregateTable>().Select(t => (t, t._starts![low], t._starts[high])).Where(static t => t.Item2 < t.Item3), .. made.Select(static t => (t!, 0, t!._count))], threads);
            }
            finally
            {
                foreach (AggregateTable? table in made) table?.Dispose();
            }
        }

        void Take(AggregateTable table, int range)
        {
            foreach (IPartialGathering part in parts)
            {
                if (stop.IsSet) return;
                table.TakePart(part, Low(range), Low(range + 1));
            }
        }
    }

    /// <summary>What a table holds of its groups, where several share them.</summary>
    private enum TablePart
    {
        All,

        /// <summary>All but the distinct values.</summary>
        Others,

        /// <summary>Some of the distinct values alone (and the groups' first rows, as all have them).</summary>
        Distincts,
    }

    private TablePart _part;

    /// <summary>The distinct values of a range from which on several threads share them.</summary>
    public const int SharedValues = 1 << 16;

    // The distinct values that parts, partitioned all, have of some partitions, with those that several have; 0 where they cannot be shared.
    private static long ValuesOf(AggregateSink sink, IReadOnlyList<IPartialGathering> parts, int low, int high)
    {
        if (!Shares(sink)) return 0;
        long values = 0;
        foreach (IPartialGathering part in parts)
        {
            if (part is PartitionedRows rows) values += rows.Starts[high] - rows.Starts[low];
            else if (part is AggregateTable table)
            {
                foreach (Distincts distincts in table._distincts) values += distincts.PairsOf(table._starts![low], table._starts[high]);
            }
        }
        return values;
    }

    /// <summary>Its groups of the partitions from <paramref name="low"/> to before <paramref name="high"/>, once it is partitioned: the first one, and the one behind the last.</summary>
    public (AggregateTable Table, int First, int End) Range(int low, int high) => (this, _starts![low], _starts[high]);

    /// <summary>Whether several threads can share the distinct values of one group.</summary>
    public static bool Shares(AggregateSink sink) => sink.Cells.Sets.Length == 0 && sink.Aggregates.Where((a, i) => a.Distinct && sink.Reads(i)).Any();

    /// <summary>
    /// The groups that <paramref name="parts"/> have from <c>First</c> to before <c>End</c>, made by several threads: the first table has all but the distinct values, the others a share of these each. Merged they
    /// are one. Of the parts those groups' values are put in another order.
    /// </summary>
    /// <param name="sink">What the groups are made of.</param>
    /// <param name="parts">The parts, which stay the caller's.</param>
    /// <param name="threads">The threads at work.</param>
    /// <param name="maps">For each part the group that each of its groups is of the first table; null: no one asks.</param>
    public static AggregateTable[] Shared(AggregateSink sink, IReadOnlyList<(AggregateTable Table, int First, int End)> parts, int threads, NativeArray<int>[]? maps = null)
    {
        // (Without a limit: a part is copied at a time, and one column of it put in order and another one not would be neither.)
        using (NativeMemoryLedger.Limit(0))
        {
            WorkGroup.For(0, parts.Count, threads, p =>
            {
                var (table, first, end) = parts[p];
                foreach (Distincts distincts in table._distincts) distincts.ShareOut(first, end, threads);
            });
        }
        var tables = new AggregateTable?[threads + 1];
        bool done = false;
        try
        {
            WorkGroup.For(0, tables.Length, threads, t =>
            {
                AggregateTable table = tables[t] = new(sink) { _part = t == 0 ? TablePart.Others : TablePart.Distincts };
                if (t > 0) foreach (Distincts distincts in table._distincts) distincts.Share = t - 1;
                for (int p = 0; p < parts.Count; p++)
                {
                    var (part, first, end) = parts[p];
                    if (t > 0 || maps is null) table.Merge(part, first, end);
                    else
                    {
                        maps[p].Reserve(Math.Max(1, end - first));
                        table.Merge(part, first, maps[p].AsSpan(0, end - first));
                    }
                }
            });
            done = true;
            return [.. tables.OfType<AggregateTable>()];
        }
        finally
        {
            foreach (AggregateTable? table in tables)
            {
                if (!done) table?.Dispose();
            }
        }
    }

    /// <summary>Counts the distinct values that <paramref name="others"/> have of the groups here, which are theirs too (<see cref="Shared"/>), and lets go of them: they are only counted, and no more are taken.</summary>
    public void TakeCounts(List<AggregateTable> others)
    {
        foreach (AggregateTable other in others)
        {
            using NativeArray<int> map = new(Math.Max(1, other._count));
            Span<int> groups = map.AsSpan(0, other._count);
            if (_groups is null) groups.Clear();
            else if (other._count > 0) _groups.Merge(other._groups!, 0, groups);
            for (int i = 0; i < _distincts.Count; i++) _distincts[i].AddCounts(other._distincts[i], groups);
            other.Dispose();
        }
        others.Clear();
    }

    /// <summary>Takes in what <paramref name="part"/>, a partitioned one of either kind, has of the partitions from <paramref name="low"/> to before <paramref name="high"/>; it stays as it is, and any number of tables may take of it at once.</summary>
    public void TakePart(IPartialGathering part, int low, int high)
    {
        if (part is PartitionedRows rows) rows.AppendTo(this, low, high);
        else if (part is AggregateTable { _groups: null } one) Merge(one, 0, one._count);
        else if (part is AggregateTable groups) Merge(groups, groups._starts![low], groups._starts[high]);
    }

    /// <summary>The groups as a batch, each with the place of its first row, as two numbers behind the columns (<see cref="AggregateSink.InOrder"/>): the columns <paramref name="columns"/> names. No more is asked of the table then.</summary>
    public RecordBatch Placed(Schema schema, int[] columns)
    {
        int count = _count, places = _sink.Keys.Length + _sink.Aggregates.Length;
        using GroupPlaces own = TakePlaces();
        using BlockAppender appender = new(schema);
        using BlockScratch scratch = new();
        for (int start = 0; start < count; start += Step)
        {
            scratch.Reset();
            int length = Math.Min(Step, count - start);
            Span<ColumnBlock> blocks = scratch.Rent<ColumnBlock>(columns.Length);
            for (int c = 0; c < blocks.Length; c++)
            {
                blocks[c] = columns[c] < places ? Block(columns[c], start, length, scratch) : columns[c] == places ? own.Runs(start, length) : own.Rows(start, length);
            }
            appender.Append(blocks, length, scratch, share: false);
        }
        return appender.Take();
    }

    /// <summary>The places of the groups' first rows (<see cref="AggregateSink.InOrder"/>). The groups are read as they lie from then on: they are not put in order.</summary>
    public GroupPlaces TakePlaces()
    {
        GroupPlaces places = new(_count);
        for (int g = 0; g < _count; g++) places[g] = _picked[0].Places[g];
        SettleStates([], false, threads: 1);
        SettleCells([], threads: 1);
        return places;
    }

    /// <summary>The groups of tables without a key in common, each table a piece of the rows.</summary>
    private sealed class Parts(AggregateTable[] tables) : IGathering, IRowBlocks
    {
        private readonly int[] _starts = Starts(tables);

        private static int[] Starts(AggregateTable[] tables)
        {
            int[] starts = new int[tables.Length];
            for (int t = 1; t < tables.Length; t++) starts[t] = starts[t - 1] + tables[t - 1]._count;
            return starts;
        }

        public int Rows { get; } = tables.Sum(static t => t._count);

        public IRowBlocks? Finish(int threads, StopFlag stop)
        {
            WorkGroup.For(0, tables.Length, threads, t =>
            {
                if (stop.IsSet) return;
                tables[t].Settle(threads); // (one with a group of many values asks for help itself)
                tables[t]._groups!.Settle();
            });
            return stop.IsSet ? null : this;
        }

        public int EndOfPiece(int start) => KeptPieces.PieceOf(_starts, start) + 1 is var next && next < _starts.Length ? _starts[next] : Rows;

        public long Items(int column, int start, int length)
        {
            int piece = KeptPieces.PieceOf(_starts, start);
            return tables[piece].Items(column, start - _starts[piece], length);
        }

        public ColumnBlock Block(int column, int start, int length, BlockScratch scratch)
        {
            int piece = KeptPieces.PieceOf(_starts, start);
            return tables[piece].Block(column, start - _starts[piece], length, scratch);
        }

        public void Append(ReadOnlySpan<ColumnBlock> columns, int length, BlockScratch scratch, bool share = true) => throw new NotSupportedException();

        public void Dispose()
        {
            foreach (AggregateTable table in tables) table.Dispose();
        }
    }

    /// <summary>The groups of tables without a key in common, one behind another. No more rows are added to it.</summary>
    public static AggregateTable Concatenated(AggregateSink sink, AggregateTable[] parts, int threads)
    {
        long count = parts.Sum(static p => (long)p._count);
        Check(sink, count);
        AggregateTable all = new(sink, KeyGroups.Concatenate([.. parts.Select(static p => p._groups!)], threads));
        try
        {
            all.Reserve(parts, (int)count);
            int[] starts = new int[parts.Length];
            for (int p = 1; p < parts.Length; p++) starts[p] = starts[p - 1] + parts[p - 1]._count;
            WorkGroup.For(0, parts.Length, threads, p => all.Put(parts[p], p, starts[p], threads));
            return all;
        }
        catch
        {
            all.Dispose();
            throw;
        }
    }

    // Room for the states of the parts, none of them written.
    private void Reserve(AggregateTable[] parts, int count)
    {
        _count = count;
        _rows.Reserve(count);
        for (int i = 0; i < _nulls.Length; i++)
        {
            if (parts.Any(p => p._nulls[i] is not null)) (_nulls[i] = new())!.Reserve(count);
        }
        _wide.Reserve(count, [.. parts.Select(static p => p._wide)]);
        _narrow.Reserve(count);
        _longs.Reserve(count);
        _doubles.Reserve(count);
        _deviations.Reserve(count);
        _regressions.Reserve(count);
        _shapes.Reserve(count);
        _tallies.Reserve(count);
        foreach (Extremes extremes in _extremes) extremes.Reserve(count, parts.Length);
        foreach (Distincts distincts in _distincts) distincts.Reserve(count);
        foreach (Collected collected in _collected) collected.Reserve(count, parts.Length);
        if (_sink.InOrder) _picked[0].Places.Reserve(count);
        foreach (ValueSlots values in _values) values.Reserve(count, parts.Length);
        for (int s = 0; s < _cells.Length; s++) _cells[s].Reserve([.. parts.Select(p => p._cells[s])], count * _sink.Cells.Sets[s].Width);
    }

    // The states of a part, by its number, as those of the groups from `at` on; side by side with others. Of the places only those the groups
    // are put in order by are needed still.
    private void Put(AggregateTable part, int number, int at, int threads)
    {
        int count = part._count;
        part._rows.AsSpan(0, count).CopyTo(_rows.AsSpan(at));
        for (int i = 0; i < _nulls.Length; i++)
        {
            if (_nulls[i] is not { } nulls) continue;
            if (part._nulls[i] is { } own) own.AsSpan(0, count).CopyTo(nulls.AsSpan(at));
            else nulls.AsSpan(at, count).Clear();
        }
        _wide.Put(part._wide, count, at);
        _narrow.Put(part._narrow, count, at);
        _longs.Put(part._longs, count, at);
        _doubles.Put(part._doubles, count, at);
        _deviations.Put(part._deviations, count, at);
        _regressions.Put(part._regressions, count, at);
        _shapes.Put(part._shapes, count, at);
        _tallies.Put(part._tallies, count, at);
        for (int i = 0; i < _extremes.Count; i++) _extremes[i].Put(part._extremes[i], number, count, at);
        for (int i = 0; i < _distincts.Count; i++) _distincts[i].Put(part._distincts[i], count, at);
        for (int i = 0; i < _collected.Count; i++) _collected[i].Put(part._collected[i], number, count, at, threads);
        if (_sink.InOrder) _picked[0].Places.Put(part._picked[0].Places, count, at);
        for (int i = 0; i < _values.Count; i++) _values[i].Put(part._values[i], number, count, at);
        for (int s = 0; s < _cells.Length; s++) _cells[s].Put(part._cells[s], number, at * _sink.Cells.Sets[s].Width, threads);
    }

    // The groups in another order. No more rows are added; with `places`, they are merged into others.
    private void Renumber(ReadOnlySpan<int> order, bool places, int threads)
    {
        // Side by side: each looks through all of its memory.
        List<Action<ReadOnlySpan<int>>> states = [.. _groups is null ? (ReadOnlySpan<Action<ReadOnlySpan<int>>>)[] : [_groups.Seal], By(_rows), _wide.Reorder, _narrow.Reorder, _longs.Reorder, _doubles.Reorder, _deviations.Reorder, _regressions.Reorder, _shapes.Reorder, _tallies.Reorder];
        states.AddRange(_nulls.OfType<NativeArray<long>>().Select(By));
        states.AddRange(_extremes.Select(static e => (Action<ReadOnlySpan<int>>)e.Reorder));
        states.AddRange(_distincts.Select(static d => (Action<ReadOnlySpan<int>>)d.Reorder));
        states.AddRange(_collected.Select(static c => (Action<ReadOnlySpan<int>>)c.Reorder));
        states.AddRange(_values.Select(static v => (Action<ReadOnlySpan<int>>)v.Reorder));
        if (places) states.AddRange(_picked.Select(static p => (Action<ReadOnlySpan<int>>)p.Places.Reorder));
        int length = order.Length;
        fixed (int* groups = order)
        {
            int* all = groups;
            WorkGroup.For(0, states.Count, length < GroupsAtOnce ? 1 : threads, i => states[i](new(all, length)));
        }

        static Action<ReadOnlySpan<int>> By(NativeArray<long> counts) => order => counts.Reorder(order);
    }
}
