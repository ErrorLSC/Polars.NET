using Kaminari.Sazanami.Arrow.Compute;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Expressions;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Joining;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// What one thread needs to run a <see cref="Pipeline"/>: the registers of the block at hand, its
/// rows kept so far, and the memory the steps compute into (taken back at each block). One of the thread's <see cref="Workers"/>.
/// </summary>
internal sealed unsafe class Worker : IDisposable
{
    private readonly Pipeline _pipeline;
    private readonly Workers _all;
    private readonly EngineOptions _options;
    private readonly BlockScratch _literalValues = new();
    private readonly ColumnBlock[] _literals;
    private readonly FilterProgram.State?[] _predicates;
    private readonly JoinTable.Memory[] _joins;
    private readonly Dictionary<Step, IDisposable> _states = [];
    private readonly int[] _read, _readAt; // the columns of the input read as a block begins, but for row numbers, and their registers
    private readonly (int Register, long First)[] _numbers; // the row numbers among its columns
    private readonly int[]? _lateRead, _lateAt; // those no step reads, where rows may go on unread (a morsel kept whole): read once rows are appended; null: none
    private IRowBlocks? _lateRows; // the rows of the block at hand, while those columns are unread
    private int _lateStart;
    private BlockScratch? _pairs; // the rows a join gives, one block of them after another
    private long _taken; // of the build side, by the join at the end
    private ulong* _selection; // the rows kept, or null: every row
    private readonly List<Failure>? _failures; // of a program over items: the rows steps failed on, in the order of the steps; null: a step that fails, fails the query

    /// <summary>The rows a step failed on, and what each failed with.</summary>
    private readonly struct Failure(ulong* rows, Func<int, Exception> error)
    {
        public ulong* Rows => rows;

        public Func<int, Exception> Error => error;
    }

    /// <param name="pipeline">The pipeline.</param>
    /// <param name="all">The thread's workers, this one among them.</param>
    /// <param name="options">How to work.</param>
    /// <param name="late">Whether the columns no step reads are left unread until rows are appended (<see cref="Stage.PassesKept"/>: of a block kept whole they never are).</param>
    /// <param name="apart">Whether the rows are apart from one another (the items of lists), what fails on one being told and not thrown (<see cref="Failed"/>).</param>
    public Worker(Pipeline pipeline, Workers all, EngineOptions options, bool late = false, bool apart = false)
    {
        _failures = apart ? [] : null;
        (_pipeline, _all, _options) = (pipeline, all, options);
        Registers = new ColumnBlock[pipeline.Registers];
        Limits = [.. pipeline.Limits];
        (int Column, int Register)[] given = [.. pipeline.Given.Select((c, given) => (pipeline.Reads >= 0 ? c.Ordinal : given, c.Register))];
        HashSet<int> used = late ? [.. pipeline.Steps.SelectMany(static s => s.Reads)] : [];
        (int Column, int Register)[] first = late ? [.. given.Where(c => used.Contains(c.Register))] : given;
        (_read, _readAt) = ([.. first.Select(static c => c.Column)], [.. first.Select(static c => c.Register)]);
        if (first.Length < given.Length)
        {
            (int Column, int Register)[] rest = [.. given.Where(c => !used.Contains(c.Register))];
            (_lateRead, _lateAt) = ([.. rest.Select(static c => c.Column)], [.. rest.Select(static c => c.Register)]);
        }
        _numbers = [.. pipeline.Columns.Where(static c => c.Ordinal == SourceColumn.RowNumber).Select(static c => (c.Register, c.First))];
        _predicates = new FilterProgram.State?[pipeline.Predicates];
        _joins = new JoinTable.Memory[pipeline.Joins];
        _literals = [.. pipeline.Literals.Select(l => l.Load(_literalValues))];
    }

    /// <summary>The columns of the block at hand, by register.</summary>
    public ColumnBlock[] Registers { get; }

    public BlockScratch Scratch { get; } = new();

    /// <summary>The rows of the registers (kept or not).</summary>
    public int Length { get; private set; }

    /// <summary>The most rows a block has (<see cref="EngineOptions.BlockRows"/>).</summary>
    public int BlockRows => _options.BlockRows;

    /// <summary>How many of them are kept.</summary>
    public int Kept { get; private set; }

    /// <summary>What each limit has left.</summary>
    public (long Skip, long Take)[] Limits { get; }

    /// <summary>Whether no more rows are needed.</summary>
    public bool Finished { get; set; }

    /// <summary>The number of the run of rows at hand: those of a greater one come behind them.</summary>
    public long Morsel => _all.Morsel;

    /// <summary>Sets the limits back to where a query starts.</summary>
    public void CountAnew()
    {
        _pipeline.Limits.CopyTo(Limits, 0);
        Finished = false;
    }

    /// <summary>What <paramref name="step"/> keeps between blocks.</summary>
    public T State<T>(Step step, Func<T> start) where T : class, IDisposable
    {
        if (_states.TryGetValue(step, out IDisposable? known)) return (T)known;
        T state = start();
        _states.Add(step, state);
        return state;
    }

    /// <summary>As <see cref="State{T}(Step, Func{T})"/>, started from the step and this worker: by a function that captures nothing, made once.</summary>
    public T State<T>(Step step, Func<Step, Worker, T> start) where T : class, IDisposable
    {
        if (_states.TryGetValue(step, out IDisposable? known)) return (T)known;
        T state = start(step, this);
        _states.Add(step, state);
        return state;
    }

    /// <summary>What a function run by <paramref name="step"/> keeps between blocks, told how many more like this one the thread has at hand.</summary>
    public MapMemo Memo(Step step) => Told(State(step, static () => new MapMemo()));

    /// <summary>The same of one that is part of a step's state.</summary>
    public MapMemo Told(MapMemo memo)
    {
        memo.Ahead = _all.Ahead;
        return memo;
    }

    /// <summary>What <paramref name="step"/> of all threads has in common, safe to use from each, until the run is over; null: there is no other thread.</summary>
    public T? Shared<T>(Step step, Func<T> start) where T : class, IDisposable => _all.Common?.Of(step, start);

    /// <summary>Runs the <paramref name="length"/> rows from <paramref name="start"/> on, a block of them, and what comes after this pipeline.</summary>
    /// <param name="rows">A batch's rows or a stage's, which others may read at the same time.</param>
    /// <param name="start">The first row.</param>
    /// <param name="length">The rows, at most <see cref="EngineOptions.BlockRows"/>.</param>
    /// <param name="number">The number of the first row among all of the input's.</param>
    public void Run(IRowBlocks rows, int start, int length, long number)
    {
        Length = Kept = length;
        _selection = null;
        Scratch.Reset();
        if (_pipeline.Part != BuildRows.All)
        {
            _selection = ((JoinRows)rows).Chosen(start, length, Scratch);
            Kept = Masks.Count(new(_selection, Masks.Words(length)));
            if (Kept == 0) return;
        }
        // A batch holds the columns asked for, a stage's rows all it computed.
        Span<ColumnBlock> blocks = Scratch.Rent<ColumnBlock>(_read.Length);
        rows.Blocks(_read, start, length, Scratch, blocks);
        for (int c = 0; c < blocks.Length; c++) Registers[_readAt[c]] = blocks[c];
        foreach ((int register, long first) in _numbers) Registers[register] = Numbers(number + first, length);
        (_lateRows, _lateStart) = (_lateRead is null ? null : rows, start);
        RunSteps();
    }

    /// <summary>Runs the rows another pipeline gives, whose memory they stay in: of <paramref name="length"/> the <paramref name="kept"/> that <paramref name="selection"/> has the bits of (null: all).</summary>
    public void Run(ReadOnlySpan<ColumnBlock> columns, int length, ulong* selection, int kept)
    {
        (Length, Kept) = (length, kept);
        _selection = selection;
        Scratch.Reset();
        foreach (SourceColumn column in _pipeline.Columns) Registers[column.Register] = columns[column.Ordinal];
        RunSteps();
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Programs over the items of lists

    /// <summary>One for the program <paramref name="body"/> over the items of this one's lists (<see cref="Evaluate"/>, <see cref="EvaluateRows"/>).</summary>
    public Worker Nested(Pipeline body) => new(body, _all, _options, apart: true);

    /// <summary>
    /// What the program gives for each of <paramref name="items"/>, its column 0: in memory of this worker's, until the next call. Its other columns are those of
    /// <paramref name="rows"/>, the values of the lists' rows, of which each item has those of the row in <paramref name="owners"/>; <paramref name="referred"/> says of each column whether its lists are named
    /// by the rows alone (<see cref="Pipeline.TakesReferred"/>).
    /// </summary>
    public ColumnBlock Evaluate(in ColumnBlock items, ReadOnlySpan<ColumnBlock> rows, ReadOnlySpan<bool> referred, int* owners)
    {
        Length = Kept = items.Length;
        Scratch.Reset();
        _failures!.Clear();
        for (int c = 0; c < _pipeline.Columns.Length; c++)
        {
            SourceColumn column = _pipeline.Columns[c];
            Registers[column.Register] = column.Ordinal == 0 ? items : Taken(rows[column.Ordinal - 1], referred[c], owners, items.Length, nullRows: false, Scratch);
        }
        foreach (Step step in _pipeline.Steps) step.Run(this);
        return Registers[_pipeline.Output[0]];
    }

    /// <summary>What the program gives for <paramref name="length"/> rows of <paramref name="columns"/>, by their numbers: in memory of this worker's, until the next call.</summary>
    public ColumnBlock EvaluateRows(ReadOnlySpan<ColumnBlock> columns, int length)
    {
        Length = Kept = length;
        Scratch.Reset();
        _failures!.Clear();
        foreach (SourceColumn column in _pipeline.Columns) Registers[column.Register] = columns[column.Ordinal];
        foreach (Step step in _pipeline.Steps) step.Run(this);
        return Registers[_pipeline.Output[0]];
    }

    /// <summary>
    /// A step fails on <paramref name="rows"/> (one at least; a mask in the scratch), on each with an <paramref name="error"/> that is only made where it is thrown: the
    /// first one's is, here, but where the rows are items, whose failures are looked at once their program is through (<see cref="HasFailures"/>).
    /// </summary>
    public void Fail(Span<ulong> rows, Func<int, Exception> error)
    {
        if (_failures is null) throw error(Masks.NextSet(rows, 0, Length));
        fixed (ulong* bits = rows) _failures.Add(new(bits, error)); // scratch: native memory, whose address holds
    }

    /// <summary>Whether the rows are apart from one another (<see cref="Fail"/> then tells the rows it fails on, and throws nothing).</summary>
    public bool IsApart => _failures is not null;

    /// <summary>Whether a step of the last <see cref="Evaluate"/> or <see cref="EvaluateRows"/> failed on an item.</summary>
    public bool HasFailures => _failures!.Count > 0;

    /// <summary>The items it failed on.</summary>
    public ReadOnlySpan<ulong> Failed()
    {
        Span<ulong> failed = Scratch.RentMask(Length);
        failed.Clear();
        foreach (Failure failure in _failures!) Masks.Or(failed, new(failure.Rows, failed.Length));
        return failed;
    }

    /// <summary>What an item of those failed with, in the first step that did.</summary>
    public Exception ErrorOf(int item)
    {
        foreach (Failure failure in _failures!)
        {
            if ((failure.Rows[item >> 6] >> (item & 63) & 1) != 0) return failure.Error(item);
        }
        throw new InvalidOperationException($"No step failed on item {item}.");
    }

    // The columns left unread as the block began, before its rows are appended or compacted: all of them, as they lie in the input.
    private void ReadLate()
    {
        if (_lateRows is not { } rows) return;
        _lateRows = null;
        Span<ColumnBlock> blocks = Scratch.Rent<ColumnBlock>(_lateRead!.Length);
        rows.Blocks(_lateRead, _lateStart, Length, Scratch, blocks);
        for (int c = 0; c < blocks.Length; c++) Registers[_lateAt![c]] = blocks[c];
    }

    private void RunSteps()
    {
        foreach (Step step in _pipeline.Steps)
        {
            step.Run(this);
            if (Kept == 0) return;
        }
        if (_pipeline.Probe is { } probe)
        {
            Join(probe, _all[_pipeline.Next]);
            return;
        }
        if (_pipeline.Many is { } many)
        {
            if (many is ExplodeEnd explode) Explode(explode, _all[_pipeline.Next]);
            else Unpivot((UnpivotEnd)many, _all[_pipeline.Next]);
            return;
        }
        if (_pipeline.Next >= 0)
        {
            _all[_pipeline.Next].Run(Gather(_pipeline.Output), Length, _selection, Kept);
            return;
        }
        bool share = _all.Shares(Kept);
        if (_lateRows is not null)
        {
            // Every row kept, and what takes them remembers the block as it lies in its batch: the other columns are never read.
            if (Kept == Length && _all.Sink is KeptMorsel whole && whole.Whole(Length, share))
            {
                _lateRows = null;
                return;
            }
            ReadLate();
        }
        if (_selection != null && _all.Sink is ISelectingBlockSink selecting)
        {
            selecting.Append(Gather(_pipeline.Output), Length, new(_selection, Masks.Words(Length)), Kept, Scratch, share);
            return;
        }
        if (_selection != null) Compact(_pipeline.Output);
        _all.Sink.Append(Gather(_pipeline.Output), Length, Scratch, share);
        _all.Appended?.Invoke();
    }

    /// <summary>How many rows of a join's build side have the key of each row (of one not kept: 0), and where the first is (<see cref="JoinRows.Find"/>).</summary>
    public int* Find(int table, int[] keys, int[] on, int number, out int* firsts)
    {
        firsts = Scratch.RentPointer<int>(Length);
        int* counts = Scratch.RentPointer<int>(Length);
        ReadOnlySpan<ulong> wanted = _selection == null ? default : new(_selection, Masks.Words(Length));
        _all.Built(table).Find(Gather(keys), Gather(on), Length, wanted, ref _joins[number], Scratch, firsts, counts);
        return counts;
    }

    // The rows kept, each with those of its key on the build side, on to the next pipeline.
    private void Join(JoinProbe probe, Worker next)
    {
        JoinRows build = _all.Built(probe.Table);
        int* counts = Find(probe.Table, probe.Keys, probe.On, probe.Number, out int* firsts);
        if (probe.Marks) build.Mark(firsts, counts, Length);
        if (!probe.Joins) return;
        if (!build.FindsOne) Pairs(probe, build, next, firsts, counts);
        // At most one each: the rows go on where they are.
        else if (probe.KeepsUnmatched)
        {
            int matched = 0;
            for (int i = 0; i < Length; i++)
            {
                matched += JoinKeys.One(counts[i] != 0);
                firsts[i] = counts[i] == 0 ? -1 : firsts[i];
            }
            next.Run(Joined(probe, build, Gather(_pipeline.Output), firsts, Length, matched, nullRows: matched < Length, Scratch), Length, _selection, Kept);
        }
        else
        {
            Span<ulong> matched = Scratch.RentMask(Length);
            int kept = JoinMasks.Matched(counts, Length, matched);
            if (kept == 0) return;
            Kept = kept;
            fixed (ulong* selection = matched) _selection = kept == Length ? null : selection; // scratch: native memory, whose address holds
            if (kept <= _options.CompactBelow * Length)
            {
                int to = 0;
                for (int i = 0; i < Length; i++)
                {
                    firsts[to] = firsts[i];
                    to += JoinKeys.One(counts[i] != 0);
                }
                Compact(_pipeline.Output);
            }
            else if (kept < Length)
            {
                for (int i = 0; i < Length; i++) firsts[i] = counts[i] == 0 ? 0 : firsts[i]; // any row: it is not kept
            }
            next.Run(Joined(probe, build, Gather(_pipeline.Output), firsts, Length, kept, nullRows: false, Scratch), Length, _selection, kept);
        }
    }

    // Each row as often as it has matches, a block of them at a time.
    private void Pairs(JoinProbe probe, JoinRows build, Worker next, int* firsts, int* counts)
    {
        int* left = Scratch.RentPointer<int>(_options.BlockRows), right = Scratch.RentPointer<int>(_options.BlockRows), rows = build.Table!.RowsOfKeys;
        int pairs = 0, nulls = 0;
        for (int i = 0; i < Length; i++)
        {
            if (counts[i] == 0)
            {
                if (!probe.KeepsUnmatched || _selection != null && (_selection[i >> 6] >> (i & 63) & 1) == 0) continue;
                (left[pairs], right[pairs]) = (i, -1);
                nulls++;
                if (++pairs == _options.BlockRows && !Flush()) return;
                continue;
            }
            for (int k = firsts[i], end = k + counts[i]; k < end;)
            {
                int most = Math.Min(end - k, _options.BlockRows - pairs);
                for (int n = 0; n < most; n++) (left[pairs + n], right[pairs + n]) = (i, rows[k + n]);
                k += most;
                pairs += most;
                if (pairs == _options.BlockRows && !Flush()) return;
            }
        }
        if (pairs > 0) Flush();

        // False when no more are needed.
        bool Flush()
        {
            next.Run(Joined(probe, build, Carried(left, pairs), right, pairs, pairs - nulls, nullRows: nulls > 0, _pairs), pairs, null, pairs);
            pairs = nulls = 0;
            return !_all.IsOver(_pipeline.Next);
        }
    }

    // Each row kept as often as its list has items (once without one, where a list without items gives a row), a block of them at a time:
    // its columns, then the item.
    private void Explode(ExplodeEnd end, Worker next)
    {
        if (end.Counts)
        {
            ExplodeCounts(end, next);
            return;
        }
        ColumnBlock lists = Registers[end.Lists];
        int* rows = Scratch.RentPointer<int>(_options.BlockRows), items = Scratch.RentPointer<int>(_options.BlockRows);
        for (int row = 0, item = 0; row < Length;)
        {
            int count = ListBlocks.Exploded(lists, Wanted, end.EmptyAsNull, end.KeepNulls, ref row, ref item, rows, items, _options.BlockRows, out bool nulls);
            if (count == 0) continue;
            Span<ColumnBlock> given = Carried(rows, count, end.Items ? 1 : 0);
            if (end.Items) given[^1] = lists.Storage == StorageType.Null ? ColumnBlock.Nulls(count) : BlockKernels.Take(lists.Items, items, count, nullRows: nulls, _pairs);
            next.Run(given, count, null, count);
            if (_all.IsOver(_pipeline.Next)) return;
        }
    }

    // The same of the lists that numbers stand for.
    private void ExplodeCounts(ExplodeEnd end, Worker next)
    {
        ColumnBlock counts = Registers[end.Lists];
        if (counts.Storage != StorageType.Null) counts = BlockKernels.Flatten(counts, StorageType.Int64, Scratch);
        int* rows = Scratch.RentPointer<int>(_options.BlockRows);
        long* indices = Scratch.RentPointer<long>(_options.BlockRows);
        ulong* valid = Scratch.RentPointer<ulong>(Masks.Words(_options.BlockRows));
        int row = 0;
        for (long index = 0; row < Length;)
        {
            int count = ListBlocks.Counted(counts, Wanted, end.EmptyAsNull, end.KeepNulls, ref row, ref index, rows, indices, valid, _options.BlockRows, out bool nulls);
            if (count == 0) continue;
            Span<ColumnBlock> given = Carried(rows, count, end.Items ? 1 : 0);
            if (nulls) Masks.And(new(valid, Masks.Words(count)), FirstRows(count));
            if (end.Items) given[^1] = ColumnBlock.Flat(StorageType.Int64, indices, nulls ? valid : null, count);
            next.Run(given, count, null, count);
            if (_all.IsOver(_pipeline.Next)) return;
        }

        // (A block's bits past its last row are clear.)
        ReadOnlySpan<ulong> FirstRows(int count)
        {
            Span<ulong> mask = _pairs!.RentMask(count);
            Masks.Fill(mask, count, true);
            return mask;
        }
    }

    // Each row kept several times over, a block of those rows at a time: its columns, then of each column of cells the value of that time.
    private void Unpivot(UnpivotEnd end, Worker next)
    {
        int* rows = Scratch.RentPointer<int>(_options.BlockRows), times = Scratch.RentPointer<int>(_options.BlockRows);
        ColumnBlock[][] cells = [.. end.Cells.Select(c => (ColumnBlock[])[.. c.Registers.Select(r => BlockKernels.Pickable(Registers[r], c.Storage, Scratch))])];
        ReadOnlySpan<ulong> wanted = Wanted;
        for (int row = 0, time = 0; row < Length;)
        {
            int count = 0;
            while (count < _options.BlockRows && row < Length)
            {
                if (time == 0 && !wanted.IsEmpty && (wanted[row >> 6] >> (row & 63) & 1) == 0)
                {
                    row++;
                    continue;
                }
                (rows[count], times[count]) = (row, time);
                count++;
                if (++time < end.Times) continue;
                time = 0;
                row++;
            }
            if (count == 0) return;
            Span<ColumnBlock> given = Carried(rows, count, cells.Length);
            for (int c = 0; c < cells.Length; c++) given[^(cells.Length - c)] = BlockKernels.Pick(cells[c], times, rows, count, end.Cells[c].Storage, _pairs);
            next.Run(given, count, null, count);
            if (_all.IsOver(_pipeline.Next)) return;
        }
    }

    // The columns carried of `count` rows, each as often as `rows` names it, and room for `extra` more behind them: in the memory of the
    // pairs, which starts anew.
    [System.Diagnostics.CodeAnalysis.MemberNotNull(nameof(_pairs))]
    private Span<ColumnBlock> Carried(int* rows, int count, int extra = 0)
    {
        _pairs ??= new();
        _pairs.Reset();
        Span<ColumnBlock> carried = _pairs.Rent<ColumnBlock>(_pipeline.Output.Length + extra);
        for (int c = 0; c < _pipeline.Output.Length; c++) carried[c] = Taken(Registers[_pipeline.Output[c]], _pipeline.Referred[c], rows, count, false, _pairs);
        return carried;
    }

    // The columns carried, then those of the build side's rows `rows` names (with `nullRows`, -1: none). `taken` of its rows are kept: its
    // long strings are copied until an eighth of its rows were taken, as a few rows should not hold all of it.
    private ReadOnlySpan<ColumnBlock> Joined(JoinProbe probe, JoinRows build, ReadOnlySpan<ColumnBlock> carried, int* rows, int count, int taken, bool nullRows, BlockScratch scratch)
    {
        _taken += taken;
        bool share = _taken >= build.Rows * ArrowFilter.ShareViewDataFrom;
        Span<ColumnBlock> joined = scratch.Rent<ColumnBlock>(carried.Length + probe.Built.Length);
        carried.CopyTo(joined);
        for (int c = 0; c < probe.Built.Length; c++) joined[carried.Length + c] = Taken(build.Column(probe.Built[c], share), probe.Referred[c], rows, count, nullRows, scratch);
        return joined;
    }

    private static ColumnBlock Taken(in ColumnBlock block, bool referred, int* rows, int count, bool nullRows, BlockScratch scratch) =>
        referred ? BlockKernels.Refer(block, rows, count, nullRows, scratch) : BlockKernels.Take(block, rows, count, nullRows, scratch);

    /// <exception cref="OverflowException">A number is beyond the column's type.</exception>
    private ColumnBlock Numbers(long first, int length)
    {
        if (first + length - 1 > uint.MaxValue) throw new OverflowException($"Row number {first + length - 1} is outside the range of UInt32.");
        uint* numbers = Scratch.RentPointer<uint>(length);
        for (int i = 0; i < length; i++) numbers[i] = (uint)first + (uint)i;
        return ColumnBlock.Flat(StorageTypes.Of<uint>(), numbers, null, length);
    }

    /// <summary>The blocks of <paramref name="registers"/> side by side, as a program takes its columns.</summary>
    public ReadOnlySpan<ColumnBlock> Gather(int[] registers)
    {
        Span<ColumnBlock> blocks = Scratch.Rent<ColumnBlock>(registers.Length);
        for (int i = 0; i < blocks.Length; i++) blocks[i] = Registers[registers[i]];
        return blocks;
    }

    /// <summary>The rows kept so far, as bits; empty: every row.</summary>
    public ReadOnlySpan<ulong> Wanted => _selection == null ? default : new(_selection, Masks.Words(Length));

    /// <summary>The rows kept so far as a mask.</summary>
    public void LoadKept(Span<ulong> mask)
    {
        if (_selection == null) Masks.Fill(mask, Length, true);
        else new ReadOnlySpan<ulong>(_selection, mask.Length).CopyTo(mask);
    }

    /// <summary>
    /// Keeps, of the rows kept so far, those of <paramref name="mask"/> (which it may change) for the steps after
    /// <paramref name="by"/>: compacted at once when they are few enough for what is done with them next
    /// (<see cref="EngineOptions.CompactBelow"/>, <see cref="EngineOptions.CompactNestedBelow"/>, <see cref="SelectingStep.CompactBeforeFilter"/>). Else the block goes on
    /// whole, with the rows kept as a selection.
    /// </summary>
    public void Keep(Span<ulong> mask, SelectingStep by)
    {
        if (_selection != null) Masks.And(mask, new ReadOnlySpan<ulong>(_selection, mask.Length));
        Kept = Masks.Count(mask);
        if (Kept == Length || Kept == 0) return;
        fixed (ulong* rows = mask) _selection = rows; // scratch: native memory, whose address holds
        double most = by.Next switch
        {
            // (Lists and maps a step looks into come first: compacting them anyway, before a join gathers, copies their items.)
            NextUse.Values => by.Nested ? _options.CompactNestedBelow : by.CompactsAnyway ? 1 : _options.CompactBelow,
            NextUse.Filter => _options.CompactBeforeFilter ?? by.CompactBeforeFilter(Registers),
            _ => 0,
        };
        if (Kept > most * Length) return;
        ReadLate(); // with all their rows still
        Compact(by.Live);
    }

    // The registers without the rows not kept (one named twice is compacted once: it then has fewer rows).
    private void Compact(int[] registers)
    {
        var keep = new ReadOnlySpan<ulong>(_selection, Masks.Words(Length));
        foreach (int r in registers)
        {
            ref ColumnBlock register = ref Registers[r];
            if (register.Length == Length) register = BlockKernels.Compact(register, keep, Kept, Scratch);
        }
        Length = Kept;
        _selection = null;
    }

    /// <summary>What predicate <paramref name="number"/> keeps between blocks.</summary>
    public FilterProgram.State PredicateState(int number) => _predicates[number] ??= new FilterProgram.State();

    /// <summary>Literal <paramref name="number"/> on every row of the block.</summary>
    public ColumnBlock Literal(int number)
    {
        ColumnBlock block = _literals[number];
        block.Length = Length;
        return block;
    }

    public void Dispose()
    {
        Scratch.Dispose();
        _pairs?.Dispose();
        _literalValues.Dispose();
        foreach (FilterProgram.State? state in _predicates) state?.Dispose();
        foreach (IDisposable state in _states.Values) state.Dispose();
    }
}
