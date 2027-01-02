using Apache.Arrow;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Joining;

namespace Kaminari.Inazuma.Execution;

/// <summary>
/// The rows of a join's build side, kept in order, and the table that finds them by <paramref name="keys"/>. Later stages
/// probe it: at the end of a pipeline (<see cref="JoinProbe"/>), or in a step that keeps rows (<see cref="JoinStep"/>). The
/// keys are compared as <paramref name="types"/>, both sides' (a key of nulls alone may have no type of its own). With
/// <paramref name="marks"/> the probes leave behind which of the rows had a match. With <paramref name="nearest"/> a row finds one of its
/// key's at most, the nearest by that column, and there may be no keys.
/// </summary>
internal sealed class JoinSink(KeptColumn[] columns, KeptColumn[] keys, IArrowType[] types, bool nullsEqual, bool marks, (KeptColumn On, NearestRule Rule)? nearest = null, IReadOnlySet<int>? read = null) : StageSink
{
    private readonly KeptColumn[] _inputs = [.. columns.Where((_, c) => read?.Contains(c) == true).Concat(keys).Concat(nearest is var (on, _) ? (KeptColumn[])[on] : []).DistinctBy(static c => c.Register)];

    public override int[] Inputs => field ??= KeptColumns.Registers(_inputs);

    public override StageSink Pruned(IReadOnlySet<int> read) => new JoinSink(columns, keys, types, nullsEqual, marks, nearest, read);

    public override IGathering Start() => new Gathering(this);

    public override bool Merges => false;

    /// <summary>The types the keys are compared as.</summary>
    public IArrowType[] KeyTypes => types;

    /// <summary>The type of the column by which the nearest row is told, if one is.</summary>
    public IArrowType? OnType => nearest?.On.Type;

    /// <summary>How many columns its rows have.</summary>
    public int Columns => columns.Length;

    /// <summary>The number of the first row where they are numbered: behind those of any rows that probe, for what is read of these comes after them.</summary>
    private const long FirstNumber = 1L << 48;

    private bool _spills, _whole;
    private int _number = -1; // where rows are written with their numbers: the register of those

    /// <summary>The same, which writes its rows by the partitions of their keys where they have no room (<see cref="SpilledJoin"/>), each with its number where <paramref name="numbered"/>.</summary>
    public JoinSink Spilling(bool numbered) => _whole ? this : new(columns, keys, types, nullsEqual, marks, nearest, read) { _spills = true, _number = numbered ? _inputs.Max(static c => c.Register) + 1 : -1 };

    /// <summary>What is written of a row.</summary>
    public KeptColumn[] Written => _number < 0 ? _inputs : [.. _inputs, new(_number, Int64Type.Default)];

    /// <summary>The same for the rows of some partitions, which are held whatever they take: those of one key are in one. Their numbers are a column behind the others.</summary>
    public JoinSink Whole() => _number < 0 ? new(columns, keys, types, nullsEqual, marks, nearest, read) { _whole = true }
        : new([.. columns, new(_number, Int64Type.Default)], keys, types, nullsEqual, marks, nearest, new HashSet<int>([.. read ?? new HashSet<int>(), columns.Length])) { _whole = true };

    public override IGathering Start(EngineOptions options) => new Gathering(this, _spills ? options.Memory : null, options.Workers);

    private sealed class Gathering(JoinSink sink, QueryMemory? memory = null, int threads = 1)
        : PartitioningGathering(sink._inputs, KeptColumns.Places(sink.KeyColumns, sink.Inputs), sink.KeyTypes, sink._number < 0 ? null : FirstNumber, memory, SpilledJoin.More - 1, threads)
    {
        public override IRowBlocks Finish(int threads, StopFlag stop)
        {
            if (Runs is not null)
            {
                SpilledSide side = Written(sink);
                Dispose();
                return side;
            }
            JoinRows rows = new(Rows.Take(threads), KeptColumns.Places(sink.All, sink.Inputs), KeptColumns.Places(sink.KeyColumns, sink.Inputs), sink.KeyTypes is [] ? null : new(sink.KeyTypes, sink.NullsEqual), sink.KeyTypes,
                sink.Nearest is var (on, rule) ? (KeptColumns.Places([on], sink.Inputs)[0], rule) : null, sink.Marks, threads);
            Dispose();
            return rows;
        }
    }

    private KeptColumn[] All => columns;

    /// <summary>The columns of the keys.</summary>
    public KeptColumn[] KeyColumns => keys;

    /// <summary>Whether a null matches a null.</summary>
    public bool NullsEqual => nullsEqual;

    private bool Marks => marks;

    private (KeptColumn On, NearestRule Rule)? Nearest => nearest;
}

/// <summary>The rows of a join's build side with their table.</summary>
internal sealed unsafe class JoinRows : IRowBlocks
{
    private readonly KeptRows _rows;
    private readonly BlockScratch _lasting = new();
    private readonly ColumnBlock[] _columns; // each whole; one that is not read: as nulls
    private readonly int[] _at;
    private byte* _marks; // null: no one asks
    private ulong* _part; // the rows with a match, or those without one
    private readonly ColumnBlock[] _copied; // the same, their long strings held by no one: who takes them copies them

    /// <param name="batch">The rows, this one's from now on.</param>
    /// <param name="at">Where each column lies in the batch; -1: it is not read.</param>
    /// <param name="keysAt">Where each key does.</param>
    /// <param name="keys">How the keys are compared; null: there are none, and a nearest row is looked for among all.</param>
    /// <param name="keyTypes">The types the keys are compared as.</param>
    /// <param name="nearest">Where the column lies by which one row is the nearest, and which it is; null: every row of a key is found.</param>
    /// <param name="marks">Whether the probes mark the rows they find.</param>
    /// <param name="threads">The threads that build the table.</param>
    public JoinRows(RecordBatch batch, int[] at, int[] keysAt, JoinKeys? keys, IArrowType[] keyTypes, (int At, NearestRule Rule)? nearest, bool marks, int threads)
    {
        KeyTypes = keyTypes;
        _at = at;
        _rows = new(batch);
        try
        {
            ColumnBlock[] all = [.. Enumerable.Range(0, batch.ColumnCount).Select(c => _rows.Block(c, 0, batch.Length, _lasting))];
            _columns = [.. at.Select(c => c < 0 ? ColumnBlock.Nulls(batch.Length) : all[c])];
            _copied = [.. _columns.Select(Unheld)];
            ColumnBlock[] ofKeys = [.. keysAt.Select(c => all[c])];
            if (nearest is var (on, rule))
            {
                _nearest = new(keys, ofKeys, all[on], rule, threads);
                Table = _table = _nearest.Table;
            }
            else Table = _table = new(keys!, ofKeys, batch.Length, threads);
            RowsToFind = _nearest?.Rows ?? _table!.Rows;
            FindsOne = _nearest is not null || _table!.IsUnique;
            if (!marks) return;
            _marks = (byte*)NativeMemoryPool.Alloc(Math.Max(1, batch.Length));
            new Span<byte>(_marks, batch.Length).Clear();
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    /// <summary>The rows by their keys, while they are looked for; null: there are no keys (of a nearest row), or that is over.</summary>
    public JoinTable? Table { get; private set; }

    /// <summary>The rows that may be found.</summary>
    public int RowsToFind { get; }

    /// <summary>Whether no row finds more than one: <see cref="Find"/> then gives rows, not places of them.</summary>
    public bool FindsOne { get; }

    /// <summary>How many rows one that finds any does, on average.</summary>
    public double RowsFound => FindsOne || Table is not { Rows: > 0 } table ? 1 : (double)table.Rows / table.Distinct;

    /// <summary>For each row how many rows have its key, and where they are (<see cref="JoinTable.Find"/>); where the nearest is asked for, that one alone, by <paramref name="on"/>.</summary>
    public void Find(ReadOnlySpan<ColumnBlock> keys, ReadOnlySpan<ColumnBlock> on, int length, ReadOnlySpan<ulong> wanted, ref JoinTable.Memory memory, BlockScratch scratch, int* firsts, int* counts)
    {
        if (_nearest is null) Table!.Find(keys, length, wanted, ref memory, scratch, firsts, counts);
        else _nearest.Find(keys, on[0], length, wanted, ref memory, scratch, firsts, counts);
    }

    private NearestRows? _nearest; // which then has the table
    private JoinTable? _table; // the same, until the last one lets go of it
    private bool _closed;
    private int _tableHolders = 1; // the stages that probe it, as one

    /// <summary>The types the keys are compared as.</summary>
    public IArrowType[] KeyTypes { get; }

    /// <summary>
    /// The table, held until <see cref="ReleaseTable"/>, if it is still there: for a source that asks it of its own rows, on threads of
    /// its own. Only by whoever holds the rows themselves (<see cref="SharedRows.TryHold"/>), which the table reads.
    /// </summary>
    public bool TryHoldTable(out JoinTable? table)
    {
        for (int holders = Volatile.Read(ref _tableHolders); holders > 0;)
        {
            int seen = Interlocked.CompareExchange(ref _tableHolders, holders + 1, holders);
            if (seen == holders)
            {
                table = _table; // there while someone holds it
                return table is not null || Released();
            }
            holders = seen;
        }
        table = null;
        return false;

        // Never built: nothing to hold.
        bool Released()
        {
            ReleaseTable();
            return false;
        }
    }

    /// <summary>Lets go of the table; the last to do so frees it.</summary>
    public void ReleaseTable()
    {
        if (Interlocked.Decrement(ref _tableHolders) > 0) return;
        if (_nearest is null) _table?.Dispose();
        else _nearest.Dispose();
        (_table, _nearest) = (null, null);
    }

    /// <summary>Marks the keys that rows found, or the rows where each finds one (<see cref="Find"/>); from any thread.</summary>
    public void Mark(int* firsts, int* counts, int length)
    {
        byte* marks = _marks;
        // Read first: a key found all the time is written once, and its cache line stays with every thread.
        for (int i = 0; i < length; i++)
        {
            if (counts[i] != 0 && marks[firsts[i]] == 0) marks[firsts[i]] = 1;
        }
    }

    /// <summary>The rows that were found, or those that were not, as a mask of all: once every probe is done.</summary>
    public void Choose(BuildRows part)
    {
        _part = (ulong*)NativeMemoryPool.Alloc(Math.Max(1, Masks.Words(Rows)) * sizeof(ulong));
        var rows = new Span<ulong>(_part, Masks.Words(Rows));
        if (FindsOne) JoinTable.MarkedRows(_marks, Rows, rows);
        else Table!.Marked(_marks, rows);
        if (part == BuildRows.Unmatched) Masks.Not(rows, Rows);
    }

    /// <summary>As if no row had been looked for: for a table probed by one run after another.</summary>
    public void StartOver()
    {
        if (_marks is null) return;
        new Span<byte>(_marks, Rows).Clear();
        NativeMemoryPool.Free(_part);
        _part = null;
    }

    /// <summary>Which of the <paramref name="length"/> rows from <paramref name="start"/> on were chosen.</summary>
    public ulong* Chosen(int start, int length, BlockScratch scratch)
    {
        if ((start & 63) == 0 && ((length & 63) == 0 || start + length == Rows)) return _part + (start >> 6);
        ulong* chosen = scratch.RentPointer<ulong>(Masks.Words(length));
        Masks.Load(new(_part, Masks.Words(Rows) * sizeof(ulong)), start, length, new(chosen, Masks.Words(length)));
        return chosen;
    }

    public int Rows => _rows.Rows;

    public long LeastBytes => _rows.LeastBytes + (Table?.Bytes ?? 0) + NativeMemoryPool.HeldBy(_marks) + NativeMemoryPool.HeldBy(_part);

    private ColumnBlock Unheld(ColumnBlock block) => Unheld(block, _lasting);

    /// <summary>The same block with its long strings held by no one: who takes them copies them. Its table of buffers lies in <paramref name="lasting"/>.</summary>
    public static ColumnBlock Unheld(ColumnBlock block, BlockScratch lasting)
    {
        if (StorageTypes.IsNested(block.Storage))
        {
            // The strings inside lists and structs too.
            int children = block.Storage == StorageType.Struct ? block.Width : 1;
            ColumnBlock* unheld = lasting.RentPointer<ColumnBlock>(children);
            for (int c = 0; c < children; c++) unheld[c] = Unheld(block.Entries[c], lasting);
            block.Entries = unheld;
            return block;
        }
        if (block.BufferCount == 0) return block;
        var buffers = new Span<BytesBuffer>(lasting.RentPointer<BytesBuffer>(block.BufferCount), block.BufferCount);
        for (int b = 0; b < buffers.Length; b++) buffers[b] = new(block.Buffers[b].Pointer, block.Buffers[b].Length);
        fixed (BytesBuffer* unheld = buffers) block.Buffers = unheld; // scratch: native memory, whose address holds
        return block;
    }

    /// <summary>All rows of a column; <paramref name="share"/>: what is made of them may hold this side's memory rather than copy long strings.</summary>
    public ColumnBlock Column(int column, bool share) => share ? _columns[column] : _copied[column];

    public ColumnBlock Block(int column, int start, int length, BlockScratch scratch) => _rows.Block(_at[column], start, length, scratch);

    public long Items(int column, int start, int length) => _rows.Items(_at[column], start, length);

    /// <summary>Lets go of the table: no more rows are looked for in it. The rows stay.</summary>
    public void CloseTable()
    {
        if (_closed) return;
        _closed = true;
        Table = null;
        ReleaseTable(); // a source asking it right now frees it when it is done
    }

    public void Dispose()
    {
        CloseTable();
        NativeMemoryPool.Free(_marks);
        NativeMemoryPool.Free(_part);
        _marks = null;
        _part = null;
        _lasting.Dispose();
        _rows.Dispose();
    }
}

/// <summary>
/// Where a pipeline ends in an inner or left join: each of its rows goes on with the build side's rows of its key, one after
/// another in their order. The next pipeline's columns are this one's output, then the build side's.
/// </summary>
/// <param name="Table">The stage that built the table.</param>
/// <param name="Keys">The registers of the keys.</param>
/// <param name="KeepsUnmatched">Whether a row without a match goes on once, with nulls (a left join); else it is left out.</param>
/// <param name="Built">The columns of the build side that go on.</param>
/// <param name="Referred">Which of those are lists that the next pipeline takes by their rows alone (<see cref="Pipeline.TakesReferred"/>): their items are not copied.</param>
/// <param name="Number">Its place among the joins of its pipeline.</param>
/// <param name="Marks">Whether the build side's rows found are marked, for a pipeline that reads some of them after it.</param>
/// <param name="Joins">Whether rows go on at all; else they only mark.</param>
/// <param name="On">The register by which the nearest row of the key is looked for, that one alone (none: every row of the key).</param>
internal sealed record JoinProbe(int Table, int[] Keys, bool KeepsUnmatched, int[] Built, bool[] Referred, int Number, bool Marks, bool Joins, int[] On)
{
    /// <summary>Whether the rows are to go on in the order they came, whichever way the join is done.</summary>
    public bool InOrder { get; init; }

    /// <summary>The registers it reads.</summary>
    public int[] Reads => field ??= [.. Keys, .. On];
}

/// <summary>Which rows of a stage a pipeline reads: of a join's build side, once all probes are done, those with a match or those without.</summary>
internal enum BuildRows
{
    All,
    Matched,
    Unmatched,
}

/// <summary>Keeps the rows that have a match in a join's build side, or those that have none (a semi or an anti join); a match by <paramref name="on"/> as in <see cref="JoinProbe.On"/>.</summary>
internal sealed unsafe class JoinStep(int[] keys, bool anti, int number, int[] on) : SelectingStep
{
    /// <summary>The stage that built the table: set once the stages are known.</summary>
    public int Table { get; set; } = -1;

    /// <summary>Whether a row needs a match to be kept.</summary>
    public bool NeedsMatch => !anti;

    /// <summary>Whether the rows are to go on in the order they came, whichever way the join is done.</summary>
    public bool InOrder { get; init; }

    /// <summary>The same as the one step of a pipeline of its own, whose registers <paramref name="live"/> go on.</summary>
    public JoinStep Of(int table, int number, int[] live) => new(keys, anti, number, on) { Table = table, Live = live, Next = NextUse.Result };

    /// <summary>The register by which the nearest row is looked for, if that is asked.</summary>
    public int[] On => on;

    public override IEnumerable<int> Reads => [.. keys, .. on];

    public int[] Keys => keys;

    public override void Run(Worker worker)
    {
        int length = worker.Length;
        int* counts = worker.Find(Table, keys, on, number, out _);
        Span<ulong> keep = worker.Scratch.RentMask(length);
        JoinMasks.Matched(counts, length, keep);
        if (anti) Masks.Not(keep, length);
        worker.Keep(keep, this);
    }
}

internal static unsafe class JoinMasks
{
    /// <summary>The rows whose count is not zero, as a mask; how many they are.</summary>
    public static int Matched(int* counts, int length, Span<ulong> mask)
    {
        int matched = 0, full = length & ~63;
        for (int start = 0; start < full; start += 64)
        {
            ulong word = Masks.NotEqual(new(counts + start, 64), 0);
            mask[start >> 6] = word;
            matched += System.Numerics.BitOperations.PopCount(word);
        }
        if (full < length)
        {
            ulong word = 0;
            for (int i = 0; i < length - full; i++) word |= (ulong)JoinKeys.One(counts[full + i] != 0) << i;
            mask[full >> 6] = word;
            matched += System.Numerics.BitOperations.PopCount(word);
        }
        return matched;
    }
}
