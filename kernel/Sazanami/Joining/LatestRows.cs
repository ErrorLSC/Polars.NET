using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow.Types;
using Kaminari.Sazanami.Blocks;
using Kaminari.Sazanami.Buffers;
using Kaminari.Sazanami.Filters;
using Kaminari.Sazanami.Grouping;
using Kaminari.Sazanami.Ordering;

namespace Kaminari.Sazanami.Joining;

/// <summary>
/// The latest row of each key, as rows come in the order of a value (a time, say): two sides in that order are read once, forwards, and each
/// left row finds the last right one of its key that came until then. What <see cref="NearestRows"/> finds below a value, with nothing built of the
/// right rows but, at most, a table of their keys.
/// </summary>
/// <remarks>
/// <para>
/// Some of the keys may lead the order: both sides then come sorted by those (the lead), and by the value among rows equal in them. Where all of them do, a key's rows stand
/// together: nothing is hashed, for the last row that came is of the key at hand or the key has none.
/// </para>
/// <para>
/// Used for one stretch of both sides after another: <see cref="Begin"/>, the right rows (<see cref="AddRight"/>) block by block, and <see cref="Finish"/>. The left rows are read as the right
/// ones come to them (<see cref="ILeftRows"/>), a block at a time: what is noted of a left row stays in a core's own cache. A left row that finds none may have one in an earlier stretch: <see cref="Open"/> names those, and <see cref="Last"/> what a later stretch may
/// find here.
/// </para>
/// <para>
/// With <paramref name="next"/> a left row finds the first right one of its key that comes from then on instead, where the keys stand together. A stretch then is given the right rows up to the first
/// one that comes after all of its left rows, that one too: no other stretch has a match for them, and <see cref="Open"/> and <see cref="Last"/> say nothing.
/// </para>
/// <para>
/// Where rows do not come in the order they are said to, other rows are found, never one that was not given. One thread's at a time.
/// </para>
/// </remarks>
/// <param name="types">The types of the keys; none: every row has the one key there is.</param>
/// <param name="value">How the values are stored, on both sides (<see cref="NearestRows.CanSearch"/>).</param>
/// <param name="allowEqual">Whether a right row of an equal value is one to find.</param>
/// <param name="order">How each key of the lead is sorted (and any behind them).</param>
/// <param name="together">Whether all keys lead the order (or there are none).</param>
/// <param name="next">Whether the next row is looked for, not the latest: only with <paramref name="together"/>.</param>
/// <param name="keys">The table that numbers the keys of both sides (<see cref="KeyGroups.Shared"/>), which other threads use beside this one and which outlives it; null with <paramref name="together"/> alone.</param>
/// <param name="mostKeys">The keys in it above which a stretch numbers those it has itself: else there is a place for every key.</param>
internal sealed unsafe class LatestRows(IArrowType[] types, StorageType value, bool allowEqual, SortKey[] order, bool together, bool next = false, KeyGroups? keys = null, int mostKeys = 1 << 20) : IDisposable
{
    /// <summary>What <see cref="ILeftRows.Found"/> is told of a row that has no match here, but may have one before.</summary>
    public const long NotHere = -1;

    /// <summary>What it says of a row without a key or a value: none matches it.</summary>
    public const long Never = -2;

    private readonly bool _wide = value == StorageType.Int128;
    private readonly NativeArray<UInt128> _values = new(); // of the left block at hand, as numbers that sort as they do: ulong, or UInt128 of decimals
    private readonly NativeArray<int> _groups = new(), _open = new(), _openGroups = new(), _ends = new();
    private readonly NativeArray<long> _found = new(); // as the two before it of the left block at hand
    private readonly BlockScratch _scratch = new(); // what that block is read with
    private readonly ColumnBlock[] _keys = new ColumnBlock[types.Length];
    private ILeftRows _rows = null!;
    private int _block, _from, _to; // the rows of a left block at most; those of the one at hand
    private readonly NativeArray<long> _last = new(); // by group, the first place for rows that count for nothing
    private readonly NativeArray<int> _touched = new();
    private int _left, _next, _known; // the left rows; the first that has not found its row yet; the groups with a place in _last
    private int _runs, _run; // the runs of left rows equal in the lead, and the one at hand
    private bool _tied; // the last right row is of that run's lead
    private MergeKeys? _leftLead, _rightLead; // the left rows' lead; that of the right rows given last
    private int _firstLeft, _rightRow; // the first left row there; and the last right one

    /// <summary>The keys of both sides, numbered for all stretches. Null where they need no numbers, all rows then being of the group 0.</summary>
    public KeyGroups? Keys { get; } = together ? null : KeyGroups.Over(keys!);

    private readonly NativeArray<int> _names = new(), _slots = new(); // of a stretch that numbers its keys itself: the key of each group, and a table of the groups by it (group + 1; 0: free)
    private bool _own; // whether it does
    private int _slotBits, _owned; // the size of that table, a power of two; the groups

    /// <summary>The key of each group (a number of <see cref="Keys"/>); null: a group is numbered as its key is.</summary>
    public int* KeysOfGroups => _own ? _names.Pointer : null;

    /// <summary>For each group its last right row; less than 0: it has none. Where all keys lead the order: that of the last key that came, if it has one with a value.</summary>
    public long* Last => _last.Pointer + 1;

    /// <summary>The groups that have a last row, in no order, where keys are numbered; one that is -1 is to be passed over.</summary>
    public ReadOnlySpan<int> Touched => _touched.AsSpan(0, _touches);

    private int _touches;

    /// <summary>The left rows that are <see cref="NotHere"/>, ascending.</summary>
    public ReadOnlySpan<int> Open => _open.AsSpan(0, _openRows);

    /// <summary>The same, and the group of each.</summary>
    public int* OpenRows => _open.Pointer;

    public int* OpenGroups => _openGroups.Pointer;

    private int _openRows;

    /// <summary>How many of the left rows have the lead of the first: all, without one.</summary>
    public int FirstRun => _runs > 0 ? _ends[0] : _left;

    /// <summary>A new stretch: the rows of the one before are forgotten.</summary>
    /// <param name="left">The left rows.</param>
    /// <param name="leftRows">How many.</param>
    /// <param name="block">How many are read at a time.</param>
    /// <param name="lead">The keys that lead the order, of the left batch; null: none does.</param>
    /// <param name="first">The first left row's place in that.</param>
    public void Begin(ILeftRows left, int leftRows, int block, MergeKeys? lead, int first)
    {
        if (Dense) new Span<long>(Last, _known).Fill(NotHere);
        else foreach (int group in Touched) Last[group] = NotHere;
        Keys?.Refresh();
        _own = Keys?.Count > mostKeys;
        if (_own)
        {
            // Of the stretch's own size, whatever the keys of all: made anew.
            (_owned, _slotBits, _known) = (0, 0, 0);
            _last.Reserve(1);
            Slots(1 << 10);
        }
        (_rows, _left, _block, _from, _to) = (left, leftRows, Math.Max(1, block), 0, 0);
        (_next, _openRows, _touches, _runs, _run, _tied) = (0, 0, 0, 0, 0, false);
        (_leftLead, _firstLeft, _rightLead) = (lead, first, null);
        _values.Grow(_block, 0);
        _groups.Grow(_block, 0);
        _found.Grow(_block, 0);
        GrowLast();
        Last[-1] = NotHere;
        if (together) Last[0] = NotHere;
        if (lead is not null) Runs(leftRows);
    }

    // Where the runs of left rows equal in the lead end.
    [SkipLocalsInit] // half a KB a stretch, written before it is read
    private void Runs(int rows)
    {
        const int Some = 4096;
        Span<ulong> starts = stackalloc ulong[Some / 64];
        for (int from = 0; from < rows; from += Some)
        {
            int length = Math.Min(Some, rows - from);
            _leftLead!.RunStarts(_firstLeft + from, length, starts);
            if (from == 0) starts[0] &= ~1UL; // the first row ends no run
            for (int row = Masks.NextSet(starts, 0, length); row < length; row = Masks.NextSet(starts, row + 1, length)) Add(from + row);
        }
        if (rows > 0) Add(rows);

        void Add(int end)
        {
            _ends.Grow(_runs + 1, _runs);
            _ends[_runs++] = end;
        }
    }

    /// <summary>Whether so many groups have a last row that all are gone through sooner than those.</summary>
    private bool Dense => _touches > _known / 8;

    /// <summary>Writes the last row of each group that has one to its key's place among <paramref name="rows"/> (as many as <see cref="Keys"/>), <paramref name="add"/> added to its number.</summary>
    public void PutLast(long* rows, long add)
    {
        long* last = Last;
        if (_own || !Dense)
        {
            foreach (int group in Touched)
            {
                if (group >= 0) rows[_own ? _names.At(group) : group] = last[group] + add;
            }
            return;
        }
        int g = 0;
        for (; g <= _known - Vector<long>.Count; g += Vector<long>.Count)
        {
            Vector<long> own = Vector.Load(last + g);
            Vector.ConditionalSelect(Vector.LessThan(own, Vector<long>.Zero), Vector.Load(rows + g), own + new Vector<long>(add)).Store(rows + g);
        }
        for (; g < _known; g++)
        {
            if (last[g] >= 0) rows[g] = last[g] + add;
        }
    }

    // The numbers of keys turned to those the stretch has for them.
    private void Own(int* groups, int length)
    {
        _names.Grow(_owned + length, _owned);
        while ((_owned + length) * 2L > 1L << _slotBits) Slots(2 << _slotBits);
        int* slots = _slots.Pointer, names = _names.Pointer;
        int mask = (1 << _slotBits) - 1;
        for (int i = 0; i < length; i++)
        {
            int key = groups[i], slot = SlotOf(key), group;
            while ((group = slots[slot] - 1) >= 0 && names[group] != key) slot = (slot + 1) & mask;
            if (group < 0)
            {
                group = _owned++;
                (slots[slot], names[group]) = (group + 1, key);
            }
            groups[i] = group;
        }
    }

    private int SlotOf(int key) => (int)((uint)key * 0x9E37_79B9u >> (32 - _slotBits));

    // A table of so many slots, a power of two, the groups there are in it.
    private void Slots(int count)
    {
        _slotBits = BitOperations.Log2((uint)count);
        _slots.Reserve(count);
        _slots.AsSpan(0, count).Clear();
        for (int group = 0; group < _owned; group++)
        {
            int slot = SlotOf(_names.At(group));
            while (_slots.At(slot) != 0) slot = (slot + 1) & (count - 1);
            _slots.At(slot) = group + 1;
        }
    }

    // A place for each group there is, without a row.
    private void GrowLast()
    {
        int groups = _own ? _owned : Keys?.Count ?? 1;
        if (_known == groups && _last.Capacity > 0) return;
        bool some = _last.Capacity > 0;
        _last.Grow(groups + 1, some ? _known + 1 : 0);
        if (!some) _last[0] = NotHere;
        _last.AsSpan(_known + 1, groups - _known).Fill(NotHere);
        _touched.Grow(groups + 2, _touches);
        _known = groups;
    }

    // The left block behind the one at hand, all rows of which have found theirs.
    private void Load()
    {
        Settle();
        int length = Math.Min(_block, _left - _to);
        (_from, _to) = (_to, _to + length);
        _scratch.Reset();
        _rows.Read(_from, length, _keys, out ColumnBlock on, _scratch);
        if (_wide) Read(_keys, on, length, _values.Pointer, _groups.Pointer, _scratch);
        else Read(_keys, on, length, (ulong*)_values.Pointer, _groups.Pointer, _scratch);
    }

    // What the rows of the left block at hand found is told.
    private void Settle()
    {
        int length = _to - _from;
        if (length == 0) return;
        _open.Grow(_openRows + length, _openRows);
        _openGroups.Grow(_openRows + length, _openRows);
        int* open = _open.Pointer, openGroups = _openGroups.Pointer, of = _groups.Pointer;
        long* found = _found.Pointer;
        int count = _openRows;
        for (int i = 0; i < length; i++)
        {
            long number = of[i] < 0 ? Never : found[i];
            found[i] = number;
            (open[count], openGroups[count]) = (_from + i, of[i]);
            count += JoinKeys.One(number == NotHere);
        }
        _openRows = count;
        _rows.Found(_from, length, found);
    }

    /// <summary>The next right rows.</summary>
    /// <param name="keys">Their keys.</param>
    /// <param name="on">Their values.</param>
    /// <param name="length">How many (one at least).</param>
    /// <param name="number">The number of the first, 0 or more; those of the others follow.</param>
    /// <param name="lead">The keys that lead the order, of the batch they are in; null: none does.</param>
    /// <param name="start">The first one's place there.</param>
    /// <param name="scratch">Memory for the work.</param>
    public void AddRight(ReadOnlySpan<ColumnBlock> keys, in ColumnBlock on, int length, long number, MergeKeys? lead, int start, BlockScratch scratch)
    {
        if (_wide) Add<UInt128>(keys, on, length, number, lead, start, scratch);
        else Add<ulong>(keys, on, length, number, lead, start, scratch);
    }

    private void Add<T>(ReadOnlySpan<ColumnBlock> keys, in ColumnBlock on, int length, long number, MergeKeys? lead, int start, BlockScratch scratch) where T : unmanaged, IBinaryInteger<T>
    {
        T* values = scratch.RentPointer<T>(length);
        int* groups = scratch.RentPointer<int>(length);
        Read(keys, on, length, values, groups, scratch);
        if (lead is null)
        {
            Pass(values, groups, 0, length, number, _left);
            return;
        }
        // The rows equal in the lead at a time, beside the left ones that are equal to them.
        Span<ulong> starts = scratch.RentMask(length);
        lead.RunStarts(start, length, starts);
        if (_rightLead is null || !lead.Ties(start, _rightLead, _rightRow)) starts[0] |= 1;
        else starts[0] &= ~1UL;
        for (int from = 0, to; from < length; from = to)
        {
            to = Masks.NextSet(starts, from + 1, length);
            if ((starts[from >> 6] >> (from & 63) & 1) != 0)
            {
                int sign = 1;
                while (_run < _runs && (sign = _leftLead!.Compare(_firstLeft + FirstOfRun, lead, start + from, order)) < 0) FinishRun();
                _tied = _run < _runs && sign == 0;
                if (together) Last[0] = NotHere;
            }
            Pass(values, groups, from, to, number, _tied ? _ends[_run] : _next);
        }
        (_rightLead, _rightRow) = (lead, start + length - 1);
    }

    private int FirstOfRun => _run == 0 ? 0 : _ends[_run - 1];

    // No right row of the left run at hand follows.
    private void FinishRun()
    {
        Rest(_ends[_run++], (_tied || !together) && !next);
        _tied = false;
    }

    // The left rows up to one are done with: they find what is noted for their group, or nothing here.
    private void Rest(int end, bool noted)
    {
        while (_next < end)
        {
            if (_next == _to) Load();
            int stop = Math.Min(end, _to);
            int* of = _groups.Pointer;
            long* last = Last, found = _found.Pointer;
            if (noted) for (int i = _next - _from; i < stop - _from; i++) found[i] = last[of[i]];
            else new Span<long>(found + (_next - _from), stop - _next).Fill(NotHere);
            _next = stop;
        }
    }

    // The group of each row and its value as a number. One without either is of no group, and stands in no one's way.
    private void Read<T>(ReadOnlySpan<ColumnBlock> keys, in ColumnBlock on, int length, T* values, int* groups, BlockScratch scratch) where T : unmanaged
    {
        if (Keys is null) new Span<int>(groups, length).Clear();
        else
        {
            Keys.Assign(keys, types, new(groups, length), scratch);
            if (_own) Own(groups, length);
            GrowLast();
        }
        ColumnBlock flat = BlockKernels.Flatten(on, value, scratch);
        NearestRows.Numbers(flat, values);
        LeaveOut(flat);
        foreach (ref readonly ColumnBlock key in keys)
        {
            if (key.Valid != null || key.Encoding == BlockEncoding.Dictionary || key.Storage == StorageType.Null) LeaveOut(BlockKernels.Flatten(key, key.Storage, scratch));
        }

        void LeaveOut(in ColumnBlock block)
        {
            if (block.Storage == StorageType.Null)
            {
                new Span<int>(groups, length).Fill(-1);
                new Span<T>(values, length).Clear();
            }
            if (block.Valid == null) return;
            for (int i = 0; i < length; i++)
            {
                if ((block.Valid[i >> 6] >> (i & 63) & 1) == 0) (groups[i], values[i]) = (-1, default);
            }
        }
    }

    private void Pass<T>(T* values, int* groups, int from, int to, long number, int lefts) where T : unmanaged, IBinaryInteger<T>
    {
        if (next)
        {
            if (allowEqual) Next<T, NearestRows.Less<T>>(values, groups, from, to, number, lefts);
            else Next<T, NearestRows.LessOrEqual<T>>(values, groups, from, to, number, lefts);
        }
        else if (allowEqual)
        {
            if (together) Pass<T, NearestRows.LessOrEqual<T>, No>(values, groups, from, to, number, lefts);
            else Pass<T, NearestRows.LessOrEqual<T>, Yes>(values, groups, from, to, number, lefts);
        }
        else if (together) Pass<T, NearestRows.Less<T>, No>(values, groups, from, to, number, lefts);
        else Pass<T, NearestRows.Less<T>, Yes>(values, groups, from, to, number, lefts);
    }

    private interface IFlag
    {
        static abstract bool Is { get; }
    }

    private readonly struct Yes : IFlag
    {
        public static bool Is => true;
    }

    private readonly struct No : IFlag
    {
        public static bool Is => false;
    }

    // On with both sides, up to the end of these right rows and before the left row `lefts`: a left row is done with once a right one came after it.
    private void Pass<T, TBefore, TNotes>(T* values, int* groups, int from, int to, long number, int lefts) where T : unmanaged, IBinaryInteger<T> where TBefore : struct, NearestRows.IBelow<T> where TNotes : struct, IFlag
    {
        int row = from;
        while (_next < lefts && row < to)
        {
            if (_next == _to) Load(); // (what is noted may lie elsewhere now)
            T* wanted = (T*)_values.Pointer;
            int* of = _groups.Pointer, touched = _touched.Pointer;
            long* last = Last, found = _found.Pointer;
            int left = _next - _from, end = Math.Min(lefts, _to) - _from, touches = _touches;
            for (; left < end; left++)
            {
                T want = wanted[left];
                for (; row < to && TBefore.Is(values[row], want); row++)
                {
                    int group = groups[row];
                    if (TNotes.Is)
                    {
                        // A group's first row notes the group.
                        touched[touches] = group;
                        touches += JoinKeys.One(last[group] < 0);
                    }
                    last[group] = number + row;
                }
                if (row == to) break;
                found[left] = last[of[left]];
            }
            (_next, _touches) = (_from + left, touches);
        }
        if (row == to) return;
        // No left row waits for the others: they are noted alone.
        long* lasts = Last;
        int* noted = _touched.Pointer;
        int count = _touches;
        for (; row < to; row++)
        {
            int group = groups[row];
            if (TNotes.Is)
            {
                noted[count] = group;
                count += JoinKeys.One(lasts[group] < 0);
            }
            lasts[group] = number + row;
        }
        _touches = count;
    }

    // The same for the next row: a left row is done with at the first right one that does not come before it. (One without a value is passed over: those of a key all come first, or last.)
    private void Next<T, TBefore>(T* values, int* groups, int from, int to, long number, int lefts) where T : unmanaged, IBinaryInteger<T> where TBefore : struct, NearestRows.IBelow<T>
    {
        int row = from;
        while (_next < lefts && row < to)
        {
            if (_next == _to) Load();
            T* wanted = (T*)_values.Pointer;
            long* found = _found.Pointer;
            int left = _next - _from, end = Math.Min(lefts, _to) - _from;
            for (; left < end; left++)
            {
                T want = wanted[left];
                while (row < to && (groups[row] < 0 || TBefore.Is(values[row], want))) row++;
                if (row == to) break;
                found[left] = number + row;
            }
            _next = _from + left;
        }
    }

    /// <summary>No right row follows.</summary>
    public void Finish()
    {
        while (_run < _runs) FinishRun();
        Rest(_left, !next);
        Settle();
        (_from, _to) = (0, 0);
        (_leftLead, _rightLead, _rows) = (null, null, null!);
    }

    public void Dispose()
    {
        Keys?.Dispose();
        _names.Dispose();
        _slots.Dispose();
        _values.Dispose();
        _groups.Dispose();
        _found.Dispose();
        _open.Dispose();
        _openGroups.Dispose();
        _scratch.Dispose();
        _ends.Dispose();
        _last.Dispose();
        _touched.Dispose();
    }
}

/// <summary>The left rows of a stretch, for <see cref="LatestRows"/>: read a block after another, and told what they found.</summary>
internal unsafe interface ILeftRows
{
    /// <summary>The keys and the values of <paramref name="length"/> rows from <paramref name="start"/> on, blocks of the types both sides are compared as.</summary>
    void Read(int start, int length, ColumnBlock[] keys, out ColumnBlock on, BlockScratch scratch);

    /// <summary>What those rows found, the last ones read: each the right row by the number that was given with it, else <see cref="LatestRows.NotHere"/> or <see cref="LatestRows.Never"/>.</summary>
    void Found(int start, int length, long* found);
}
