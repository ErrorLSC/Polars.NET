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
/// Used for one stretch of both sides after another: <see cref="Begin"/>, the left rows (<see cref="AddLeft"/>), then the right ones (<see cref="AddRight"/>), block by block, and
/// <see cref="Finish"/>. A left row that finds none may have one in an earlier stretch: <see cref="Open"/> names those, and <see cref="Last"/> what a later stretch may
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
/// <param name="mostKeys">The keys above which all are forgotten before the next stretch: each thread has a table of its own.</param>
internal sealed unsafe class LatestRows(IArrowType[] types, StorageType value, bool allowEqual, SortKey[] order, bool together, bool next = false, int mostKeys = 1 << 18) : IDisposable
{
    /// <summary>What <see cref="Found"/> says of a row that has no match here, but may have one before.</summary>
    public const long NotHere = -1;

    /// <summary>What it says of a row without a key or a value: none matches it.</summary>
    public const long Never = -2;

    private readonly bool _wide = value == StorageType.Int128;
    private readonly NativeArray<UInt128> _values = new(); // of the left rows, as numbers that sort as they do: ulong, or UInt128 of decimals
    private readonly NativeArray<int> _groups = new(), _open = new(), _ends = new();
    private readonly NativeArray<long> _found = new();
    private readonly NativeArray<long> _last = new(); // by group, the first place for rows that count for nothing
    private readonly NativeArray<int> _touched = new();
    private int _left, _next, _known; // the left rows; the first that has not found its row yet; the groups with a place in _last
    private int _runs, _run; // the runs of left rows equal in the lead, and the one at hand
    private bool _tied; // the last right row is of that run's lead
    private MergeKeys? _leftLead, _rightLead; // the left rows' lead; that of the right rows given last
    private int _firstLeft, _rightRow; // the first left row there; and the last right one

    /// <summary>The keys of both sides, numbered: those of the stretches before too. Null where they need no numbers, all rows then being of the group 0.</summary>
    public KeyGroups? Keys { get; } = together ? null : new(types.Length);

    /// <summary>A number for each key, for whoever keeps the last rows of all stretches: known of the first <see cref="Numbered"/>, and theirs to write.</summary>
    public NativeArray<int> Numbers { get; } = new();

    public int Numbered { get; set; }

    /// <summary>For each left row the right one it found, by the number that was given with it; else <see cref="NotHere"/> or <see cref="Never"/>. After <see cref="Finish"/>.</summary>
    public long* Found => _found.Pointer;

    /// <summary>The group of each left row; -1: <see cref="Never"/>.</summary>
    public int* GroupsOfLeft => _groups.Pointer;

    /// <summary>For each group its last right row; less than 0: it has none. Where all keys lead the order: that of the last key that came, if it has one with a value.</summary>
    public long* Last => _last.Pointer + 1;

    /// <summary>The groups that have a last row, in no order, where keys are numbered; one that is -1 is to be passed over.</summary>
    public ReadOnlySpan<int> Touched => _touched.AsSpan(0, _touches);

    private int _touches;

    /// <summary>The left rows that are <see cref="NotHere"/>, ascending.</summary>
    public ReadOnlySpan<int> Open => _open.AsSpan(0, _openRows);

    private int _openRows;

    /// <summary>How many of the left rows have the lead of the first: all, without one.</summary>
    public int FirstRun => _runs > 0 ? _ends[0] : _left;

    /// <summary>A new stretch: the rows of the one before are forgotten.</summary>
    /// <param name="leftRows">The left rows to come.</param>
    /// <param name="lead">The keys that lead the order, of the left batch; null: none does.</param>
    /// <param name="first">The first left row's place in that.</param>
    public void Begin(int leftRows, MergeKeys? lead, int first)
    {
        foreach (int group in Touched) Last[group] = NotHere;
        if (Keys?.Count > mostKeys)
        {
            Keys.Clear();
            (_known, Numbered) = (0, 0);
        }
        (_left, _next, _openRows, _touches, _runs, _run, _tied) = (0, 0, 0, 0, 0, 0, false);
        (_leftLead, _firstLeft, _rightLead) = (lead, first, null);
        _values.Grow(leftRows, 0);
        _groups.Grow(leftRows, 0);
        _found.Grow(leftRows, 0);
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

    // A place for each group there is, without a row.
    private void GrowLast()
    {
        int groups = Keys?.Count ?? 1;
        if (_known == groups && _last.Capacity > 0) return;
        bool some = _last.Capacity > 0;
        _last.Grow(groups + 1, some ? _known + 1 : 0);
        if (!some) _last[0] = NotHere;
        _last.AsSpan(_known + 1, groups - _known).Fill(NotHere);
        _touched.Grow(groups + 2, _touches);
        _known = groups;
    }

    /// <summary>The next left rows: their keys and their values, blocks of the types both sides are compared as.</summary>
    public void AddLeft(ReadOnlySpan<ColumnBlock> keys, in ColumnBlock on, int length, BlockScratch scratch)
    {
        if (_wide) Read(keys, on, length, _values.Pointer + _left, _groups.Pointer + _left, scratch);
        else Read(keys, on, length, (ulong*)_values.Pointer + _left, _groups.Pointer + _left, scratch);
        _left += length;
    }

    /// <summary>The next right rows: every left row has been given.</summary>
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
        int end = _ends[_run++];
        int* of = _groups.Pointer;
        long* last = Last, found = _found.Pointer;
        if ((_tied || !together) && !next) for (int left = _next; left < end; left++) found[left] = last[of[left]];
        else new Span<long>(found + _next, end - _next).Fill(NotHere);
        (_next, _tied) = (end, false);
    }

    // The group of each row and its value as a number. One without either is of no group, and stands in no one's way.
    private void Read<T>(ReadOnlySpan<ColumnBlock> keys, in ColumnBlock on, int length, T* values, int* groups, BlockScratch scratch) where T : unmanaged
    {
        if (Keys is null) new Span<int>(groups, length).Clear();
        else
        {
            Keys.Assign(keys, types, new(groups, length), scratch);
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
        T* wanted = (T*)_values.Pointer;
        int* of = _groups.Pointer, touched = _touched.Pointer;
        long* last = Last, found = _found.Pointer;
        int row = from, left = _next, touches = _touches;
        for (; left < lefts; left++)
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
        for (; row < to; row++)
        {
            int group = groups[row];
            if (TNotes.Is)
            {
                touched[touches] = group;
                touches += JoinKeys.One(last[group] < 0);
            }
            last[group] = number + row;
        }
        (_next, _touches) = (left, touches);
    }

    // The same for the next row: a left row is done with at the first right one that does not come before it. (One without a value is passed over: those of a key all come first, or last.)
    private void Next<T, TBefore>(T* values, int* groups, int from, int to, long number, int lefts) where T : unmanaged, IBinaryInteger<T> where TBefore : struct, NearestRows.IBelow<T>
    {
        T* wanted = (T*)_values.Pointer;
        long* found = _found.Pointer;
        int row = from, left = _next;
        for (; left < lefts; left++)
        {
            T want = wanted[left];
            while (row < to && (groups[row] < 0 || TBefore.Is(values[row], want))) row++;
            if (row == to) break;
            found[left] = number + row;
        }
        _next = left;
    }

    /// <summary>No right row follows.</summary>
    public void Finish()
    {
        int* of = _groups.Pointer;
        long* last = Last, found = _found.Pointer;
        while (_run < _runs) FinishRun();
        for (int left = _next; left < _left; left++) found[left] = next ? NotHere : last[of[left]];
        _next = _left;
        _open.Grow(_left, 0);
        int* open = _open.Pointer;
        int count = 0;
        for (int left = 0; left < _left; left++)
        {
            if (of[left] < 0) found[left] = Never;
            open[count] = left;
            count += JoinKeys.One(found[left] == NotHere);
        }
        _openRows = count;
        (_leftLead, _rightLead) = (null, null);
    }

    public void Dispose()
    {
        Keys?.Dispose();
        Numbers.Dispose();
        _values.Dispose();
        _groups.Dispose();
        _found.Dispose();
        _open.Dispose();
        _ends.Dispose();
        _last.Dispose();
        _touched.Dispose();
    }
}
